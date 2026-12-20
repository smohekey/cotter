//! The daemon entry: listener, accept loop, connection lifecycle, and graceful shutdown.

use std::{
	ffi::OsString,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
		mpsc,
	},
	time::{Duration, Instant},
};

use cotter_rpc::{HandshakeResponse, Object, accept_with_policy, encode_error};
use cotter_transport::{Address, Listener};
use cotter_transport_local::Listener as LocalListener;
use futures_util::FutureExt;
use tokio::{sync::oneshot, task::JoinSet};
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::{
	ApplicationConfig, ApplicationServer,
	app::{ConnectionContext, ConnectionId, ServerContext, ServerInitContext},
	control::{self, ControlPart, ShutdownState},
	task::Tracker,
};

const ACCEPT_RETRY_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_LIMIT: Duration = Duration::from_secs(1);
const STARTUP_TIMEOUT_EXIT_CODE: i32 = 124;
/// How long a newly started daemon waits for its first completed handshake before exiting.
const FIRST_CONNECTION_GRACE: Duration = Duration::from_secs(5);
/// How long to wait for the entry thread after worker-side cleanup.
const MAIN_SHUTDOWN_GRACE: Duration = Duration::from_secs(1);
/// How long the retiring daemon waits for control connections to observe `Done` before closing.
const CONTROL_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
/// How long to wait for blocking tasks after the daemon finishes serving.
const WORKER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionKind {
	Application,
	Control,
}

struct DaemonStartup {
	ready: oneshot::Sender<()>,
	watchdog: mpsc::SyncSender<()>,
	deadline: Instant,
}

struct MainShutdown {
	finished: oneshot::Receiver<()>,
	deadline: Option<tokio::time::Instant>,
}

impl MainShutdown {
	fn is_pending(&mut self) -> bool {
		matches!(self.finished.try_recv(), Err(oneshot::error::TryRecvError::Empty))
	}

	async fn wait_or_exit(&mut self, status: i32) {
		if self.is_pending() {
			let deadline =
				*self.deadline.get_or_insert_with(|| tokio::time::Instant::now() + MAIN_SHUTDOWN_GRACE);
			let _ = tokio::time::timeout_at(deadline, &mut self.finished).await;
		}
		if self.is_pending() {
			// The worker still owns the listener. Leave it claimed until the OS ends the process.
			exit_immediately(status);
		}
	}
}

impl DaemonStartup {
	fn arm(timeout: Duration) -> Result<(Self, oneshot::Receiver<()>), String> {
		let deadline = Instant::now()
			.checked_add(timeout)
			.ok_or_else(|| "the daemon startup timeout is too large".to_owned())?;
		let (watchdog, finished) = mpsc::sync_channel(0);
		std::thread::Builder::new()
			.name("cotter-daemon-startup".to_owned())
			.spawn(move || {
				let remaining = deadline.saturating_duration_since(Instant::now());
				if matches!(finished.recv_timeout(remaining), Err(mpsc::RecvTimeoutError::Timeout)) {
					exit_immediately(STARTUP_TIMEOUT_EXIT_CODE);
				}
			})
			.map_err(|error| format!("could not start the daemon startup watchdog: {error}"))?;
		let (ready, started) = oneshot::channel();
		Ok((
			Self {
				ready,
				watchdog,
				deadline,
			},
			started,
		))
	}

	fn disarm(&self) -> Result<(), String> {
		// Readiness waits for the watchdog to receive this signal. If the watchdog has timed
		// out, the worker cannot win the rendezvous and start serving as the process exits.
		self.watchdog.send(()).map_err(|_| "the daemon startup watchdog stopped".to_owned())?;
		if Instant::now() >= self.deadline {
			exit_immediately(STARTUP_TIMEOUT_EXIT_CODE);
		}
		Ok(())
	}
}

// A stalled hook can hold locks required by native exit handlers.
#[cfg(unix)]
fn exit_immediately(status: i32) -> ! {
	// SAFETY: _exit terminates this process with the given status.
	unsafe { libc::_exit(status) }
}

#[cfg(windows)]
fn exit_immediately(status: i32) -> ! {
	use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};

	// SAFETY: The current process pseudo-handle is valid for terminating this process.
	unsafe { TerminateProcess(GetCurrentProcess(), status as u32) };
	std::process::abort();
}

fn reported_address(address: Address) -> Address {
	let path = match &address {
		Address::UnixSocket(path) if path.as_path().is_relative() => path.as_path(),
		_ => return address,
	};
	let Ok(directory) = std::env::current_dir() else {
		return address;
	};
	let path = directory.join(path);
	// The working directory can be usable when its absolute path cannot be traversed.
	if std::fs::symlink_metadata(&path).is_err() {
		return address;
	}
	Address::unix_socket(path).unwrap_or(address)
}

/// Prepares the application on the entry thread and hosts it alongside the RPC worker.
pub(crate) async fn run<A: ApplicationServer>(raw: OsString) -> Result<(), String> {
	let text =
		raw.into_string().map_err(|_| "the COTTER_DAEMON address is not valid UTF-8".to_owned())?;
	let (address, handoff) = crate::launch::parse_marker(&text)
		.map_err(|error| format!("invalid COTTER_DAEMON: {error}"))?;
	let address = cotter_transport_local::parse_address(address)
		.map_err(|error| format!("invalid COTTER_DAEMON address {text:?}: {error}"))?;
	let listener = cotter_transport_local::claim_application(&address)
		.map_err(|error| format!("cannot bind {address}: {error}"))?;
	let (startup, started) = DaemonStartup::arm(A::STARTUP_TIMEOUT)?;
	let address = reported_address(address);
	if let Some(handoff) = handoff {
		crate::launch::confirm_claim(handoff)
			.await
			.map_err(|error| format!("could not confirm the daemon launch: {error}"))?;
	}
	let config = A::config();
	let shutdown = Arc::new(ShutdownState::new());
	let ctx = ServerContext::new(address, shutdown.clone());
	let mut init = ServerInitContext::new(ctx.clone());
	let (app, main_state) = A::init(&mut init).map_err(|error| {
		format!("application initialization failed: {}", encode_error::<A::Error>(error))
	})?;
	let (finish_main, main_finished) = oneshot::channel();
	let (finish_worker, worker_finished) = oneshot::channel();
	std::thread::Builder::new()
		.name("cotter-daemon".to_owned())
		.spawn(move || {
			let run_worker = move || {
				let mut startup = Some(startup);
				let mut listener = Some(listener);
				let mut main = MainShutdown {
					finished: main_finished,
					deadline: None,
				};
				let runtime = tokio::runtime::Builder::new_multi_thread()
					.enable_all()
					.build()
					.map_err(|error| format!("could not build the daemon runtime: {error}"))?;
				let worker = catch_unwind(AssertUnwindSafe(|| {
					runtime.block_on(serve_daemon(
						app,
						init,
						&shutdown,
						config,
						&mut listener,
						&mut startup,
						&mut main,
					))
				}));
				let result = match worker {
					Ok(result) => result,
					Err(_) => {
						if startup.is_none() {
							shutdown.request_shutdown();
							runtime.block_on(main.wait_or_exit(1));
						}
						Err("the daemon worker panicked".to_owned())
					}
				};
				// On startup failure, let the entry thread drop its state during worker teardown.
				drop(startup);
				drop(listener);
				runtime.shutdown_timeout(WORKER_SHUTDOWN_TIMEOUT);
				result
			};
			let _ = finish_worker.send(run_worker());
		})
		.map_err(|error| format!("could not start the daemon worker: {error}"))?;

	let main_result = if started.await.is_ok() {
		let result = AssertUnwindSafe(async {
			A::main(&ctx, main_state)
				.await
				.map_err(|error| format!("application main failed: {}", encode_error::<A::Error>(error)))
		})
		.catch_unwind()
		.await;
		ctx.shutdown();
		result
	} else {
		drop(main_state);
		Ok(Ok(()))
	};
	let _ = finish_main.send(());
	// The shutdown hook can still be waiting for tasks on the entry runtime.
	worker_finished.await.map_err(|_| "the daemon worker panicked".to_owned())??;
	match main_result {
		Ok(result) => result,
		Err(panic) => resume_unwind(panic),
	}
}

async fn serve_daemon<A: ApplicationServer>(
	app: A,
	init: ServerInitContext,
	shutdown: &Arc<ShutdownState>,
	config: ApplicationConfig,
	claimed: &mut Option<LocalListener>,
	startup: &mut Option<DaemonStartup>,
	main: &mut MainShutdown,
) -> Result<(), String> {
	let ApplicationConfig {
		limits,
		shutdown_drain,
		shutdown_abort_grace,
		..
	} = config;

	// Attach the claimed endpoint to the worker runtime before announcing readiness.
	let listener = claimed.as_mut().expect("endpoint claimed during startup");
	let ctx = init.server().clone();
	let address = ctx.address();
	listener.prepare().map_err(|error| format!("cannot prepare {address}: {error}"))?;

	let tracker = Tracker::new();
	ctx.set_tracker(tracker.clone());
	for task in init.into_tasks() {
		tracker.spawn(task);
	}

	let app = Arc::new(app);
	let root = A::root_object(app.clone());
	let fingerprint = A::fingerprint();
	let control_application = control::application_for(fingerprint);
	let control_object = Arc::new(Object::new().with(Arc::new(ControlPart::new(shutdown.clone()))));

	spawn_signal_watcher(shutdown.clone());
	startup.as_ref().expect("daemon startup pending").disarm()?;
	let _ = startup.take().expect("daemon readiness announced once").ready.send(());

	let cancellation = shutdown.cancellation_token().clone();
	let next_connection = Arc::new(AtomicU64::new(0));
	let mut background: JoinSet<()> = JoinSet::new();
	let unserved = tracker.wait_never_served(FIRST_CONNECTION_GRACE);
	tokio::pin!(unserved);
	let mut backoff = ACCEPT_RETRY_INITIAL;
	'accept: loop {
		while background.try_join_next().is_some() {}
		if cancellation.is_cancelled() {
			break 'accept;
		}
		tokio::select! {
			biased;
			_ = cancellation.cancelled() => break 'accept,
			_ = &mut unserved => break 'accept,
			_ = tracker.wait_done() => break 'accept,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					let pending = tracker.begin_work();
					let io = stream.compat();
					let root = root.clone();
					let control_object = control_object.clone();
					let app_for_handshake = app.clone();
					let tracker_for_handshake = tracker.clone();
					let cancellation_for_handshake = cancellation.clone();
					let next_connection = next_connection.clone();
					background.spawn(async move {
						let accepted = tokio::select! {
							biased;
							_ = cancellation_for_handshake.cancelled() => {
								drop(pending);
								return;
							}
							result = accept_with_policy(io, limits, |peer| {
								if peer == fingerprint {
									HandshakeResponse::Accept {
										application: fingerprint,
										object: root.clone(),
										tag: ConnectionKind::Application,
									}
								} else if peer == control_application {
									HandshakeResponse::Accept {
										application: control_application,
										object: control_object.clone(),
										tag: ConnectionKind::Control,
									}
								} else {
									HandshakeResponse::Reject {
										reason: format!(
											"handshake mismatch: expected application {fingerprint:#018x}, got {peer:#018x}"
										),
										running: true,
									}
								}
							}) => result,
						};
						let Ok(Some(accepted)) = accepted else {
							drop(pending);
							return;
						};
						match accepted.tag {
							ConnectionKind::Control => {
								// Control connections are deliberately outside application work
								// tracking and lifecycle callbacks.
								drop(pending);
								let _ = accepted.connection.run(None).await;
							}
							ConnectionKind::Application => {
								let id = ConnectionId::new(
									next_connection.fetch_add(1, Ordering::Relaxed),
								);
								let connection_token = cancellation_for_handshake.child_token();
								let context = ConnectionContext::new(id, connection_token.clone());
								let run_token = connection_token.clone();
								let task_tracker = tracker_for_handshake.clone();
								let app = app_for_handshake;
								tracker_for_handshake.spawn(async move {
									task_tracker.mark_served();
									app.connected(&context).await;
									let _ = accepted.connection.run(Some(run_token)).await;
									connection_token.cancel();
									app.disconnected(&context).await;
								});
								drop(pending);
							}
						}
					});
				}
				Err(_error) => {
					tokio::select! {
						biased;
						_ = cancellation.cancelled() => break 'accept,
						_ = &mut unserved => break 'accept,
						_ = tracker.wait_done() => break 'accept,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	}

	// From here on the listener stays alive in retirement, answering new application handshakes
	// with `ShuttingDown` until worker-side cleanup and the bounded main-thread wait finish.
	shutdown.request_shutdown();
	let cleanup = async {
		let drained = match shutdown_drain {
			Some(duration) => tokio::time::timeout(duration, tracker.wait_empty()).await.is_ok(),
			None => {
				tracker.wait_empty().await;
				true
			}
		};
		if !drained {
			tracker.abort_all();
			match shutdown_abort_grace {
				Some(grace) => {
					let _ = tokio::time::timeout(grace, tracker.wait_empty()).await;
				}
				None => tracker.wait_empty().await,
			}
		}
		let result = AssertUnwindSafe(async { app.shutdown().await })
			.catch_unwind()
			.await
			.map_err(|_| "the application shutdown hook panicked".to_owned());
		main.wait_or_exit(i32::from(result.is_err())).await;
		result
	};
	tokio::pin!(cleanup);

	let mut backoff = ACCEPT_RETRY_INITIAL;
	let result = 'retire: loop {
		while background.try_join_next().is_some() {}
		tokio::select! {
			biased;
			result = &mut cleanup => break 'retire result,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					let io = stream.compat();
					let control_object = control_object.clone();
					background.spawn(async move {
						let result = accept_with_policy(io, limits, |peer| {
							if peer == fingerprint {
								HandshakeResponse::ShuttingDown
							} else if peer == control_application {
								HandshakeResponse::Accept {
									application: control_application,
									object: control_object,
									tag: (),
								}
							} else {
								HandshakeResponse::Reject {
									reason: format!(
										"handshake mismatch: expected application {fingerprint:#018x}, got {peer:#018x}"
									),
									running: true,
								}
							}
						})
						.await;
						if let Ok(Some(accepted)) = result {
							let _ = accepted.connection.run(None).await;
						}
					});
				}
				Err(_error) => {
					tokio::select! {
						biased;
						result = &mut cleanup => break 'retire result,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	};

	drop(claimed.take());
	shutdown.mark_done();

	// Let control clients observe `Done` and close their connections before the process exits.
	let _ = tokio::time::timeout(CONTROL_DRAIN_TIMEOUT, async {
		while background.join_next().await.is_some() {}
	})
	.await;
	background.abort_all();
	while background.join_next().await.is_some() {}
	result
}

#[cfg(unix)]
fn spawn_signal_watcher(shutdown: Arc<ShutdownState>) {
	tokio::spawn(async move {
		if let Ok(mut terminate) =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
		{
			tokio::select! {
				_ = tokio::signal::ctrl_c() => {}
				_ = terminate.recv() => {}
			}
		} else {
			let _ = tokio::signal::ctrl_c().await;
		}
		shutdown.request_shutdown();
	});
}

#[cfg(not(unix))]
fn spawn_signal_watcher(shutdown: Arc<ShutdownState>) {
	tokio::spawn(async move {
		let _ = tokio::signal::ctrl_c().await;
		shutdown.request_shutdown();
	});
}
