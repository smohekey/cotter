//! The daemon entry: listener, accept loop, connection lifecycle, and graceful shutdown.

use std::{
	ffi::OsString,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter_rpc::{HandshakeResponse, Object, accept_with_policy, encode_error};
use cotter_transport::Listener;
use tokio::{sync::oneshot, task::JoinSet};
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::{
	ApplicationConfig, ApplicationServer,
	app::{ConnectionContext, ConnectionId, InitialTask, ServerContext, ServerInitContext},
	control::{self, ControlPart, ShutdownState},
	task::Tracker,
};

const ACCEPT_RETRY_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_LIMIT: Duration = Duration::from_secs(1);
/// How long a newly started daemon waits for its first completed handshake before exiting.
const FIRST_CONNECTION_GRACE: Duration = Duration::from_secs(5);
/// How long the retiring daemon waits for control connections to observe `Done` before closing.
const CONTROL_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionKind {
	Application,
	Control,
}

/// Prepares the application on the entry thread and hosts it alongside the RPC worker.
pub(crate) async fn run<A: ApplicationServer>(
	raw: OsString,
	config: ApplicationConfig,
) -> Result<(), String> {
	let text =
		raw.into_string().map_err(|_| "the COTTER_DAEMON address is not valid UTF-8".to_owned())?;
	let address = cotter_transport_local::parse_address(&text)
		.map_err(|error| format!("invalid COTTER_DAEMON address {text:?}: {error}"))?;
	let shutdown = Arc::new(ShutdownState::new());
	let ctx = ServerContext::new(address, shutdown.clone());
	let mut init = ServerInitContext::new(ctx.clone());
	let (app, main_state) = A::init(&mut init).map_err(|error| {
		format!("application initialization failed: {}", encode_error::<A::Error>(error))
	})?;
	let tasks = init.into_tasks();

	let (ready, started) = oneshot::channel();
	let main_failed = Arc::new(AtomicBool::new(false));
	let worker_failure = main_failed.clone();
	let worker_ctx = ctx.clone();
	let worker = std::thread::Builder::new()
		.name("cotter-daemon".to_owned())
		.spawn(move || {
			let result = catch_unwind(AssertUnwindSafe(|| {
				let runtime = tokio::runtime::Builder::new_multi_thread()
					.enable_all()
					.build()
					.map_err(|error| format!("could not build the daemon runtime: {error}"))?;
				runtime.block_on(serve_daemon(app, worker_ctx, shutdown, config, tasks, ready))
			}))
			.unwrap_or_else(|_| Err("the daemon worker panicked".to_owned()));
			// The worker owns process exit so a stalled application loop cannot prevent
			// retirement after the shutdown control exchange and endpoint release.
			if let Err(error) = result {
				eprintln!("cotter: {error}");
				std::process::exit(1);
			}
			std::process::exit(i32::from(worker_failure.load(Ordering::Acquire)));
		})
		.map_err(|error| format!("could not start the daemon worker: {error}"))?;

	if started.await.is_ok() {
		if let Err(error) = A::main(&ctx, main_state).await {
			eprintln!("cotter: application main failed: {}", encode_error::<A::Error>(error));
			main_failed.store(true, Ordering::Release);
		}
		ctx.shutdown();
	}
	worker.join().map_err(|_| "the daemon worker panicked".to_owned())
}

async fn serve_daemon<A: ApplicationServer>(
	app: A,
	ctx: ServerContext,
	shutdown: Arc<ShutdownState>,
	config: ApplicationConfig,
	tasks: Vec<InitialTask>,
	ready: oneshot::Sender<()>,
) -> Result<(), String> {
	let ApplicationConfig {
		limits,
		shutdown_drain,
		shutdown_abort_grace,
		..
	} = config;

	// Claim the endpoint before activating any application code registered for the winning
	// daemon. The main-thread loop starts only once the worker is ready to serve.
	let address = ctx.address();
	let mut listener = cotter_transport_local::bind_application(address)
		.map_err(|error| format!("cannot bind {address}: {error}"))?;
	listener.prepare().map_err(|error| format!("cannot prepare {address}: {error}"))?;

	let tracker = Tracker::new();
	ctx.set_tracker(tracker.clone());
	for task in tasks {
		tracker.spawn(task);
	}

	let app = Arc::new(app);
	let root = A::root_object(app.clone());
	let fingerprint = A::fingerprint();
	let control_application = control::application_for(fingerprint);
	let control_object = Arc::new(Object::new().with(Arc::new(ControlPart::new(shutdown.clone()))));

	spawn_signal_watcher(shutdown.clone());
	let _ = ready.send(());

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
	// with `ShuttingDown`, while cleanup drains and the application shutdown hook runs. Dropping
	// the listener only after the hook returns releases the address claim.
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
		let _ = app.shutdown().await;
	};
	tokio::pin!(cleanup);

	let mut backoff = ACCEPT_RETRY_INITIAL;
	'retire: loop {
		while background.try_join_next().is_some() {}
		tokio::select! {
			biased;
			_ = &mut cleanup => break 'retire,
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
						_ = &mut cleanup => break 'retire,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	}

	drop(listener);
	shutdown.mark_done();

	// Let control clients observe `Done` and close their connections before the process exits.
	let _ = tokio::time::timeout(CONTROL_DRAIN_TIMEOUT, async {
		while background.join_next().await.is_some() {}
	})
	.await;
	background.abort_all();
	while background.join_next().await.is_some() {}
	Ok(())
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
