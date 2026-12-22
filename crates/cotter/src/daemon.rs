//! The daemon entry: listener, accept loop, connection lifecycle, and graceful shutdown.

use std::{
	ffi::OsString,
	future::{Future, pending},
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, Ordering},
		mpsc,
	},
	time::{Duration, Instant},
};

use cotter_rpc::{HandshakeResponse, Limits, Object, accept_with_policy, encode_error};
use cotter_transport::{Address, Listener};
use cotter_transport_local::Listener as LocalListener;
use futures_util::FutureExt;
use tokio::{
	io::{AsyncRead, AsyncWrite},
	sync::oneshot,
	task::{AbortHandle, JoinSet},
};
use tokio_util::{compat::FuturesAsyncReadCompatExt, sync::CancellationToken};

use crate::{
	ApplicationConfig, ApplicationServer,
	app::{ConnectionContext, ConnectionId, ServerContext, ServerInitContext},
	control::{self, ControlPart, ShutdownState},
	task::{TaskGuard, Tracker, WorkGuard},
};

#[cfg(unix)]
use unix_signals::{SignalWatcher, install_signal_watcher};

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

enum ConnectionKind {
	Application(TaskGuard),
	Control,
}

#[derive(Clone)]
struct StartupWatchdog {
	disarm: mpsc::SyncSender<()>,
	deadline: Instant,
}

struct WorkerStartup {
	ready: Option<oneshot::Sender<()>>,
	watchdog: StartupWatchdog,
	signals: Option<SignalWatcher>,
}

impl WorkerStartup {
	fn cancel_before_ready(&mut self, shutdown: &ShutdownState) -> bool {
		if let Some(ready) = self.ready.take() {
			shutdown.request_shutdown();
			drop(ready);
			true
		} else {
			false
		}
	}
}

struct MainShutdown {
	finished: Option<mpsc::Receiver<()>>,
	watchdog_finished: Option<oneshot::Receiver<()>>,
	entry_failed: Arc<AtomicBool>,
}

struct ShutdownOnDrop<'a>(&'a ServerContext);

impl Drop for ShutdownOnDrop<'_> {
	fn drop(&mut self) {
		self.0.shutdown();
	}
}

impl MainShutdown {
	async fn wait_or_exit(&mut self, status: i32) {
		if let Some(finished) = self.finished.take() {
			if !matches!(finished.try_recv(), Err(mpsc::TryRecvError::Empty)) {
				return;
			}
			let deadline = Instant::now() + MAIN_SHUTDOWN_GRACE;
			let (acknowledge, acknowledged) = oneshot::channel();
			let entry_failed = self.entry_failed.clone();
			let watchdog =
				std::thread::Builder::new().name("cotter-daemon-shutdown".to_owned()).spawn(move || {
					let remaining = deadline.saturating_duration_since(Instant::now());
					if matches!(finished.recv_timeout(remaining), Err(mpsc::RecvTimeoutError::Timeout)) {
						force_shutdown(status, &entry_failed);
					}
					let _ = acknowledge.send(());
				});
			if watchdog.is_err() {
				force_shutdown(status, &self.entry_failed);
			}
			self.watchdog_finished = Some(acknowledged);
		}
		// Only the watchdog can acknowledge that cleanup beat its deadline. Keep the listener
		// claimed until that acknowledgement or process termination.
		if let Some(finished) = &mut self.watchdog_finished {
			if finished.await.is_err() {
				force_shutdown(status, &self.entry_failed);
			}
			self.watchdog_finished = None;
		}
	}

	fn wait_for_cleanup(&mut self) {
		if let Some(finished) = self.finished.take() {
			let _ = finished.recv();
		}
		if let Some(finished) = self.watchdog_finished.take() {
			if finished.blocking_recv().is_err() {
				exit_immediately(1);
			}
		}
	}
}

fn force_shutdown(worker_status: i32, entry_failed: &AtomicBool) -> ! {
	exit_immediately(worker_status.max(i32::from(entry_failed.load(Ordering::Acquire))));
}

impl StartupWatchdog {
	fn arm(timeout: Duration) -> Result<Self, String> {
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
		Ok(Self {
			disarm: watchdog,
			deadline,
		})
	}

	fn disarm(&self) -> Result<(), String> {
		// Readiness waits for the watchdog to receive this signal. If the watchdog has timed
		// out, the worker cannot win the rendezvous and start serving as the process exits.
		self.disarm.send(()).map_err(|_| "the daemon startup watchdog stopped".to_owned())?;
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
	run_with_worker_runtime::<A>(
		raw,
		|| tokio::runtime::Builder::new_multi_thread().enable_all().build(),
		Listener::prepare,
		install_signal_watcher,
	)
	.await
}

async fn run_with_worker_runtime<A: ApplicationServer>(
	raw: OsString,
	build_runtime: impl FnOnce() -> std::io::Result<tokio::runtime::Runtime> + Send + 'static,
	prepare_listener: impl FnOnce(&mut LocalListener) -> std::io::Result<()> + Send + 'static,
	install_signals: impl FnOnce(&'static [i32]) -> std::io::Result<SignalWatcher> + Send + 'static,
) -> Result<(), String> {
	let (address, handoff) = crate::launch::daemon_endpoint(raw)?;
	let listener = cotter_transport_local::claim_application(&address)
		.map_err(|error| format!("cannot bind {address}: {error}"))?;
	// Keep a watchdog sender on the entry thread through MainState destruction and worker
	// teardown, even if the worker fails before announcing readiness.
	let watchdog = StartupWatchdog::arm(A::STARTUP_TIMEOUT)?;
	let address = reported_address(address);
	if let Some(handoff) = handoff.as_deref() {
		crate::launch::confirm_claim(handoff)
			.await
			.map_err(|error| format!("could not confirm the daemon launch: {error}"))?;
	}
	let config = A::config();
	#[cfg(unix)]
	let selected_signals = A::UNIX_SIGNALS;
	#[cfg(windows)]
	let selected_signals = &[];
	let shutdown = Arc::new(ShutdownState::new());
	#[cfg(unix)]
	if !selected_signals.is_empty() {
		shutdown.enable_signal_events();
	}
	let ctx = ServerContext::new(address, shutdown.clone());
	let mut init = ServerInitContext::new(ctx.clone());
	let (app, main_state) = match catch_unwind(AssertUnwindSafe(|| A::init(&mut init))) {
		Ok(Ok(initialized)) => initialized,
		Ok(Err(error)) => {
			ctx.shutdown();
			return Err(format!(
				"application initialization failed: {}",
				encode_error::<A::Error>(error)
			));
		}
		Err(panic) => {
			ctx.shutdown();
			drop(init);
			resume_unwind(panic);
		}
	};
	let (ready, started) = oneshot::channel();
	let (finish_main, main_finished) = mpsc::channel();
	let (finish_worker, worker_finished) = oneshot::channel();
	let (send_claim, receive_claim) = mpsc::sync_channel::<(LocalListener, A, ServerInitContext)>(1);
	let worker_watchdog = watchdog.clone();
	let entry_failed = Arc::new(AtomicBool::new(false));
	let worker_entry_failed = entry_failed.clone();
	std::thread::Builder::new()
		.name("cotter-daemon".to_owned())
		.spawn(move || {
			let Ok((listener, app, init)) = receive_claim.recv() else {
				return;
			};
			let mut startup = WorkerStartup {
				ready: Some(ready),
				watchdog: worker_watchdog,
				signals: None,
			};
			let mut listener = Some(listener);
			let mut main = MainShutdown {
				finished: Some(main_finished),
				watchdog_finished: None,
				entry_failed: worker_entry_failed,
			};
			let result = catch_unwind(AssertUnwindSafe(|| {
				let runtime = catch_unwind(AssertUnwindSafe(build_runtime))
					.map_err(|_| "the daemon worker panicked".to_owned())
					.and_then(|result| {
						result.map_err(|error| format!("could not build the daemon runtime: {error}"))
					})
					.inspect_err(|_| {
						startup.cancel_before_ready(&shutdown);
					})?;
				let app = Arc::new(app);
				// Keep the application and queued factories alive while catching setup panics.
				let prepared = catch_unwind(AssertUnwindSafe(|| {
					let _runtime = runtime.enter();
					prepare_listener(listener.as_mut().expect("endpoint claimed during startup"))
						.map_err(|error| format!("cannot prepare {}: {error}", init.server().address()))?;
					startup.signals = Some(
						install_signals(selected_signals)
							.map_err(|error| format!("could not install daemon signal handlers: {error}"))?,
					);
					let tracker = Tracker::new(shutdown.clone());
					init.server().set_tracker(tracker.clone());
					Ok(Arc::new(Connections::new(app.clone(), tracker, &shutdown, config.limits)))
				}))
				.unwrap_or_else(|_| Err("the daemon worker panicked".to_owned()));
				let connections = match prepared {
					Ok(connections) => connections,
					Err(error) => {
						startup.cancel_before_ready(&shutdown);
						return shutdown_worker_runtime(runtime, (app, init), Err(error));
					}
				};
				drop(app);
				let worker = catch_unwind(AssertUnwindSafe(|| {
					runtime.block_on(serve_daemon(
						&connections,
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
						if startup.ready.is_none() {
							shutdown.request_shutdown();
							runtime.block_on(main.wait_or_exit(1));
						}
						Err("the daemon worker panicked".to_owned())
					}
				};
				// Wake the entry thread before tearing down the worker runtime on failure.
				if !startup.cancel_before_ready(&shutdown) {
					drop(listener.take());
				}
				shutdown_worker_runtime(runtime, connections, result)
			}));
			if listener.is_some() {
				// Keep the claim until startup failure cleanup finishes. The still-armed watchdog
				// terminates the process if either thread gets stuck.
				startup.cancel_before_ready(&shutdown);
				main.wait_for_cleanup();
			}
			// Keep the daemon's handlers installed until worker teardown has finished.
			drop(startup.signals.take());
			drop(listener);
			let _ =
				finish_worker.send(result.unwrap_or_else(|_| Err("the daemon worker panicked".to_owned())));
		})
		.map_err(|error| {
			ctx.shutdown();
			format!("could not start the daemon worker: {error}")
		})?;
	// The entry thread still owns the claim if creating the worker fails.
	if let Err(mpsc::SendError((listener, app, init))) = send_claim.send((listener, app, init)) {
		ctx.shutdown();
		drop(main_state);
		drop((app, init, listener));
		return Err("the daemon worker stopped before receiving the endpoint".to_owned());
	}

	// Bind after finish_main so cancellation drops the state before closing the sender.
	let mut main_state = main_state;
	let main_result = {
		let main_loop = async {
			if started.await.is_ok() {
				AssertUnwindSafe(async { A::main(&ctx, &mut main_state).await }).catch_unwind().await
			} else {
				Ok(Ok(()))
			}
		};
		tokio::pin!(main_loop);
		// On both completion and cancellation, request shutdown before destroying the state.
		let _shutdown_on_drop = ShutdownOnDrop(&ctx);
		let result = main_loop.await;
		if !matches!(result, Ok(Ok(()))) {
			entry_failed.store(true, Ordering::Release);
		}
		result
	};
	let state_drop = catch_unwind(AssertUnwindSafe(|| drop(main_state)));
	if state_drop.is_err() {
		entry_failed.store(true, Ordering::Release);
	}
	let _ = finish_main.send(());
	// The shutdown hook can still be waiting for tasks on the entry runtime.
	let result = worker_finished.await;
	drop(watchdog);
	let main_result = match main_result.and_then(|result| state_drop.map(|()| result)) {
		Ok(result) => result,
		Err(panic) => resume_unwind(panic),
	};
	result.map_err(|_| "the daemon worker panicked".to_owned())??;
	main_result
		.map_err(|error| format!("application main failed: {}", encode_error::<A::Error>(error)))
}

fn shutdown_worker_runtime<T>(
	runtime: tokio::runtime::Runtime,
	state: T,
	result: Result<(), String>,
) -> Result<(), String> {
	let dropped = catch_unwind(AssertUnwindSafe(|| {
		let _runtime = runtime.enter();
		drop(state);
	}));
	// Tokio's ordinary runtime destructor waits indefinitely for blocking tasks.
	runtime.shutdown_timeout(WORKER_SHUTDOWN_TIMEOUT);
	dropped.map_err(|_| "the daemon worker panicked".to_owned()).and(result)
}

struct Connections<A> {
	app: Arc<A>,
	root: Arc<Object>,
	control: Arc<Object>,
	fingerprint: u64,
	control_application: u64,
	tracker: Arc<Tracker>,
	cancellation: CancellationToken,
	limits: Limits,
	next_id: AtomicU64,
}

impl<A: ApplicationServer> Connections<A> {
	fn new(
		app: Arc<A>,
		tracker: Arc<Tracker>,
		shutdown: &Arc<ShutdownState>,
		limits: Limits,
	) -> Self {
		let fingerprint = A::fingerprint();
		Self {
			root: A::root_object(app.clone()),
			app,
			control: Arc::new(Object::new().with(Arc::new(ControlPart::new(shutdown.clone())))),
			fingerprint,
			control_application: control::application_for(fingerprint),
			tracker,
			cancellation: shutdown.cancellation_token().clone(),
			limits,
			next_id: AtomicU64::new(0),
		}
	}

	fn spawn(
		self: &Arc<Self>,
		background: &mut JoinSet<()>,
		io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
	) {
		let work = self.tracker.begin_work();
		let connections = self.clone();
		let (send_handle, handle) = oneshot::channel();
		let abort = background.spawn(async move {
			if let Ok(abort) = handle.await {
				connections.serve(io, work, abort).await;
			}
		});
		let _ = send_handle.send(abort);
	}

	async fn serve(
		&self,
		io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
		work: WorkGuard,
		abort: AbortHandle,
	) {
		let classified = AtomicBool::new(false);
		let accepted = tokio::select! {
			biased;
			result = accept_with_policy(io, self.limits, |peer| {
				classified.store(true, Ordering::Relaxed);
				if peer == self.fingerprint {
					match work.admit(abort) {
						Some(admission) => HandshakeResponse::Accept {
							application: self.fingerprint,
							object: self.root.clone(),
							tag: ConnectionKind::Application(admission),
						},
						None => HandshakeResponse::ShuttingDown,
					}
				} else {
					// A control or incompatible peer no longer keeps application work alive.
					drop(work);
					self.retiring_response(peer, ConnectionKind::Control)
				}
			}) => result,
			_ = async {
				self.cancellation.cancelled().await;
				if classified.load(Ordering::Relaxed) {
					// Once a reply is chosen, let it finish. An admitted connection
					// can still be aborted by the tracked shutdown drain.
					pending::<()>().await;
				}
			} => return,
		};
		let Ok(Some(accepted)) = accepted else {
			return;
		};
		match accepted.tag {
			ConnectionKind::Control => {
				let _ = accepted.connection.run(None).await;
			}
			ConnectionKind::Application(_admission) => {
				let id = ConnectionId::new(self.next_id.fetch_add(1, Ordering::Relaxed));
				let token = self.cancellation.child_token();
				let context = ConnectionContext::new(id, token.clone());
				self.tracker.mark_served();
				self.app.connected(&context).await;
				let _ = accepted.connection.run(Some(token.clone())).await;
				token.cancel();
				self.app.disconnected(&context).await;
			}
		}
	}

	fn retiring_response<T>(&self, peer: u64, control_tag: T) -> HandshakeResponse<T> {
		if peer == self.fingerprint {
			HandshakeResponse::ShuttingDown
		} else if peer == self.control_application {
			HandshakeResponse::Accept {
				application: self.control_application,
				object: self.control.clone(),
				tag: control_tag,
			}
		} else {
			HandshakeResponse::Reject {
				reason: format!(
					"handshake mismatch: expected application {:#018x}, got {peer:#018x}",
					self.fingerprint,
				),
				running: true,
			}
		}
	}
}

async fn serve_daemon<A: ApplicationServer>(
	connections: &Arc<Connections<A>>,
	init: ServerInitContext,
	shutdown: &Arc<ShutdownState>,
	config: ApplicationConfig,
	claimed: &mut Option<LocalListener>,
	startup: &mut WorkerStartup,
	main: &mut MainShutdown,
) -> Result<(), String> {
	let ApplicationConfig {
		limits,
		shutdown_drain,
		shutdown_abort_grace,
		..
	} = config;

	let listener = claimed.as_mut().expect("endpoint claimed during startup");
	let tracker = &connections.tracker;
	for task in init.into_tasks() {
		tracker.spawn_initial(task);
	}

	let cancellation = shutdown.cancellation_token().clone();

	let signals = startup.signals.as_mut().expect("daemon signal handlers");
	startup.watchdog.disarm()?;
	let _ = startup.ready.take().expect("daemon readiness announced once").send(());

	let mut background: JoinSet<()> = JoinSet::new();
	let unserved = tracker.retire_if_unserved(FIRST_CONNECTION_GRACE);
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
			_ = signals.wait_for_shutdown(shutdown) => break 'accept,
			_ = &mut unserved => break 'accept,
			_ = tracker.retire_when_idle() => break 'accept,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					connections.spawn(&mut background, stream.compat());
				}
				Err(_error) => {
					tokio::select! {
						biased;
						_ = cancellation.cancelled() => break 'accept,
						_ = signals.wait_for_shutdown(shutdown) => break 'accept,
						_ = &mut unserved => break 'accept,
						_ = tracker.retire_when_idle() => break 'accept,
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
		let drained = wait_for_shutdown(tracker.wait_empty(), shutdown_drain).await;
		if !drained {
			tracker.abort_all();
			wait_for_shutdown(tracker.wait_empty(), shutdown_abort_grace).await;
		}
		let result = AssertUnwindSafe(async { connections.app.shutdown().await })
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
					let connections = connections.clone();
					background.spawn(async move {
						let result =
							accept_with_policy(io, limits, |peer| connections.retiring_response(peer, ()))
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

	drain_connections(background).await;
	result
}

async fn drain_connections(mut background: JoinSet<()>) {
	// Let control clients observe `Done` and close their connections before the process exits.
	wait_for_shutdown(
		async { while background.join_next().await.is_some() {} },
		Some(CONTROL_DRAIN_TIMEOUT),
	)
	.await;
	// Dropping the set aborts any remaining tasks without joining them.
}

async fn wait_for_shutdown(work: impl Future<Output = ()>, timeout: Option<Duration>) -> bool {
	let Some(timeout) = timeout else {
		work.await;
		return true;
	};
	let started = Instant::now();
	tokio::pin!(work);
	if futures_util::poll!(work.as_mut()).is_ready() {
		return true;
	}
	if started.elapsed() >= timeout {
		return false;
	}

	// A synchronous callback can leave a Tokio worker unable to process timers or task aborts.
	let (cancel_timer, cancelled) = mpsc::channel::<()>();
	let (expire, expired) = oneshot::channel();
	let timer =
		std::thread::Builder::new().name("cotter-shutdown-deadline".to_owned()).spawn(move || {
			if matches!(
				cancelled.recv_timeout(timeout.saturating_sub(started.elapsed())),
				Err(mpsc::RecvTimeoutError::Timeout)
			) {
				let _ = expire.send(());
			}
		});
	if timer.is_err() {
		return false;
	}
	let completed = tokio::select! {
		biased;
		_ = expired => false,
		_ = work => true,
	};
	drop(cancel_timer);
	completed
}

#[cfg(unix)]
mod unix_signals {
	use std::{
		io::{self, Read as _},
		mem::MaybeUninit,
		os::{fd::AsRawFd as _, unix::net::UnixStream},
		sync::{
			Mutex, MutexGuard,
			atomic::{AtomicBool, AtomicI32, Ordering},
		},
	};

	use tokio::io::AsyncReadExt as _;

	use super::ShutdownState;

	const SIGNAL_SLOTS: usize = 256;
	#[allow(unexpected_cfgs, reason = "Rust 1.87 only recognizes nto for QNX targets")]
	const REJECTED_SIGNALS: &[libc::c_int] = &[
		libc::SIGKILL,
		libc::SIGSTOP,
		libc::SIGABRT,
		libc::SIGBUS,
		libc::SIGFPE,
		libc::SIGILL,
		libc::SIGSEGV,
		libc::SIGSYS,
		libc::SIGTRAP,
		#[cfg(any(
			target_vendor = "apple",
			target_os = "aix",
			target_os = "cygwin",
			target_os = "dragonfly",
			target_os = "freebsd",
			target_os = "horizon",
			target_os = "hurd",
			target_os = "illumos",
			target_os = "netbsd",
			target_os = "nto",
			target_os = "openbsd",
			target_os = "qnx",
			target_os = "rtems",
			target_os = "solaris",
			target_os = "vita",
			target_os = "vxworks",
			all(
				target_os = "linux",
				target_env = "gnu",
				any(
					target_arch = "mips",
					target_arch = "mips32r6",
					target_arch = "sparc",
					target_arch = "sparc64",
				)
			),
			all(
				target_os = "linux",
				any(target_env = "musl", target_env = "uclibc"),
				any(target_arch = "mips", target_arch = "mips64")
			),
		))]
		libc::SIGEMT,
		// libc 0.2.191 omits the SIGEMT binding for MIPS64 glibc, where its ABI value is 7.
		#[cfg(all(
			target_os = "linux",
			target_env = "gnu",
			any(target_arch = "mips64", target_arch = "mips64r6")
		))]
		7,
	];
	// Keep both descriptors alive after restoring the dispositions so an in-flight
	// native handler can still write safely.
	static CHANNEL: Mutex<Option<(UnixStream, UnixStream)>> = Mutex::new(None);
	static WRITE_FD: AtomicI32 = AtomicI32::new(-1);
	static PENDING: [AtomicBool; SIGNAL_SLOTS] = [const { AtomicBool::new(false) }; SIGNAL_SLOTS];

	pub(super) struct SignalWatcher {
		_channel: MutexGuard<'static, Option<(UnixStream, UnixStream)>>,
		registered: Vec<RegisteredSignal>,
		read: tokio::net::UnixStream,
	}

	struct RegisteredSignal {
		number: i32,
		previous: libc::sigaction,
		deliver_to_application: bool,
	}

	extern "C" fn notify(signal: libc::c_int) {
		let fd = WRITE_FD.load(Ordering::Acquire);
		let Some(pending) = PENDING.get(signal as usize) else {
			return;
		};
		if fd < 0 || pending.swap(true, Ordering::AcqRel) {
			return;
		}
		let saved_errno = errno::errno();
		let byte = 1u8;
		// SAFETY: the published descriptor is a live, nonblocking socket and write
		// is async-signal-safe. A full socket already has a wakeup queued, and the
		// pending flag survives even if this write cannot fit.
		while unsafe { libc::write(fd, (&raw const byte).cast(), 1) } < 0
			&& errno::errno().0 == libc::EINTR
		{}
		errno::set_errno(saved_errno);
	}

	fn validate_signal(signal: i32) -> io::Result<()> {
		if signal <= 0 || signal as usize >= SIGNAL_SLOTS || REJECTED_SIGNALS.contains(&signal) {
			return Err(io::Error::new(
				io::ErrorKind::InvalidInput,
				format!("signal {signal} cannot be selected for daemon delivery"),
			));
		}
		Ok(())
	}

	fn disposition(signal: libc::c_int) -> io::Result<libc::sigaction> {
		let mut previous = MaybeUninit::uninit();
		// SAFETY: a null new action queries the current disposition without modifying it.
		if unsafe { libc::sigaction(signal, std::ptr::null(), previous.as_mut_ptr()) } != 0 {
			return Err(io::Error::last_os_error());
		}
		// SAFETY: sigaction initialized the output on success.
		Ok(unsafe { previous.assume_init() })
	}

	impl SignalWatcher {
		fn register(&mut self, signal: i32, deliver_to_application: bool) -> io::Result<()> {
			if disposition(signal)?.sa_sigaction != libc::SIG_DFL {
				if deliver_to_application {
					return Err(io::Error::new(
						io::ErrorKind::AlreadyExists,
						format!("signal {signal} already has a non-default disposition"),
					));
				}
				return Ok(());
			}

			let mut previous = MaybeUninit::uninit();
			// SAFETY: initialize a native action with a C-ABI handler and an empty signal mask.
			let result = unsafe {
				let mut action: libc::sigaction = std::mem::zeroed();
				action.sa_sigaction = notify as *const () as libc::sighandler_t;
				action.sa_flags = libc::SA_RESTART;
				libc::sigemptyset(&mut action.sa_mask);
				libc::sigaction(signal, &action, previous.as_mut_ptr())
			};
			if result != 0 {
				return Err(io::Error::last_os_error());
			}
			// SAFETY: sigaction initialized the previous action on success.
			self.registered.push(RegisteredSignal {
				number: signal,
				previous: unsafe { previous.assume_init() },
				deliver_to_application,
			});
			Ok(())
		}

		pub(super) async fn wait_for_shutdown(&mut self, shutdown: &ShutdownState) {
			loop {
				for signal in &self.registered {
					if PENDING[signal.number as usize].swap(false, Ordering::AcqRel) {
						if !signal.deliver_to_application {
							return;
						}
						shutdown.publish_signal(signal.number);
					}
				}
				if self.read.read_u8().await.is_err() {
					return;
				}
			}
		}
	}

	pub(super) fn install_signal_watcher(selected: &[i32]) -> io::Result<SignalWatcher> {
		for &signal in selected {
			validate_signal(signal)?;
		}

		let mut channel = CHANNEL.try_lock().map_err(|_| {
			io::Error::new(io::ErrorKind::AlreadyExists, "daemon signal handlers are already in use")
		})?;
		if channel.is_none() {
			let (read, write) = UnixStream::pair()?;
			read.set_nonblocking(true)?;
			write.set_nonblocking(true)?;
			*channel = Some((read, write));
		}
		let (read, write) = channel.as_mut().expect("daemon signal channel");
		let mut discarded = [0; 64];
		loop {
			match read.read(&mut discarded) {
				Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
				Ok(_) => {}
				Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
				Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
				Err(error) => return Err(error),
			}
		}
		for pending in &PENDING {
			pending.store(false, Ordering::Release);
		}
		let read = tokio::net::UnixStream::from_std(read.try_clone()?)?;
		WRITE_FD.store(write.as_raw_fd(), Ordering::Release);
		let mut watcher = SignalWatcher {
			_channel: channel,
			registered: Vec::new(),
			read,
		};
		for signal in [libc::SIGINT, libc::SIGTERM] {
			if !selected.contains(&signal) {
				watcher.register(signal, false)?;
			}
		}
		for &signal in selected {
			if !watcher.registered.iter().any(|registered| registered.number == signal) {
				watcher.register(signal, true)?;
			}
		}
		Ok(watcher)
	}

	impl Drop for SignalWatcher {
		fn drop(&mut self) {
			WRITE_FD.store(-1, Ordering::Release);
			for signal in self.registered.iter().rev() {
				// SAFETY: Cotter owns the disposition during daemon mode. This is the
				// previous action returned by sigaction when we installed the handler.
				unsafe { libc::sigaction(signal.number, &signal.previous, std::ptr::null_mut()) };
			}
		}
	}

	#[cfg(all(test, target_os = "macos"))]
	#[test]
	fn sigemt_is_rejected_for_daemon_delivery() {
		let error = validate_signal(libc::SIGEMT).expect_err("SIGEMT is a synchronous trap signal");
		assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
	}
}

#[cfg(windows)]
struct SignalWatcher(tokio::signal::windows::CtrlC);

#[cfg(windows)]
impl SignalWatcher {
	async fn wait_for_shutdown(&mut self, _: &ShutdownState) {
		let _ = self.0.recv().await;
	}
}

#[cfg(windows)]
fn install_signal_watcher(_: &[i32]) -> std::io::Result<SignalWatcher> {
	tokio::signal::windows::ctrl_c().map(SignalWatcher)
}

#[cfg(test)]
pub(crate) mod tests {
	use std::{
		io,
		pin::Pin,
		task::{Context, Poll, ready},
	};

	use cotter_rpc::{ClientConnection, Fault, FaultKind, Proxy};
	use tokio::io::{DuplexStream, ReadBuf};

	use super::*;
	use crate::{Application, ApplicationRpc};

	#[derive(Default)]
	pub(crate) struct TestApp {
		connected: AtomicU64,
		disconnected: AtomicU64,
		_startup_state: Option<CancellationWaiter>,
	}

	pub(crate) struct CancellationWaiter {
		role: &'static str,
		thread: Option<std::thread::JoinHandle<bool>>,
	}

	impl CancellationWaiter {
		fn new(token: &CancellationToken, role: &'static str) -> Self {
			let token = token.clone();
			let thread = std::thread::spawn(move || {
				tokio::runtime::Builder::new_current_thread()
					.enable_time()
					.build()
					.expect("cancellation waiter runtime")
					.block_on(async {
						tokio::time::timeout(Duration::from_secs(3), token.cancelled()).await.is_ok()
					})
			});
			Self {
				role,
				thread: Some(thread),
			}
		}
	}

	impl Drop for CancellationWaiter {
		fn drop(&mut self) {
			let waiter = self.thread.take().expect("cancellation waiter");
			let cancelled = waiter.join();
			if !std::thread::panicking() {
				assert!(matches!(cancelled, Ok(true)), "shutdown must cancel {}", self.role);
			}
		}
	}

	impl Application for TestApp {
		type Error = Fault;
	}

	impl ApplicationRpc for TestApp {
		type Client = ();

		fn fingerprint() -> u64 {
			1
		}

		fn new_client(_: Proxy) {}

		fn root_object(_: Arc<Self>) -> Arc<Object> {
			Arc::new(Object::new())
		}

		fn name() -> &'static str {
			"admission-test"
		}
	}

	impl ApplicationServer for TestApp {
		type MainState = CancellationWaiter;

		fn init(ctx: &mut ServerInitContext) -> Result<(Self, Self::MainState), Fault> {
			let token = ctx.server().cancellation_token().clone();
			let app = Self {
				_startup_state: Some(CancellationWaiter::new(&token, "application state")),
				..Self::default()
			};
			let main = CancellationWaiter::new(&token, "main state");
			let queued = CancellationWaiter::new(&token, "queued startup task");
			ctx.spawn(move || async move {
				let _waiter = queued;
				token.cancelled().await;
			});
			Ok((app, main))
		}

		async fn connected(&self, _: &ConnectionContext) {
			self.connected.fetch_add(1, Ordering::Relaxed);
		}

		async fn disconnected(&self, _: &ConnectionContext) {
			self.disconnected.fetch_add(1, Ordering::Relaxed);
		}
	}

	struct InitFailure<const PANIC: bool>;

	impl<const PANIC: bool> Application for InitFailure<PANIC> {
		type Error = Fault;
	}

	impl<const PANIC: bool> ApplicationRpc for InitFailure<PANIC> {
		type Client = ();

		fn fingerprint() -> u64 {
			TestApp::fingerprint()
		}

		fn new_client(_: Proxy) {}

		fn root_object(_: Arc<Self>) -> Arc<Object> {
			unreachable!("initialization failed")
		}

		fn name() -> &'static str {
			"initialization-failure-test"
		}
	}

	impl<const PANIC: bool> ApplicationServer for InitFailure<PANIC> {
		type MainState = ();

		fn init(ctx: &mut ServerInitContext) -> Result<(Self, ()), Fault> {
			let queued =
				CancellationWaiter::new(ctx.server().cancellation_token(), "queued startup task");
			ctx.spawn(move || async move { drop(queued) });
			assert!(!PANIC, "injected initialization panic");
			Err(Fault::internal("injected initialization error"))
		}
	}

	#[tokio::test]
	async fn initialization_failure_cancels_queued_task_factories() {
		#[cfg(unix)]
		let directory = tempfile::tempdir_in("/tmp").expect("test socket directory");
		#[cfg(unix)]
		let address = Address::unix_socket(directory.path().join("daemon.sock")).unwrap();
		#[cfg(windows)]
		let address =
			Address::named_pipe(format!("cotter-init-failure-{}", std::process::id())).unwrap();
		let error = run::<InitFailure<false>>(address.to_string().into())
			.await
			.expect_err("initialization must fail");
		assert_eq!(
			error,
			format!(
				"application initialization failed: {}",
				encode_error(Fault::internal("injected initialization error"))
			)
		);

		let panic = AssertUnwindSafe(run::<InitFailure<true>>(address.to_string().into()))
			.catch_unwind()
			.await
			.expect_err("initialization must propagate the panic");
		assert_eq!(panic.downcast_ref::<&str>(), Some(&"injected initialization panic"));
		let _claim = cotter_transport_local::claim_application(&address).expect("endpoint released");
	}

	#[tokio::test]
	async fn worker_runtime_build_failure_cancels_before_dropping_main_state() {
		#[cfg(unix)]
		let directory = tempfile::tempdir_in("/tmp").expect("test socket directory");
		#[cfg(unix)]
		let address = Address::unix_socket(directory.path().join("daemon.sock")).unwrap();
		#[cfg(windows)]
		let address =
			Address::named_pipe(format!("cotter-worker-build-{}", std::process::id())).unwrap();

		let error = run_with_worker_runtime::<TestApp>(
			address.to_string().into(),
			|| Err(io::Error::other("injected runtime build failure")),
			Listener::prepare,
			install_signal_watcher,
		)
		.await
		.expect_err("worker runtime cannot start");
		assert_eq!(error, "could not build the daemon runtime: injected runtime build failure");
		let _claim = cotter_transport_local::claim_application(&address).expect("endpoint released");
	}

	#[tokio::test]
	async fn listener_prepare_failure_cancels_before_dropping_initialized_state() {
		#[cfg(unix)]
		let directory = tempfile::tempdir_in("/tmp").expect("test socket directory");
		#[cfg(unix)]
		let address = Address::unix_socket(directory.path().join("daemon.sock")).unwrap();
		#[cfg(windows)]
		let address =
			Address::named_pipe(format!("cotter-listener-prepare-{}", std::process::id())).unwrap();

		let error = run_with_worker_runtime::<TestApp>(
			address.to_string().into(),
			|| tokio::runtime::Builder::new_multi_thread().enable_all().build(),
			|_| {
				assert!(tokio::runtime::Handle::try_current().is_ok(), "prepare on the worker runtime");
				Err(io::Error::other("injected listener registration failure"))
			},
			install_signal_watcher,
		)
		.await
		.expect_err("the listener cannot register");
		assert_eq!(error, format!("cannot prepare {address}: injected listener registration failure"));
		let _claim = cotter_transport_local::claim_application(&address).expect("endpoint released");
	}

	#[tokio::test]
	async fn signal_installation_failure_cancels_before_dropping_initialized_state() {
		#[cfg(unix)]
		let directory = tempfile::tempdir_in("/tmp").expect("test socket directory");
		#[cfg(unix)]
		let address = Address::unix_socket(directory.path().join("daemon.sock")).unwrap();
		#[cfg(windows)]
		let address =
			Address::named_pipe(format!("cotter-signal-install-{}", std::process::id())).unwrap();

		let error = run_with_worker_runtime::<TestApp>(
			address.to_string().into(),
			|| tokio::runtime::Builder::new_multi_thread().enable_all().build(),
			Listener::prepare,
			|_| Err(io::Error::other("injected signal registration failure")),
		)
		.await
		.expect_err("worker startup cannot install the signal handlers");
		assert_eq!(
			error,
			"could not install daemon signal handlers: injected signal registration failure"
		);
		let _claim = cotter_transport_local::claim_application(&address).expect("endpoint released");
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn sigterm_is_handled_during_worker_runtime_shutdown() {
		const CHILD: &str = "COTTER_TEST_SIGTERM_DURING_WORKER_SHUTDOWN";
		if std::env::var_os(CHILD).is_none() {
			let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
				.args(["--exact", "daemon::tests::sigterm_is_handled_during_worker_runtime_shutdown"])
				.env(CHILD, "1")
				.output()
				.expect("run the signal test in a subprocess");
			assert!(
				output.status.success(),
				"daemon test subprocess exited with {}\n{}{}",
				output.status,
				String::from_utf8_lossy(&output.stdout),
				String::from_utf8_lossy(&output.stderr)
			);
			return;
		}

		let mut mask = std::mem::MaybeUninit::uninit();
		// SAFETY: Use the default disposition and unblock SIGTERM before creating worker threads.
		// sigemptyset initializes the mask before the other calls use it.
		unsafe {
			assert_ne!(libc::signal(libc::SIGTERM, libc::SIG_DFL), libc::SIG_ERR);
			assert_eq!(libc::sigemptyset(mask.as_mut_ptr()), 0);
			assert_eq!(libc::sigaddset(mask.as_mut_ptr(), libc::SIGTERM), 0);
			assert_eq!(libc::pthread_sigmask(libc::SIG_UNBLOCK, mask.as_ptr(), std::ptr::null_mut()), 0);
		}
		let directory = tempfile::tempdir_in("/tmp").expect("test socket directory");
		let address = Address::unix_socket(directory.path().join("daemon.sock")).unwrap();
		let stopped = Arc::new(AtomicBool::new(false));
		let worker_stopped = stopped.clone();
		run_with_worker_runtime::<TestApp>(
			address.to_string().into(),
			move || {
				tokio::runtime::Builder::new_multi_thread()
					.worker_threads(1)
					.enable_all()
					.on_thread_stop(move || {
						// SAFETY: SIGTERM is valid and raise delivers it to this worker synchronously.
						assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
						worker_stopped.store(true, Ordering::Relaxed);
					})
					.build()
			},
			Listener::prepare,
			|selected| {
				let watcher = install_signal_watcher(selected)?;
				// SAFETY: The watcher is installed and will observe the signal to start shutdown.
				assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
				Ok(watcher)
			},
		)
		.await
		.expect("both SIGTERM deliveries permit a graceful shutdown");
		assert!(stopped.load(Ordering::Relaxed), "the runtime stop callback completed");
		// SAFETY: Verify the daemon restored the default disposition in this isolated subprocess.
		assert_eq!(unsafe { libc::signal(libc::SIGTERM, libc::SIG_DFL) }, libc::SIG_DFL);
	}

	#[tokio::test]
	async fn an_application_hello_after_admission_closes_gets_shutting_down() {
		let shutdown = Arc::new(ShutdownState::new());
		let tracker = Tracker::new(shutdown.clone());
		let limits = Limits::default();
		let connections =
			Connections::new(Arc::new(TestApp::default()), tracker.clone(), &shutdown, limits);
		let (client_io, server_io) = tokio::io::duplex(1024);
		let client = ClientConnection::connect_with(client_io, TestApp::fingerprint(), limits);
		let handle = tokio::spawn(async {}).abort_handle();
		let server = connections.serve(server_io, tracker.begin_work(), handle);
		tokio::pin!(client, server);

		// Exchange both preludes, then buffer the client's Hello before shutdown.
		assert!(futures_util::poll!(client.as_mut()).is_pending());
		assert!(futures_util::poll!(server.as_mut()).is_pending());
		assert!(futures_util::poll!(client.as_mut()).is_pending());
		shutdown.request_shutdown();
		server.await;

		let Err(fault) = client.await else {
			panic!("the server has closed admission");
		};
		assert_eq!(fault.kind, FaultKind::Shutdown);
		assert!(!tracker.has_served());
		assert_eq!(connections.app.connected.load(Ordering::Relaxed), 0);
		assert_eq!(connections.app.disconnected.load(Ordering::Relaxed), 0);
	}

	struct PauseWelcome {
		io: DuplexStream,
		prelude_flushed: bool,
		paused: Option<oneshot::Sender<()>>,
		resume: Option<oneshot::Receiver<()>>,
	}

	impl AsyncRead for PauseWelcome {
		fn poll_read(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			Pin::new(&mut self.io).poll_read(cx, buffer)
		}
	}

	impl AsyncWrite for PauseWelcome {
		fn poll_write(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			bytes: &[u8],
		) -> Poll<io::Result<usize>> {
			Pin::new(&mut self.io).poll_write(cx, bytes)
		}

		fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
			if self.prelude_flushed {
				if let Some(paused) = self.paused.take() {
					let _ = paused.send(());
				}
				if let Some(resume) = &mut self.resume {
					ready!(Pin::new(resume).poll(cx)).map_err(io::Error::other)?;
					self.resume = None;
				}
			}
			ready!(Pin::new(&mut self.io).poll_flush(cx))?;
			self.prelude_flushed = true;
			Poll::Ready(Ok(()))
		}

		fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.io).poll_shutdown(cx)
		}
	}

	#[tokio::test]
	async fn shutdown_drains_an_application_connection_with_welcome_in_flight() {
		check_shutdown_during_welcome(false).await;
	}

	#[tokio::test]
	async fn the_drain_can_abort_a_stalled_welcome() {
		check_shutdown_during_welcome(true).await;
	}

	#[test]
	fn the_final_drain_is_bounded_when_the_only_tokio_worker_is_blocked() {
		let runtime = tokio::runtime::Builder::new_multi_thread()
			.worker_threads(1)
			.enable_all()
			.build()
			.expect("daemon runtime");
		runtime.block_on(async {
			let (started, blocked) = oneshot::channel();
			let (release, released) = mpsc::channel::<()>();
			let mut connections = JoinSet::new();
			connections.spawn(async move {
				started.send(()).expect("report that the worker is occupied");
				let _ = released.recv_timeout(Duration::from_secs(5));
			});
			blocked.await.expect("the only worker is occupied");

			let start = Instant::now();
			drain_connections(connections).await;
			assert!(start.elapsed() >= CONTROL_DRAIN_TIMEOUT);
			release.send(()).expect("the drain returned while the worker was still blocked");
		});
	}

	async fn check_shutdown_during_welcome(abort: bool) {
		tokio::time::timeout(Duration::from_secs(5), async {
			let shutdown = Arc::new(ShutdownState::new());
			let tracker = Tracker::new(shutdown.clone());
			let limits = Limits {
				handshake: None,
				..Limits::default()
			};
			let app = Arc::new(TestApp::default());
			let connections = Arc::new(Connections::new(app.clone(), tracker.clone(), &shutdown, limits));
			let (client, server) = tokio::io::duplex(1024);
			let (paused, welcome_written) = oneshot::channel();
			let (resume, resumed) = oneshot::channel();
			let mut background = JoinSet::new();
			connections.spawn(
				&mut background,
				PauseWelcome {
					io: server,
					prelude_flushed: false,
					paused: Some(paused),
					resume: Some(resumed),
				},
			);
			let _client = ClientConnection::connect_with(client, TestApp::fingerprint(), limits)
				.await
				.expect("the client received Welcome");
			welcome_written.await.expect("the server is still flushing Welcome");

			shutdown.request_shutdown();
			let drained = tracker.wait_empty();
			tokio::pin!(drained);
			assert!(futures_util::poll!(drained.as_mut()).is_pending());
			if abort {
				tracker.abort_all();
			} else {
				resume.send(()).expect("the daemon kept the admitted handshake alive");
			}
			drained.await;
			let finished = background.join_next().await.expect("connection task");
			if abort {
				assert!(finished.unwrap_err().is_cancelled());
			} else {
				finished.expect("admitted connection drained normally");
			}
			let callbacks = u64::from(!abort);
			assert_eq!(app.connected.load(Ordering::Relaxed), callbacks);
			assert_eq!(app.disconnected.load(Ordering::Relaxed), callbacks);
		})
		.await
		.expect("finish the handshake and shutdown test");
	}
}
