//! A small application used by the runtime's process-level tests.
//!
//! Applications receive their client through the foreground role.
//!
//! ```compile_fail,E0624
//! use cotter::{ApplicationConfig, Client};
//! use cotter_app_probe::ProbeApp;
//!
//! let _ = Client::<ProbeApp>::with_config(ApplicationConfig::new());
//! ```

use std::{
	future::Future,
	sync::{
		Arc, Mutex,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter::{
	Application, ApplicationServer, ConnectionContext, ServerContext, ServerInitContext,
	rpc::{Cap, Fault, Object, rpc},
};
use tokio::sync::oneshot;

fn panic_requested(hook: &str) -> bool {
	std::env::var("COTTER_PROBE_PANIC").as_deref() == Ok(hook)
}

fn panic_if_requested(hook: &str) {
	if panic_requested(hook) {
		panic!("cotter-probe: {hook} panicked");
	}
}

fn stall_startup_if_requested(hook: &str) {
	if std::env::var("COTTER_PROBE_STALL_STARTUP").as_deref() == Ok(hook) {
		println!("cotter-app-probe blocked in {hook}");
		loop {
			std::thread::park();
		}
	}
}

#[cfg(unix)]
fn hold_exit_handler_lock() -> std::sync::MutexGuard<'static, ()> {
	static LOCK: Mutex<()> = Mutex::new(());

	extern "C" fn on_exit() {
		let _guard = LOCK.lock();
	}

	let guard = LOCK.lock().expect("exit handler lock");
	// SAFETY: on_exit is a C ABI callback with static lifetime.
	assert_eq!(unsafe { libc::atexit(on_exit) }, 0);
	println!("cotter-app-probe registered blocking exit handler");
	guard
}

#[rpc]
pub trait StartupCounterRpc {
	async fn increment(&self) -> Result<u64, Fault>;
}

#[derive(Default)]
pub struct StartupCounter(AtomicU64);

#[cotter::application(rpc = crate::StartupCounterRpc)]
impl Application for StartupCounter {
	type Error = Fault;
}

impl StartupCounterRpc for StartupCounter {
	async fn increment(&self) -> Result<u64, Fault> {
		Ok(self.0.fetch_add(1, Ordering::SeqCst) + 1)
	}
}

#[derive(Debug, PartialEq, Eq, cotter::rpc::Error)]
pub enum AppError {
	Refused(String),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
pub trait Child {
	async fn double(&self, value: u64) -> Result<u64, AppError>;
}

#[rpc]
pub trait AppRoot {
	async fn bump(&self) -> Result<u64, AppError>;
	async fn value(&self) -> Result<u64, AppError>;
	async fn keep_alive(&self, millis: u64) -> Result<(), AppError>;
	async fn shutdown(&self) -> Result<(), AppError>;
	async fn open(&self) -> Result<Cap<ChildClient>, AppError>;
	async fn open_delayed(&self, millis: u64) -> Result<Cap<ChildClient>, AppError>;
	#[cotter(detached)]
	async fn wedge(&self) -> Result<(), AppError>;
}

struct ChildService;

impl Child for ChildService {
	async fn double(&self, value: u64) -> Result<u64, AppError> {
		Ok(value * 2)
	}
}

pub struct ProbeApp {
	value: AtomicU64,
	context: ServerContext,
	shutdown_task_finished: Mutex<Option<oneshot::Receiver<()>>>,
}

impl Drop for ProbeApp {
	fn drop(&mut self) {
		panic_if_requested("service-drop");
	}
}

impl AppRoot for ProbeApp {
	async fn bump(&self) -> Result<u64, AppError> {
		Ok(self.value.fetch_add(1, Ordering::SeqCst) + 1)
	}

	async fn value(&self) -> Result<u64, AppError> {
		Ok(self.value.load(Ordering::SeqCst))
	}

	async fn keep_alive(&self, millis: u64) -> Result<(), AppError> {
		println!("cotter-app-probe keep-alive started");
		self
			.context
			.spawn(move || async move {
				tokio::time::sleep(Duration::from_millis(millis)).await;
				println!("cotter-app-probe keep-alive finished");
			})
			.map_err(|_| AppError::Protocol(Fault::shutdown()))?;
		Ok(())
	}

	async fn shutdown(&self) -> Result<(), AppError> {
		self.context.shutdown();
		Ok(())
	}

	async fn open(&self) -> Result<Cap<ChildClient>, AppError> {
		Ok(Cap::local(Arc::new(Object::new().implements_child(ChildService))))
	}

	async fn open_delayed(&self, millis: u64) -> Result<Cap<ChildClient>, AppError> {
		println!("cotter-app-probe delayed open started");
		tokio::time::sleep(Duration::from_millis(millis)).await;
		Ok(Cap::local(Arc::new(Object::new().implements_child(ChildService))))
	}

	async fn wedge(&self) -> Result<(), AppError> {
		println!("cotter-app-probe wedge started");
		std::future::pending::<()>().await;
		Ok(())
	}
}

#[cotter::application(rpc = crate::AppRoot)]
impl Application for ProbeApp {
	type Error = AppError;

	fn config() -> cotter::ApplicationConfig {
		#[cfg(unix)]
		if std::env::var("COTTER_TEST_DAEMON_MODE").as_deref() == Ok("check-stdin") {
			use std::{
				fs::File,
				os::{fd::AsFd as _, unix::fs::MetadataExt as _},
			};

			let stdin = std::io::stdin().as_fd().try_clone_to_owned().expect("daemon stdin");
			let stdin = File::from(stdin).metadata().expect("daemon stdin metadata");
			let null = std::fs::metadata("/dev/null").expect("null device metadata");
			assert_eq!((stdin.dev(), stdin.ino()), (null.dev(), null.ino()));
		}
		stall_startup_if_requested("config");
		if std::env::var_os("COTTER_PROBE_TRACE_STARTUP").is_some() {
			println!("cotter-app-probe configuring");
		}
		#[cfg(unix)]
		if let Some(directory) = std::env::var_os("COTTER_PROBE_CONFIG_CHDIR") {
			std::env::set_current_dir(directory).expect("change the configuration working directory");
		}
		client::config()
	}
}

mod client;

pub struct ProbeMainState {
	entry_thread: std::rc::Rc<std::thread::ThreadId>,
	finish_shutdown_task: Option<oneshot::Sender<()>>,
	wait_for_cancellation: Option<std::thread::JoinHandle<()>>,
	#[cfg(unix)]
	signal_worker_started: Option<std::sync::mpsc::Receiver<()>>,
}

impl Drop for ProbeMainState {
	fn drop(&mut self) {
		assert_eq!(*self.entry_thread, std::thread::current().id());
		if let Some(waiter) = self.wait_for_cancellation.take() {
			use std::io::Read as _;

			waiter.join().expect("the helper observed server cancellation");
			println!("cotter-app-probe main state observed cancellation");
			std::io::stdin().read_exact(&mut [0]).expect("release main state destruction");
		}
		println!("cotter-app-probe main state dropped");
	}
}

impl ApplicationServer for ProbeApp {
	const STARTUP_TIMEOUT: Duration = Duration::from_secs(8);
	type MainState = ProbeMainState;

	fn init(ctx: &mut ServerInitContext) -> Result<(Self, Self::MainState), Self::Error> {
		stall_startup_if_requested("init");
		if std::env::var_os("COTTER_PROBE_TRACE_STARTUP").is_some() {
			println!("cotter-app-probe initializing");
		}
		panic_if_requested("start");
		if let Ok(delay) = std::env::var("COTTER_PROBE_INIT_DELAY_MS") {
			let millis = delay.parse().expect("COTTER_PROBE_INIT_DELAY_MS is a number");
			println!("cotter-app-probe waiting in init");
			std::thread::sleep(Duration::from_millis(millis));
		}
		let context = ctx.server().clone();
		let entry_thread = std::thread::current().id();
		assert_eq!(std::thread::current().name(), Some("main"));
		#[cfg(unix)]
		if let Some(directory) = std::env::var_os("COTTER_PROBE_INIT_CHDIR") {
			std::env::set_current_dir(directory).expect("change the daemon working directory");
			println!("cotter-app-probe init address={}", context.address());
		}
		ctx.spawn(move || {
			assert_ne!(std::thread::current().id(), entry_thread);
			async {
				println!(
					"cotter-app-probe started pid={} daemon_env={}",
					std::process::id(),
					std::env::var_os(cotter::DAEMON_ENV_VAR).is_some()
				);
			}
		});
		if panic_requested("main-construction") || panic_requested("main-poll") {
			let cancellation = context.cancellation_token().clone();
			ctx.spawn(move || async move {
				cancellation.cancelled().await;
				println!("cotter-app-probe tracked startup work drained");
			});
		}
		if std::env::var_os("COTTER_PROBE_STARTUP_TIMER").is_some() {
			ctx.spawn(move || {
				assert_ne!(std::thread::current().id(), entry_thread);
				let timer = tokio::time::sleep(Duration::from_millis(200));
				async move {
					timer.await;
					println!("cotter-app-probe startup timer completed");
				}
			});
		}
		if std::env::var_os("COTTER_PROBE_BLOCK_ENTRY_TASK").is_some() {
			tokio::task::spawn_blocking(|| {
				println!("cotter-app-probe blocking entry task");
				loop {
					std::thread::park();
				}
			});
		}
		if std::env::var_os("COTTER_PROBE_BLOCK_WORKER_TASK").is_some() {
			ctx.spawn(|| async {
				tokio::task::spawn_blocking(|| {
					println!("cotter-app-probe blocking worker task");
					loop {
						std::thread::park();
					}
				});
			});
		}
		#[cfg(unix)]
		let signal_worker_started = std::env::var_os("COTTER_PROBE_SIGNAL_AT_READY").map(|_| {
			let (started, wait_for_start) = std::sync::mpsc::channel();
			ctx.spawn(move || async move {
				use std::io::Read as _;

				started.send(()).expect("report the occupied worker");
				std::io::stdin().read_exact(&mut [0]).expect("release the only worker");
			});
			wait_for_start
		});
		let (finish_shutdown_task, shutdown_task_finished) =
			std::env::var_os("COTTER_PROBE_SHUTDOWN_WAIT_ENTRY_TASK")
				.is_some()
				.then(oneshot::channel)
				.unzip();
		let wait_for_cancellation = std::env::var_os("COTTER_PROBE_RETURN_MAIN").map(|_| {
			let cancellation = context.cancellation_token().clone();
			std::thread::spawn(move || {
				tokio::runtime::Builder::new_current_thread()
					.enable_time()
					.build()
					.expect("cancellation waiter runtime")
					.block_on(async {
						tokio::time::timeout(Duration::from_secs(10), cancellation.cancelled())
							.await
							.expect("returning from main requests shutdown");
					});
			})
		});
		Ok((
			Self {
				value: AtomicU64::new(0),
				context,
				shutdown_task_finished: Mutex::new(shutdown_task_finished),
			},
			ProbeMainState {
				entry_thread: std::rc::Rc::new(entry_thread),
				finish_shutdown_task,
				wait_for_cancellation,
				#[cfg(unix)]
				signal_worker_started,
			},
		))
	}

	fn main(
		ctx: &ServerContext,
		state: &mut Self::MainState,
	) -> impl Future<Output = Result<(), Self::Error>> {
		panic_if_requested("main-construction");
		async move {
			assert_eq!(*state.entry_thread, std::thread::current().id());
			if state.wait_for_cancellation.is_some() {
				use std::io::Read as _;

				std::io::stdin().read_exact(&mut [0]).expect("let the main loop return");
				return match std::env::var("COTTER_PROBE_RETURN_MAIN").as_deref() {
					Ok("error") => Err(AppError::Refused("main returned an error".to_owned())),
					Ok("panic") => panic!("main panicked before state destruction"),
					_ => Ok(()),
				};
			}
			#[cfg(unix)]
			if let Some(started) = state.signal_worker_started.take() {
				started.recv_timeout(Duration::from_secs(5)).expect("the only worker is occupied");
				println!("cotter-app-probe ready for signal");
				// SAFETY: SIGTERM is valid. Sending it to the calling thread makes delivery
				// synchronous while the parent still holds the worker's stdin gate.
				assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
				println!("cotter-app-probe handled signal at readiness");
			}
			if panic_requested("main-poll") {
				tokio::task::yield_now().await;
				panic_if_requested("main-poll");
			}
			if std::env::var_os("COTTER_PROBE_MAIN_TIMER").is_some() {
				let entry_thread = *state.entry_thread;
				ctx
					.spawn(move || {
						assert_ne!(std::thread::current().id(), entry_thread);
						let timer = tokio::time::sleep(Duration::from_millis(200));
						async move {
							timer.await;
							println!("cotter-app-probe main timer completed");
						}
					})
					.expect("register the main timer before shutdown");
			}
			if std::env::var_os("COTTER_PROBE_BLOCK_MAIN").is_some() {
				#[cfg(unix)]
				let _exit_handler_lock =
					std::env::var_os("COTTER_PROBE_BLOCK_EXIT_HANDLER").map(|_| hold_exit_handler_lock());
				let _stderr_lock = std::env::var_os("COTTER_PROBE_BLOCK_STDERR").map(|_| {
					// Keep the panic hook from contacting stderr before Cotter catches the panic.
					std::panic::set_hook(Box::new(|_| {}));
					std::io::stderr().lock()
				});
				println!("cotter-app-probe blocking main");
				if std::env::var_os("COTTER_PROBE_BLOCK_SHUTDOWN_WORKER").is_some() {
					ctx.shutdown();
				}
				loop {
					std::thread::park();
				}
			}
			ctx.cancellation_token().cancelled().await;
			if std::env::var_os("COTTER_PROBE_CHECK_CLOSED_REGISTRATION").is_some() {
				let late = ctx.spawn(|| async { panic!("a late task must not run") });
				assert!(late.is_err(), "shutdown must reject new tasks");
				println!("cotter-app-probe rejected late task");
			}
			if let Ok(delay) = std::env::var("COTTER_PROBE_MAIN_CLEANUP_MS") {
				let millis = delay.parse().expect("COTTER_PROBE_MAIN_CLEANUP_MS is a number");
				tokio::time::sleep(Duration::from_millis(millis)).await;
			}
			if let Some(finish) = state.finish_shutdown_task.take() {
				tokio::spawn(async move {
					finish.send(()).expect("shutdown hook is waiting for the entry task");
				});
			}
			Ok(())
		}
	}

	async fn shutdown(&self) {
		println!("cotter-app-probe shutdown cancelled={}", self.context.is_cancelled());
		panic_if_requested("shutdown");
		let shutdown_task_finished = self.shutdown_task_finished.lock().unwrap().take();
		if let Some(finished) = shutdown_task_finished {
			finished.await.expect("entry task completes");
		}
		if let Ok(delay) = std::env::var("COTTER_PROBE_SHUTDOWN_MS") {
			if let Ok(millis) = delay.parse::<u64>() {
				tokio::time::sleep(Duration::from_millis(millis)).await;
			}
		}
		if std::env::var_os("COTTER_PROBE_BLOCK_SHUTDOWN_WORKER").is_some() {
			let (started, wait_for_start) = oneshot::channel();
			tokio::spawn(async move {
				println!("cotter-app-probe blocking the only Tokio worker");
				started.send(()).expect("report the occupied worker");
				loop {
					std::thread::park();
				}
			});
			wait_for_start.await.expect("the worker started parking");
		}
		println!("cotter-app-probe shutdown complete");
	}

	async fn connected(&self, ctx: &ConnectionContext) {
		println!("cotter-app-probe connected {}", ctx.id());
		block_connection_hook(&self.context, "connected");
		panic_if_requested("connected");
	}

	async fn disconnected(&self, ctx: &ConnectionContext) {
		println!("cotter-app-probe disconnected {}", ctx.id());
		block_connection_hook(&self.context, "disconnected");
		panic_if_requested("disconnected");
	}
}

fn block_connection_hook(ctx: &ServerContext, hook: &str) {
	if std::env::var("COTTER_PROBE_BLOCK_CONNECTION_HOOK").as_deref() == Ok(hook) {
		println!("cotter-app-probe blocking {hook} hook");
		// Start retirement even if the blocked callback starves the worker socket driver.
		ctx.shutdown();
		loop {
			std::thread::park();
		}
	}
}
