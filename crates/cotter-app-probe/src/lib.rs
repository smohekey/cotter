//! A small application used by the runtime's process-level tests.

use std::{
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter::{
	Application, ApplicationServer, ConnectionContext, ServerContext, ServerInitContext,
	rpc::{Cap, Fault, Object, rpc},
};

fn panic_if_requested(hook: &str) {
	if std::env::var("COTTER_PROBE_PANIC").as_deref() == Ok(hook) {
		panic!("cotter-probe: {hook} panicked");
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
		self.context.spawn(async move {
			tokio::time::sleep(Duration::from_millis(millis)).await;
			println!("cotter-app-probe keep-alive finished");
		});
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
		client::config()
	}
}

mod client;

impl ApplicationServer for ProbeApp {
	type MainState = std::rc::Rc<std::thread::ThreadId>;

	fn init(ctx: &mut ServerInitContext) -> Result<(Self, Self::MainState), Self::Error> {
		panic_if_requested("start");
		let context = ctx.server().clone();
		let entry_thread = std::thread::current().id();
		assert_eq!(std::thread::current().name(), Some("main"));
		ctx.spawn(async move {
			assert_ne!(std::thread::current().id(), entry_thread);
			println!(
				"cotter-app-probe started pid={} daemon_env={}",
				std::process::id(),
				std::env::var_os(cotter::DAEMON_ENV_VAR).is_some()
			);
		});
		Ok((
			Self {
				value: AtomicU64::new(0),
				context,
			},
			std::rc::Rc::new(entry_thread),
		))
	}

	async fn main(ctx: &ServerContext, entry_thread: Self::MainState) -> Result<(), Self::Error> {
		assert_eq!(*entry_thread, std::thread::current().id());
		if std::env::var_os("COTTER_PROBE_BLOCK_MAIN").is_some() {
			println!("cotter-app-probe blocking main");
			loop {
				std::thread::park();
			}
		}
		ctx.cancellation_token().cancelled().await;
		Ok(())
	}

	async fn shutdown(&self) {
		println!("cotter-app-probe shutdown cancelled={}", self.context.is_cancelled());
		panic_if_requested("shutdown");
		if let Ok(delay) = std::env::var("COTTER_PROBE_SHUTDOWN_MS") {
			if let Ok(millis) = delay.parse::<u64>() {
				tokio::time::sleep(Duration::from_millis(millis)).await;
			}
		}
		println!("cotter-app-probe shutdown complete");
	}

	async fn connected(&self, ctx: &ConnectionContext) {
		println!("cotter-app-probe connected {}", ctx.id());
		panic_if_requested("connected");
	}

	async fn disconnected(&self, ctx: &ConnectionContext) {
		println!("cotter-app-probe disconnected {}", ctx.id());
		panic_if_requested("disconnected");
	}
}
