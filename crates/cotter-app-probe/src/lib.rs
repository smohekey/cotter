//! A small application used by the runtime's process-level tests.

use std::{
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter::{
	ApplicationLifecycle, ConnectionContext, StartContext,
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
	context: StartContext,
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
impl ApplicationLifecycle for ProbeApp {
	type Error = AppError;

	async fn start(ctx: &StartContext) -> Result<Self, Self::Error> {
		panic_if_requested("start");
		println!(
			"cotter-app-probe started pid={} daemon_env={}",
			std::process::id(),
			std::env::var_os(cotter::DAEMON_ENV_VAR).is_some()
		);
		Ok(Self {
			value: AtomicU64::new(0),
			context: ctx.clone(),
		})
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

#[cfg(windows)]
pub mod inferred_pipe {
	use std::{
		io,
		sync::{Arc, OnceLock},
	};

	use cotter::{
		Address, ApplicationLifecycle, ApplicationRpc, ConnectionContext, StartContext, local,
		rpc::{Object, Proxy},
	};

	use super::{AppError, ProbeApp};

	pub const APP_NAME_ENV: &str = "COTTER_PROBE_INFERRED_APP_NAME";
	static BASE_NAME: OnceLock<String> = OnceLock::new();

	/// Runs the same probe with a default name unique to the test process.
	pub struct InferredProbeApp(Arc<ProbeApp>);

	impl InferredProbeApp {
		/// Shares the test process's base name with its probe subprocess and daemon.
		pub fn set_base_name(name: String) {
			BASE_NAME.set(name).expect("set the base name before resolving the pipe address");
		}
	}

	impl ApplicationLifecycle for InferredProbeApp {
		type Error = AppError;

		async fn start(ctx: &StartContext) -> Result<Self, Self::Error> {
			Ok(Self(Arc::new(ProbeApp::start(ctx).await?)))
		}

		async fn shutdown(&self) {
			ApplicationLifecycle::shutdown(self.0.as_ref()).await;
		}

		async fn connected(&self, ctx: &ConnectionContext) {
			self.0.connected(ctx).await;
		}

		async fn disconnected(&self, ctx: &ConnectionContext) {
			self.0.disconnected(ctx).await;
		}
	}

	impl ApplicationRpc for InferredProbeApp {
		type Client = <ProbeApp as ApplicationRpc>::Client;

		fn fingerprint() -> u64 {
			ProbeApp::fingerprint()
		}

		fn new_client(proxy: Proxy) -> Self::Client {
			ProbeApp::new_client(proxy)
		}

		fn root_object(app: Arc<Self>) -> Arc<Object> {
			ProbeApp::root_object(app.0.clone())
		}

		fn default_address() -> io::Result<Address> {
			let name = BASE_NAME.get_or_init(|| format!("cotter-probe-inferred-{}", std::process::id()));
			local::default_address(name)
		}
	}
}
