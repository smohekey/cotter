//! Application roles, their contexts, and the lazy client handle.

use std::{
	fmt,
	future::Future,
	ops::Deref,
	pin::Pin,
	process::ExitCode,
	sync::{Arc, OnceLock},
	time::Duration,
};

use cotter_rpc::{Fault, Limits, Object, Proxy};
use cotter_transport::Address;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::{
	control::ShutdownState,
	link::{self, LazyLink},
	task::Tracker,
};

/// The environment variable that marks a daemon invocation.
///
/// For a direct launch, set this variable to the socket or pipe address. Autostart sets
/// an empty role marker and passes the endpoint and handoff through private launch data.
/// Subprocesses of the daemon inherit this marker. To start another Cotter client from the
/// daemon, remove the marker with `Command::env_remove(cotter::DAEMON_ENV_VAR)`.
pub const DAEMON_ENV_VAR: &str = "COTTER_DAEMON";

/// Shared configuration for the client and daemon roles of a Cotter application.
///
/// Implement this trait with [`#[cotter::application]`](crate::application) to bind the root
/// RPC interface. Implement [`ApplicationClient`] and [`ApplicationServer`] on the same type
/// to use the shared executable entry point.
pub trait Application: Send + Sync + Sized + 'static {
	/// Application error type shared with the root RPC interface.
	type Error: cotter_rpc::Error;

	/// Optional single directory name for the Unix socket under the account home.
	///
	/// The default is `.cotter-<application name>`. The socket, lock, and log filenames in this
	/// directory are scoped by the system hostname. A verified runtime directory takes precedence,
	/// and Windows derives its endpoint from the application name.
	const HOME_RUNTIME_DIRECTORY: Option<&'static str> = None;

	/// Configuration used by both invocation roles.
	/// A daemon calls this after claiming its endpoint.
	fn config() -> ApplicationConfig {
		ApplicationConfig::default()
	}

	/// Selects and runs the client or daemon role on the process main thread.
	///
	/// Call from [`#[cotter::main]`](crate::main) before launching application threads.
	/// Cotter reads the daemon marker before invoking any client code.
	/// On Unix, Cotter installs and restores daemon signal handlers. Use
	/// `ApplicationServer::UNIX_SIGNALS` to opt in to signal delivery.
	/// Make native handler changes for Cotter-managed signals before calling this method
	/// or after daemon mode has returned.
	fn run() -> impl Future<Output = ExitCode>
	where
		Self: ApplicationClient + ApplicationServer,
	{
		async {
			match std::env::var_os(DAEMON_ENV_VAR) {
				None => <Self as ApplicationClient>::main(Client::with_config(Self::config())).await,
				Some(address) => match crate::daemon::run::<Self>(address).await {
					Ok(()) => ExitCode::SUCCESS,
					Err(error) => {
						eprintln!("cotter: {error}");
						ExitCode::FAILURE
					}
				},
			}
		}
	}
}

/// The foreground role of an application.
pub trait ApplicationClient: ApplicationRpc {
	/// Runs a single foreground invocation with a lazy client built from [`Application::config`].
	/// It can parse arguments before any daemon access.
	fn main(client: Client<Self>) -> impl Future<Output = ExitCode>;
}

/// The daemon role of an application.
///
/// Cotter calls [`init`](Self::init) and [`main`](Self::main) on the process main thread.
/// Between them, Cotter starts the worker runtime and prepares the RPC service.
/// Connection and cleanup callbacks run on the worker runtime.
pub trait ApplicationServer: ApplicationRpc {
	/// Time allowed for daemon configuration, initialization, and worker setup after claiming the
	/// endpoint. The daemon exits with status 124 if it cannot become ready within this period.
	const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

	/// Unix signals delivered to [`ServerContext::subscribe_signals`].
	///
	/// Subscribers decide what to do with these signals. SIGINT and SIGTERM request daemon
	/// shutdown by default when their dispositions are default and they are absent from this list.
	/// Select supported signal numbers from 1 through 255 with default dispositions.
	/// Cotter rejects uncatchable signals and synchronous fault signals at startup.
	#[cfg(unix)]
	const UNIX_SIGNALS: &'static [i32] = &[];

	/// State kept on the main thread by Cotter and borrowed by the main loop.
	/// It may hold thread-affine objects.
	type MainState: 'static;

	/// Prepares the RPC service and main-thread state after the endpoint is claimed and before
	/// Cotter starts its worker threads.
	///
	/// Use [`ServerInitContext::spawn`] for tracked startup work on the worker runtime.
	fn init(ctx: &mut ServerInitContext) -> Result<(Self, Self::MainState), Self::Error>;

	/// Runs the application's main-thread loop after the RPC service is ready.
	///
	/// Returning requests daemon shutdown. The default waits for a shutdown request.
	/// Cotter requests shutdown before dropping the state on the main thread.
	/// On shutdown, the worker allows up to one second after its cleanup for this loop to finish
	/// and for Cotter to drop the state. It can then exit the process if the main thread is still
	/// blocked.
	fn main(
		ctx: &ServerContext,
		_state: &mut Self::MainState,
	) -> impl Future<Output = Result<(), Self::Error>> {
		async move {
			ctx.cancellation_token().cancelled().await;
			Ok(())
		}
	}

	/// Runs once after the daemon drains or aborts application work.
	///
	/// The endpoint stays claimed until this hook completes.
	fn shutdown(&self) -> impl Future<Output = ()> + Send {
		async {}
	}

	/// Runs after an application connection's handshake completes.
	fn connected(&self, ctx: &ConnectionContext) -> impl Future<Output = ()> + Send {
		async move {
			let _ = ctx;
		}
	}

	/// Runs after an application connection closes and its cancellation token is cancelled.
	fn disconnected(&self, ctx: &ConnectionContext) -> impl Future<Output = ()> + Send {
		async move {
			let _ = ctx;
		}
	}
}

/// The bridge from an application type to its root `#[rpc]` interface.
///
/// Generated by `#[cotter::application(rpc = crate::Root)]`; applications do not implement it by hand.
#[doc(hidden)]
pub trait ApplicationRpc: Application {
	/// The generated client newtype for the root interface.
	type Client: Send + Sync + 'static;

	/// The root interface's structural fingerprint.
	#[doc(hidden)]
	fn fingerprint() -> u64;

	/// Wraps a root proxy in the generated client newtype.
	#[doc(hidden)]
	fn new_client(proxy: Proxy) -> Self::Client;

	/// Builds the root object exported at handle 1.
	#[doc(hidden)]
	fn root_object(app: Arc<Self>) -> Arc<Object>;

	/// The name used to derive the default addresses.
	#[doc(hidden)]
	fn name() -> &'static str;
}

/// A stable identifier for one client connection, unique within a daemon process.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionId(u64);

impl ConnectionId {
	pub(crate) fn new(raw: u64) -> Self {
		Self(raw)
	}

	/// The raw numeric identifier.
	pub fn get(self) -> u64 {
		self.0
	}
}

impl fmt::Display for ConnectionId {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(formatter, "{}", self.0)
	}
}

/// Per-connection context passed to `connected` and `disconnected`.
#[derive(Clone)]
pub struct ConnectionContext {
	id: ConnectionId,
	cancellation: CancellationToken,
}

impl ConnectionContext {
	pub(crate) fn new(id: ConnectionId, cancellation: CancellationToken) -> Self {
		Self {
			id,
			cancellation,
		}
	}

	/// The connection's stable identifier.
	pub fn id(&self) -> ConnectionId {
		self.id
	}

	/// The token cancelled when the daemon shuts down or this connection ends.
	pub fn cancellation_token(&self) -> &CancellationToken {
		&self.cancellation
	}

	/// Whether this connection has been cancelled.
	pub fn is_cancelled(&self) -> bool {
		self.cancellation.is_cancelled()
	}
}

impl fmt::Debug for ConnectionContext {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter
			.debug_struct("ConnectionContext")
			.field("id", &self.id)
			.field("cancelled", &self.cancellation.is_cancelled())
			.finish()
	}
}

pub(crate) type InitialTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Main-thread setup context for [`ApplicationServer::init`].
pub struct ServerInitContext {
	server: ServerContext,
	tasks: Vec<InitialTask>,
}

impl ServerInitContext {
	pub(crate) fn new(server: ServerContext) -> Self {
		Self {
			server,
			tasks: Vec::new(),
		}
	}

	/// The daemon context, which can be cloned into the application state.
	pub fn server(&self) -> &ServerContext {
		&self.server
	}

	/// Registers tracked work to start on the worker runtime after the RPC service is prepared.
	/// The worker calls `make_future`, so Tokio timers and I/O created by it use that runtime.
	pub fn spawn<F>(&mut self, make_future: impl FnOnce() -> F + Send + 'static)
	where
		F: Future<Output = ()> + Send + 'static,
	{
		self.tasks.push(Box::pin(async move { make_future().await }));
	}

	pub(crate) fn into_tasks(self) -> Vec<InitialTask> {
		self.tasks
	}
}

/// The daemon address, cancellation signal, and worker task spawner.
#[derive(Clone)]
pub struct ServerContext {
	address: Address,
	shutdown: Arc<ShutdownState>,
	tracker: Arc<OnceLock<Arc<Tracker>>>,
}

/// The daemon has started shutting down and can no longer accept tracked work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpawnError;

impl fmt::Display for SpawnError {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str("the daemon is shutting down")
	}
}

impl std::error::Error for SpawnError {}

impl ServerContext {
	pub(crate) fn new(address: Address, shutdown: Arc<ShutdownState>) -> Self {
		Self {
			address,
			shutdown,
			tracker: Arc::new(OnceLock::new()),
		}
	}

	pub(crate) fn set_tracker(&self, tracker: Arc<Tracker>) {
		assert!(self.tracker.set(tracker).is_ok(), "the daemon runtime was already installed");
	}

	/// The address this daemon is serving.
	/// Relative Unix paths resolve against the daemon's launch directory. This reports the
	/// original relative spelling if the absolute path is inaccessible or too long.
	pub fn address(&self) -> &Address {
		&self.address
	}

	/// The daemon's cancellation token; cancelled on a graceful shutdown.
	pub fn cancellation_token(&self) -> &CancellationToken {
		self.shutdown.cancellation_token()
	}

	/// Whether daemon shutdown has started.
	pub fn is_cancelled(&self) -> bool {
		self.shutdown.is_cancelled()
	}

	/// Asks the daemon to shut down gracefully.
	pub fn shutdown(&self) {
		self.shutdown.request_shutdown();
	}

	/// Subscribes to the Unix signals selected by [`ApplicationServer::UNIX_SIGNALS`].
	///
	/// Subscribe in [`ApplicationServer::init`] to receive signals delivered at readiness.
	/// The bounded receiver reports lag through Tokio's broadcast API. Repeated deliveries
	/// can coalesce, and shutdown closes the channel. Returns `None` when the application
	/// selects no signals or the channel has closed.
	#[cfg(unix)]
	pub fn subscribe_signals(&self) -> Option<tokio::sync::broadcast::Receiver<i32>> {
		self.shutdown.subscribe_signals()
	}

	/// Spawns work that keeps the daemon alive until it finishes.
	///
	/// The daemon worker calls `make_future` and polls the returned future, so timers and I/O
	/// created by the factory use the worker runtime.
	///
	/// ```
	/// # fn start_timer(ctx: &cotter::ServerContext, delay: std::time::Duration) -> Result<(), cotter::SpawnError> {
	/// ctx.spawn(move || tokio::time::sleep(delay))?;
	/// # Ok(())
	/// # }
	/// ```
	///
	/// # Errors
	///
	/// Returns [`SpawnError`] once shutdown starts. Await final cleanup directly in
	/// [`ApplicationServer::shutdown`].
	///
	/// # Panics
	///
	/// Panics if the worker has yet to start. Use [`ServerInitContext::spawn`] from
	/// [`ApplicationServer::init`] to register startup work.
	pub fn spawn<F>(
		&self,
		make_future: impl FnOnce() -> F + Send + 'static,
	) -> Result<JoinHandle<F::Output>, SpawnError>
	where
		F: Future + Send + 'static,
		F::Output: Send + 'static,
	{
		self
			.tracker
			.get()
			.expect("the daemon runtime has not started")
			.spawn(async move { make_future().await })
	}
}

impl fmt::Debug for ServerContext {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter
			.debug_struct("ServerContext")
			.field("address", &self.address)
			.field("cancelled", &self.shutdown.is_cancelled())
			.finish()
	}
}

/// Whether the lazy link starts a daemon when nothing is listening.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpawnPolicy {
	/// Dial an existing daemon, or start one if nothing answers.
	#[default]
	Auto,
	/// Only dial an existing daemon; never start one.
	Never,
}

/// Configuration for [`Application`].
#[derive(Clone, Debug)]
pub struct ApplicationConfig {
	pub(crate) address: Option<Address>,
	pub(crate) spawn: SpawnPolicy,
	pub(crate) start_timeout: Duration,
	pub(crate) limits: Limits,
	pub(crate) shutdown_drain: Option<Duration>,
	pub(crate) shutdown_abort_grace: Option<Duration>,
}

impl Default for ApplicationConfig {
	fn default() -> Self {
		Self {
			address: None,
			spawn: SpawnPolicy::Auto,
			start_timeout: Duration::from_secs(10),
			limits: Limits::default(),
			shutdown_drain: Some(Duration::from_secs(2)),
			shutdown_abort_grace: Some(Duration::from_secs(1)),
		}
	}
}

impl ApplicationConfig {
	/// A configuration with the inferred defaults.
	pub fn new() -> Self {
		Self::default()
	}

	/// Uses `address` instead of the application's default address.
	///
	/// Autostart with a relative Unix socket requires a directory handle so the daemon log
	/// can be opened beside the socket. Cotter samples the working directory on a worker
	/// when connecting. Use an absolute address if the application can change directories
	/// concurrently.
	///
	/// On Windows, the daemon must use a pipe restricted to the current account,
	/// even when an explicit address is configured.
	pub fn address(mut self, address: Address) -> Self {
		self.address = Some(address);
		self
	}

	/// Uses the account-only Windows pipe policy, which is now the default for all applications.
	#[cfg(windows)]
	pub fn restrict_named_pipe(self) -> Self {
		self
	}

	/// Whether a missing daemon may be started.
	pub fn spawn_policy(mut self, spawn: SpawnPolicy) -> Self {
		self.spawn = spawn;
		self
	}

	/// How long to wait for a daemon to answer, including waiting for a shared connection attempt,
	/// default address discovery, working-directory checks, autostart, waiting for a retiring daemon
	/// to release the address, and retrying interrupted handshakes.
	/// Also bounds how long [`Client::shutdown_daemon`] waits to establish a control connection.
	/// A timeout too large to represent as a deadline produces a configuration fault.
	///
	/// The daemon has its own readiness deadline in [`ApplicationServer::STARTUP_TIMEOUT`].
	/// A client stops an unfinished launch if it times out before handing off the claimed endpoint.
	/// Once the handoff completes, the daemon can continue initializing after the client times out.
	pub fn start_timeout(mut self, timeout: Duration) -> Self {
		self.start_timeout = timeout;
		self
	}

	/// The per-connection budgets and deadlines, including the opt-in idle timeout.
	pub fn limits(mut self, limits: Limits) -> Self {
		self.limits = limits;
		self
	}

	/// Sets the opt-in post-handshake idle timeout (`Limits::idle`).
	pub fn idle_timeout(mut self, idle: Duration) -> Self {
		self.limits.idle = Some(idle);
		self
	}

	/// How long a graceful daemon shutdown waits for tracked work and open connections before
	/// aborting them.
	///
	/// The default is two seconds. `None` waits indefinitely. This is a daemon-side setting: set it
	/// in [`Application::config`]. [`ApplicationServer::shutdown`] runs after this drain.
	pub fn shutdown_drain(mut self, drain: Option<Duration>) -> Self {
		self.shutdown_drain = drain;
		self
	}

	/// How long a graceful daemon shutdown waits after aborting tracked work before proceeding to
	/// [`ApplicationServer::shutdown`].
	///
	/// The default is one second. `Some(Duration::ZERO)` proceeds immediately; `None` waits
	/// indefinitely for aborted tasks to finish. Unused when [`shutdown_drain`](Self::shutdown_drain)
	/// is `None`. This is a daemon-side setting like `shutdown_drain`.
	pub fn shutdown_abort_grace(mut self, grace: Option<Duration>) -> Self {
		self.shutdown_abort_grace = grace;
		self
	}
}

/// The application handle: a lazy link to the daemon that dereferences to the root client.
///
/// [`Application::run`] supplies this handle to [`ApplicationClient::main`].
/// The first root method call dials the daemon, starts it if nothing is
/// listening (subject to [`SpawnPolicy`]), and performs the handshake. Clones share the same link.
pub struct Client<A: ApplicationRpc> {
	state: Arc<ClientState<A>>,
}

struct ClientState<A: ApplicationRpc> {
	_link: Arc<LazyLink<A>>,
	client: A::Client,
}

impl<A: ApplicationRpc> Client<A> {
	fn with_config(config: ApplicationConfig) -> Self {
		let link = Arc::new(LazyLink::<A>::new(config));
		let proxy = Proxy::new(link.clone(), link::ROOT_HANDLE);
		let client = A::new_client(proxy);
		Self {
			state: Arc::new(ClientState {
				_link: link,
				client,
			}),
		}
	}

	/// The root client, also reachable through `Deref`.
	pub fn client(&self) -> &A::Client {
		&self.state.client
	}

	/// Requests graceful daemon shutdown and waits until its cleanup has finished.
	///
	/// Returns `Ok(())` when no daemon is listening at the address. If the daemon is already
	/// shutting down — for example after [`ServerContext::shutdown`], a root `stop()` method, or a
	/// signal — this waits for the existing shutdown. [`ApplicationConfig::start_timeout`] bounds
	/// the wait for the daemon to acknowledge the request or report that shutdown is in progress.
	/// Confirmed cleanup can take as long as the daemon needs. The address
	/// remains claimed through [`ApplicationServer::shutdown`] and the subsequent one-second
	/// grace period for [`ApplicationServer::main`] to finish. Ordinary client calls wait for a
	/// replacement within [`ApplicationConfig::start_timeout`]. An incompatible daemon returns
	/// an error.
	pub async fn shutdown_daemon(&self) -> Result<(), Fault> {
		self.state._link.shutdown_daemon().await
	}
}

impl<A: ApplicationRpc> Clone for Client<A> {
	fn clone(&self) -> Self {
		Self {
			state: self.state.clone(),
		}
	}
}

impl<A: ApplicationRpc> Deref for Client<A> {
	type Target = A::Client;

	fn deref(&self) -> &Self::Target {
		&self.state.client
	}
}
