//! The lazy client link: dial, autostart, handshake, and reconnect-before-dispatch.

use std::{
	any::{Any, TypeId},
	io,
	marker::PhantomData,
	path::PathBuf,
	process::Command,
	sync::{
		Arc, Mutex,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter_rpc::{
	BoxFuture, CallStatus, CallTarget, Caller, ClientConnection, CodecError, CodecResult, Encoder,
	Fault, FaultKind, Handles, RawStream, SentCall, StreamDecoder,
};
use cotter_transport::Address;
use tokio::sync::oneshot;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::{
	ApplicationConfig, ApplicationRpc, SpawnPolicy,
	control::{self, ShutdownPhase},
	launch::Launch,
};

pub(crate) const ROOT_HANDLE: u64 = 1;
/// How long the endpoint can stay absent after a launched child exits.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// How often it retries while waiting.
const RETRY_DELAY: Duration = Duration::from_millis(20);
static DAEMON_SPAWN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The client-side lazy link behind [`Client`](crate::Client)'s root client.
pub(crate) struct LazyLink<A: ApplicationRpc> {
	config: ApplicationConfig,
	state: Mutex<Option<Arc<ClientConnection>>>,
	connect: tokio::sync::Mutex<()>,
	next_request: Arc<AtomicU64>,
	_marker: PhantomData<fn() -> A>,
}

impl<A: ApplicationRpc> LazyLink<A> {
	pub(crate) fn new(config: ApplicationConfig) -> Self {
		Self {
			config,
			state: Mutex::new(None),
			connect: tokio::sync::Mutex::new(()),
			next_request: Arc::new(AtomicU64::new(0)),
			_marker: PhantomData,
		}
	}

	fn current(&self) -> Option<Arc<ClientConnection>> {
		self.state.lock().unwrap().clone()
	}

	fn connection_for_handles(&self) -> Option<Arc<ClientConnection>> {
		self.current()
	}

	/// Requests graceful shutdown over a control connection and waits until cleanup completes.
	pub(crate) async fn shutdown_daemon(&self) -> Result<(), Fault> {
		let address = self.resolved_address()?;
		// The cached application connection is about to become stale; force later calls through
		// reconnect-before-dispatch rather than racing its teardown.
		let stale = self.state.lock().unwrap().take();
		drop(stale);

		let (confirm, confirmed) = oneshot::channel();
		let shutdown = self.request_and_wait_for_shutdown(&address, confirm);
		tokio::pin!(shutdown);
		let timeout = self.config.start_timeout;
		tokio::select! {
			biased;
			result = &mut shutdown => result,
			Ok(()) = confirmed => shutdown.await,
			_ = tokio::time::sleep(timeout) => Err(Fault::disconnected(format!(
				"timed out waiting {timeout:?} for the daemon at {address} to confirm shutdown"
			))),
		}
	}

	async fn request_and_wait_for_shutdown(
		&self,
		address: &Address,
		confirm: oneshot::Sender<()>,
	) -> Result<(), Fault> {
		let mut confirm = Some(confirm);
		let control_application = control::application_for(A::fingerprint());
		let limits = self.config.limits;
		let mut target_instance: Option<u64> = None;
		let mut connection: Option<ClientConnection> = None;
		let mut fresh = false;

		loop {
			if connection.is_none() {
				let Some(acquired) =
					self.acquire_control_connection(address, control_application, limits).await?
				else {
					return Ok(());
				};
				connection = Some(acquired);
				fresh = true;
			}

			let active = connection.as_ref().expect("connection acquired above");
			let status = match control::shutdown_status(active).await {
				Ok(status) => status,
				Err(fault) if fault.kind == FaultKind::Disconnected => {
					connection = None;
					tokio::time::sleep(control::STATUS_POLL_INTERVAL).await;
					continue;
				}
				Err(fault) => return Err(fault),
			};

			if fresh {
				fresh = false;
				match target_instance {
					None => target_instance = Some(status.instance),
					Some(instance) if instance != status.instance => return Ok(()),
					Some(_) => {}
				}
			}

			match status.phase {
				ShutdownPhase::Done => return Ok(()),
				ShutdownPhase::ShuttingDown => {}
				ShutdownPhase::Running => match control::request_shutdown(active).await {
					Ok(()) => {}
					Err(fault) if fault.kind == FaultKind::Disconnected => {
						connection = None;
						tokio::time::sleep(control::STATUS_POLL_INTERVAL).await;
						continue;
					}
					Err(fault) => return Err(fault),
				},
			}
			if let Some(confirm) = confirm.take() {
				let _ = confirm.send(());
			}
			if status.phase == ShutdownPhase::ShuttingDown {
				tokio::time::sleep(control::STATUS_POLL_INTERVAL).await;
			}
		}
	}

	/// Acquires a control connection, retrying a handshake cut off by listener release.
	async fn acquire_control_connection(
		&self,
		address: &Address,
		control_application: u64,
		limits: cotter_rpc::Limits,
	) -> Result<Option<ClientConnection>, Fault> {
		loop {
			match dial_for_rpc(address, control_application, limits, None).await {
				Ok(connection) => return Ok(Some(connection)),
				Err(DialFailure::Absent) => return Ok(None),
				Err(DialFailure::Handshake(fault)) if fault.kind == FaultKind::Disconnected => {
					tokio::time::sleep(RETRY_DELAY).await;
				}
				Err(DialFailure::Handshake(fault) | DialFailure::Transport(fault)) => return Err(fault),
			}
		}
	}

	/// Returns a live connection, establishing one if there is none or the last one died.
	///
	/// The asynchronous mutex makes concurrent first calls single-flight: one call connects and
	/// the rest observe the stored connection when they acquire the lock.
	async fn connection(&self) -> Result<Arc<ClientConnection>, Fault> {
		if let Some(connection) = self.current() {
			if !connection.is_closed() {
				return Ok(connection);
			}
		}
		let _guard = self.connect.lock().await;
		if let Some(connection) = self.current() {
			if !connection.is_closed() {
				return Ok(connection);
			}
		}
		let connection = Arc::new(self.connect_or_start().await?);
		let stale = self.state.lock().unwrap().replace(connection.clone());
		drop(stale);
		Ok(connection)
	}

	fn resolved_address(&self) -> Result<Address, Fault> {
		match &self.config.address {
			Some(address) => Ok(address.clone()),
			None => cotter_transport_local::application_address(A::name(), A::HOME_RUNTIME_DIRECTORY)
				.map_err(|error| {
					Fault::disconnected(format!("could not determine the default daemon address: {error}"))
				}),
		}
	}

	async fn connect_or_start(&self) -> Result<ClientConnection, Fault> {
		let address = self.resolved_address()?;
		let application = A::fingerprint();
		let limits = self.config.limits;
		let deadline = tokio::time::Instant::now() + self.config.start_timeout;

		let mut attempt = tokio::time::timeout_at(
			deadline,
			dial_for_rpc(&address, application, limits, Some(&self.next_request)),
		)
		.await
		.map_err(|_| handshake_timeout(&address, self.config.start_timeout, None))?;
		loop {
			let cause = match attempt {
				Ok(connection) => return Ok(connection),
				Err(DialFailure::Absent) => break,
				Err(DialFailure::Transport(fault)) => return Err(fault),
				Err(DialFailure::Handshake(fault)) => match classify_handshake_fault(fault) {
					Ok(fatal) => return Err(fatal),
					Err(cause) => cause,
				},
			};
			attempt = tokio::time::timeout_at(deadline, async {
				tokio::time::sleep(RETRY_DELAY).await;
				dial_for_rpc(&address, application, limits, Some(&self.next_request)).await
			})
			.await
			.map_err(|_| handshake_timeout(&address, self.config.start_timeout, Some(&cause)))?;
		}
		if self.config.spawn == SpawnPolicy::Never {
			return Err(Fault::disconnected(format!("no daemon is listening at {address}")));
		}
		self.start_and_connect(&address, application, limits, deadline).await
	}

	async fn start_and_connect(
		&self,
		address: &Address,
		application: u64,
		limits: cotter_rpc::Limits,
		deadline: tokio::time::Instant,
	) -> Result<ClientConnection, Fault> {
		let executable = std::env::current_exe().map_err(|error| {
			Fault::disconnected(format!("could not find the current executable: {error}"))
		})?;
		let log = daemon_log_path(address);
		if let Some(parent) = log.parent() {
			if !parent.as_os_str().is_empty() {
				std::fs::create_dir_all(parent).map_err(|error| {
					Fault::disconnected(format!("could not create the daemon log directory: {error}"))
				})?;
			}
		}
		let log_file = std::fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(&log)
			.map_err(|error| Fault::disconnected(format!("could not open {log:?}: {error}")))?;
		let mut command = Command::new(&executable);
		command
			.stdout(
				log_file.try_clone().map_err(|error| {
					Fault::disconnected(format!("could not wire the daemon log: {error}"))
				})?,
			)
			.stderr(log_file);
		detach(&mut command);
		let (launch, spawned) = {
			// Darwin creates the fork/exec status pipe before marking it close-on-exec. Concurrent
			// launches can otherwise keep another launch's status pipe open for the daemon lifetime.
			// On Unix, this also serializes creating the socket pair with spawning its child.
			// The same lock protects the temporary standard-handle changes on Windows.
			let _spawn = tokio::time::timeout_at(deadline, DAEMON_SPAWN_LOCK.lock())
				.await
				.map_err(|_| handshake_timeout(address, self.config.start_timeout, None))?;
			let launch = Launch::prepare(&mut command, address).map_err(|error| {
				Fault::disconnected(format!("could not prepare the daemon launch: {error}"))
			})?;
			let _guard = stdio_inheritance::suspend();
			let spawned = command.spawn();
			// Close the parent's copy of the child's end of the Unix socket pair.
			drop(command);
			(launch, spawned)
		};
		let child = spawned.map_err(|error| {
			Fault::disconnected(format!("could not start the daemon {executable:?}: {error}"))
		})?;
		let mut child = launch.supervise(child, deadline);

		let mut exited = None;
		let mut absent_since = None;
		let mut last_cause = None;
		loop {
			let absent = match tokio::time::timeout_at(
				deadline,
				dial_for_rpc(address, application, limits, Some(&self.next_request)),
			)
			.await
			{
				Ok(Ok(connection)) => return Ok(connection),
				Ok(Err(DialFailure::Handshake(fault))) => {
					match classify_handshake_fault(fault) {
						Ok(fatal) => return Err(fatal),
						Err(cause) => last_cause = Some(cause),
					}
					false
				}
				Ok(Err(DialFailure::Transport(fault))) => return Err(fault),
				Ok(Err(DialFailure::Absent)) => true,
				Err(_) => false,
			};

			if exited.is_none() {
				match child.try_wait() {
					Ok(Some(status)) => exited = Some(status),
					Ok(None) => {}
					Err(error) => {
						return Err(Fault::disconnected(format!(
							"could not check the daemon process: {error}"
						)));
					}
				}
			}

			let now = tokio::time::Instant::now();
			if let Some(status) = exited.filter(|_| absent) {
				let since = *absent_since.get_or_insert(now);
				if now.duration_since(since) >= EXIT_GRACE || now >= deadline {
					return Err(Fault::disconnected(format!(
						"the daemon exited before accepting a connection ({status}); see {log:?}"
					)));
				}
			} else {
				absent_since = None;
			}
			if now >= deadline {
				return Err(handshake_timeout(address, self.config.start_timeout, last_cause.as_ref()));
			}
			tokio::time::sleep_until(deadline.min(now + RETRY_DELAY)).await;
		}
	}
}

impl<A: ApplicationRpc> Caller for LazyLink<A> {
	fn allocate_request(&self) -> u64 {
		self.next_request.fetch_add(1, Ordering::Relaxed)
	}

	fn finish_request(&self, request: u64) {
		if let Some(connection) = self.current() {
			connection.proxy().finish_request_at(request);
		}
	}

	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self.current().and_then(|connection| connection.proxy().runtime_handle())
	}

	fn handles(&self) -> &dyn Handles {
		self
	}

	#[allow(clippy::too_many_arguments)]
	fn send_call(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		status: Arc<CallStatus>,
		detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		Box::pin(async move {
			if let CallTarget::Handle(handle) = &target {
				if *handle != ROOT_HANDLE {
					return Err(Fault::protocol(format!("unknown root handle {handle}")));
				}
			}
			let connection = self.connection().await?;
			connection
				.proxy()
				.send_call_at(request, target, interface, method, params, status, detached)
				.await
		})
	}

	#[allow(clippy::too_many_arguments)]
	fn send_stream(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		decoder: StreamDecoder,
		parent_status: Option<Arc<CallStatus>>,
	) -> BoxFuture<'static, Result<RawStream, Fault>> {
		Box::pin(async move {
			if let CallTarget::Handle(handle) = &target {
				if *handle != ROOT_HANDLE {
					return Err(Fault::protocol(format!("unknown root handle {handle}")));
				}
			}
			let connection = self.connection().await?;
			connection
				.proxy()
				.send_stream_at(request, target, interface, method, params, decoder, parent_status)
				.await
		})
	}
}

impl<A: ApplicationRpc> Handles for LazyLink<A> {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> CodecResult<u64> {
		match self.connection_for_handles() {
			Some(connection) => connection.handles().put(value),
			None => Err(CodecError::failed("the connection is not established".to_owned())),
		}
	}

	fn take(&self, handle: u64, expect: TypeId) -> CodecResult<Box<dyn Any + Send + Sync>> {
		match self.connection_for_handles() {
			Some(connection) => connection.handles().take(handle, expect),
			None => Err(CodecError::failed("the connection is not established".to_owned())),
		}
	}

	fn begin_encode(&self) {
		if let Some(connection) = self.connection_for_handles() {
			connection.handles().begin_encode();
		}
	}

	fn commit_encode(&self) {
		if let Some(connection) = self.connection_for_handles() {
			connection.handles().commit_encode();
		}
	}

	fn rollback_encode(&self) {
		if let Some(connection) = self.connection_for_handles() {
			connection.handles().rollback_encode();
		}
	}

	fn refuse(&self) {
		if let Some(connection) = self.connection_for_handles() {
			connection.handles().refuse();
		}
	}

	fn take_refusal(&self) -> bool {
		self.connection_for_handles().is_some_and(|connection| connection.handles().take_refusal())
	}
}

/// Where a daemon started by a client leaves its output: beside the socket, or in the temporary
/// directory for a named pipe.
pub fn daemon_log_path(address: &Address) -> PathBuf {
	match address {
		Address::UnixSocket(path) => path.as_path().with_extension("log"),
		Address::NamedPipe(name) => std::env::temp_dir().join(format!("{}.log", name.as_str())),
	}
}

fn is_absent(error: &io::Error) -> bool {
	if matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused) {
		return true;
	}
	error.raw_os_error() == Some(2)
}

enum DialFailure {
	Absent,
	Handshake(Fault),
	Transport(Fault),
}

impl DialFailure {
	fn from_transport(address: &Address, error: io::Error) -> Self {
		if is_absent(&error) {
			return Self::Absent;
		}
		if error.kind() == io::ErrorKind::WouldBlock {
			return Self::Handshake(Fault::disconnected(format!(
				"the daemon endpoint at {address} is busy: {error}"
			)));
		}
		if error.kind() == io::ErrorKind::ConnectionAborted {
			return Self::Handshake(Fault::disconnected(format!(
				"the daemon connection at {address} closed before RPC: {error}"
			)));
		}
		Self::Transport(Fault::disconnected(format!(
			"could not connect to the daemon at {address}: {error}"
		)))
	}
}

async fn dial_for_rpc(
	address: &Address,
	application: u64,
	limits: cotter_rpc::Limits,
	next_request: Option<&Arc<AtomicU64>>,
) -> Result<ClientConnection, DialFailure> {
	let io = cotter_transport_local::connect_application(address)
		.await
		.map_err(|error| DialFailure::from_transport(address, error))?;
	let connection = match next_request {
		Some(next_request) => {
			ClientConnection::connect_with_counter(io.compat(), application, limits, next_request.clone())
				.await
		}
		None => ClientConnection::connect_with(io.compat(), application, limits).await,
	};
	connection.map_err(DialFailure::Handshake)
}

#[derive(Clone, Debug)]
enum HandshakeRetry {
	ShuttingDown,
	Disconnected(Fault),
}

fn classify_handshake_fault(fault: Fault) -> Result<Fault, HandshakeRetry> {
	match fault.kind {
		FaultKind::Shutdown => Err(HandshakeRetry::ShuttingDown),
		FaultKind::Disconnected => Err(HandshakeRetry::Disconnected(fault)),
		_ => Ok(fault),
	}
}

fn handshake_timeout(
	address: &Address,
	timeout: Duration,
	cause: Option<&HandshakeRetry>,
) -> Fault {
	match cause {
		Some(HandshakeRetry::ShuttingDown) => Fault {
			kind: FaultKind::Shutdown,
			message: format!("the daemon at {address} is still shutting down after waiting {timeout:?}"),
			app: Vec::new(),
		},
		Some(HandshakeRetry::Disconnected(fault)) => Fault {
			kind: FaultKind::Disconnected,
			message: format!(
				"could not complete the handshake with the daemon at {address} after waiting {timeout:?}: {}",
				fault.message
			),
			app: Vec::new(),
		},
		None => Fault::disconnected(format!(
			"timed out waiting {timeout:?} for the daemon to answer; see {:?}",
			daemon_log_path(address)
		)),
	}
}

#[cfg(not(windows))]
mod stdio_inheritance {
	pub(super) struct Guard;

	pub(super) fn suspend() -> Guard {
		Guard
	}
}

#[cfg(windows)]
mod stdio_inheritance {
	use std::ffi::c_void;

	const STD_INPUT_HANDLE: u32 = 0xFFFF_FFF6;
	const STD_OUTPUT_HANDLE: u32 = 0xFFFF_FFF5;
	const STD_ERROR_HANDLE: u32 = 0xFFFF_FFF4;
	const HANDLE_FLAG_INHERIT: u32 = 0x1;

	#[link(name = "kernel32")]
	unsafe extern "system" {
		fn GetStdHandle(nstdhandle: u32) -> *mut c_void;
		fn GetHandleInformation(hobject: *mut c_void, lpdwflags: *mut u32) -> i32;
		fn SetHandleInformation(hobject: *mut c_void, dwmask: u32, dwflags: u32) -> i32;
	}

	/// Temporarily clears the inherit flag on the current standard handles.
	pub(super) struct Guard {
		handles: Vec<*mut c_void>,
	}

	pub(super) fn suspend() -> Guard {
		let mut handles = Vec::new();
		for id in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
			// SAFETY: The handle values come from the current process's standard handles, are
			// checked for null/invalid, and the flag is restored when this guard is dropped.
			unsafe {
				let handle = GetStdHandle(id);
				if handle.is_null() || handle as isize == -1 {
					continue;
				}
				let mut flags = 0u32;
				if GetHandleInformation(handle, &mut flags) != 0
					&& flags & HANDLE_FLAG_INHERIT != 0
					&& SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) != 0
				{
					handles.push(handle);
				}
			}
		}
		Guard {
			handles,
		}
	}

	impl Drop for Guard {
		fn drop(&mut self) {
			for handle in self.handles.drain(..) {
				// SAFETY: `handle` was a valid standard handle whose inherit flag we cleared.
				unsafe {
					let _ = SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT);
				}
			}
		}
	}
}

#[cfg(unix)]
fn detach(command: &mut Command) {
	use std::os::unix::process::CommandExt;

	// A new session, so the daemon outlives the terminal that started it and is not sent the
	// terminal's signals. `setsid` is async-signal-safe, and the closure allocates nothing.
	unsafe {
		command.pre_exec(|| {
			rustix::process::setsid()
				.map(|_| ())
				.map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))
		});
	}
}

#[cfg(windows)]
fn detach(command: &mut Command) {
	use std::os::windows::process::CommandExt;

	// Detached from the console, with its own process group so Ctrl-C in the client's terminal
	// does not reach it.
	const DETACHED_PROCESS: u32 = 0x0000_0008;
	const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
	command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
}

#[cfg(test)]
mod tests {
	use super::{DialFailure, HandshakeRetry, classify_handshake_fault, daemon_log_path, is_absent};
	use cotter_transport::Address;
	use std::{io, path::PathBuf};

	#[test]
	fn an_absent_socket_is_recognised() {
		assert!(is_absent(&io::Error::from(io::ErrorKind::NotFound)));
		assert!(is_absent(&io::Error::from(io::ErrorKind::ConnectionRefused)));
	}

	#[test]
	fn a_busy_or_broken_transport_is_not_mistaken_for_absence() {
		assert!(!is_absent(&io::Error::from(io::ErrorKind::BrokenPipe)));
		assert!(!is_absent(&io::Error::from(io::ErrorKind::PermissionDenied)));
		assert!(!is_absent(&io::Error::from_raw_os_error(231)));
	}

	#[test]
	fn verification_disconnects_are_retried_and_permission_errors_are_fatal() {
		let address = Address::named_pipe("verification-test").unwrap();
		let error = io::Error::new(io::ErrorKind::ConnectionAborted, "pipe closed during verification");
		let DialFailure::Handshake(fault) = DialFailure::from_transport(&address, error) else {
			panic!("verification disconnect should enter the handshake retry path");
		};
		assert!(matches!(
			classify_handshake_fault(fault),
			Err(HandshakeRetry::Disconnected(fault)) if fault.message.contains("pipe closed during verification")
		));
		assert!(matches!(
			DialFailure::from_transport(&address, io::Error::from(io::ErrorKind::PermissionDenied)),
			DialFailure::Transport(_)
		));
	}

	#[test]
	fn the_log_sits_beside_the_socket() {
		let address = Address::unix_socket("/run/user/1/app/daemon.sock").expect("valid");
		assert_eq!(daemon_log_path(&address), PathBuf::from("/run/user/1/app/daemon.log"));
	}
}
