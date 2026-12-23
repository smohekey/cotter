//! The lazy client link: dial, autostart, handshake, and reconnect-before-dispatch.

use std::{
	any::{Any, TypeId},
	collections::HashMap,
	fs::{File, OpenOptions},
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
#[cfg(unix)]
use std::{os::unix::net::UnixStream as StdUnixStream, path::Path};

use cotter_rpc::{
	BoxFuture, CallStatus, CallTarget, Caller, ClientConnection, CodecError, CodecResult, Encoder,
	Fault, FaultKind, Handles, RawStream, SentCall, StreamDecoder,
};
use cotter_transport::Address;
#[cfg(unix)]
use cotter_transport_local::{EndpointMode, RuntimeEndpoint};
#[cfg(unix)]
use tokio::sync::watch;
use tokio::{sync::oneshot, time::Instant};
#[cfg(windows)]
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::{
	ApplicationConfig, ApplicationRpc, SpawnPolicy,
	control::{self, ShutdownPhase},
	launch::{Launch, SpawnedChild},
};

pub(crate) const ROOT_HANDLE: u64 = 1;
/// How long the endpoint can stay absent after a launched child exits.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// How often it retries while waiting.
const RETRY_DELAY: Duration = Duration::from_millis(20);
#[cfg(unix)]
const WORKING_DIRECTORY_CHANGED: &str =
	"the working directory changed during daemon startup; retry in the intended directory";

fn startup_deadline(timeout: Duration) -> Result<Instant, Fault> {
	Instant::now().checked_add(timeout).ok_or_else(|| {
		Fault::internal("the configured start_timeout is too large to represent a deadline")
	})
}

fn shutdown_confirmation_timeout(address: &Address, timeout: Duration) -> Fault {
	Fault::disconnected(format!(
		"timed out waiting {timeout:?} for the daemon at {address} to confirm shutdown"
	))
}

#[cfg(unix)]
fn runtime_probe_fault(error: io::Error) -> Fault {
	Fault::disconnected(format!("could not check the runtime daemon address: {error}"))
}

#[derive(Clone, Copy)]
enum EndpointPurpose {
	Connect,
	Shutdown,
}

impl EndpointPurpose {
	#[cfg(unix)]
	fn mode(self) -> EndpointMode {
		match self {
			Self::Connect => EndpointMode::Create,
			Self::Shutdown => EndpointMode::LookupOnly,
		}
	}
}

#[cfg(any(windows, test))]
#[derive(Default)]
struct EndpointDiscovery {
	job: tokio::sync::Mutex<Option<oneshot::Receiver<io::Result<Address>>>>,
}

#[cfg(any(windows, test))]
impl EndpointDiscovery {
	async fn resolve(
		&self,
		deadline: Instant,
		find_address: impl FnOnce() -> io::Result<Address> + Send + 'static,
	) -> Result<Address, Fault> {
		let timed_out = || Fault::disconnected("timed out resolving the default daemon address");
		let discovery = async {
			let mut job = self.job.lock().await;
			if Instant::now() >= deadline {
				return Err(timed_out());
			}
			// Only share lookups that are still in flight.
			if job.as_mut().is_some_and(|pending| {
				!matches!(pending.try_recv(), Err(oneshot::error::TryRecvError::Empty))
			}) {
				*job = None;
			}
			if job.is_none() {
				let (send, receive) = oneshot::channel();
				std::thread::Builder::new()
					.name("cotter-endpoint-discovery".to_owned())
					.spawn(move || {
						if !send.is_closed() {
							let _ = send.send(find_address());
						}
					})
					.map_err(|error| {
						Fault::disconnected(format!(
							"could not start the default daemon address lookup: {error}"
						))
					})?;
				*job = Some(receive);
			}
			// Await by reference so cancellation or timeout leaves an in-flight lookup shareable.
			let result = job.as_mut().expect("endpoint lookup in progress").await;
			*job = None;
			result
				.map_err(|error| {
					Fault::disconnected(format!("default daemon address lookup failed: {error}"))
				})?
				.map_err(|error| {
					Fault::disconnected(format!("could not determine the default daemon address: {error}"))
				})
		};
		tokio::time::timeout_at(deadline, discovery).await.map_err(|_| timed_out())?
	}
}

#[cfg(unix)]
type HomeLookup = watch::Receiver<Option<Result<Option<Address>, Fault>>>;

#[cfg(all(test, unix))]
type TestHomeLookup = dyn Fn(EndpointMode) -> io::Result<Option<Address>> + Send + Sync;

#[cfg(unix)]
#[derive(Default)]
struct HomeDiscovery {
	active: Arc<Mutex<HashMap<EndpointMode, HomeLookup>>>,
	#[cfg(test)]
	test_lookup: Option<Arc<TestHomeLookup>>,
}

#[cfg(unix)]
impl HomeDiscovery {
	async fn resolve(
		&self,
		mode: EndpointMode,
		deadline: Instant,
		find_address: impl FnOnce() -> io::Result<Option<Address>> + Send + 'static,
	) -> Result<Option<Address>, Fault> {
		let timed_out =
			|| Fault::disconnected("timed out resolving the daemon address under the account home");
		let mut lookup = {
			let mut active = self.active.lock().unwrap();
			if Instant::now() >= deadline {
				return Err(timed_out());
			}
			active.retain(|_, lookup| lookup.has_changed().is_ok());
			if let Some(lookup) = active.get(&mode) {
				lookup.clone()
			} else {
				let (send, lookup) = watch::channel(None);
				let jobs = self.active.clone();
				#[cfg(test)]
				let test_lookup = self.test_lookup.clone();
				std::thread::Builder::new()
					.name("cotter-home-endpoint-discovery".to_owned())
					.spawn(move || {
						#[cfg(test)]
						let find_address = || match test_lookup {
							Some(lookup) => lookup(mode),
							None => find_address(),
						};
						let result = find_address().map_err(|error| {
							Fault::disconnected(format!(
								"could not resolve the daemon address under the account home: {error}"
							))
						});
						// Share this result with current callers only. A later attempt checks the mount again.
						jobs.lock().unwrap().remove(&mode);
						send.send_replace(Some(result));
					})
					.map_err(|error| {
						Fault::disconnected(format!("could not start the account-home lookup: {error}"))
					})?;
				active.insert(mode, lookup.clone());
				lookup
			}
		};
		let result = tokio::time::timeout_at(deadline, lookup.wait_for(Option::is_some))
			.await
			.map_err(|_| timed_out())?
			.map_err(|error| Fault::disconnected(format!("the account-home lookup stopped: {error}")))?;
		if Instant::now() >= deadline {
			return Err(timed_out());
		}
		result.as_ref().expect("account-home lookup has finished").clone()
	}
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum EndpointOrigin {
	Explicit,
	Runtime,
	Home,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct LaunchDestination {
	address: Address,
	log: PathBuf,
	#[cfg(unix)]
	origin: EndpointOrigin,
	#[cfg(unix)]
	directory: Option<FileIdentity>,
}

impl LaunchDestination {
	fn new(address: &Address) -> Self {
		Self {
			address: address.clone(),
			log: daemon_log_path(address),
			#[cfg(unix)]
			origin: EndpointOrigin::Explicit,
			#[cfg(unix)]
			directory: None,
		}
	}

	#[cfg(unix)]
	fn with_origin(mut self, origin: EndpointOrigin) -> Self {
		self.origin = origin;
		self
	}

	#[cfg(unix)]
	fn with_directory(mut self, directory: FileIdentity) -> Self {
		self.directory = Some(directory);
		self
	}
}

#[cfg(all(test, unix))]
type TestUnixConnect = dyn Fn(&Path) -> io::Result<StdUnixStream> + Send + Sync;

#[cfg(all(test, unix))]
type TestRuntimeProbe = dyn Fn(EndpointMode) -> io::Result<RuntimeEndpoint> + Send + Sync;

#[cfg(all(test, unix))]
type TestRuntimeFallback = dyn Fn(&Address) -> io::Result<bool> + Send + Sync;

#[cfg(unix)]
#[derive(Default)]
struct UnixSocketWork {
	runtime_slot: Arc<tokio::sync::Mutex<()>>,
	home_slot: Arc<tokio::sync::Mutex<()>>,
	#[cfg(test)]
	test_connect: Option<Arc<TestUnixConnect>>,
}

#[cfg(unix)]
impl UnixSocketWork {
	// Callers enforce their deadlines around this future. Keep the slot until a synchronous
	// syscall finishes even when its caller times out or is cancelled.
	async fn run<T: Send + 'static>(
		&self,
		origin: EndpointOrigin,
		work: impl FnOnce() -> T + Send + 'static,
	) -> io::Result<T> {
		let slot = match origin {
			EndpointOrigin::Explicit | EndpointOrigin::Runtime => &self.runtime_slot,
			EndpointOrigin::Home => &self.home_slot,
		};
		let slot = slot.clone().lock_owned().await;
		let (send, receive) = oneshot::channel();
		std::thread::Builder::new().name("cotter-unix-socket".to_owned()).spawn(move || {
			if !send.is_closed() {
				let result = work();
				drop(slot);
				// A socket returned to a cancelled caller is closed here.
				let _ = send.send(result);
			}
		})?;
		receive.await.map_err(io::Error::other)
	}

	async fn connect(
		&self,
		destination: &LaunchDestination,
	) -> Result<tokio::net::UnixStream, DialFailure> {
		let address = &destination.address;
		let Address::UnixSocket(path) = address else {
			return Err(DialFailure::Transport(Fault::disconnected(format!(
				"could not connect to the daemon at {address}: a Unix socket transport cannot dial a named-pipe address"
			))));
		};
		let path = path.as_path().to_owned();
		let directory = destination.directory;
		#[cfg(test)]
		let test_connect = self.test_connect.clone();
		let stream = self
			.run(destination.origin, move || {
				if let Some(directory) = directory {
					directory
						.check_working_directory()
						.map_err(launch_directory_fault)
						.map_err(DialFailure::Transport)?;
				}
				#[cfg(test)]
				if let Some(connect) = test_connect {
					return Ok(connect(&path));
				}
				Ok(mio::net::UnixStream::connect(path).map(StdUnixStream::from))
			})
			.await
			.map_err(|error| {
				DialFailure::Transport(Fault::disconnected(format!(
					"the Unix socket worker failed: {error}"
				)))
			})??;
		let stream = async {
			let stream = tokio::net::UnixStream::from_std(stream?)?;
			stream.writable().await?;
			if let Some(error) = stream.take_error()? {
				return Err(error);
			}
			Ok(stream)
		};
		let stream = stream.await;
		// Verify the directory even when an absent socket could trigger a launch.
		self.check_directory(destination).await.map_err(DialFailure::Transport)?;
		stream.map_err(|error| DialFailure::from_transport(address, error))
	}

	async fn check_directory(&self, destination: &LaunchDestination) -> Result<(), Fault> {
		if let Some(directory) = destination.directory {
			self
				.run(destination.origin, move || directory.check_working_directory())
				.await
				.and_then(|result| result)
				.map_err(launch_directory_fault)?;
		}
		Ok(())
	}
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct FileIdentity {
	device: u64,
	inode: u64,
}

#[cfg(unix)]
impl FileIdentity {
	#[cfg(not(any(target_os = "redox", target_os = "espidf")))]
	fn from(metadata: &std::fs::Metadata) -> Self {
		use std::os::unix::fs::MetadataExt as _;

		Self {
			device: metadata.dev(),
			inode: metadata.ino(),
		}
	}

	#[allow(clippy::unnecessary_cast, reason = "dev_t and ino_t vary across Unix targets")]
	fn working_directory() -> io::Result<Self> {
		#[cfg(not(all(target_os = "linux", target_env = "gnu", target_pointer_width = "32")))]
		use libc::stat;
		// The default 32-bit glibc ABI can report EOVERFLOW for large inode numbers.
		#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "32"))]
		use libc::stat64 as stat;

		let mut metadata = std::mem::MaybeUninit::<stat>::uninit();
		// SAFETY: The path is NUL-terminated and stat writes to the supplied buffer.
		// Use an async-signal-safe call here because the child also checks its inherited cwd.
		if unsafe { stat(c".".as_ptr(), metadata.as_mut_ptr()) } != 0 {
			return Err(io::Error::last_os_error());
		}
		// SAFETY: stat succeeded and initialized the buffer.
		let metadata = unsafe { metadata.assume_init() };
		Ok(Self {
			device: metadata.st_dev as u64,
			inode: metadata.st_ino as u64,
		})
	}

	fn check_working_directory(self) -> io::Result<()> {
		if self != Self::working_directory()? {
			return Err(io::Error::from_raw_os_error(libc::ECANCELED));
		}
		Ok(())
	}
}

#[cfg(unix)]
fn launch_directory_fault(error: io::Error) -> Fault {
	if error.raw_os_error() == Some(libc::ECANCELED) {
		Fault::disconnected(WORKING_DIRECTORY_CHANGED)
	} else {
		Fault::disconnected(format!("could not check the daemon launch directory: {error}"))
	}
}

#[derive(Default)]
struct LaunchPreparation {
	jobs: tokio::sync::Mutex<HashMap<LaunchDestination, oneshot::Receiver<()>>>,
}

impl LaunchPreparation {
	async fn command(
		&self,
		destination: &LaunchDestination,
		deadline: Instant,
		prepare: impl FnOnce(LaunchDestination) -> Result<Command, Fault> + Send + 'static,
	) -> Result<Command, Fault> {
		let mut jobs = self.jobs.lock().await;
		jobs.retain(|key, job| {
			key == destination || matches!(job.try_recv(), Err(oneshot::error::TryRecvError::Empty))
		});
		if let Some(job) = jobs.get_mut(destination) {
			// The abandoned attempt may have opened a log that has since been rotated.
			// Let it finish before opening the current log for this attempt.
			let _ = job.await;
			jobs.remove(destination);
		}
		if Instant::now() >= deadline {
			return Err(Fault::disconnected(format!(
				"timed out waiting to prepare the daemon log at {:?}",
				destination.log
			)));
		}
		let (send, receive) = oneshot::channel();
		let (finish, finished) = oneshot::channel();
		let job_destination = destination.clone();
		std::thread::Builder::new()
			.name("cotter-daemon-preparation".to_owned())
			.spawn(move || {
				if !send.is_closed() {
					// If the caller leaves during preparation, close its log handles here.
					let _ = send.send(prepare(job_destination));
				}
				let _ = finish.send(());
			})
			.map_err(|error| {
				Fault::disconnected(format!("could not start the daemon launch preparation: {error}"))
			})?;
		// Retain only completion so a retry can wait for an abandoned job.
		jobs.insert(destination.clone(), finished);
		let result = receive.await;
		let _ = jobs.get_mut(destination).expect("launch preparation in progress").await;
		jobs.remove(destination);
		result.map_err(|error| {
			Fault::disconnected(format!("the daemon launch preparation stopped: {error}"))
		})?
	}
}

/// The client-side lazy link behind [`Client`](crate::Client)'s root client.
pub(crate) struct LazyLink<A: ApplicationRpc> {
	config: ApplicationConfig,
	state: Mutex<Option<Arc<ClientConnection>>>,
	connect: tokio::sync::Mutex<()>,
	#[cfg(windows)]
	discovery: EndpointDiscovery,
	#[cfg(unix)]
	home_discovery: HomeDiscovery,
	#[cfg(all(test, unix))]
	test_runtime_probe: Option<Arc<TestRuntimeProbe>>,
	#[cfg(all(test, unix))]
	test_runtime_fallback: Option<Arc<TestRuntimeFallback>>,
	launch_preparation: LaunchPreparation,
	#[cfg(unix)]
	unix_socket_work: UnixSocketWork,
	next_request: Arc<AtomicU64>,
	_marker: PhantomData<fn() -> A>,
}

impl<A: ApplicationRpc> LazyLink<A> {
	pub(crate) fn new(config: ApplicationConfig) -> Self {
		Self {
			config,
			state: Mutex::new(None),
			connect: tokio::sync::Mutex::new(()),
			#[cfg(windows)]
			discovery: EndpointDiscovery::default(),
			#[cfg(unix)]
			home_discovery: HomeDiscovery::default(),
			#[cfg(all(test, unix))]
			test_runtime_probe: None,
			#[cfg(all(test, unix))]
			test_runtime_fallback: None,
			launch_preparation: LaunchPreparation::default(),
			#[cfg(unix)]
			unix_socket_work: UnixSocketWork::default(),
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
		let timeout = self.config.start_timeout;
		let deadline = startup_deadline(timeout)?;
		let destination = self.resolve_destination(EndpointPurpose::Shutdown, deadline).await?;
		// The cached application connection is about to become stale; force later calls through
		// reconnect-before-dispatch rather than racing its teardown.
		let stale = self.state.lock().unwrap().take();
		drop(stale);
		let Some(destination) = destination else {
			return Ok(());
		};

		let (confirm, confirmed) = oneshot::channel();
		// The deadline includes control dials up to confirmation. Once the daemon has
		// acknowledged retirement, keep waiting for cleanup even if a redial is needed.
		let shutdown = self.request_and_wait_for_shutdown(&destination, deadline, confirm);
		tokio::pin!(shutdown);
		tokio::select! {
			biased;
			result = &mut shutdown => result,
			Ok(()) = confirmed => shutdown.await,
			_ = tokio::time::sleep_until(deadline) => Err(shutdown_confirmation_timeout(&destination.address, timeout)),
		}
	}

	async fn request_and_wait_for_shutdown(
		&self,
		destination: &LaunchDestination,
		deadline: Instant,
		confirm: oneshot::Sender<()>,
	) -> Result<(), Fault> {
		let check_deadline = |address: &Address, pending_confirmation| {
			if pending_confirmation && Instant::now() >= deadline {
				return Err(shutdown_confirmation_timeout(address, self.config.start_timeout));
			}
			Ok(())
		};
		let mut confirm = Some(confirm);
		let control_application = control::application_for(A::fingerprint());
		let limits = self.config.limits;
		let mut target_instance: Option<u64> = None;
		let mut connection: Option<ClientConnection> = None;
		let mut fresh = false;
		let mut fallback_allowed = true;
		let mut destination = destination.clone();

		loop {
			let address = &destination.address;
			check_deadline(address, confirm.is_some())?;
			if connection.is_none() {
				let acquired =
					self.acquire_control_connection(&destination, control_application, limits).await;
				check_deadline(address, confirm.is_some())?;
				let Some(acquired) = acquired? else {
					if std::mem::take(&mut fallback_allowed) {
						if let Some(home) = self
							.read_only_home_fallback(&destination, EndpointPurpose::Shutdown, deadline)
							.await?
						{
							destination = home;
							continue;
						}
					}
					return Ok(());
				};
				fallback_allowed = false;
				connection = Some(acquired);
				fresh = true;
			}

			let active = connection.as_ref().expect("connection acquired above");
			let status = control::shutdown_status(active).await;
			check_deadline(address, confirm.is_some())?;
			let status = match status {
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
				ShutdownPhase::Running => {
					let acknowledged = control::request_shutdown(active).await;
					check_deadline(address, confirm.is_some())?;
					match acknowledged {
						Ok(()) => {}
						Err(fault) if fault.kind == FaultKind::Disconnected => {
							connection = None;
							tokio::time::sleep(control::STATUS_POLL_INTERVAL).await;
							continue;
						}
						Err(fault) => return Err(fault),
					}
				}
			}
			if let Some(confirm) = confirm.take() {
				check_deadline(address, true)?;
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
		destination: &LaunchDestination,
		control_application: u64,
		limits: cotter_rpc::Limits,
	) -> Result<Option<ClientConnection>, Fault> {
		loop {
			match self.dial_for_rpc(destination, control_application, limits, None, None).await {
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
		let timeout = self.config.start_timeout;
		let deadline = startup_deadline(timeout)?;
		let timed_out = || {
			Fault::disconnected(format!("timed out waiting {timeout:?} for the shared daemon connection"))
		};
		let _guard =
			tokio::time::timeout_at(deadline, self.connect.lock()).await.map_err(|_| timed_out())?;
		// The lock can become ready on the same poll as the timeout.
		if Instant::now() >= deadline {
			return Err(timed_out());
		}
		if let Some(connection) = self.current() {
			if !connection.is_closed() {
				return Ok(connection);
			}
		}
		let connection = Arc::new(self.connect_or_start(deadline).await?);
		let stale = self.state.lock().unwrap().replace(connection.clone());
		drop(stale);
		Ok(connection)
	}

	async fn resolve_destination(
		&self,
		purpose: EndpointPurpose,
		deadline: Instant,
	) -> Result<Option<LaunchDestination>, Fault> {
		if let Some(address) = &self.config.address {
			return Ok(Some(LaunchDestination::new(address)));
		}
		#[cfg(unix)]
		{
			let mode = purpose.mode();
			match self.runtime_endpoint(mode, deadline).await? {
				RuntimeEndpoint::Candidate(address) => {
					Ok(Some(LaunchDestination::new(&address).with_origin(EndpointOrigin::Runtime)))
				}
				RuntimeEndpoint::UseHome => self.home_destination(mode, deadline).await,
				RuntimeEndpoint::Absent => Ok(None),
			}
		}
		#[cfg(windows)]
		{
			let _ = purpose;
			self
				.discovery
				.resolve(deadline, || {
					cotter_transport_local::application_address(A::name(), A::HOME_RUNTIME_DIRECTORY)
				})
				.await
				.map(|address| Some(LaunchDestination::new(&address)))
		}
	}

	#[cfg(unix)]
	async fn home_destination(
		&self,
		mode: EndpointMode,
		deadline: Instant,
	) -> Result<Option<LaunchDestination>, Fault> {
		self
			.home_discovery
			.resolve(mode, deadline, move || {
				cotter_transport_local::home_application_address(A::name(), A::HOME_RUNTIME_DIRECTORY, mode)
			})
			.await
			.map(|address| {
				address.map(|address| LaunchDestination::new(&address).with_origin(EndpointOrigin::Home))
			})
	}

	#[cfg(unix)]
	async fn runtime_endpoint(
		&self,
		mode: EndpointMode,
		deadline: Instant,
	) -> Result<RuntimeEndpoint, Fault> {
		#[cfg(test)]
		if let Some(probe) = &self.test_runtime_probe {
			return probe(mode).map_err(runtime_probe_fault);
		}
		self
			.probe_runtime(deadline, move || {
				cotter_transport_local::runtime_application_address(A::name(), mode)
			})
			.await
	}

	#[cfg(unix)]
	async fn probe_runtime<T: Send + 'static>(
		&self,
		deadline: Instant,
		probe: impl FnOnce() -> io::Result<T> + Send + 'static,
	) -> Result<T, Fault> {
		let timed_out = || Fault::disconnected("timed out checking the runtime daemon address");
		if Instant::now() >= deadline {
			return Err(timed_out());
		}
		// Cancellation drops the probe result while the worker finishes on the runtime slot.
		let result =
			tokio::time::timeout_at(deadline, self.unix_socket_work.run(EndpointOrigin::Runtime, probe))
				.await
				.map_err(|_| timed_out())?;
		if Instant::now() >= deadline {
			return Err(timed_out());
		}
		result.and_then(|result| result).map_err(runtime_probe_fault)
	}

	#[cfg(unix)]
	async fn runtime_allows_home(&self, address: &Address, deadline: Instant) -> Result<bool, Fault> {
		#[cfg(test)]
		if let Some(probe) = &self.test_runtime_fallback {
			return probe(address).map_err(runtime_probe_fault);
		}
		let address = address.clone();
		self
			.probe_runtime(deadline, move || {
				cotter_transport_local::runtime_allows_home_fallback(A::name(), &address)
			})
			.await
	}

	async fn read_only_home_fallback(
		&self,
		destination: &LaunchDestination,
		purpose: EndpointPurpose,
		deadline: Instant,
	) -> Result<Option<LaunchDestination>, Fault> {
		#[cfg(unix)]
		if destination.origin == EndpointOrigin::Runtime
			&& self.runtime_allows_home(&destination.address, deadline).await?
		{
			return self.home_destination(purpose.mode(), deadline).await;
		}
		#[cfg(windows)]
		let _ = (destination, purpose, deadline);
		Ok(None)
	}

	async fn dial_destination(
		&self,
		destination: LaunchDestination,
		deadline: Instant,
	) -> Result<LaunchDestination, Fault> {
		#[cfg(unix)]
		if self.config.spawn == SpawnPolicy::Auto
			&& matches!(&destination.address, Address::UnixSocket(path) if path.as_path().is_relative())
		{
			let identity = tokio::time::timeout_at(
				deadline,
				self.unix_socket_work.run(destination.origin, FileIdentity::working_directory),
			)
			.await
			.map_err(|_| Fault::disconnected("timed out checking the working directory for the daemon"))?
			.and_then(|result| result)
			.map_err(launch_directory_fault)?;
			return Ok(destination.with_directory(identity));
		}
		#[cfg(windows)]
		let _ = deadline;
		Ok(destination)
	}

	async fn dial_for_rpc(
		&self,
		destination: &LaunchDestination,
		application: u64,
		limits: cotter_rpc::Limits,
		next_request: Option<&Arc<AtomicU64>>,
		startup_deadline: Option<Instant>,
	) -> Result<ClientConnection, DialFailure> {
		#[cfg(unix)]
		let io = self.unix_socket_work.connect(destination).await?;
		#[cfg(windows)]
		let io = cotter_transport_local::connect_application(&destination.address)
			.await
			.map_err(|error| DialFailure::from_transport(&destination.address, error))?
			.compat();
		let connection = match next_request {
			Some(next_request) => {
				ClientConnection::connect_with_counter(io, application, limits, next_request.clone()).await
			}
			None => ClientConnection::connect_with(io, application, limits).await,
		}
		.map_err(DialFailure::Handshake)?;
		#[cfg(unix)]
		self.unix_socket_work.check_directory(destination).await.map_err(DialFailure::Transport)?;
		// A buffered Welcome can complete the handshake on the same poll as the timeout.
		if startup_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
			return Err(DialFailure::Transport(handshake_timeout(
				&destination.address,
				self.config.start_timeout,
				None,
			)));
		}
		Ok(connection)
	}

	async fn connect_or_start(&self, deadline: Instant) -> Result<ClientConnection, Fault> {
		let destination = self
			.resolve_destination(EndpointPurpose::Connect, deadline)
			.await?
			.ok_or_else(|| Fault::internal("create-mode daemon discovery found no address"))?;
		let destination = self.dial_destination(destination, deadline).await?;
		let application = A::fingerprint();
		let limits = self.config.limits;
		if let Some(connection) =
			self.dial_application(&destination, application, limits, deadline).await?
		{
			return Ok(connection);
		}
		let destination = if let Some(fallback) =
			self.read_only_home_fallback(&destination, EndpointPurpose::Connect, deadline).await?
		{
			if let Some(connection) =
				self.dial_application(&fallback, application, limits, deadline).await?
			{
				return Ok(connection);
			}
			fallback
		} else {
			destination
		};
		if self.config.spawn == SpawnPolicy::Never {
			return Err(Fault::disconnected(format!(
				"no daemon is listening at {}",
				destination.address
			)));
		}
		self.start_and_connect(&destination, application, limits, deadline).await
	}

	async fn dial_application(
		&self,
		destination: &LaunchDestination,
		application: u64,
		limits: cotter_rpc::Limits,
		deadline: Instant,
	) -> Result<Option<ClientConnection>, Fault> {
		let address = &destination.address;
		let mut attempt = tokio::time::timeout_at(
			deadline,
			self.dial_for_rpc(destination, application, limits, Some(&self.next_request), Some(deadline)),
		)
		.await
		.map_err(|_| handshake_timeout(address, self.config.start_timeout, None))?;
		loop {
			let cause = match attempt {
				Ok(connection) => return Ok(Some(connection)),
				Err(DialFailure::Absent) => return Ok(None),
				Err(DialFailure::Transport(fault)) => return Err(fault),
				Err(DialFailure::Handshake(fault)) => match classify_handshake_fault(fault) {
					Ok(fatal) => return Err(fatal),
					Err(cause) => cause,
				},
			};
			attempt = tokio::time::timeout_at(deadline, async {
				tokio::time::sleep(RETRY_DELAY).await;
				self
					.dial_for_rpc(destination, application, limits, Some(&self.next_request), Some(deadline))
					.await
			})
			.await
			.map_err(|_| handshake_timeout(address, self.config.start_timeout, Some(&cause)))?;
		}
	}

	async fn start_and_connect(
		&self,
		destination: &LaunchDestination,
		application: u64,
		limits: cotter_rpc::Limits,
		deadline: tokio::time::Instant,
	) -> Result<ClientConnection, Fault> {
		let address = &destination.address;
		let log = &destination.log;
		let startup_timeout = || handshake_timeout(address, self.config.start_timeout, None);
		if Instant::now() >= deadline {
			return Err(startup_timeout());
		}
		let prepare = self.launch_preparation.command(destination, deadline, prepare_daemon_command);
		let command =
			tokio::time::timeout_at(deadline, prepare).await.map_err(|_| startup_timeout())??;
		let mut child = spawn_daemon(command, address.clone(), deadline).await.map_err(|error| {
			match error.kind() {
				io::ErrorKind::TimedOut => startup_timeout(),
				_ => Fault::disconnected(error.to_string()),
			}
		})?;

		let mut exited = None;
		let mut absent_since = None;
		let mut last_cause = None;
		loop {
			let absent = match tokio::time::timeout_at(
				deadline,
				self.dial_for_rpc(
					destination,
					application,
					limits,
					Some(&self.next_request),
					Some(deadline),
				),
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
/// directory for a named pipe. On Unix the log destination must be a regular file.
pub fn daemon_log_path(address: &Address) -> PathBuf {
	match address {
		Address::UnixSocket(path) => path.as_path().with_extension("log"),
		Address::NamedPipe(name) => std::env::temp_dir().join(format!("{}.log", name.as_str())),
	}
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn create_dir_all_at(directory: &File, path: &Path) -> io::Result<()> {
	use rustix::{
		fs::{AtFlags, FileType, Mode, mkdirat, statat},
		io::Errno,
	};

	let mode = Mode::from_raw_mode(0o777);
	let mut result = mkdirat(directory, path, mode);
	if result == Err(Errno::NOENT) {
		if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
			create_dir_all_at(directory, parent)?;
			result = mkdirat(directory, path, mode);
		}
	}
	if result.is_err()
		&& statat(directory, path, AtFlags::empty())
			.is_ok_and(|metadata| FileType::from_raw_mode(metadata.st_mode).is_dir())
	{
		return Ok(());
	}
	result.map_err(Into::into)
}

#[cfg(unix)]
fn invalid_daemon_log() -> io::Error {
	io::Error::new(io::ErrorKind::InvalidInput, "daemon log must be a regular file")
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn open_relative_daemon_log(identity: FileIdentity, log: &Path) -> io::Result<File> {
	use rustix::{
		fs::{AtFlags, FileType, Mode, OFlags, open, openat, statat},
		io::Errno,
	};

	#[cfg(any(target_os = "linux", target_os = "android"))]
	let access = OFlags::PATH;
	#[cfg(any(
		target_vendor = "apple",
		target_os = "freebsd",
		target_os = "netbsd",
		target_os = "illumos",
		target_os = "solaris"
	))]
	let access = OFlags::from_bits_retain(libc::O_SEARCH as _);
	#[cfg(not(any(
		target_os = "linux",
		target_os = "android",
		target_vendor = "apple",
		target_os = "freebsd",
		target_os = "netbsd",
		target_os = "illumos",
		target_os = "solaris"
	)))]
	let access = OFlags::RDONLY;

	let directory = open(".", access | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
		.map(File::from)
		.map_err(|error| {
			let error = io::Error::from(error);
			io::Error::new(
				error.kind(),
				format!(
					"could not open the launch directory ({error}). Configure an absolute Unix socket address"
				),
			)
		})?;
	if FileIdentity::from(&directory.metadata()?) != identity {
		return Err(io::Error::from_raw_os_error(libc::ECANCELED));
	}
	if let Some(parent) = log.parent().filter(|parent| !parent.as_os_str().is_empty()) {
		create_dir_all_at(&directory, parent)?;
	}
	match statat(&directory, log, AtFlags::empty()) {
		Ok(metadata) if !FileType::from_raw_mode(metadata.st_mode).is_file() => {
			return Err(invalid_daemon_log());
		}
		Err(error) if error != Errno::NOENT => return Err(error.into()),
		_ => {}
	}
	let flags = OFlags::CREATE | OFlags::WRONLY | OFlags::APPEND | OFlags::NONBLOCK | OFlags::CLOEXEC;
	let file = openat(&directory, log, flags, Mode::from_raw_mode(0o666)).map_err(|error| {
		if error == Errno::NXIO {
			invalid_daemon_log()
		} else {
			error.into()
		}
	})?;
	let file = File::from(file);
	if !file.metadata()?.is_file() {
		return Err(invalid_daemon_log());
	}
	Ok(file)
}

#[cfg(all(unix, any(target_os = "redox", target_os = "espidf")))]
fn open_relative_daemon_log(_identity: FileIdentity, _log: &Path) -> io::Result<File> {
	Err(io::Error::new(
		io::ErrorKind::Unsupported,
		"cannot open a log relative to this launch directory. Configure an absolute Unix socket address",
	))
}

fn open_daemon_log(destination: &LaunchDestination) -> io::Result<File> {
	let log = &destination.log;
	#[cfg(unix)]
	if let Some(identity) = destination.directory {
		return open_relative_daemon_log(identity, log);
	}
	if let Some(parent) = log.parent().filter(|parent| !parent.as_os_str().is_empty()) {
		std::fs::create_dir_all(parent)?;
	}

	let mut options = OpenOptions::new();
	options.create(true).append(true);
	#[cfg(windows)]
	{
		options.open(log)
	}
	#[cfg(unix)]
	{
		use std::os::unix::fs::OpenOptionsExt as _;

		match std::fs::metadata(log) {
			Ok(metadata) if !metadata.is_file() => return Err(invalid_daemon_log()),
			Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
			_ => {}
		}
		// A FIFO can replace the path after the metadata check. Open without waiting for a reader.
		let file = options.custom_flags(libc::O_NONBLOCK).open(log).map_err(|error| {
			if error.raw_os_error() == Some(libc::ENXIO) {
				invalid_daemon_log()
			} else {
				error
			}
		})?;
		if !file.metadata()?.is_file() {
			return Err(invalid_daemon_log());
		}
		Ok(file)
	}
}

fn prepare_daemon_command(destination: LaunchDestination) -> Result<Command, Fault> {
	let log = &destination.log;
	let executable = std::env::current_exe().map_err(|error| {
		Fault::disconnected(format!("could not find the current executable: {error}"))
	})?;
	let log_file = open_daemon_log(&destination).map_err(|error| {
		#[cfg(unix)]
		if destination.directory.is_some() && error.raw_os_error() == Some(libc::ECANCELED) {
			return launch_directory_fault(error);
		}
		Fault::disconnected(format!("could not open {log:?}: {error}"))
	})?;
	let mut command = Command::new(executable);
	command
		.stdout(
			log_file
				.try_clone()
				.map_err(|error| Fault::disconnected(format!("could not wire the daemon log: {error}")))?,
		)
		.stderr(log_file);
	#[cfg(unix)]
	detach(&mut command, destination.directory);
	#[cfg(windows)]
	detach(&mut command);
	Ok(command)
}

async fn spawn_daemon(
	mut command: Command,
	address: Address,
	deadline: Instant,
) -> io::Result<SpawnedChild> {
	Launch::spawn_before(deadline, move |active| {
		let launch = Launch::prepare(&mut command, &address)
			.map_err(|error| io::Error::other(format!("could not prepare the daemon launch: {error}")))?;
		let executable = command.get_program().to_owned();
		let _guard = stdio_inheritance::suspend();
		launch.spawn(command, active).map_err(|error| {
			#[cfg(unix)]
			if error.raw_os_error() == Some(libc::ECANCELED)
				&& matches!(&address, Address::UnixSocket(path) if path.as_path().is_relative())
			{
				return io::Error::other(WORKING_DIRECTORY_CHANGED);
			}
			io::Error::new(error.kind(), format!("could not start the daemon {executable:?}: {error}"))
		})
	})
	.await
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
		if matches!(error.kind(), io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset) {
			return Self::Handshake(Fault::disconnected(format!(
				"the daemon connection at {address} closed before RPC: {error}"
			)));
		}
		Self::Transport(Fault::disconnected(format!(
			"could not connect to the daemon at {address}: {error}"
		)))
	}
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
fn detach(command: &mut Command, directory: Option<FileIdentity>) {
	use std::os::unix::process::CommandExt;

	// A new session, so the daemon outlives the terminal that started it and is not sent the
	// terminal's signals. `setsid` is async-signal-safe, and the closure allocates nothing.
	unsafe {
		command.pre_exec(move || {
			if let Some(directory) = directory {
				directory.check_working_directory()?;
			}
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
	use super::{
		DialFailure, EndpointDiscovery, HandshakeRetry, LaunchDestination, LaunchPreparation,
		classify_handshake_fault, daemon_log_path, is_absent,
	};
	#[cfg(unix)]
	use super::{EndpointMode, FileIdentity, RuntimeEndpoint};
	use cotter_transport::Address;
	use std::{
		io,
		path::{Path, PathBuf},
		process::Command,
		time::Duration,
	};
	use tokio::{sync::oneshot, time::Instant};

	#[cfg(unix)]
	fn link_with_runtime_address(
		config: crate::ApplicationConfig,
		runtime: &Address,
	) -> super::LazyLink<crate::daemon::tests::TestApp> {
		let mut link = super::LazyLink::new(config.start_timeout(Duration::from_secs(5)));
		let runtime = runtime.clone();
		link.test_runtime_probe =
			Some(std::sync::Arc::new(move |_| Ok(RuntimeEndpoint::Candidate(runtime.clone()))));
		link
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn a_live_runtime_socket_wins_and_an_absent_runtime_socket_dials_home() {
		use std::sync::{Arc, Mutex};

		use cotter_rpc::{Limits, Object, accept_with};

		use crate::{ApplicationConfig, ApplicationRpc, SpawnPolicy, daemon::tests::TestApp};

		let runtime = Address::unix_socket("/runtime/daemon.sock").unwrap();
		let home = Address::unix_socket("/home/account.sock").unwrap();
		for absence in [None, Some(io::ErrorKind::NotFound), Some(io::ErrorKind::ConnectionRefused)] {
			let config = ApplicationConfig::new().spawn_policy(SpawnPolicy::Never);
			let mut link = link_with_runtime_address(config, &runtime);
			let (client, server) = tokio::net::UnixStream::pair().unwrap();
			let client = Mutex::new(Some(client.into_std().unwrap()));
			link.unix_socket_work.test_connect = Some(Arc::new(move |path| {
				if let Some(kind) = absence {
					if path == Path::new("/runtime/daemon.sock") {
						return Err(kind.into());
					}
					assert_eq!(path, Path::new("/home/account.sock"));
				} else {
					assert_eq!(path, Path::new("/runtime/daemon.sock"));
				}
				Ok(client.lock().unwrap().take().expect("one live dial"))
			}));
			let home = home.clone();
			link.test_runtime_fallback = Some(Arc::new(move |_| {
				assert!(absence.is_some(), "a live runtime daemon must bypass the home lookup");
				Ok(true)
			}));
			link.home_discovery.test_lookup = Some(Arc::new(move |mode| {
				assert_eq!(mode, EndpointMode::Create);
				Ok(Some(home.clone()))
			}));
			let (established, accepted) = tokio::join!(
				link.connection(),
				accept_with(server, Arc::new(Object::new()), TestApp::fingerprint(), Limits::default()),
			);
			assert!(established.is_ok(), "the dial-only client must reach the selected daemon");
			assert!(accepted.is_ok(), "the selected daemon must see the handshake");
		}
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn an_absent_runtime_socket_selects_the_appropriate_launch_log() {
		use std::sync::Arc;

		use crate::ApplicationConfig;

		let scratch = tempfile::tempdir_in("/tmp").unwrap();
		let runtime = Address::unix_socket(scratch.path().join("runtime.sock")).unwrap();
		let home = Address::unix_socket(scratch.path().join("home.sock")).unwrap();
		// Stop both paths during real launch preparation so a failed assertion cannot start a child.
		for address in [&runtime, &home] {
			std::fs::create_dir(daemon_log_path(address)).unwrap();
		}

		for (read_only, explicit, denied) in
			[(true, false, false), (false, false, false), (true, true, false), (true, false, true)]
		{
			let mut config = ApplicationConfig::new();
			if explicit {
				config = config.address(runtime.clone());
			}
			let mut link = link_with_runtime_address(config, &runtime);
			link.unix_socket_work.test_connect = Some(Arc::new(move |_| {
				let kind = if denied {
					io::ErrorKind::PermissionDenied
				} else {
					io::ErrorKind::NotFound
				};
				Err(kind.into())
			}));
			let fallback = home.clone();
			link.test_runtime_fallback = Some(Arc::new(move |_| {
				assert!(!explicit && !denied, "only an absent inferred socket can trigger fallback");
				Ok(read_only)
			}));
			link.home_discovery.test_lookup = Some(Arc::new(move |mode| {
				assert!(read_only, "a writable runtime mount must bypass the home lookup");
				assert_eq!(mode, EndpointMode::Create);
				Ok(Some(fallback.clone()))
			}));
			let Err(fault) = link.connection().await else {
				panic!("socket or log preparation must fail");
			};
			if denied {
				assert!(fault.message.contains("permission denied"), "{fault:?}");
			} else {
				let selected = if read_only && !explicit {
					&home
				} else {
					&runtime
				};
				assert!(fault.message.contains(&format!("{:?}", daemon_log_path(selected))), "{fault:?}");
				assert!(fault.message.contains("regular file"), "{fault:?}");
			}
		}
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn a_fresh_shutdown_client_finds_the_home_daemon_after_a_runtime_socket_is_absent() {
		use std::sync::{Arc, Mutex};

		use cotter_rpc::{Limits, Object, accept_with};

		use crate::{
			ApplicationConfig, ApplicationRpc,
			control::{self, ControlPart, ShutdownPhase, ShutdownState},
			daemon::tests::TestApp,
		};

		let runtime = Address::unix_socket("/runtime/daemon.sock").unwrap();
		let home = Address::unix_socket("/home/account.sock").unwrap();
		let mut link = link_with_runtime_address(ApplicationConfig::new(), &runtime);
		let (client, server) = tokio::net::UnixStream::pair().unwrap();
		let client = Mutex::new(Some(client.into_std().unwrap()));
		link.unix_socket_work.test_connect = Some(Arc::new(move |path| {
			if path == Path::new("/runtime/daemon.sock") {
				return Err(io::ErrorKind::ConnectionRefused.into());
			}
			assert_eq!(path, Path::new("/home/account.sock"));
			Ok(client.lock().unwrap().take().expect("one control dial"))
		}));
		link.test_runtime_fallback = Some(Arc::new(|_| Ok(true)));
		link.home_discovery.test_lookup = Some(Arc::new(move |mode| {
			assert_eq!(mode, EndpointMode::LookupOnly);
			Ok(Some(home.clone()))
		}));

		let state = Arc::new(ShutdownState::new());
		let shutdown = async {
			let object = Arc::new(Object::new().with(Arc::new(ControlPart::new(state.clone()))));
			let connection = accept_with(
				server,
				object,
				control::application_for(TestApp::fingerprint()),
				Limits::default(),
			)
			.await
			.expect("the home daemon receives a control handshake");
			let (served, ()) = tokio::join!(connection.run(None), async {
				state.cancellation_token().cancelled().await;
				state.mark_done();
			});
			served.expect("the control connection closes cleanly");
		};
		tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(link.shutdown_daemon(), shutdown).0
		})
		.await
		.expect("shutdown finishes after finding the fallback daemon")
		.unwrap();
		assert_eq!(state.phase(), ShutdownPhase::Done);
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn shutdown_retries_a_reset_before_the_control_handshake() {
		use std::sync::{
			Arc,
			atomic::{AtomicUsize, Ordering},
		};

		use crate::{ApplicationConfig, daemon::tests::TestApp};

		let address = Address::unix_socket("/runtime/daemon.sock").unwrap();
		let mut link = super::LazyLink::<TestApp>::new(ApplicationConfig::new().address(address));
		let attempts = Arc::new(AtomicUsize::new(0));
		let dial_attempts = attempts.clone();
		link.unix_socket_work.test_connect = Some(Arc::new(move |_| {
			let kind = match dial_attempts.fetch_add(1, Ordering::Relaxed) {
				0 => io::ErrorKind::ConnectionReset,
				1 => io::ErrorKind::ConnectionRefused,
				_ => panic!("shutdown should stop dialing after the listener is gone"),
			};
			Err(kind.into())
		}));

		link.shutdown_daemon().await.expect("the daemon finished shutting down");
		assert_eq!(attempts.load(Ordering::Relaxed), 2);
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn shutdown_treats_missing_inferred_endpoints_as_absent() {
		use std::sync::Arc;

		use crate::{ApplicationConfig, daemon::tests::TestApp};

		let runtime = Address::unix_socket("/runtime/daemon.sock").unwrap();
		for precreated_runtime in [false, true] {
			let mut link = super::LazyLink::<TestApp>::new(ApplicationConfig::new());
			let candidate = runtime.clone();
			link.test_runtime_probe = Some(Arc::new(move |mode| {
				assert_eq!(mode, EndpointMode::LookupOnly);
				Ok(if precreated_runtime {
					RuntimeEndpoint::Candidate(candidate.clone())
				} else {
					RuntimeEndpoint::UseHome
				})
			}));
			link.unix_socket_work.test_connect = Some(Arc::new(move |path| {
				assert!(precreated_runtime);
				assert_eq!(path, Path::new("/runtime/daemon.sock"));
				Err(io::ErrorKind::NotFound.into())
			}));
			link.test_runtime_fallback = Some(Arc::new(move |_| {
				assert!(precreated_runtime);
				Ok(true)
			}));
			link.home_discovery.test_lookup = Some(Arc::new(|mode| {
				assert_eq!(mode, EndpointMode::LookupOnly);
				Ok(None)
			}));
			link.shutdown_daemon().await.expect("neither endpoint has a daemon to shut down");
		}
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn a_retry_dials_the_recovered_runtime_socket_while_home_lookup_is_pending() {
		check_runtime_retry_while_home_is_blocked(StalledHomeOperation::Lookup).await;
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn a_retry_dials_the_recovered_runtime_socket_while_home_dial_is_stalled() {
		check_runtime_retry_while_home_is_blocked(StalledHomeOperation::Dial).await;
	}

	#[cfg(unix)]
	#[derive(Clone, Copy, PartialEq, Eq)]
	enum StalledHomeOperation {
		Lookup,
		Dial,
	}

	#[cfg(unix)]
	async fn check_runtime_retry_while_home_is_blocked(stalled: StalledHomeOperation) {
		use std::sync::{
			Arc, Mutex,
			atomic::{AtomicBool, Ordering},
			mpsc,
		};

		use cotter_rpc::{Limits, Object, accept_with};

		use crate::{ApplicationConfig, ApplicationRpc, SpawnPolicy, daemon::tests::TestApp};

		let runtime = Address::unix_socket("/runtime/daemon.sock").unwrap();
		let timeout = Duration::from_secs(2);
		for precreated_runtime in [false, true] {
			let mut link = super::LazyLink::<TestApp>::new(
				ApplicationConfig::new().spawn_policy(SpawnPolicy::Never).start_timeout(timeout),
			);
			let recovered = Arc::new(AtomicBool::new(false));
			let runtime_mount = recovered.clone();
			let candidate = runtime.clone();
			link.test_runtime_probe = Some(Arc::new(move |_| {
				Ok(if precreated_runtime || runtime_mount.load(Ordering::Acquire) {
					RuntimeEndpoint::Candidate(candidate.clone())
				} else {
					RuntimeEndpoint::UseHome
				})
			}));
			let runtime_mount = recovered.clone();
			link.test_runtime_fallback =
				Some(Arc::new(move |_| Ok(!runtime_mount.load(Ordering::Acquire))));
			let (started, wait_for_start) = oneshot::channel();
			let (release, wait_for_release) = mpsc::channel();
			let gate = Mutex::new(Some((started, wait_for_release)));
			let block_home = Arc::new(move || {
				let (started, wait_for_release) = gate.lock().unwrap().take().expect("one home operation");
				started.send(()).expect("report the blocked home operation");
				wait_for_release
					.recv_timeout(Duration::from_secs(10))
					.expect("release the home operation after the retry");
			});
			let (client, server) = tokio::net::UnixStream::pair().unwrap();
			let client = Mutex::new(Some(client.into_std().unwrap()));
			let runtime_mount = recovered.clone();
			let block_home_dial = block_home.clone();
			link.unix_socket_work.test_connect = Some(Arc::new(move |path| {
				if path == Path::new("/home/account.sock") {
					assert!(stalled == StalledHomeOperation::Dial);
					block_home_dial();
					return Err(io::ErrorKind::NotFound.into());
				}
				assert_eq!(path, Path::new("/runtime/daemon.sock"));
				if !runtime_mount.load(Ordering::Acquire) {
					return Err(io::ErrorKind::NotFound.into());
				}
				Ok(client.lock().unwrap().take().expect("one runtime dial"))
			}));
			link.home_discovery.test_lookup = Some(Arc::new(move |_| {
				if stalled == StalledHomeOperation::Lookup {
					block_home();
				}
				Ok(Some(Address::unix_socket("/home/account.sock").unwrap()))
			}));

			let mut first = Box::pin(link.connection());
			tokio::select! {
				result = &mut first => panic!("the first connection finished before going to the home endpoint: {:?}", result.err()),
				entered = wait_for_start => entered.expect("home operation started"),
			}
			if stalled == StalledHomeOperation::Dial {
				let Err(fault) = first.as_mut().await else {
					panic!("the stalled home dial must time out");
				};
				assert!(
					fault.message.contains("timed out") && fault.message.contains("/home/account.log"),
					"{fault:?}"
				);
			}
			drop(first);
			recovered.store(true, Ordering::Release);

			let result = tokio::time::timeout(Duration::from_secs(5), async {
				link
					.probe_runtime(Instant::now() + timeout, || Ok(()))
					.await
					.expect("the runtime probe can run while home I/O is pending");
				tokio::join!(
					link.connection(),
					accept_with(server, Arc::new(Object::new()), TestApp::fingerprint(), Limits::default())
				)
			})
			.await;
			release.send(()).expect("release the old home operation");
			let (client, server) =
				result.expect("the retry can finish while the home operation is blocked");
			assert!(client.is_ok(), "the retry connects to the recovered runtime socket");
			assert!(server.is_ok(), "the runtime daemon sees the handshake");
		}
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn account_home_lookups_share_pending_work_only_in_the_same_mode() {
		use std::sync::mpsc;

		let discovery = super::HomeDiscovery::default();
		let deadline = Instant::now() + Duration::from_secs(5);
		let home = Address::unix_socket("/home/account.sock").unwrap();
		let first_home = home.clone();
		let (started, wait_for_start) = oneshot::channel();
		let (release, wait_for_release) = mpsc::channel();
		let mut first = Box::pin(discovery.resolve(EndpointMode::Create, deadline, move || {
			started.send(()).expect("report the pending home lookup");
			wait_for_release.recv_timeout(Duration::from_secs(5)).expect("release the pending lookup");
			Ok(Some(first_home))
		}));
		tokio::select! {
			result = &mut first => panic!("the first lookup finished before it was released: {result:?}"),
			entered = wait_for_start => entered.expect("home lookup started"),
		}
		drop(first);
		let retry = discovery.resolve(EndpointMode::Create, deadline, || {
			panic!("a second create request should join the pending lookup")
		});
		tokio::pin!(retry);
		assert!(futures_util::poll!(retry.as_mut()).is_pending());

		let absent = discovery.resolve(EndpointMode::LookupOnly, deadline, || Ok(None)).await;
		release.send(()).expect("let the create lookup finish");
		assert_eq!(absent.expect("lookup-only discovery can finish independently"), None);
		assert_eq!(retry.await.expect("the retry received the pending lookup"), Some(home));
		assert_eq!(discovery.resolve(EndpointMode::Create, deadline, || Ok(None)).await.unwrap(), None);
	}

	#[tokio::test]
	async fn a_lookup_that_finishes_after_cancellation_is_refreshed_on_retry() {
		let discovery = EndpointDiscovery::default();
		let home = Address::unix_socket("/home/account.sock").unwrap();
		let runtime = Address::unix_socket("/runtime/daemon.sock").unwrap();
		let (lookup, pending) = oneshot::channel();
		*discovery.job.lock().await = Some(pending);

		let mut first = Box::pin(discovery.resolve(Instant::now() + Duration::from_secs(5), || {
			panic!("the first attempt should share the pending lookup");
		}));
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		drop(first);
		lookup.send(Ok(home)).expect("the abandoned lookup finished using the home address");

		let fresh = runtime.clone();
		let address = discovery
			.resolve(Instant::now() + Duration::from_secs(5), move || Ok(fresh))
			.await
			.expect("the retry should resolve the current address");
		assert_eq!(address, runtime);
	}

	#[tokio::test(start_paused = true)]
	async fn callers_waiting_on_stalled_discovery_keep_their_own_deadlines() {
		use crate::{ApplicationConfig, daemon::tests::TestApp};

		let timeout = Duration::from_secs(10);
		let link = super::LazyLink::<TestApp>::new(ApplicationConfig::new().start_timeout(timeout));
		#[cfg(unix)]
		let (link, lookup) = {
			let mut link = link;
			link.test_runtime_probe = Some(std::sync::Arc::new(|_| Ok(RuntimeEndpoint::UseHome)));
			let (lookup, pending) = tokio::sync::watch::channel(None);
			link.home_discovery.active.lock().unwrap().insert(EndpointMode::Create, pending);
			(link, lookup)
		};
		#[cfg(windows)]
		let lookup = {
			let (lookup, pending) = oneshot::channel();
			*link.discovery.job.lock().await = Some(pending);
			lookup
		};

		let attempt = || async {
			let started = Instant::now();
			let result = link.connection().await;
			(result, started.elapsed())
		};
		let (first, second, third, staggered) = tokio::join!(
			biased;
			attempt(),
			attempt(),
			attempt(),
			async {
				tokio::time::sleep(Duration::from_secs(4)).await;
				attempt().await
			}
		);

		#[cfg(windows)]
		let discovery = "timed out resolving the default daemon address";
		#[cfg(unix)]
		let discovery = "timed out resolving the daemon address under the account home";
		let shared = "timed out waiting 10s for the shared daemon connection";
		for ((result, elapsed), message) in
			[(first, discovery), (second, shared), (third, shared), (staggered, discovery)]
		{
			let Err(fault) = result else {
				panic!("the lookup is still stalled")
			};
			assert_eq!(elapsed, timeout);
			assert_eq!(fault.kind, cotter_rpc::FaultKind::Disconnected);
			assert_eq!(fault.message, message);
		}
		assert!(!lookup.is_closed(), "the in-flight lookup is available to future callers");
	}

	#[tokio::test(start_paused = true)]
	async fn an_expired_waiter_leaves_the_ready_connection_for_a_fresh_call() {
		use std::sync::Arc;

		use cotter_rpc::{ClientConnection, Limits, Object, accept_with};

		use crate::{ApplicationConfig, ApplicationRpc, daemon::tests::TestApp};

		let timeout = Duration::from_secs(10);
		let link = super::LazyLink::<TestApp>::new(ApplicationConfig::new().start_timeout(timeout));
		let (client_io, server_io) = tokio::io::duplex(1024);
		let (client, server) = tokio::join!(
			ClientConnection::connect_with(client_io, TestApp::fingerprint(), Limits::default()),
			accept_with(server_io, Arc::new(Object::new()), TestApp::fingerprint(), Limits::default()),
		);
		let ready = Arc::new(client.expect("client handshake"));
		let _peer = server.expect("server handshake");

		let guard = link.connect.lock().await;
		let waiting = link.connection();
		tokio::pin!(waiting);
		assert!(futures_util::poll!(waiting.as_mut()).is_pending());

		tokio::time::advance(timeout).await;
		*link.state.lock().unwrap() = Some(ready.clone());
		drop(guard);

		let Err(fault) = waiting.await else {
			panic!("the caller's deadline expired")
		};
		assert_eq!(fault.kind, cotter_rpc::FaultKind::Disconnected);
		assert_eq!(fault.message, "timed out waiting 10s for the shared daemon connection");
		let fresh = link.connection().await.expect("the cached connection is still usable");
		assert!(Arc::ptr_eq(&fresh, &ready));
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn a_buffered_welcome_after_the_startup_deadline_does_not_dispatch_rpc() {
		use std::sync::{Arc, Mutex};

		use cotter_rpc::{CallTarget, Caller, HandshakeResponse, Limits, Object, accept_with_policy};

		use crate::{ApplicationConfig, ApplicationRpc, SpawnPolicy, daemon::tests::TestApp};

		let timeout = Duration::from_secs(10);
		let address = Address::unix_socket("/late-welcome.sock").unwrap();
		let (client, server) = tokio::net::UnixStream::pair().expect("application socket pair");
		let client = Mutex::new(Some(client.into_std().expect("native socket")));
		let mut link = super::LazyLink::<TestApp>::new(
			ApplicationConfig::new()
				.address(address.clone())
				.spawn_policy(SpawnPolicy::Never)
				.start_timeout(timeout),
		);
		link.unix_socket_work.test_connect =
			Some(Arc::new(move |_| Ok(client.lock().unwrap().take().expect("one application dial"))));
		let link = Arc::new(link);

		let (hello_seen, hello) = oneshot::channel();
		let welcome = tokio::spawn(async move {
			accept_with_policy(server, Limits::default(), |application| {
				assert_eq!(application, TestApp::fingerprint());
				hello_seen.send(()).expect("report the client Hello");
				HandshakeResponse::Accept {
					application,
					object: Arc::new(Object::new()),
					tag: (),
				}
			})
			.await
			.expect("buffer a valid Welcome")
			.expect("accept the application handshake")
		});

		let (encoding, mut encoded) = oneshot::channel();
		let mut request = link.clone().send_stream(
			link.allocate_request(),
			CallTarget::Handle(super::ROOT_HANDLE),
			0,
			0,
			Box::new(move |_| {
				encoding.send(()).unwrap();
				Ok(Vec::new())
			}),
			Arc::new(|_, _| panic!("an expired request must never receive a stream")),
			None,
		);
		tokio::select! {
			biased;
			result = hello => result.expect("the server read Hello"),
			_ = &mut request => panic!("the request must wait for Welcome"),
			_ = tokio::time::sleep(Duration::from_secs(5)) => panic!("the client did not send Hello"),
		}

		// Leave the request unpolled until Welcome is buffered and the deadline has passed.
		let peer = welcome.await.expect("the server sent Welcome").connection;
		tokio::time::pause();
		tokio::time::advance(timeout).await;
		tokio::time::resume();

		let result = tokio::time::timeout(Duration::from_secs(2), request)
			.await
			.expect("the request must finish when polled past its deadline");
		let Err(fault) = result else {
			panic!("the late Welcome must be rejected");
		};
		assert_eq!(fault.kind, cotter_rpc::FaultKind::Disconnected);
		assert_eq!(fault.message, super::handshake_timeout(&address, timeout, None).message);
		assert!(matches!(encoded.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
		assert!(link.current().is_none(), "the expired connection must not be cached");
		tokio::time::timeout(Duration::from_secs(2), peer.run(None))
			.await
			.expect("the client must close the late connection")
			.expect("the server observes a clean disconnect");
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn shutdown_rejects_acknowledgement_and_completion_observed_at_the_deadline() {
		use std::sync::{
			Arc, Mutex,
			atomic::{AtomicUsize, Ordering},
		};

		use cotter_rpc::{BoxFuture, Fault, Handles, Limits, Object, Part, Reply, accept_with};

		use crate::{
			ApplicationConfig, ApplicationRpc,
			control::{self, ControlPart, ShutdownPhase, ShutdownState},
			daemon::tests::TestApp,
		};

		struct GatedControl {
			control: ControlPart,
			replies: AtomicUsize,
			gated_reply: usize,
			gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
		}

		impl Part for GatedControl {
			fn interface(&self) -> u64 {
				self.control.interface()
			}

			fn dispatch<'a>(
				&'a self,
				method: u16,
				params: &'a [u8],
				handles: &'a dyn Handles,
			) -> BoxFuture<'a, Result<Reply, Fault>> {
				Box::pin(async move {
					if self.replies.fetch_add(1, Ordering::Relaxed) == self.gated_reply {
						let (arrived, release) = self.gate.lock().unwrap().take().expect("reply gate");
						arrived.send(()).expect("report the pending control reply");
						release.await.expect("release the control reply");
					}
					self.control.dispatch(method, params, handles).await
				})
			}
		}

		let timeout = Duration::from_secs(10);
		for phase in [ShutdownPhase::Running, ShutdownPhase::ShuttingDown, ShutdownPhase::Done] {
			let (client, server) = tokio::net::UnixStream::pair().expect("control socket pair");
			let client = Mutex::new(Some(client.into_std().expect("native socket")));
			let address = Address::unix_socket("/shutdown-deadline.sock").unwrap();
			let mut link = super::LazyLink::<TestApp>::new(
				ApplicationConfig::new().address(address.clone()).start_timeout(timeout),
			);
			link.unix_socket_work.test_connect =
				Some(Arc::new(move |_| Ok(client.lock().unwrap().take().expect("one control dial"))));

			let state = Arc::new(ShutdownState::new());
			match phase {
				ShutdownPhase::Running => {}
				ShutdownPhase::ShuttingDown => state.request_shutdown(),
				ShutdownPhase::Done => state.mark_done(),
			}
			let (arrived, wait_for_reply) = oneshot::channel();
			let (release, gate) = oneshot::channel();
			let object = Arc::new(Object::new().with(Arc::new(GatedControl {
				control: ControlPart::new(state),
				replies: AtomicUsize::new(0),
				// For a running daemon, let the status reply through and gate the shutdown ACK.
				gated_reply: usize::from(phase == ShutdownPhase::Running),
				gate: Mutex::new(Some((arrived, gate))),
			})));
			let peer = tokio::spawn(async move {
				let connection = accept_with(
					server,
					object,
					control::application_for(TestApp::fingerprint()),
					Limits::default(),
				)
				.await
				.expect("control handshake");
				let _ = connection.run(None).await;
			});

			let deadline = Instant::now() + timeout;
			let (confirm, confirmed) = oneshot::channel();
			// Drive the control loop directly so only its own deadline check can reject the reply.
			let destination = LaunchDestination::new(&address);
			let mut request =
				Box::pin(link.request_and_wait_for_shutdown(&destination, deadline, confirm));
			tokio::select! {
				result = &mut request => panic!("control reply was gated: {result:?}"),
				arrived = wait_for_reply => arrived.expect("control reply is pending"),
				_ = tokio::time::sleep(Duration::from_secs(5)) => panic!("control request did not arrive"),
			}
			tokio::time::pause();
			tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
			tokio::time::resume();
			release.send(()).expect("allow the peer to reply after the deadline");

			let fault = tokio::time::timeout(Duration::from_secs(2), request)
				.await
				.expect("the late reply must not start an unbounded wait")
				.expect_err("the deadline wins");
			assert_eq!(fault.kind, cotter_rpc::FaultKind::Disconnected, "{phase:?}");
			assert_eq!(
				fault.message,
				super::shutdown_confirmation_timeout(&address, timeout).message,
				"{phase:?}"
			);
			assert!(confirmed.await.is_err(), "the late reply cannot confirm shutdown");
			peer.await.expect("the peer finishes after the connection closes");
		}
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn stalled_socket_connect_respects_deadlines_and_releases_abandoned_socket() {
		use std::sync::{Arc, Mutex, mpsc};

		use tokio::io::AsyncReadExt as _;

		use crate::{ApplicationConfig, daemon::tests::TestApp};

		let (mut peer, output) = tokio::net::UnixStream::pair().expect("test socket pair");
		let (started, wait_for_start) = oneshot::channel();
		let (release, wait_for_release) = mpsc::channel();
		let blocked = Mutex::new(Some((started, wait_for_release, output.into_std().unwrap())));
		let address = Address::unix_socket("/stalled-cotter-test.sock").unwrap();
		let timeout = Duration::from_millis(300);
		let mut link = super::LazyLink::<TestApp>::new(
			ApplicationConfig::new().address(address).start_timeout(timeout),
		);
		link.unix_socket_work.test_connect = Some(Arc::new(move |_| {
			let (started, wait_for_release, stream) =
				blocked.lock().unwrap().take().expect("only one connect can run");
			started.send(()).expect("report the stalled connect");
			wait_for_release.recv_timeout(Duration::from_secs(5)).expect("release the connect");
			Ok(stream)
		}));

		let startup = link.connection();
		tokio::pin!(startup);
		tokio::select! {
			started = wait_for_start => started.expect("connect runs without blocking the executor"),
			_ = &mut startup => panic!("startup finished before the connect began"),
		}
		tokio::select! {
			_ = tokio::time::sleep(Duration::from_millis(10)) => {}
			_ = &mut startup => panic!("the executor must stay responsive during the stalled connect"),
		}

		let Err(fault) = startup.await else {
			panic!("startup must time out")
		};
		assert!(fault.message.contains("timed out waiting"), "{}", fault.message);

		let relative = Address::unix_socket("daemon.sock").unwrap();
		let (shutdown, retry, directory) = tokio::join!(
			link.shutdown_daemon(),
			link.connection(),
			link.dial_destination(LaunchDestination::new(&relative), Instant::now() + timeout),
		);
		let fault = shutdown.expect_err("shutdown must time out waiting for the occupied slot");
		assert!(fault.message.contains("confirm shutdown"), "{}", fault.message);
		let Err(fault) = retry else {
			panic!("a retry must wait for the occupied slot")
		};
		assert!(fault.message.contains("timed out waiting"), "{}", fault.message);
		let Err(fault) = directory else {
			panic!("directory snapshots must share the slot")
		};
		assert_eq!(fault.message, "timed out checking the working directory for the daemon");

		release.send(()).expect("finish the abandoned connect");
		let count = tokio::time::timeout(Duration::from_secs(2), peer.read(&mut [0; 1]))
			.await
			.expect("the abandoned socket must close")
			.expect("read the socket");
		assert_eq!(count, 0);
	}

	#[tokio::test]
	async fn a_changed_log_destination_skips_a_blocked_preparation() {
		let preparation = LaunchPreparation::default();
		let first_destination = LaunchDestination::new(&Address::unix_socket("/first.sock").unwrap());
		let second_destination = LaunchDestination::new(&Address::unix_socket("/second.sock").unwrap());
		let (started, wait_for_start) = oneshot::channel();
		let (release, wait_for_release) = std::sync::mpsc::channel();
		let deadline = Instant::now() + Duration::from_secs(1);
		let mut first = Box::pin(tokio::time::timeout_at(
			deadline,
			preparation.command(&first_destination, deadline, move |destination| {
				assert_eq!(destination.log, Path::new("/first.log"));
				started.send(()).expect("report that preparation started");
				wait_for_release
					.recv_timeout(Duration::from_secs(5))
					.expect("release the blocked preparation");
				Ok(Command::new("first-command"))
			}),
		));
		tokio::select! {
			result = &mut first => panic!("preparation finished before it was released: {result:?}"),
			started = wait_for_start => started.expect("preparation started"),
		}
		assert!(first.as_mut().await.is_err(), "the first attempt timed out");
		drop(first);

		let deadline = Instant::now() + Duration::from_secs(1);
		let second = tokio::time::timeout_at(
			deadline,
			preparation.command(&second_destination, deadline, move |destination| {
				assert_eq!(destination.log, Path::new("/second.log"));
				Ok(Command::new("second-command"))
			}),
		)
		.await
		.expect("the second path has an independent deadline")
		.expect("the second path prepared successfully");
		assert_eq!(second.get_program(), "second-command");

		let retry =
			preparation.command(&first_destination, Instant::now() + Duration::from_secs(5), |_| {
				Ok(Command::new("retry-command"))
			});
		tokio::pin!(retry);
		assert!(futures_util::poll!(retry.as_mut()).is_pending());
		release.send(()).expect("allow the first preparation to finish");
		assert_eq!(retry.await.expect("a fresh preparation finished").get_program(), "retry-command");
	}

	#[cfg(unix)]
	#[tokio::test]
	async fn abandoned_launch_preparation_closes_its_output_handles_when_it_finishes() {
		use std::{os::fd::OwnedFd, process::Stdio};

		use tokio::io::AsyncReadExt as _;

		let preparation = LaunchPreparation::default();
		let destination = LaunchDestination::new(&Address::unix_socket("/abandoned.sock").unwrap());
		let (mut reader, output) = tokio::net::UnixStream::pair().expect("observe log handle lifetime");
		let output = output.into_std().expect("command output socket");
		let (opened, wait_for_open) = oneshot::channel();
		let (resume, wait_for_resume) = std::sync::mpsc::channel();
		let deadline = Instant::now() + Duration::from_secs(5);
		let mut request = Box::pin(preparation.command(&destination, deadline, move |_| {
			let mut command = Command::new("unused");
			command
				.stdout(Stdio::from(OwnedFd::from(output.try_clone().expect("stdout"))))
				.stderr(Stdio::from(OwnedFd::from(output)));
			opened.send(()).expect("report the open handles");
			wait_for_resume.recv_timeout(Duration::from_secs(5)).expect("let preparation finish");
			Ok(command)
		}));
		tokio::select! {
			opened = wait_for_open => opened.expect("prepare command output"),
			_ = &mut request => panic!("preparation finished before cancellation"),
		}
		drop(request);
		resume.send(()).expect("resume the abandoned job");

		let count = tokio::time::timeout(Duration::from_secs(5), reader.read(&mut [0; 1]))
			.await
			.expect("the abandoned command must close both handles")
			.expect("read the output socket");
		assert_eq!(count, 0);
		assert!(preparation.jobs.lock().await.contains_key(&destination));
	}

	#[cfg(unix)]
	fn in_launch_test_directory(test_name: &str, check: impl FnOnce()) {
		const CHILD: &str = "COTTER_TEST_LAUNCH_DIRECTORY";
		if std::env::var(CHILD).as_deref() == Ok(test_name) {
			check();
			return;
		}
		// Isolate process-wide working-directory changes from the other tests.
		let fixture = std::env::temp_dir().join(format!("cotter-{test_name}-{}", std::process::id()));
		std::fs::create_dir(&fixture).expect("create the test directory");
		let output = Command::new(std::env::current_exe().expect("test executable"))
			.args(["--exact", &format!("link::tests::{test_name}")])
			.current_dir(&fixture)
			.env(CHILD, test_name)
			.output();
		std::fs::remove_dir_all(fixture).expect("remove the test directory");
		let output = output.expect("run launch regression");
		assert!(
			output.status.success(),
			"{}{}",
			String::from_utf8_lossy(&output.stdout),
			String::from_utf8_lossy(&output.stderr)
		);
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	#[test]
	fn a_relative_retry_skips_preparation_from_the_previous_directory() {
		in_launch_test_directory(
			"a_relative_retry_skips_preparation_from_the_previous_directory",
			|| {
				tokio::runtime::Builder::new_current_thread()
					.enable_all()
					.build()
					.unwrap()
					.block_on(check_relative_retry_from_another_directory());
			},
		);
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	fn relative_launch_destination(address: &Address) -> LaunchDestination {
		LaunchDestination::new(address).with_directory(FileIdentity::working_directory().unwrap())
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	async fn check_relative_retry_from_another_directory() {
		let first_directory = std::env::current_dir().expect("original directory");
		let second_directory = first_directory.join("second");
		std::fs::create_dir(&second_directory).expect("create the retry directory");
		let preparation = LaunchPreparation::default();
		let address = Address::unix_socket("daemon.sock").unwrap();
		let first_destination = relative_launch_destination(&address);
		let (started, wait_for_start) = oneshot::channel();
		let (release, wait_for_release) = std::sync::mpsc::channel();
		let (finished, wait_for_finish) = oneshot::channel();
		let mut first = Box::pin(preparation.command(
			&first_destination,
			Instant::now() + Duration::from_secs(8),
			move |destination| {
				started.send(()).expect("report that preparation started");
				wait_for_release.recv_timeout(Duration::from_secs(8)).expect("release preparation");
				let result = super::prepare_daemon_command(destination);
				finished.send(result.as_ref().err().cloned()).expect("report the first result");
				result
			},
		));
		tokio::select! {
			result = &mut first => panic!("preparation finished before cancellation: {result:?}"),
			started = wait_for_start => started.expect("preparation started"),
		}
		drop(first);
		std::env::set_current_dir(&second_directory).expect("enter the retry directory");

		let second_destination = relative_launch_destination(&address);
		let deadline = Instant::now() + Duration::from_secs(5);
		let _command = tokio::time::timeout_at(
			deadline,
			preparation.command(&second_destination, deadline, super::prepare_daemon_command),
		)
		.await
		.expect("retry must proceed while the first preparation is blocked")
		.expect("prepare the new log");
		assert_eq!(second_destination.log, Path::new("daemon.log"));
		assert!(second_directory.join("daemon.log").is_file());
		assert!(!first_directory.join("daemon.log").exists());

		release.send(()).expect("let the cancelled preparation finish");
		let fault =
			wait_for_finish.await.expect("first preparation finished").expect("directory changed");
		assert_eq!(fault.message, super::WORKING_DIRECTORY_CHANGED);
		assert!(!first_directory.join("daemon.log").exists());
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	#[test]
	fn a_renamed_launch_directory_keeps_the_log_beside_the_socket() {
		const TEST: &str = "a_renamed_launch_directory_keeps_the_log_beside_the_socket";
		const BIND_SOCKET: &str = "COTTER_TEST_BIND_RENAMED_SOCKET";
		if std::env::var_os(BIND_SOCKET).is_some() {
			let _socket = std::os::unix::net::UnixListener::bind("nested/daemon.sock")
				.expect("bind in the inherited directory");
			println!("output beside the socket");
			return;
		}
		in_launch_test_directory(TEST, || {
			tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
				let fixture = std::env::current_dir().unwrap();
				let original = fixture.join("original");
				let moved = fixture.join("moved");
				std::fs::create_dir(&original).unwrap();
				std::env::set_current_dir(&original).unwrap();
				let address = Address::unix_socket("nested/daemon.sock").unwrap();
				let destination = relative_launch_destination(&address);

				std::fs::rename(&original, &moved).expect("rename the captured launch directory");
				std::fs::create_dir(&original).expect("replace the old pathname");
				let mut command = super::prepare_daemon_command(destination).expect("prepare the log");
				command
					.args(["--exact", &format!("link::tests::{TEST}"), "--nocapture"])
					.env(BIND_SOCKET, "1");
				assert!(command.status().expect("run the socket fixture").success());
				assert!(moved.join("nested/daemon.sock").exists());
				let log =
					std::fs::read_to_string(moved.join("nested/daemon.log")).expect("log beside the socket");
				assert!(log.contains("output beside the socket"), "{log:?}");
				assert!(!original.join("nested").exists());
			});
		});
	}

	#[cfg(unix)]
	#[test]
	fn a_running_relative_daemon_dials_with_the_blocking_pool_occupied() {
		use crate::{ApplicationConfig, ApplicationRpc, daemon::tests::TestApp};

		in_launch_test_directory(
			"a_running_relative_daemon_dials_with_the_blocking_pool_occupied",
			|| {
				tokio::runtime::Builder::new_current_thread()
					.max_blocking_threads(1)
					.enable_all()
					.build()
					.unwrap()
					.block_on(async {
						let listener = tokio::net::UnixListener::bind("daemon.sock").expect("test socket");
						let server = tokio::spawn(async move {
							let (io, _) = listener.accept().await.expect("accept the relative dial");
							cotter_rpc::accept_with(
								io,
								std::sync::Arc::new(cotter_rpc::Object::new()),
								TestApp::fingerprint(),
								cotter_rpc::Limits::default(),
							)
							.await
							.expect("finish the handshake");
						});
						let (occupied, wait_for_worker) = oneshot::channel();
						let (release, wait_for_release) = std::sync::mpsc::channel();
						let blocker = tokio::task::spawn_blocking(move || {
							occupied.send(()).unwrap();
							wait_for_release.recv_timeout(Duration::from_secs(5)).unwrap();
						});
						wait_for_worker.await.unwrap();

						let address = Address::unix_socket("daemon.sock").unwrap();
						let link = super::LazyLink::<TestApp>::new(
							ApplicationConfig::new().address(address).start_timeout(Duration::from_secs(2)),
						);
						let result = link.connection().await;
						release.send(()).unwrap();
						blocker.await.unwrap();
						result.expect("a live dial does not need a blocking worker");
						server.await.expect("join the test server");
					});
			},
		);
	}

	#[cfg(unix)]
	#[test]
	fn relative_dial_rejects_a_directory_change_during_the_handshake() {
		use crate::{ApplicationConfig, ApplicationRpc, daemon::tests::TestApp};

		in_launch_test_directory(
			"relative_dial_rejects_a_directory_change_during_the_handshake",
			|| {
				tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
					async {
						let next_directory = std::env::current_dir().unwrap().join("second");
						std::fs::create_dir(&next_directory).unwrap();
						let listener = tokio::net::UnixListener::bind("daemon.sock").expect("test socket");
						let server = tokio::spawn(async move {
							let (io, _) = listener.accept().await.expect("accept the relative dial");
							cotter_rpc::accept_with_policy(io, cotter_rpc::Limits::default(), |peer| {
								assert_eq!(peer, TestApp::fingerprint());
								// The client has sent Hello and is waiting for the reply.
								std::env::set_current_dir(&next_directory).unwrap();
								cotter_rpc::HandshakeResponse::Accept {
									application: peer,
									object: std::sync::Arc::new(cotter_rpc::Object::new()),
									tag: (),
								}
							})
							.await
							.expect("finish the handshake");
						});
						let address = Address::unix_socket("daemon.sock").unwrap();
						let link = super::LazyLink::<TestApp>::new(ApplicationConfig::new().address(address));
						let Err(fault) = link.connection().await else {
							panic!("the original directory has changed");
						};
						assert_eq!(fault.message, super::WORKING_DIRECTORY_CHANGED);
						server.await.expect("join the test server");
					},
				);
			},
		);
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	#[test]
	fn a_queued_relative_launch_rejects_a_working_directory_change() {
		use crate::launch::Launch;

		in_launch_test_directory("a_queued_relative_launch_rejects_a_working_directory_change", || {
			tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
				let next_directory = std::env::current_dir().unwrap().join("second");
				std::fs::create_dir(&next_directory).unwrap();
				let address = Address::unix_socket("daemon.sock").unwrap();
				let destination = relative_launch_destination(&address);
				let mut command = super::prepare_daemon_command(destination.clone()).unwrap();
				command.arg("--list");

				let (entered, wait_for_entry) = oneshot::channel();
				let (release, wait_for_release) = std::sync::mpsc::channel();
				let deadline = Instant::now() + Duration::from_secs(8);
				let mut blocker = Box::pin(Launch::spawn_before(deadline, move |_| {
					entered.send(()).expect("report the occupied spawn lock");
					wait_for_release.recv_timeout(Duration::from_secs(5)).expect("release the spawn lock");
					Err(io::Error::other("test released the spawn lock"))
				}));
				tokio::select! {
					_ = &mut blocker => panic!("the blocker returned before taking the lock"),
					started = wait_for_entry => started.expect("the spawn lock is occupied"),
				}
				let mut spawn = Box::pin(super::spawn_daemon(command, address, deadline));
				assert!(futures_util::poll!(spawn.as_mut()).is_pending());
				std::env::set_current_dir(&next_directory).expect("change directories while queued");
				release.send(()).expect("release the spawn lock");

				let error = spawn.await.err().expect("the child must refuse the new directory");
				assert_eq!(error.to_string(), super::WORKING_DIRECTORY_CHANGED);
				assert!(blocker.await.is_err());
				assert!(!next_directory.join("daemon.sock").exists());
				assert!(!next_directory.join("daemon.log").exists());
			});
		});
	}

	#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
	#[test]
	fn a_retry_opens_the_current_log_after_rotation() {
		const TEST: &str = "a_retry_opens_the_current_log_after_rotation";
		const WRITE_LOG: &str = "COTTER_TEST_WRITE_RETRY_LOG";
		if std::env::var_os(WRITE_LOG).is_some() {
			println!("output from the retry");
			return;
		}
		in_launch_test_directory(TEST, || {
			tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
				let preparation = LaunchPreparation::default();
				let address = Address::unix_socket("daemon.sock").unwrap();
				let destination = relative_launch_destination(&address);
				let (opened, wait_for_open) = oneshot::channel();
				let (release, wait_for_release) = std::sync::mpsc::channel();
				let deadline = Instant::now() + Duration::from_secs(8);
				let mut first = Box::pin(preparation.command(&destination, deadline, move |destination| {
					let command = super::prepare_daemon_command(destination)?;
					opened.send(()).expect("report the open log");
					wait_for_release.recv_timeout(Duration::from_secs(5)).expect("finish preparation");
					Ok(command)
				}));
				tokio::select! {
					biased;
					opened = wait_for_open => opened.expect("first log opened"),
					_ = &mut first => panic!("the first caller must abandon the prepared command"),
				}
				drop(first);
				release.send(()).expect("let the abandoned preparation finish");
				tokio::time::timeout(Duration::from_secs(5), async {
					while preparation.jobs.lock().await.get(&destination).unwrap().is_empty() {
						tokio::task::yield_now().await;
					}
				})
				.await
				.expect("abandoned preparation finished");

				let rotated = destination.log.with_extension("rotated");
				std::fs::write(&destination.log, "old log\n").unwrap();
				std::fs::rename(&destination.log, &rotated).unwrap();
				std::fs::write(&destination.log, "new log\n").unwrap();
				let deadline = Instant::now() + Duration::from_secs(5);
				let mut command = tokio::time::timeout_at(
					deadline,
					preparation.command(&destination, deadline, super::prepare_daemon_command),
				)
				.await
				.expect("the retry finishes under its deadline")
				.expect("prepare the current log");
				command
					.args(["--exact", &format!("link::tests::{TEST}"), "--nocapture"])
					.env(WRITE_LOG, "1");
				assert!(command.status().expect("write to the retry log").success());
				assert!(
					std::fs::read_to_string(&destination.log).unwrap().contains("output from the retry")
				);
				assert_eq!(std::fs::read_to_string(rotated).unwrap(), "old log\n");
			});
		});
	}

	#[test]
	fn endpoint_discovery_works_with_the_blocking_pool_occupied() {
		tokio::runtime::Builder::new_current_thread()
			.enable_time()
			.max_blocking_threads(1)
			.build()
			.expect("test runtime")
			.block_on(async {
				let (occupied, wait_for_worker) = oneshot::channel();
				let (release, wait_for_release) = std::sync::mpsc::channel();
				let blocker = tokio::task::spawn_blocking(move || {
					occupied.send(()).expect("report that the blocking pool is occupied");
					wait_for_release
						.recv_timeout(Duration::from_secs(5))
						.expect("release the blocking worker");
				});
				wait_for_worker.await.expect("the blocking worker has started");

				let discovery = EndpointDiscovery::default();
				let address = Address::named_pipe("lookup-with-busy-pool").unwrap();
				let resolved = discovery
					.resolve(Instant::now() + Duration::from_secs(1), {
						let address = address.clone();
						move || Ok(address)
					})
					.await;
				release.send(()).expect("release the blocking worker");
				blocker.await.expect("join the blocking worker");
				assert_eq!(resolved.expect("discovery has its own worker"), address);
			});
	}

	#[tokio::test]
	async fn endpoint_discovery_times_out_and_reuses_an_in_progress_lookup() {
		let discovery = EndpointDiscovery::default();
		let (started, wait_for_start) = oneshot::channel();
		let (release, wait_for_release) = std::sync::mpsc::channel();
		let first = discovery.resolve(Instant::now() + Duration::from_secs(1), move || {
			started.send(()).expect("report that the lookup has started");
			wait_for_release.recv_timeout(Duration::from_secs(5)).expect("release the blocked lookup");
			Ok(Address::named_pipe("first-lookup").unwrap())
		});
		tokio::pin!(first);
		tokio::select! {
			result = &mut first => panic!("lookup finished before it was released: {result:?}"),
			started = wait_for_start => started.expect("lookup started"),
		}
		let fault = first.await.expect_err("the lookup must obey the deadline");
		assert_eq!(fault.kind, cotter_rpc::FaultKind::Disconnected);
		assert_eq!(fault.message, "timed out resolving the default daemon address");

		let retry = discovery.resolve(Instant::now() + Duration::from_secs(5), || {
			panic!("the retry must reuse the in-progress lookup");
		});
		tokio::pin!(retry);
		assert!(futures_util::poll!(retry.as_mut()).is_pending());
		release.send(()).expect("allow the lookup to finish");
		assert_eq!(retry.await.expect("reused result"), Address::named_pipe("first-lookup").unwrap());

		let next = discovery
			.resolve(Instant::now() + Duration::from_secs(5), || {
				Ok(Address::named_pipe("next-lookup").unwrap())
			})
			.await
			.expect("a new lookup after the first result is consumed");
		assert_eq!(next, Address::named_pipe("next-lookup").unwrap());
	}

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
