//! Transfers a newly launched process from client supervision to daemon ownership.

use std::{
	ffi::OsString,
	fmt::Display,
	future::poll_fn,
	io,
	pin::Pin,
	process::{Child, Command, ExitStatus, Stdio},
	sync::{Arc, Mutex, mpsc},
	task::{Poll, ready},
	time::Duration,
};

use cotter_transport::Address;
#[cfg(windows)]
use cotter_transport::Listener as _;
#[cfg(windows)]
use cotter_transport_local::Listener;
use tokio::{
	io::{AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
	sync::oneshot,
	task::JoinHandle,
	time::Instant,
};
#[cfg(windows)]
use tokio_util::compat::FuturesAsyncReadCompatExt as _;

const LAUNCH_ENV_VAR: &str = "COTTER_DAEMON_LAUNCH";
const MARKER_PREFIX: &str = "cotter-launch-v1\n";
#[cfg(unix)]
const HANDOFF_STDIN: &str = "stdin";
#[cfg(unix)]
const CLAIM: u8 = 2;
const PERMISSION: u8 = 1;

#[derive(Debug, PartialEq, Eq)]
enum HandoffState {
	Waiting,
	Granted,
	Cancelled,
}

// Darwin's fork/exec status pipe can leak into a concurrent launch before it is marked
// close-on-exec. This also serializes the Unix socket pair and Windows standard-handle changes.
static DAEMON_SPAWN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A private startup channel for one launched child.
pub(crate) struct Launch {
	#[cfg(unix)]
	stream: tokio::net::UnixStream,
	#[cfg(windows)]
	listener: Listener,
}

impl Launch {
	#[cfg(unix)]
	pub(crate) fn prepare(command: &mut Command, address: &Address) -> io::Result<Self> {
		use std::os::{fd::OwnedFd, unix::net::UnixStream};

		let (parent, child) = UnixStream::pair()?;
		parent.set_nonblocking(true)?;
		let stream = tokio::net::UnixStream::from_std(parent)?;
		command.stdin(Stdio::from(OwnedFd::from(child)));
		mark_launch(command, HANDOFF_STDIN, address);
		Ok(Self {
			stream,
		})
	}

	#[cfg(windows)]
	pub(crate) fn prepare(command: &mut Command, endpoint: &Address) -> io::Result<Self> {
		let mut random = [0; 16];
		getrandom::fill(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
		let address = cotter_transport_local::application_address(
			&format!("cotter-launch-{:032x}", u128::from_le_bytes(random)),
			None,
		)?;
		let mut listener = cotter_transport_local::claim_application(&address)?;
		listener.prepare()?;
		command.stdin(Stdio::null());
		mark_launch(command, address, endpoint);
		Ok(Self {
			listener,
		})
	}

	/// Transfers a guarded child from the blocking launcher before permitting it to serve.
	pub(crate) async fn spawn_before(
		deadline: Instant,
		spawn: impl FnOnce(&dyn Fn() -> bool) -> io::Result<(Self, SpawnedChild)> + Send + 'static,
	) -> io::Result<SpawnedChild> {
		let lock = tokio::time::timeout_at(deadline, DAEMON_SPAWN_LOCK.lock())
			.await
			.map_err(|_| launch_timed_out())?;
		if Instant::now() >= deadline {
			return Err(launch_timed_out());
		}
		let runtime = tokio::runtime::Handle::current();
		let (send, receive) = oneshot::channel();
		// Keep the lock with the active spawn until the OS returns, even if the client leaves.
		std::thread::Builder::new()
			.name("cotter-daemon-launcher".to_owned())
			.spawn(move || {
				let _runtime = runtime.enter();
				let active = || !send.is_closed() && Instant::now() < deadline;
				if active() {
					let result = spawn(&active);
					drop(lock);
					// A closed receiver drops the guarded child here, even if spawn finished late.
					let _ = send.send(result);
				}
			})
			.map_err(|error| {
				io::Error::new(error.kind(), format!("could not start the daemon launcher: {error}"))
			})?;
		let result = tokio::time::timeout_at(deadline, receive).await;
		if Instant::now() >= deadline {
			return Err(launch_timed_out());
		}
		let (launch, mut child) = result
			.map_err(|_| launch_timed_out())?
			.map_err(|_| io::Error::other("the daemon launch job stopped"))??;
		child.handoff = Some(launch.handoff(deadline, child.state.clone()));
		Ok(child)
	}

	pub(crate) fn spawn(
		self,
		command: Command,
		active: impl FnOnce() -> bool,
	) -> io::Result<(Self, SpawnedChild)> {
		self.spawn_with_reaper(command, active, reserve_reaper)
	}

	fn spawn_with_reaper(
		self,
		mut command: Command,
		active: impl FnOnce() -> bool,
		reserve: impl FnOnce() -> io::Result<mpsc::SyncSender<Child>>,
	) -> io::Result<(Self, SpawnedChild)> {
		let reaper = reserve().map_err(|error| {
			io::Error::new(error.kind(), format!("could not start the daemon reaper: {error}"))
		})?;
		if !active() {
			return Err(launch_timed_out());
		}
		let child = command.spawn()?;
		// Close the parent's copy of the child's end of the Unix socket pair.
		drop(command);
		Ok((self, SpawnedChild::new(child, reaper)))
	}

	fn handoff(mut self, deadline: Instant, state: Arc<Mutex<HandoffState>>) -> JoinHandle<()> {
		tokio::spawn(async move {
			let Ok(Ok(mut stream)) = tokio::time::timeout_at(deadline, self.wait_for_claim()).await
			else {
				return;
			};
			if send_permission(&mut stream, deadline, &state).await.is_ok() {
				// Keep the pipe open until the child reads the committed permission.
				let _ = tokio::time::timeout(Duration::from_secs(1), stream.read_u8()).await;
			}
		})
	}

	#[cfg(unix)]
	async fn wait_for_claim(
		&mut self,
	) -> io::Result<impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + use<'_>> {
		if self.stream.read_u8().await? != CLAIM {
			return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid daemon launch claim"));
		}
		Ok(&mut self.stream)
	}

	#[cfg(windows)]
	async fn wait_for_claim(
		&mut self,
	) -> io::Result<impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + use<>> {
		Ok(self.listener.accept().await?.compat())
	}
}

async fn send_permission(
	stream: &mut (impl AsyncWrite + Unpin),
	deadline: Instant,
	state: &Mutex<HandoffState>,
) -> io::Result<()> {
	tokio::time::timeout_at(
		deadline,
		poll_fn(|cx| {
			// Serialize the nonblocking write and commitment with cancellation. A
			// pending write leaves the child supervised and releases the lock.
			let mut state = state.lock().unwrap();
			if Instant::now() >= deadline {
				return Poll::Ready(Err(launch_timed_out()));
			}
			if *state != HandoffState::Waiting {
				return Poll::Ready(Err(io::Error::new(
					io::ErrorKind::Interrupted,
					"the daemon launch was cancelled",
				)));
			}
			let written = ready!(Pin::new(&mut *stream).poll_write(cx, &[PERMISSION]))?;
			if written == 0 {
				return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
			}
			*state = HandoffState::Granted;
			Poll::Ready(Ok(()))
		}),
	)
	.await
	.map_err(|_| launch_timed_out())?
}

fn launch_timed_out() -> io::Error {
	io::Error::new(io::ErrorKind::TimedOut, "the daemon launch deadline expired")
}

fn reserve_reaper() -> io::Result<mpsc::SyncSender<Child>> {
	let (send, receive) = mpsc::sync_channel::<Child>(1);
	std::thread::Builder::new().name("cotter-daemon-reaper".to_owned()).spawn(move || {
		if let Ok(mut child) = receive.recv() {
			let _ = child.wait();
		}
	})?;
	Ok(send)
}

fn mark_launch(command: &mut Command, handoff: impl Display, endpoint: &Address) {
	command
		.env(crate::DAEMON_ENV_VAR, "")
		.env(LAUNCH_ENV_VAR, format!("{MARKER_PREFIX}{handoff}\n{endpoint}"));
}

/// Reads private launch data only when the daemon role marker is empty.
pub(crate) fn daemon_endpoint(raw: OsString) -> Result<(Address, Option<String>), String> {
	let text =
		raw.into_string().map_err(|_| "the COTTER_DAEMON address is not valid UTF-8".to_owned())?;
	let managed = text
		.is_empty()
		.then(|| std::env::var(LAUNCH_ENV_VAR))
		.transpose()
		.map_err(|error| format!("could not read {LAUNCH_ENV_VAR}: {error}"))?;
	let (address, handoff) = match managed.as_deref() {
		Some(managed) => {
			let (handoff, address) = managed
				.strip_prefix(MARKER_PREFIX)
				.and_then(|managed| managed.split_once('\n'))
				.filter(|(handoff, _)| !handoff.is_empty())
				.ok_or_else(|| format!("invalid {LAUNCH_ENV_VAR}: missing daemon startup channel"))?;
			(address, Some(handoff.to_owned()))
		}
		None => (text.as_str(), None),
	};
	let address = cotter_transport_local::parse_address(address)
		.map_err(|error| format!("invalid daemon address {address:?}: {error}"))?;
	Ok((address, handoff))
}

pub(crate) async fn confirm_claim(handoff: &str) -> io::Result<()> {
	#[cfg(unix)]
	let mut stream = {
		use std::{
			fs::File,
			os::{fd::AsFd as _, unix::net::UnixStream},
		};

		if handoff != HANDOFF_STDIN {
			return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid Unix daemon handoff"));
		}
		let inherited = std::io::stdin().as_fd().try_clone_to_owned()?;
		rustix::stdio::dup2_stdin(File::open("/dev/null")?)?;
		let stream = UnixStream::from(inherited);
		stream.peer_addr()?;
		stream.set_nonblocking(true)?;
		let mut stream = tokio::net::UnixStream::from_std(stream)?;
		stream.write_u8(CLAIM).await?;
		stream
	};
	#[cfg(windows)]
	let mut stream = {
		let address = cotter_transport_local::parse_address(handoff)?;
		cotter_transport_local::connect_application(&address).await?.compat()
	};
	if stream.read_u8().await? != PERMISSION {
		return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid daemon launch permission"));
	}
	// The foreground process keeps the channel open until it receives this acknowledgement.
	let _ = stream.write_u8(PERMISSION).await;
	Ok(())
}

pub(crate) struct SpawnedChild {
	child: Option<Child>,
	state: Arc<Mutex<HandoffState>>,
	handoff: Option<JoinHandle<()>>,
	reaper: mpsc::SyncSender<Child>,
}

impl SpawnedChild {
	fn new(child: Child, reaper: mpsc::SyncSender<Child>) -> Self {
		Self {
			child: Some(child),
			state: Arc::new(Mutex::new(HandoffState::Waiting)),
			handoff: None,
			reaper,
		}
	}

	pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
		self.child.as_mut().expect("supervised child").try_wait()
	}
}

impl Drop for SpawnedChild {
	fn drop(&mut self) {
		let Some(mut child) = self.child.take() else {
			return;
		};
		let cancelled = {
			let mut state = self.state.lock().unwrap();
			if *state == HandoffState::Waiting {
				*state = HandoffState::Cancelled;
				true
			} else {
				false
			}
		};
		if cancelled {
			if let Some(handoff) = &self.handoff {
				handoff.abort();
			}
		}
		if matches!(child.try_wait(), Ok(Some(_))) {
			return;
		}
		let killed = cancelled && child.kill().is_ok();
		// The reserved thread waits for this single handoff. If it disconnects unexpectedly,
		// only a child already sent a kill can be waited on here.
		if let Err(mut error) = self.reaper.send(child) {
			if killed {
				let _ = error.0.wait();
			}
		}
	}
}

#[cfg(all(test, unix))]
mod tests {
	use std::sync::atomic::{AtomicU8, Ordering};

	use super::*;

	#[tokio::test(start_paused = true)]
	async fn a_pending_permission_cannot_be_sent_after_the_deadline() {
		let (mut stream, mut child) = tokio::io::duplex(1);
		stream.write_u8(0).await.expect("fill the write buffer");
		let state = Mutex::new(HandoffState::Waiting);
		let deadline = Instant::now() + Duration::from_secs(1);
		let mut permission = Box::pin(send_permission(&mut stream, deadline, &state));
		assert!(futures_util::poll!(permission.as_mut()).is_pending());
		assert_eq!(*state.lock().unwrap(), HandoffState::Waiting);

		tokio::time::advance(Duration::from_secs(1)).await;
		assert_eq!(child.read_u8().await.expect("free the write buffer"), 0);
		let error = permission.as_mut().await.expect_err("permission write must time out");
		assert_eq!(error.kind(), io::ErrorKind::TimedOut);
		assert_eq!(*state.lock().unwrap(), HandoffState::Waiting);
		drop(permission);
		drop(stream);
		assert_eq!(child.read_u8().await.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
	}

	#[tokio::test]
	async fn a_launch_requires_a_reaper_before_spawning() {
		let mut command = Command::new("");
		let address = Address::unix_socket("reaper-failure.sock").unwrap();
		let launch = Launch::prepare(&mut command, &address).expect("prepare launch");
		let error = launch
			.spawn_with_reaper(command, || true, || Err(io::Error::other("reaper thread unavailable")))
			.err()
			.expect("reaper reservation failed before trying to spawn the invalid command");
		assert_eq!(error.to_string(), "could not start the daemon reaper: reaper thread unavailable");
	}

	fn child_exists(pid: u32) -> bool {
		Command::new("kill")
			.arg("-0")
			.arg(pid.to_string())
			.stderr(Stdio::null())
			.status()
			.expect("kill -0")
			.success()
	}

	async fn wait_for_reap(pid: u32) {
		let deadline = Instant::now() + Duration::from_secs(5);
		while child_exists(pid) {
			assert!(Instant::now() < deadline, "the child should be reaped");
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}

	#[test]
	fn queued_launches_leave_blocking_workers_free_and_a_late_child_is_reaped() {
		tokio::runtime::Builder::new_current_thread()
			.max_blocking_threads(2)
			.enable_all()
			.build()
			.expect("client runtime")
			.block_on(check_queued_launches_and_late_child());
	}

	async fn check_queued_launches_and_late_child() {
		let (started, wait_for_start) = oneshot::channel();
		let (spawned, wait_for_child) = oneshot::channel();
		let (release, wait_for_release) = mpsc::channel();
		let (stream, mut claimant) = tokio::net::UnixStream::pair().expect("launch channel");
		let launch = Launch::spawn_before(Instant::now() + Duration::from_secs(3), move |active| {
			assert!(active());
			started.send(()).expect("spawn started");
			wait_for_release.recv_timeout(Duration::from_secs(8)).expect("release the spawn");
			// Simulate an OS spawn call that was already in progress when the deadline passed.
			let mut command = Command::new("sh");
			command.args(["-c", "read line"]).stdin(Stdio::piped());
			let (launch, mut child) = Launch {
				stream,
			}
			.spawn(command, || true)?;
			let process = child.child.as_mut().expect("spawned child");
			let stdin = process.stdin.take().expect("piped stdin");
			spawned.send((process.id(), stdin)).expect("report the spawned child");
			Ok((launch, child))
		});
		tokio::pin!(launch);
		tokio::select! {
			_ = &mut launch => panic!("the launch completed while spawn was blocked"),
			started = wait_for_start => started.expect("spawn started"),
		}

		let started_waiters = Arc::new(AtomicU8::new(0));
		let waiter = |timeout| {
			let started_waiters = started_waiters.clone();
			Launch::spawn_before(Instant::now() + timeout, move |_| {
				started_waiters.fetch_add(1, Ordering::Relaxed);
				Err(io::Error::other("a queued launcher started unexpectedly"))
			})
		};
		let mut cancelled = Box::pin(waiter(Duration::from_secs(7)));
		let mut expired = Box::pin(waiter(Duration::from_secs(2)));
		assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
		assert!(futures_util::poll!(expired.as_mut()).is_pending());
		tokio::time::timeout(Duration::from_secs(1), tokio::task::spawn_blocking(|| ()))
			.await
			.expect("queued launchers leave a blocking thread free")
			.expect("blocking job completed");
		drop(cancelled);
		let error = expired.await.err().expect("the queued launch must time out");
		assert_eq!(error.kind(), io::ErrorKind::TimedOut);

		claimant.write_u8(CLAIM).await.expect("claim");
		let error = launch.await.err().expect("the launch must stop waiting at the deadline");
		assert_eq!(error.kind(), io::ErrorKind::TimedOut);

		release.send(()).expect("allow the OS spawn to finish");
		let (pid, _stdin) = wait_for_child.await.expect("child spawned after timeout");
		let permission = tokio::time::timeout(Duration::from_secs(5), claimant.read_u8())
			.await
			.expect("the handoff must close");
		assert!(permission.is_err(), "no permission after the deadline");
		wait_for_reap(pid).await;
		assert_eq!(started_waiters.load(Ordering::Relaxed), 0);
	}

	#[tokio::test]
	async fn a_dropped_spawn_guard_reaps_a_claimed_child_after_it_exits() {
		let reaper = reserve_reaper().expect("reserve reaper");
		let mut child = Command::new("sh")
			.args(["-c", "read line"])
			.stdin(Stdio::piped())
			.spawn()
			.expect("spawn child waiting for input");
		let pid = child.id();
		let stdin = child.stdin.take().expect("piped stdin");
		let (stream, mut claimant) = tokio::net::UnixStream::pair().expect("launch channel");
		let mut child = SpawnedChild::new(child, reaper);
		child.handoff = Some(
			Launch {
				stream,
			}
			.handoff(Instant::now() + Duration::from_secs(5), child.state.clone()),
		);
		claimant.write_u8(CLAIM).await.expect("claim");
		assert_eq!(claimant.read_u8().await.expect("permission"), PERMISSION);
		claimant.write_u8(PERMISSION).await.expect("acknowledge permission");
		drop(child);

		assert!(child_exists(pid), "the child should still be waiting for input");
		drop(stdin);
		wait_for_reap(pid).await;
	}
}
