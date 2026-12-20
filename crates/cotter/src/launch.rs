//! Transfers a newly launched process from client supervision to daemon ownership.

use std::{
	io,
	process::{Child, Command, ExitStatus, Stdio},
	sync::{
		Arc,
		atomic::{AtomicU8, Ordering},
	},
	time::Duration,
};

use cotter_transport::Address;
#[cfg(windows)]
use cotter_transport::Listener as _;
#[cfg(windows)]
use cotter_transport_local::Listener;
use tokio::{
	io::{AsyncReadExt as _, AsyncWriteExt as _},
	task::JoinHandle,
	time::Instant,
};
#[cfg(windows)]
use tokio_util::compat::FuturesAsyncReadCompatExt as _;

const MARKER_PREFIX: &str = "cotter-launch-v1\n";
#[cfg(unix)]
const HANDOFF_STDIN: &str = "stdin";
#[cfg(unix)]
const CLAIM: u8 = 2;
const PERMISSION: u8 = 1;
const WAITING: u8 = 0;
const GRANTED: u8 = 1;
const CANCELLED: u8 = 2;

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
		use std::{os::fd::OwnedFd, os::unix::net::UnixStream};

		let (parent, child) = UnixStream::pair()?;
		parent.set_nonblocking(true)?;
		let stream = tokio::net::UnixStream::from_std(parent)?;
		command
			.stdin(Stdio::from(OwnedFd::from(child)))
			.env(crate::DAEMON_ENV_VAR, format!("{MARKER_PREFIX}{HANDOFF_STDIN}\n{address}"));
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
		command
			.stdin(Stdio::null())
			.env(crate::DAEMON_ENV_VAR, format!("{MARKER_PREFIX}{address}\n{endpoint}"));
		Ok(Self {
			listener,
		})
	}

	pub(crate) fn supervise(mut self, child: Child, deadline: Instant) -> SpawnedChild {
		let state = Arc::new(AtomicU8::new(WAITING));
		let handoff = {
			let state = state.clone();
			tokio::spawn(async move {
				let Ok(Ok(mut stream)) = tokio::time::timeout_at(deadline, self.wait_for_claim()).await
				else {
					return;
				};
				// Commit before giving the daemon permission to serve. Drop races this
				// transition and only terminates a process that never received permission.
				if Instant::now() < deadline
					&& state.compare_exchange(WAITING, GRANTED, Ordering::AcqRel, Ordering::Acquire).is_ok()
				{
					let _ = tokio::time::timeout(Duration::from_secs(1), async {
						stream.write_u8(PERMISSION).await?;
						// Keep the pipe open until the child reads its permission.
						stream.read_u8().await
					})
					.await;
				}
			})
		};
		SpawnedChild {
			child: Some(child),
			state,
			handoff,
		}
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

/// The marker also accepts a plain address for an explicitly started daemon.
pub(crate) fn parse_marker(text: &str) -> io::Result<(&str, Option<&str>)> {
	match text.strip_prefix(MARKER_PREFIX) {
		Some(managed) => {
			let (handoff, address) =
				managed.split_once('\n').filter(|(handoff, _)| !handoff.is_empty()).ok_or_else(|| {
					io::Error::new(io::ErrorKind::InvalidInput, "missing daemon startup channel")
				})?;
			Ok((address, Some(handoff)))
		}
		None => Ok((text, None)),
	}
}

pub(crate) async fn confirm_claim(handoff: &str) -> io::Result<()> {
	#[cfg(unix)]
	let mut stream = {
		use std::{fs::File, os::fd::AsFd as _, os::unix::net::UnixStream};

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
	// The foreground process committed the handoff before sending permission.
	let _ = stream.write_u8(PERMISSION).await;
	Ok(())
}

pub(crate) struct SpawnedChild {
	child: Option<Child>,
	state: Arc<AtomicU8>,
	handoff: JoinHandle<()>,
}

impl SpawnedChild {
	pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
		self.child.as_mut().expect("supervised child").try_wait()
	}
}

impl Drop for SpawnedChild {
	fn drop(&mut self) {
		let Some(mut child) = self.child.take() else {
			return;
		};
		let cancelled =
			self.state.compare_exchange(WAITING, CANCELLED, Ordering::AcqRel, Ordering::Acquire).is_ok();
		if cancelled {
			self.handoff.abort();
		}
		if matches!(child.try_wait(), Ok(Some(_))) {
			return;
		}
		if cancelled {
			let _ = child.kill();
		}
		let _ = std::thread::Builder::new().name("cotter-daemon-reaper".to_owned()).spawn(move || {
			let _ = child.wait();
		});
	}
}

#[cfg(all(test, unix))]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_dropped_spawn_guard_reaps_a_claimed_child_after_it_exits() {
		let mut child = Command::new("sh")
			.args(["-c", "read line"])
			.stdin(Stdio::piped())
			.spawn()
			.expect("spawn child waiting for input");
		let pid = child.id();
		let stdin = child.stdin.take().expect("piped stdin");
		let (stream, mut claimant) = tokio::net::UnixStream::pair().expect("launch channel");
		let child = Launch {
			stream,
		}
		.supervise(child, Instant::now() + Duration::from_secs(5));
		claimant.write_u8(CLAIM).await.expect("claim");
		assert_eq!(claimant.read_u8().await.expect("permission"), PERMISSION);
		claimant.write_u8(PERMISSION).await.expect("acknowledge permission");
		drop(child);

		let exists = || {
			Command::new("kill")
				.arg("-0")
				.arg(pid.to_string())
				.stderr(Stdio::null())
				.status()
				.expect("kill -0")
				.success()
		};
		assert!(exists(), "the child should still be waiting for input");
		drop(stdin);
		let deadline = Instant::now() + Duration::from_secs(5);
		while exists() {
			assert!(Instant::now() < deadline, "the child should be reaped after EOF");
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}
}
