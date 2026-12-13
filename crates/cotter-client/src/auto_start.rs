use std::{
	ffi::OsString,
	io,
	path::PathBuf,
	process::{Child, Stdio},
	time::{Duration, Instant},
};

use cotter_core::DAEMON_FLAG;
use cotter_transport::Address;

use crate::{Client, ClientError};

/// How long a client waits for a daemon it started to answer.
const START_TIMEOUT: Duration = Duration::from_secs(10);
/// How long it keeps retrying after the child it started exited, in case another client won the
/// race for the single-instance lock and is still coming up.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// How often it retries while waiting.
const RETRY_DELAY: Duration = Duration::from_millis(20);

/// Whether a client found a server or started one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
	/// A server was already listening; nothing was started.
	AlreadyRunning,
	/// The client started the server itself.
	Started,
}

/// How a client starts a server that is not running.
///
/// The usual case is a single executable that ships both halves, so this is
/// [`AutoStart::current_executable`]: the client re-executes itself with
/// [`DAEMON_FLAG`](cotter_core::DAEMON_FLAG) and the address to serve, and the application's `main`
/// runs its server branch.
#[derive(Debug, Clone)]
pub struct AutoStart {
	executable: PathBuf,
	flag: OsString,
	timeout: Duration,
}

impl AutoStart {
	/// Re-executes the running executable, the case for a single-binary CLI or TUI.
	pub fn current_executable() -> io::Result<Self> {
		Ok(Self {
			executable: std::env::current_exe()?,
			flag: OsString::from(DAEMON_FLAG),
			timeout: START_TIMEOUT,
		})
	}

	/// Starts a different executable, for a front-end that ships the daemon separately.
	pub fn executable(mut self, executable: impl Into<PathBuf>) -> Self {
		self.executable = executable.into();
		self
	}

	/// How long to wait for the daemon to answer before giving up.
	pub fn timeout(mut self, timeout: Duration) -> Self {
		self.timeout = timeout;
		self
	}
}

impl Client {
	/// Connects, starting the application's daemon first if nothing is listening.
	///
	/// A server that is already running is never disturbed: only a connect failure that means
	/// "nothing is there" starts one, so a busy server or a transport error is reported instead. A
	/// daemon that exits before it accepts a connection — because it could not bind, say — is
	/// reported with its exit status and the path of its output, rather than left for the caller
	/// to guess at.
	///
	/// Starting is what makes one executable enough: the binary the caller is running is
	/// re-executed as its own daemon through `auto`, and the caller never has to type a `serve`
	/// command or ship a second program.
	pub fn connect_or_start(
		address: &Address,
		auto: &AutoStart,
	) -> Result<(Self, Origin), ClientError> {
		connect_or_start(address, auto)
	}
}

fn connect_or_start(address: &Address, auto: &AutoStart) -> Result<(Client, Origin), ClientError> {
	match Client::connect(address) {
		Ok(client) => return Ok((client, Origin::AlreadyRunning)),
		Err(ClientError::Io(error)) if is_absent(&error) => {}
		Err(error) => return Err(error),
	}

	let (mut daemon, log) = spawn(auto, address)?;
	let deadline = Instant::now() + auto.timeout;
	// The exit status of the child, and when it was noticed. It may still be that another client
	// won the race for the single-instance lock, so its exit is not immediately fatal.
	let mut exited: Option<(std::process::ExitStatus, Instant)> = None;

	loop {
		match Client::connect(address) {
			Ok(client) => {
				if exited.is_none() {
					reap(daemon);
				}
				return Ok((client, Origin::Started));
			}
			Err(ClientError::Io(error)) if is_absent(&error) => {}
			Err(error) => return Err(error),
		}

		if exited.is_none() {
			if let Ok(Some(status)) = daemon.try_wait() {
				exited = Some((status, Instant::now()));
			}
		}

		if let Some((_, noticed)) = &exited {
			if noticed.elapsed() >= EXIT_GRACE || Instant::now() >= deadline {
				let (status, _) = exited.take().expect("checked above");
				return Err(ClientError::DaemonExited {
					status,
					log,
				});
			}
		} else if Instant::now() >= deadline {
			return Err(ClientError::StartTimeout(auto.timeout));
		}

		std::thread::sleep(RETRY_DELAY);
	}
}

/// Where a daemon started by a client leaves its output.
///
/// Beside the socket on Unix, and in the temporary directory on Windows, where a pipe has no
/// directory of its own. An application can show this path when it reports a daemon failure.
pub fn daemon_log_path(address: &Address) -> PathBuf {
	match address {
		Address::UnixSocket(path) => path.as_path().with_extension("log"),
		Address::NamedPipe(name) => std::env::temp_dir().join(format!("{}.log", name.as_str())),
	}
}

/// Whether a connect failure means "no server here", as opposed to "a server here is unwell".
fn is_absent(error: &io::Error) -> bool {
	// Unix: no socket file at the address, or one with nothing behind it.
	if matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused) {
		return true;
	}

	// Windows: no pipe instance exists yet. `ERROR_PIPE_BUSY` is deliberately not included — a
	// busy server exists, and starting a second one would only fight the single-instance lock.
	error.raw_os_error() == Some(2)
}

/// Starts the daemon, returning the child so its exit can be reported, and where its output went.
fn spawn(auto: &AutoStart, address: &Address) -> Result<(Child, PathBuf), ClientError> {
	let log = daemon_log_path(address);
	if let Some(parent) = log.parent() {
		if !parent.as_os_str().is_empty() {
			std::fs::create_dir_all(parent)?;
		}
	}
	// Append, so a daemon started twice leaves both attempts' output behind.
	let log = std::fs::OpenOptions::new().create(true).append(true).open(&log)?;

	let mut command = std::process::Command::new(&auto.executable);
	command
		.arg(&auto.flag)
		.arg(address.to_string())
		.stdin(Stdio::null())
		.stdout(log.try_clone()?)
		.stderr(log);
	detach(&mut command);
	let child = command.spawn()?;
	Ok((child, daemon_log_path(address)))
}

/// Waits on a daemon in the background, so a process that started one does not leave a zombie
/// behind when the daemon exits first.
fn reap(mut daemon: Child) {
	std::thread::spawn(move || {
		let _ = daemon.wait();
	});
}

#[cfg(unix)]
fn detach(command: &mut std::process::Command) {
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
fn detach(command: &mut std::process::Command) {
	use std::os::windows::process::CommandExt;

	// Detached from the console, with its own process group so Ctrl-C in the client's terminal
	// does not reach it.
	const DETACHED_PROCESS: u32 = 0x0000_0008;
	const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
	command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
}

#[cfg(all(test, unix))]
mod tests {
	use std::{io, path::PathBuf};

	use cotter_transport::Address;

	use super::{daemon_log_path, is_absent};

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
	fn the_log_sits_beside_the_socket() {
		let address = Address::unix_socket("/run/user/1/app/daemon.sock").expect("valid");
		assert_eq!(daemon_log_path(&address), PathBuf::from("/run/user/1/app/daemon.log"));
	}
}
