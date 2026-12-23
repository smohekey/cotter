#![cfg(unix)]

//! Unix domain socket transport for `cotter`.
//!
//! Binds a listener under the address's single-instance lock, dials a listener, and cleans up
//! after a previous server that died without unlinking its socket.
//!
//! Connections are handed over as `futures_io` streams, which is what the transport trait
//! consumes, so nothing above this crate names a tokio IO type.

use std::{
	fs::File,
	io,
	os::unix::{fs::PermissionsExt, net::UnixListener as StdListener},
	path::Path,
};

use cotter_transport::{Address, Connector, Listener, UnixSocketPath};
use fs4::FileExt;
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

/// A bound Unix socket, and the lock that makes the address ours.
pub struct SocketListener {
	std: Option<StdListener>,
	converted: Option<tokio::net::UnixListener>,
	_lock: InstanceLock,
}

impl Listener for SocketListener {
	type Connection = Compat<tokio::net::UnixStream>;

	fn prepare(&mut self) -> io::Result<()> {
		if self.converted.is_none() {
			let std =
				self.std.take().ok_or_else(|| io::Error::other("this listener has already failed"))?;
			std.set_nonblocking(true)?;
			self.converted = Some(tokio::net::UnixListener::from_std(std)?);
		}
		Ok(())
	}

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		self.prepare()?;
		let listener = self.converted.as_ref().expect("prepared above");
		let (stream, _) = listener.accept().await?;
		Ok(stream.compat())
	}
}

/// Dials Unix socket addresses.
pub struct UnixSockets;

impl Connector for UnixSockets {
	type Connection = Compat<tokio::net::UnixStream>;

	async fn connect(address: &Address) -> io::Result<Self::Connection> {
		let path = match address {
			Address::UnixSocket(path) => path.as_path(),
			Address::NamedPipe(_) => return Err(wrong_address()),
		};
		Ok(tokio::net::UnixStream::connect(path).await?.compat())
	}
}

/// Dials `address` over a Unix socket.
///
/// The concrete connection type stays private: callers get the `futures_io` traits the transport
/// trait promises, not tokio's compatibility wrapper.
pub async fn connect(
	address: &Address,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	<UnixSockets as Connector>::connect(address).await
}

/// A held single-instance lock.
///
/// The lock is an advisory lock on `<socket>.lock`, held for as long as this value lives. A second
/// server that tries to bind the same address fails before touching the socket, so two instances
/// cannot fight over one name.
struct InstanceLock {
	file: File,
}

impl InstanceLock {
	fn acquire(socket_path: &Path) -> io::Result<Self> {
		let path = socket_path.with_extension("lock");
		let file = File::options().create(true).write(true).truncate(false).open(&path)?;

		match FileExt::try_lock(&file) {
			Ok(()) => Ok(Self {
				file,
			}),
			Err(_) => Err(io::Error::new(
				io::ErrorKind::WouldBlock,
				format!("another cotter server holds {}", path.display()),
			)),
		}
	}
}

impl Drop for InstanceLock {
	fn drop(&mut self) {
		// Release the advisory lock even when a concurrent fork transiently holds the file.
		let _ = FileExt::unlock(&self.file);
	}
}

/// Binds a listener while holding the address's single-instance lock.
///
/// Locking is the default because binding removes any socket file already at the address, and doing
/// that without the lock lets two servers clobber each other.
pub fn bind(address: &Address) -> io::Result<SocketListener> {
	let lock = InstanceLock::acquire(socket_path(address)?.as_path())?;
	SocketListener::new(socket_path(address)?, lock)
}

mod endpoint;

/// Resolves a private per-application Unix socket.
///
/// Uses a trusted private runtime directory, or a private directory in the effective account's
/// home. The default home directory name is `.cotter-<app>`, with socket, lock, and log names
/// derived from the system hostname.
pub fn default_address(app: &str) -> io::Result<Address> {
	application_address(app, None)
}

/// Resolves a private Unix socket with an optional account-home directory override.
///
/// The override is one directory name relative to the account home. A trusted runtime directory
/// takes precedence. Hosts sharing an account home need distinct system hostnames.
pub fn application_address(app: &str, home_directory: Option<&str>) -> io::Result<Address> {
	endpoint::address(app, home_directory)
}

#[doc(hidden)]
pub use endpoint::{
	EndpointMode, RuntimeEndpoint, home_application_address, read_only_runtime_home_address,
	runtime_allows_home_fallback, runtime_application_address,
};

impl SocketListener {
	fn new(address: &UnixSocketPath, lock: InstanceLock) -> io::Result<Self> {
		let path = address.as_path();
		remove_stale_socket(path)?;

		let std = StdListener::bind(path)?;
		// The socket is the daemon's front door: keep it to its owner even when the address lives
		// in a shared temporary directory.
		std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;

		Ok(Self {
			std: Some(std),
			converted: None,
			_lock: lock,
		})
	}
}

fn socket_path(address: &Address) -> io::Result<&UnixSocketPath> {
	match address {
		Address::UnixSocket(path) => Ok(path),
		Address::NamedPipe(_) => Err(wrong_address()),
	}
}

fn wrong_address() -> io::Error {
	io::Error::new(
		io::ErrorKind::InvalidInput,
		"a Unix socket transport cannot dial a named-pipe address",
	)
}

/// Removes a leftover socket file, refusing to touch anything that is not a socket.
fn remove_stale_socket(path: &Path) -> io::Result<()> {
	use std::os::unix::fs::FileTypeExt;

	match std::fs::symlink_metadata(path) {
		Ok(metadata) if metadata.file_type().is_socket() => std::fs::remove_file(path),
		// Somebody else's file at our name: let `bind` fail and say so, rather than deleting a
		// user's data on startup.
		Ok(_) => Ok(()),
		Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
		Err(error) => Err(error),
	}
}

#[cfg(test)]
mod tests {
	use std::{
		os::unix::fs::{FileTypeExt, PermissionsExt},
		path::PathBuf,
	};

	use cotter_transport::{Address, Listener, UnixSocketPath};

	use super::{InstanceLock, bind, connect};

	fn temp_path(name: &str) -> PathBuf {
		let dir = std::env::temp_dir().join(format!("cotter-transport-unix-{}", std::process::id()));
		std::fs::create_dir_all(&dir).expect("temp dir");
		dir.join(name)
	}

	fn socket(name: &str) -> UnixSocketPath {
		UnixSocketPath::new(temp_path(name)).expect("valid path")
	}

	#[tokio::test]
	async fn binds_and_dials() {
		let path = socket("round-trip.sock");
		let bound = bind(&Address::from(path.clone())).expect("bind");
		let _listener = bound;
		let _stream = connect(&Address::from(path)).await.expect("connect");
	}

	#[tokio::test]
	async fn accepts_a_connection() {
		let path = socket("accept.sock");
		let mut listener = bind(&Address::from(path.clone())).expect("bind");
		let _stream = connect(&Address::from(path)).await.expect("connect");
		let accepted = listener.accept().await.expect("accept");
		let _ = accepted;
	}

	#[tokio::test]
	async fn preparing_a_listener_twice_preserves_queued_connections() {
		let address = Address::from(socket("prepare-twice.sock"));
		let mut listener = bind(&address).expect("bind");
		let _client = connect(&address).await.expect("queue a connection");

		listener.prepare().expect("register listener");
		assert!(listener.converted.is_some(), "prepare registered the socket");
		listener.prepare().expect("prepare is idempotent");
		let _accepted = listener.accept().await.expect("accept queued connection");
	}

	#[test]
	fn prepare_reports_registration_failure() {
		let address = Address::from(socket("prepare-failure.sock"));
		let mut listener = bind(&address).expect("bind outside a runtime");
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let handle = runtime.handle().clone();
		drop(runtime);
		let _enter = handle.enter();

		listener.prepare().expect_err("the reactor has shut down");
		drop(listener);
		let _replacement = bind(&address).expect("a failed listener releases its claim on drop");
	}

	#[tokio::test]
	async fn rebinds_over_a_socket_left_by_a_dead_server() {
		let path = socket("stale.sock");
		let listener = bind(&Address::from(path.clone())).expect("first bind");
		drop(listener);
		assert!(path.as_path().exists());

		// The file is still there; a second bind must succeed anyway.
		let _listener = bind(&Address::from(path.clone())).expect("second bind over a stale socket");
	}

	#[tokio::test]
	async fn refuses_to_delete_a_regular_file() {
		let path = socket("not-a-socket");
		std::fs::write(path.as_path(), b"data").expect("write file");

		assert!(bind(&Address::from(path.clone())).is_err());
		assert!(!path.as_path().symlink_metadata().expect("still there").file_type().is_socket());
		assert_eq!(std::fs::read(path.as_path()).expect("read"), b"data");
	}

	#[test]
	fn a_second_bind_is_refused() {
		let path = socket("exclusive.sock");
		let _first = bind(&Address::from(path.clone())).expect("first bind");

		let error = match bind(&Address::from(path.clone())) {
			Ok(_) => panic!("a second instance must not take the address"),
			Err(error) => error,
		};
		assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");
	}

	#[test]
	fn dropping_the_lock_releases_it_with_an_inherited_file_reference() {
		let path = socket("inherited-lock.sock");
		let lock = InstanceLock::acquire(path.as_path()).expect("lock");
		let inherited = lock.file.try_clone().expect("duplicate lock file");
		drop(lock);
		let _new_owner = InstanceLock::acquire(path.as_path()).expect("lock released");
		drop(inherited);
	}

	#[test]
	fn the_socket_is_owner_only() {
		let path = socket("perm.sock");
		let _bound = bind(&Address::from(path.clone())).expect("bind");
		let mode = std::fs::metadata(path.as_path()).expect("metadata").permissions().mode();
		assert_eq!(mode & 0o777, 0o600);
	}

	#[test]
	fn lock_path_is_beside_the_socket() {
		let path = socket("lock.sock");
		let listener = bind(&Address::from(path.clone())).expect("bind");
		// The lock's lifetime is the listener's, so dropping the listener frees the address.
		drop(listener);
		assert!(temp_path("lock.lock").exists());
	}

	#[test]
	fn a_unix_transport_refuses_a_pipe_address() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let address = Address::named_pipe("cotter").expect("valid name");
		let error = match runtime.block_on(connect(&address)) {
			Ok(_) => panic!("a named-pipe address is not dialable over a Unix socket"),
			Err(error) => error,
		};
		assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
	}

	#[test]
	fn binding_a_listener_does_not_require_a_runtime() {
		// Binding is deliberately runtime-free: the socket and its lock exist before any reactor.
		let path = socket("lazy.sock");
		let listener = bind(&Address::from(path.clone())).expect("bind");
		assert!(path.as_path().exists());
		drop(listener);
	}
}
