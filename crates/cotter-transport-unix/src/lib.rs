#![cfg(unix)]

//! Unix domain socket transport for `cotter`.
//!
//! Binds a listener under the address's single-instance lock, dials a listener, and cleans up
//! after a previous server that died without unlinking its socket.
//!
//! Connections are handed over as `futures_io` streams, which is what the transport trait and
//! `capnp-rpc` consume, so nothing above this crate names a tokio IO type.

use std::{
	fs::File,
	io,
	os::unix::{fs::PermissionsExt, net::UnixListener as StdListener},
	path::{Path, PathBuf},
};

use cotter_transport::{Address, Connector, Listener, UnixSocketPath};
use fs4::FileExt;
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

/// A bound Unix socket, and the lock that makes the address ours.
pub struct SocketListener {
	std: Option<StdListener>,
	converted: Option<tokio::net::UnixListener>,
	_lock: Option<InstanceLock>,
}

impl Listener for SocketListener {
	type Connection = Compat<tokio::net::UnixStream>;

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		if self.converted.is_none() {
			let std =
				self.std.take().ok_or_else(|| io::Error::other("this listener has already failed"))?;
			std.set_nonblocking(true)?;
			self.converted = Some(tokio::net::UnixListener::from_std(std)?);
		}

		let Some(listener) = self.converted.as_ref() else {
			return Err(io::Error::other("this listener has already failed"));
		};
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
pub struct InstanceLock {
	_file: File,
	path: PathBuf,
}

impl InstanceLock {
	/// The lock file this instance holds.
	pub fn path(&self) -> &Path {
		&self.path
	}

	fn acquire(socket_path: &Path) -> io::Result<Self> {
		let path = socket_path.with_extension("lock");
		let file = File::options().create(true).write(true).truncate(false).open(&path)?;

		match FileExt::try_lock(&file) {
			Ok(()) => Ok(Self {
				_file: file,
				path,
			}),
			Err(_) => Err(io::Error::new(
				io::ErrorKind::WouldBlock,
				format!("another cotter server holds {}", path.display()),
			)),
		}
	}
}

/// Binds a listener while holding the address's single-instance lock.
///
/// Locking is the default because binding removes any socket file already at the address, and doing
/// that without the lock lets two servers clobber each other.
pub fn bind(address: &Address) -> io::Result<SocketListener> {
	let lock = InstanceLock::acquire(socket_path(address)?.as_path())?;
	SocketListener::new(socket_path(address)?, Some(lock))
}

/// Binds a listener without taking the instance lock.
///
/// For tests, or for a caller that already holds the lock. Binding removes a socket file left
/// behind by a previous run, which is only safe when no other server can be starting or running on
/// the same address.
pub fn bind_unlocked(address: &Address) -> io::Result<SocketListener> {
	SocketListener::new(socket_path(address)?, None)
}

/// The address an application should use when the caller has no opinion.
///
/// Prefers `XDG_RUNTIME_DIR`, which is per-user and private to the session, and falls back to the
/// temporary directory. The socket lives inside a per-application directory created `0700`, so it
/// is unreachable to other local users from the moment it exists — the `0600` [`bind`] applies is
/// then belt-and-braces rather than the only thing standing between them and a connection.
///
/// An address that does not fit the platform's socket path limit, or a name that is empty or
/// contains a separator, is rejected here rather than failing later at `bind`.
pub fn default_address(app: &str) -> io::Result<Address> {
	let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
	resolve_address(app, runtime_dir).map(Address::from)
}

fn resolve_address(app: &str, runtime_dir: Option<PathBuf>) -> io::Result<UnixSocketPath> {
	let base = runtime_dir.unwrap_or_else(std::env::temp_dir);
	let path = address_path(app, &base).map_err(invalid_address)?;

	let dir = path.as_path().parent().expect("an address has a parent directory");
	std::fs::create_dir_all(dir)?;
	std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;

	Ok(path)
}

/// The address itself, without touching the filesystem, so it can be tested apart from the
/// directory it will live in.
fn address_path(app: &str, base: &Path) -> Result<UnixSocketPath, cotter_transport::AddressError> {
	if app.is_empty() {
		return Err(cotter_transport::AddressError::Empty);
	}
	// The name becomes a directory name; a separator would let it escape the base directory.
	if app.contains(['/', '\\']) {
		return Err(cotter_transport::AddressError::Separator);
	}

	UnixSocketPath::new(base.join(app).join("daemon.sock"))
}

fn invalid_address(error: cotter_transport::AddressError) -> io::Error {
	io::Error::new(io::ErrorKind::InvalidInput, error)
}

impl SocketListener {
	fn new(address: &UnixSocketPath, lock: Option<InstanceLock>) -> io::Result<Self> {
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

	use super::{address_path, bind, bind_unlocked, connect, default_address};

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

		assert!(bind_unlocked(&Address::from(path.clone())).is_err());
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
	fn the_socket_is_owner_only() {
		let path = socket("perm.sock");
		let _bound = bind(&Address::from(path.clone())).expect("bind");
		let mode = std::fs::metadata(path.as_path()).expect("metadata").permissions().mode();
		assert_eq!(mode & 0o777, 0o600);
	}

	#[test]
	fn builds_the_path_inside_a_per_application_directory() {
		let runtime = PathBuf::from("/run/user/1234");
		let resolved = address_path("app", &runtime).expect("resolved");
		assert_eq!(resolved.as_path(), PathBuf::from("/run/user/1234/app/daemon.sock"));
	}

	#[test]
	fn refuses_an_application_name_that_would_escape() {
		let base = std::env::temp_dir();
		assert!(address_path("", &base).is_err());
		assert!(address_path("../other", &base).is_err());
		assert!(address_path("a/b", &base).is_err());
	}

	#[test]
	fn the_private_directory_keeps_other_users_out() {
		let address =
			default_address(&format!("cotter-dir-test-{}", std::process::id())).expect("address");
		let Address::UnixSocket(path) = &address else {
			panic!("a Unix socket address was expected");
		};
		let dir = path.as_path().parent().expect("parent");
		let mode = std::fs::metadata(dir).expect("metadata").permissions().mode();
		assert_eq!(mode & 0o777, 0o700, "the socket's directory must be private");

		// And the socket itself is still 0600 once bound.
		let _bound = bind(&address).expect("bind");
		let mode = std::fs::metadata(path.as_path()).expect("metadata").permissions().mode();
		assert_eq!(mode & 0o777, 0o600);
	}

	#[test]
	fn the_default_address_is_usable() {
		let address = default_address("cotter-transport-test").expect("address");
		assert!(matches!(address, Address::UnixSocket(_)));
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
	fn listener_accept_requires_a_runtime_only_when_accepting() {
		// Binding is deliberately runtime-free: the socket and its lock exist before any reactor.
		let path = socket("lazy.sock");
		let listener = bind(&Address::from(path.clone())).expect("bind");
		assert!(path.as_path().exists());
		drop(listener);
	}
}
