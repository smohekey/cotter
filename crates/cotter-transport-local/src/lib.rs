//! The local transport for the current target.
//!
//! Servers and clients depend on this crate rather than on a platform crate, so neither names a
//! socket, a pipe, or a `cfg`. On Unix it is Unix domain sockets; on Windows it is named pipes.

#[cfg(not(any(unix, windows)))]
compile_error!("cotter-transport-local supports Unix and Windows only");

use std::io;

use cotter_transport::Address;

#[cfg(windows)]
pub use cotter_transport_named_pipe::{PipeIdentity, connect_with_policy};
#[cfg(windows)]
pub use cotter_transport_named_pipe::{PipeListener as Listener, bind, connect};
#[cfg(unix)]
pub use cotter_transport_unix::{SocketListener as Listener, bind, connect};

/// Binds the local transport with the requested Windows pipe policy.
pub fn bind_with_policy(address: &Address, _restricted: bool) -> io::Result<Listener> {
	#[cfg(windows)]
	if _restricted {
		return cotter_transport_named_pipe::bind_restricted(address);
	}
	bind(address)
}

/// Dials a Unix socket. The named-pipe policy only applies on Windows.
#[cfg(unix)]
pub async fn connect_with_policy(
	address: &Address,
	_restricted: bool,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	connect(address).await
}

/// The address an application should use when the caller has no opinion.
///
/// Prefers `XDG_RUNTIME_DIR` on Unix and the pipe namespace on Windows. The application name is
/// validated, because it becomes a file name or a pipe name rather than a free-form string.
pub fn default_address(app: &str) -> io::Result<Address> {
	#[cfg(unix)]
	{
		cotter_transport_unix::default_address(app)
	}
	#[cfg(windows)]
	{
		cotter_transport_named_pipe::default_address(app)
	}
}

/// Applies the Windows named-pipe policy to an inferred local address.
pub fn scope_default_address(address: Address, _restricted: bool) -> io::Result<Address> {
	#[cfg(windows)]
	if _restricted {
		return cotter_transport_named_pipe::scope_default_address(address);
	}
	Ok(address)
}

/// Parses an address as written in configuration, such as the daemon entry environment variable.
pub fn parse_address(text: &str) -> io::Result<Address> {
	#[cfg(unix)]
	{
		cotter_transport::UnixSocketPath::new(text)
			.map(Address::from)
			.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
	}
	#[cfg(windows)]
	{
		let bare = text.strip_prefix(r"\\.\pipe\").unwrap_or(text);
		cotter_transport::PipeName::new(bare)
			.map(Address::from)
			.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
	}
}
