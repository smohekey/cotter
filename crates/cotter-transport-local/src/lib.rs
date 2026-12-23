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
#[doc(hidden)]
pub use cotter_transport_unix::{
	EndpointMode, RuntimeEndpoint, home_application_address, read_only_runtime_home_address,
	runtime_allows_home_fallback, runtime_application_address,
};
#[cfg(unix)]
pub use cotter_transport_unix::{SocketListener as Listener, bind, connect};

/// Binds an application endpoint with the current account's access policy.
pub fn bind_application(address: &Address) -> io::Result<Listener> {
	#[cfg(unix)]
	{
		bind(address)
	}
	#[cfg(windows)]
	{
		cotter_transport_named_pipe::bind_restricted(address)
	}
}

/// Binds the local transport with the requested Windows pipe policy.
pub fn bind_with_policy(address: &Address, _restricted: bool) -> io::Result<Listener> {
	#[cfg(windows)]
	if _restricted {
		return bind_application(address);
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

/// Claims an application endpoint before its worker runtime starts.
#[doc(hidden)]
pub fn claim_application(address: &Address) -> io::Result<Listener> {
	#[cfg(unix)]
	{
		bind_application(address)
	}
	#[cfg(windows)]
	{
		cotter_transport_named_pipe::claim_restricted(address)
	}
}

/// Dials an application endpoint, authenticating Windows pipe servers before RPC.
pub async fn connect_application(
	address: &Address,
) -> io::Result<impl futures_io::AsyncRead + futures_io::AsyncWrite + Unpin + use<>> {
	#[cfg(unix)]
	{
		connect(address).await
	}
	#[cfg(windows)]
	{
		cotter_transport_named_pipe::connect_application(address).await
	}
}

/// The standard private endpoint for an application.
pub fn default_address(app: &str) -> io::Result<Address> {
	application_address(app, None)
}

/// Resolves an application endpoint for the current account.
///
/// On Unix this uses a verified runtime directory, with a private account-home fallback where
/// account lookup is available. On Windows the pipe is scoped to the account and desktop session.
pub fn application_address(app: &str, _home_directory: Option<&str>) -> io::Result<Address> {
	#[cfg(unix)]
	{
		cotter_transport_unix::application_address(app, _home_directory)
	}
	#[cfg(windows)]
	{
		cotter_transport_named_pipe::application_address(app)
	}
}

/// When requested on Windows, scopes a bare pipe name to the current account and session.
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
