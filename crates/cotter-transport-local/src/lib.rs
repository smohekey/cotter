//! The local transport for the current target.
//!
//! Servers and clients depend on this crate rather than on a platform crate, so neither names a
//! socket, a pipe, or a `cfg`. On Unix it is Unix domain sockets; on Windows it is named pipes.

#[cfg(not(any(unix, windows)))]
compile_error!("cotter-transport-local supports Unix and Windows only");

use std::io;

use cotter_transport::Address;

#[cfg(windows)]
pub use cotter_transport_named_pipe::{PipeListener as Listener, bind, connect};
#[cfg(unix)]
pub use cotter_transport_unix::{SocketListener as Listener, bind, connect};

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

/// Parses an address as it was written on the command line, usually by a client that started a
/// daemon and told it which endpoint to serve.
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

/// The address a client passed when it started this process as a daemon, if it started it at all.
///
/// This is the receiving half of [`AutoStart`](https://docs.rs/cotter-client): an application that
/// ships one executable checks [`daemon_requested`](https://docs.rs/cotter-core) in `main`, and
/// serves the address this returns. The flag and its argument are cotter's contract, so no
/// application invents a hidden subcommand of its own.
///
/// `Some(Err(..))` means the flag was present but the address after it was missing or unusable.
pub fn daemon_address() -> Option<io::Result<Address>> {
	let mut arguments = std::env::args_os().skip(1);
	while let Some(argument) = arguments.next() {
		if argument == cotter_core::DAEMON_FLAG {
			return Some(
				arguments
					.next()
					.ok_or_else(|| {
						io::Error::new(
							io::ErrorKind::InvalidInput,
							"the daemon flag was not followed by an address",
						)
					})
					.and_then(|raw| {
						raw.into_string().map_err(|_| {
							io::Error::new(io::ErrorKind::InvalidInput, "the daemon address is not valid UTF-8")
						})
					})
					.and_then(|text| parse_address(&text)),
			);
		}
	}
	None
}
