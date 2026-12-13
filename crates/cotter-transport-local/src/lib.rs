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
