use std::{future::Future, io};

use futures_io::{AsyncRead, AsyncWrite};

/// A bound local endpoint that accepts connections.
pub trait Listener {
	/// The connected end of one accepted connection.
	type Connection: AsyncRead + AsyncWrite + Unpin + 'static;

	/// Prepares the endpoint inside the server's runtime before the first
	/// [`accept`](Self::accept).
	///
	/// Unix registers the bound socket with the runtime. Windows registers or creates the first
	/// named pipe instance. Calling this again after successful preparation leaves it ready.
	fn prepare(&mut self) -> io::Result<()> {
		Ok(())
	}

	/// Waits for the next client.
	///
	/// Takes `&mut self` because a platform may need to prepare the next endpoint before handing
	/// over the current one: a named pipe, for instance, is one instance per client, so accepting
	/// means creating the successor as well.
	fn accept(&mut self) -> impl Future<Output = io::Result<Self::Connection>>;
}
