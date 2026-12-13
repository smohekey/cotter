use std::{future::Future, io};

use futures_io::{AsyncRead, AsyncWrite};

use crate::Address;

/// A platform's way of dialling a listening server.
pub trait Connector {
	/// The connected end of one dialled connection.
	type Connection: AsyncRead + AsyncWrite + Unpin + 'static;

	/// Dials `address`, which must be an address this connector understands.
	fn connect(address: &Address) -> impl Future<Output = io::Result<Self::Connection>>;
}
