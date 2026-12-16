//! One interface's place in a composed object.

use crate::{BoxFuture, Fault, Handles, StreamReply};

/// The result of dispatching a call: either a normal encoded reply or an opened stream.
#[derive(Debug)]
pub enum Reply {
	Value(Vec<u8>),
	Stream(StreamReply),
}

/// A type-erased dispatch part for one interface.
pub trait Part: Send + Sync {
	/// The structural fingerprint of the interface this part answers.
	fn interface(&self) -> u64;

	fn dispatch<'a>(
		&'a self,
		method: u16,
		params: &'a [u8],
		handles: &'a dyn Handles,
	) -> BoxFuture<'a, Result<Reply, Fault>>;

	/// Whether this method opts out of per-call cancellation.
	fn detached(&self, method: u16) -> bool {
		let _ = method;
		false
	}
}
