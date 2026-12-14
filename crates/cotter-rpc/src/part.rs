//! One interface's place in a composed object.

use crate::{BoxFuture, Fault};

/// A type-erased dispatch part for one interface.
pub trait Part: Send + Sync {
	/// The structural fingerprint of the interface this part answers.
	fn interface(&self) -> u64;

	fn dispatch<'a>(&'a self, method: u16, params: &'a [u8])
	-> BoxFuture<'a, Result<Vec<u8>, Fault>>;
}
