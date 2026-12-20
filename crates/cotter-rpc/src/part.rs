//! One interface's place in a composed object.

use std::sync::{Arc, Mutex};

use cotter_codec::__private::pipeline::{PromisePath, PromisedOp};

use crate::{BoxFuture, Fault, Handles, Object, StreamReply};

/// The result of dispatching a call: either a normal encoded reply or an opened stream.
#[derive(Debug)]
pub enum Reply {
	Value(Vec<u8>),
	Promised(PromisedReply),
	Stream(StreamReply),
}

type Resolver =
	Arc<dyn Fn(&[PromisedOp]) -> Result<Option<crate::cap::CapInner>, Fault> + Send + Sync>;

/// A value reply that also retains its Rust value for resolving promised-answer paths.
pub struct PromisedReply {
	bytes: Vec<u8>,
	resolver: Resolver,
}

impl std::fmt::Debug for PromisedReply {
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter
			.debug_struct("PromisedReply")
			.field("bytes", &self.bytes.len())
			.finish_non_exhaustive()
	}
}

impl PromisedReply {
	pub fn new<T: PromisePath + Send + 'static>(bytes: Vec<u8>, value: T) -> Self {
		let value = Mutex::new(Some(value));
		let resolver = Arc::new(move |path: &[PromisedOp]| {
			let guard = value.lock().unwrap();
			let Some(value) = guard.as_ref() else {
				return Ok(None);
			};
			let resolved =
				value.resolve_promise(path).map_err(|error| Fault::protocol(error.to_string()))?;
			match resolved {
				Some(value) => value
					.downcast::<crate::cap::CapInner>()
					.map(|value| Some(*value))
					.map_err(|_| Fault::internal("promised value was not a capability")),
				None => Ok(None),
			}
		});
		Self {
			bytes,
			resolver,
		}
	}

	pub fn bytes(&self) -> &[u8] {
		&self.bytes
	}

	pub(crate) fn resolve(&self, path: &[PromisedOp]) -> Result<Arc<Object>, Fault> {
		match self.resolve_capability(path)? {
			Some(crate::cap::CapInner::Local(object)) => Ok(object),
			Some(crate::cap::CapInner::Remote(_)) => Err(Fault::re_export_unsupported(
				"a capability received from the peer cannot be used as a promised target",
			)),
			Some(crate::cap::CapInner::Promised(_)) => {
				Err(Fault::protocol("a promised capability cannot be resolved locally"))
			}
			None => Err(Fault::protocol("promised-answer path does not name a capability")),
		}
	}

	pub(crate) fn resolve_capability(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<crate::cap::CapInner>, Fault> {
		(self.resolver)(path)
	}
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
