//! The client side of an RPC interface.

use std::{fmt, future::Future, pin::Pin, sync::Arc};

use cotter_codec::{Handles, NoHandles, capnp};

use crate::Fault;

/// A boxed, `Send` future. Generated proxies and dispatchers hand these across the boundary.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Encodes a call's parameters once the connection has reserved room to send them.
///
/// The connection invokes it after the in-flight permit and write slot are acquired, so a call
/// abandoned before it is sent never grants capability references.
pub type Encoder<'a> = Box<dyn FnOnce(&dyn Handles) -> capnp::Result<Vec<u8>> + Send + 'a>;

/// The connection a generated client calls through.
///
/// The wire core implements this; tests can implement it in-process. `target` is the object's
/// export handle, `interface` its structural fingerprint, and `method` the method ordinal.
pub trait Caller: Send + Sync {
	/// Calls one method on the proxy's target.
	///
	/// `params` is invoked exactly once, after the connection has reserved room to send the call
	/// and immediately before the frame is queued, with the connection's capability context. It
	/// must encode synchronously; a call abandoned before then never runs it.
	fn call<'a>(
		&'a self,
		target: u64,
		interface: u64,
		method: u16,
		params: Encoder<'a>,
	) -> BoxFuture<'a, Result<Vec<u8>, Fault>>;

	/// The capability context used to encode parameters and decode results.
	///
	/// In-process callers have no tables, so the default rejects capabilities.
	fn handles(&self) -> &dyn Handles {
		&NoHandles
	}
}

/// The client proxy generated for every `#[rpc]` trait.
///
/// One proxy serves every interface: the generated impls use their own interface fingerprint, so a
/// proxy can implement a trait and all of its RPC supertraits at once.
#[derive(Clone)]
pub struct Proxy {
	caller: Arc<dyn Caller>,
	target: u64,
}

impl Proxy {
	pub fn new(caller: Arc<dyn Caller>, target: u64) -> Self {
		Self {
			caller,
			target,
		}
	}

	pub fn target(&self) -> u64 {
		self.target
	}

	/// Calls one method on this proxy's target.
	pub async fn call<'a>(
		&'a self,
		interface: u64,
		method: u16,
		params: Encoder<'a>,
	) -> Result<Vec<u8>, Fault> {
		self.caller.call(self.target, interface, method, params).await
	}

	/// The capability context used to encode parameters and decode results.
	pub fn capability_handles(&self) -> &dyn Handles {
		self.caller.handles()
	}
}

impl fmt::Debug for Proxy {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("Proxy").field("target", &self.target).finish_non_exhaustive()
	}
}
