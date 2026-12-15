//! Structural RPC over Cap'n Proto.
//!
//! The protocol is written in Rust: an application annotates a trait with [`rpc!`](macro@rpc) and
//! implements it. This crate supplies the generated clients and dispatchers; `capnp` is only the
//! encoding.
//!
//! A client call is a `u64` target, a structural interface fingerprint, a method ordinal, and an
//! encoded parameter struct. The wire core carries those calls over a fixed prelude and
//! length-prefixed capnp envelopes: a `Hello`/`Welcome` handshake negotiates the root interface
//! fingerprint, the server exports the root object as handle 1, and a request table resolves
//! `Call`/`Return`. A dropped call sends `Cancel`; non-detached handlers are cancelled and
//! `#[detached]` handlers continue, discarding their result. Capabilities cross the wire as `u64`
//! handles in ordinary fields: a result can carry a [`Cap`], which the peer calls through the same
//! connection and releases when it drops. Bidirectional capability parameters and full resource
//! limits follow.
//!
//! Generated code resolves the runtime and codec paths from the consuming crate's manifest. A
//! protocol crate must depend on `cotter` or `cotter-rpc` as a normal dependency; if either
//! appears only under `[dev-dependencies]`, it still wins resolution for the library target.

pub use cotter_codec::{Handles, NoHandles, capnp, fingerprint};
pub use cotter_rpc_derive::{Error, rpc};

mod cap;
mod connection;
mod error;
mod object;
mod part;
mod proxy;
mod wire;

pub use cap::{Cap, CapInterface};
pub use connection::{ClientConnection, serve};
pub use error::{
	Error, ErrorEncoder, ErrorReader, Fault, FaultKind, decode_error, encode_error, encode_fault,
};
pub use object::Object;
pub use part::Part;
pub use proxy::{BoxFuture, Caller, Encoder, Proxy};

/// The per-connection in-flight call limit.
///
/// Test support for saturating the budget; not a stable API.
#[doc(hidden)]
pub const MAX_IN_FLIGHT: usize = 64;

/// Runtime paths used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use cotter_codec;
}
