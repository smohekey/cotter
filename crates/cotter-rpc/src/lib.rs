//! Structural RPC over Cap'n Proto.
//!
//! The protocol is written in Rust: an application annotates a trait with [`rpc!`](macro@rpc) and
//! implements it. This crate supplies the generated clients and dispatchers; `capnp` is only the
//! encoding.
//!
//! A client call is a `u64` target, a structural interface fingerprint, a method ordinal, and an
//! encoded parameter struct. The wire envelope that carries those calls is phase 3.
//!
//! Generated code resolves the runtime and codec paths from the consuming crate's manifest. A
//! protocol crate must depend on `cotter` or `cotter-rpc` as a normal dependency; if either
//! appears only under `[dev-dependencies]`, it still wins resolution for the library target.

pub use cotter_codec::{capnp, fingerprint};
pub use cotter_rpc_derive::{Error, rpc};

mod error;
mod object;
mod part;
mod proxy;

pub use error::{Error, ErrorEncoder, ErrorReader, Fault, FaultKind, decode_error, encode_error};
pub use object::Object;
pub use part::Part;
pub use proxy::{BoxFuture, Caller, Proxy};

/// Runtime paths used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use cotter_codec;
}
