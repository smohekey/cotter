//! Structural RPC over Cap'n Proto.
//!
//! The protocol is written in Rust: an application annotates a trait with [`rpc!`](macro@rpc) and
//! implements it. This crate supplies the generated clients and dispatchers; `capnp` is only the
//! encoding.
//!
//! A client call carries a direct object handle or a promised-answer path, a structural
//! interface fingerprint, a method ordinal, and an encoded parameter struct. The wire core
//! carries those calls over a fixed prelude and length-prefixed capnp envelopes: a
//! `Hello`/`Welcome` handshake negotiates the root interface fingerprint, the server exports the
//! root object as handle 1, and a request table resolves `Call`/`Return`. A dropped call sends
//! `Cancel`; non-detached handlers are cancelled and `#[cotter(detached)]` handlers continue,
//! discarding their result. Handlers can observe a clean peer EOF through [`PeerEof::current`].
//! Promised-answer calls can target a capability inside an earlier pending
//! or completed result through generated pipeline views; the connection retains the parent result
//! until the client sends `Finish`. Capabilities cross the wire as `u64` handles in ordinary
//! fields: a result can carry a [`Cap`], which the peer calls directly through the same connection
//! and releases when it drops; local capabilities dispatch in-process. Both ends can also return typed streams from methods
//! marked `#[cotter(stream)]`: a stream method has shape `Result<Stream<T, E>, E>`, and the service builds
//! a local [`Stream`] with [`Stream::channel`] or [`Stream::spawn`]. Stream items, terminal errors,
//! and receive-window credits travel as `StreamItem`, `StreamEnd`, and `StreamCredit` frames over
//! the same duplex endpoint. Dropping a client stream cancels its producer; connection loss fails
//! live streams without replay, and automatic limits cover stream count and window size.
//!
//! Generated code resolves the runtime and codec paths from the consuming crate's manifest. A
//! protocol crate must depend on `cotter` or `cotter-rpc` as a normal dependency; if either
//! appears only under `[dev-dependencies]`, it still wins resolution for the library target.

pub use cotter_codec::{
	Codec, Error as CodecError, Handles, NoHandles, Result as CodecResult, fingerprint,
};
pub use cotter_rpc_derive::{Error, rpc};

mod call;
mod cap;
mod connection;
mod daemon_control;
mod error;
mod limits;
mod object;
mod part;
mod peer_eof;
mod proxy;
mod stream;
mod wire;

pub use self::peer_eof::PeerEof;
pub use call::{CallError, CallStatus, RemoteFuture, ResponseFuture};
#[doc(hidden)]
pub use cap::capability_is_remote;
pub use cap::{Cap, CapClient, CapInterface};
pub use connection::{
	AcceptedConnection, ClientConnection, HandshakeResponse, ServerConnection, accept_with,
	accept_with_policy, serve, serve_with, serve_with_shutdown,
};
pub use error::{
	Error, ErrorEncoder, ErrorReader, Fault, FaultKind, IncompatibleDaemon, decode_error,
	encode_error, encode_fault, restart_hint,
};
pub use limits::Limits;
pub use object::Object;
pub use part::{Part, PromisedReply, Reply};
pub use proxy::{BoxFuture, CallReply, Caller, Encoder, Proxy, SentCall};
pub use stream::{
	RawStream, Stream, StreamClosed, StreamDecoder, StreamMode, StreamReply, StreamSender,
};
pub use wire::{CallTarget, PromisedAnswer, PromisedOp};

/// Runtime paths used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use crate::daemon_control::{
		decode_control_empty, decode_control_status, encode_control_empty, encode_control_status,
	};
	pub use cotter_codec;
	pub use cotter_codec::__private::capnp;
}
