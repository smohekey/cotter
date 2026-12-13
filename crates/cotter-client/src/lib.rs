//! Client half of a `cotter` application.
//!
//! This is the connected handle that CLI and TUI front-ends share: connect to the server, attach,
//! send requests through the application's own capability, detach, and reattach.
//!
//! # Why the API is a callback
//!
//! `capnp-rpc`'s `RpcSystem` is `!Send` and so is every capability inside it, so a capability
//! cannot be handed to the caller's thread. [`Client::call`] therefore takes a closure, runs it on
//! the thread this crate owns, and returns only its `Send` result. The application never runs a
//! `LocalSet`, never spawns a reactor, and never sees a capability escape a thread.
//!
//! # Attachment lifetime
//!
//! A capability cannot escape the closure it was obtained in, and the server learns when that
//! capability is dropped: an attachment made inside a call therefore ends when the call returns.
//! A caller that needs the session for longer keeps its work inside one closure, which is why the
//! API is shaped this way rather than returning a handle.
//!
//! Rendering and command parsing stay out deliberately: one client serves both a one-shot CLI
//! command and a long-running TUI, so anything a terminal needs lives in a front-end crate instead.

mod app_capability;
mod auto_start;
mod client;

pub use self::{
	app_capability::AppCapability,
	auto_start::{AutoStart, Origin, daemon_log_path},
	client::{Client, ClientError},
};
