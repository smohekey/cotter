//! Runtime-agnostic vocabulary shared by both halves of a `cotter` application.
//!
//! A `cotter` application is one codebase exposed in two roles: a long-lived server that owns
//! application state, and the clients — one-shot CLI invocations or interactive TUI sessions —
//! that attach to it over a local transport. This crate holds the types those two roles must
//! agree on, without forcing either of them to adopt an async runtime, a wire format, or a
//! particular transport.
//!
//! Only the session identifier exists so far. Protocol messages, session state, and error types
//! belong here too; they are left until the shapes they must express are settled.

mod daemon;
mod session_id;

pub use self::{
	daemon::{DAEMON_FLAG, daemon_requested},
	session_id::{ParseSessionIdError, SessionId},
};
