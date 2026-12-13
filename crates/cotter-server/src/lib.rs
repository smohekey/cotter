//! Server half of a `cotter` application.
//!
//! The server owns the listening transport, the registry of sessions, and the rules that let a
//! session outlive the client that created it: a client detaches, the session keeps running, and a
//! client may later attach to it again by id.
//!
//! The rules are deliberately narrow. A session has at most one attachment, and `attach` refuses
//! while it is busy. An attachment ends when the client drops its session capability (the server
//! sees the release and drops the handle), when the connection closes, or when `detach` says so.
//! The server never displaces an incumbent on its own, but embedding code receives a handle that
//! can release an attachment, which is how an application builds takeover as
//! release-then-attach. Sessions are kept until the application releases them, unless the
//! application opts into the idle sweep for detached sessions.
//!
//! Application handlers run detached from the call that invoked them, so a client disappearing
//! mid-request cannot tear application state in half, and they receive a cancellation signal tied
//! to their attachment. Dispatch is serialised per session: one handler has the session's turn at
//! a time.
//!
//! # Status
//!
//! A working thin slice. Attach, detach, reattach, the busy refusal, the application root
//! capability, and release-on-disconnect work over a real Unix socket.
//!
//! A failed accept is retried with a capped backoff rather than ending the server: file-descriptor
//! pressure on Unix, or a Windows client that vanished between creating the pipe handle and
//! connecting, costs one retry, not every session. The failure is not surfaced anywhere — an
//! operator who sees no new connections has no error to read — so instrument the accept count if
//! that matters to you.
//!
//! An attachment carries a generation and a cancellation signal. Dropping the session capability,
//! closing the connection, `detach`, and [`Sessions::release`] all end the same attachment and fire
//! that signal, and a released client's handle can no longer affect the attachment that replaced
//! it. [`Sessions`] is the handle embedding code holds, so takeover is release-then-attach and the
//! application decides when it is allowed.
//!
//! [`Sessions::exclusive`] carries the dispatch policy cotter cannot impose from outside: one
//! handler per session at a time, running detached from the call that started it, with the turn
//! held by the spawned task so a dropped call does not release it early.
//!
//! The idle sweep is opt-in ([`Server::idle_timeout`]) and only ever forgets detached sessions, so
//! it cannot surprise a live client. Shutdown is graceful: [`Server::start`] hands back a
//! [`RunningServer`] whose `shutdown` stops accepting, tells attached clients with
//! `DetachReason::ServerShutdown`, and ends every attachment; [`Server::serve_with_signals`] wires
//! that to `SIGTERM` and `Ctrl-C` for applications that do not manage signals themselves.

mod cancellation;
mod connection;
mod dispatch;
mod notice;
mod registry;
mod server;
mod session_handle;
mod sessions;

pub use cotter_core::{DAEMON_FLAG, daemon_requested};

pub use self::{
	cancellation::{Cancellation, CancellationSource},
	dispatch::spawn_detached,
	server::{RunningServer, Server},
	sessions::{ExclusiveError, Sessions},
};
