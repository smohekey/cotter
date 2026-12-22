//! A Rust framework for terminal applications split into a long-lived local daemon and
//! attachable CLI or TUI clients.
//!
//! A cotter application is one codebase that runs in two roles. The daemon holds the state that
//! matters — a counter, a board, a running job — and owns the local socket or named pipe clients
//! reach it through. Each client invocation is a normal process that calls the application's root
//! interface through [`Application`]; the daemon is started on demand and the same application
//! code serves it.
//!
//! The RPC layer is written in Rust, not in a `.capnp` schema. An application declares ordinary
//! traits with `#[rpc]`, implements them on its state type, and cotter generates the wire
//! structs, fingerprints, clients, and dispatch parts. Cap'n Proto is only the serialization
//! format.
//!
//! # Installing
//!
//! ```toml
//! [dependencies]
//! cotter = "0.2.0"
//! ```
//!
//! The facade is the only dependency an application needs. Applications that define their
//! protocol in a separate library crate depend on `cotter` there too, so the generated code and
//! the runtime agree on one set of crates.
//!
//! # Shape
//!
//! An application has a root `#[rpc]` trait, a service type that implements it, and an
//! `ApplicationLifecycle` implementation bridged by `#[cotter::application]`:
//!
//! ```text
//! use cotter::{Application, ApplicationLifecycle, StartContext, block_on};
//! use cotter::rpc::{Fault, rpc};
//!
//! #[derive(Debug, cotter::rpc::Error)]
//! enum GreetError {
//!     Empty,
//!     #[cotter(protocol)]
//!     Protocol(Fault),
//! }
//!
//! #[rpc]
//! trait Greet {
//!     async fn greet(&self, name: String) -> Result<String, GreetError>;
//! }
//!
//! struct GreetApp;
//!
//! impl Greet for GreetApp {
//!     async fn greet(&self, name: String) -> Result<String, GreetError> {
//!         if name.is_empty() {
//!             return Err(GreetError::Empty);
//!         }
//!         Ok(format!("Hello, {name}!"))
//!     }
//! }
//!
//! #[cotter::application(rpc = crate::Greet)]
//! impl ApplicationLifecycle for GreetApp {
//!     type Error = GreetError;
//!
//!     async fn start(_ctx: &StartContext) -> Result<Self, GreetError> {
//!         Ok(GreetApp)
//!     }
//! }
//!
//! fn main() {
//!     // The ordering rule: create the application before parsing arguments. In the daemon
//!     // child started by another invocation this serves and never returns.
//!     let app = Application::<GreetApp>::new();
//!     let name = std::env::args().nth(1).unwrap_or_else(|| "world".to_owned());
//!     println!("{}", block_on(app.greet(name)).unwrap());
//! }
//! ```
//!
//! [`Application`] performs no I/O when created. Its first method call dials the daemon, starts
//! one by re-executing the current binary if nothing is listening, and completes the handshake.
//! Clones share the same lazy link; a link that dies fails in-flight calls with a disconnected
//! error and is re-established before the next call.
//!
//! # Capabilities
//!
//! RPC methods return `Result<T, E>` where `E: cotter::rpc::Error`. Parameters and results are
//! ordinary Rust values; a capability is a [`Cap<T>`](rpc::Cap) field carrying a handle for
//! another object exported by the peer. A root method can return a session capability, and the
//! client can call it through the same connection:
//!
//! - Encoding a local capability exports it and grants the peer a reference; dropping the last
//!   reference sends a best-effort `Release`, and the server drops the object.
//! - A capability received from the peer can be called, but encoding it back is refused with
//!   `ReExportUnsupported`.
//! - Calls on a capability in a pending result can be pipelined before the parent call completes:
//!   `app.create().bump(1).await?` queues both calls without waiting for the session to exist.
//!   Structured result capabilities use generated pipeline views, streams can start on promised
//!   capabilities, and local capabilities dispatch in-process.
//! - Dropping a call cancels its handler unless the method is marked `#[cotter(detached)]`.
//!
//! Applications that want sessions implement them on top of capabilities: an id map, attachment
//! objects with generation guards, an application-defined takeover policy, a sweep, and a
//! tracked keepalive task. Sessions are a pattern, not a framework concept.
//!
//! # One executable
//!
//! [`Application::new`] must be the first thing `main` does, before argument parsing. When another
//! invocation starts the daemon, it re-executes the same binary with the
//! [`DAEMON_ENV_VAR`] environment variable carrying the address and any required Windows pipe
//! restriction. The daemon runs on its own thread and runtime, serves until its work is done, and
//! exits the process. Later invocations find it already running. The daemon's output goes to
//! [`daemon_log_path`], beside the socket.
//!
//! The daemon marker is inherited by subprocesses the application spawns. If an application
//! launches another cotter client from a handler, remove `COTTER_DAEMON` from that child with
//! `Command::env_remove(cotter::DAEMON_ENV_VAR)`.
//!
//! Work is open client connections plus tasks spawned through [`StartContext::spawn`]. The
//! daemon exits when that set becomes empty after at least one connection has been served, and
//! exits an unserved daemon after a short startup grace. An application that should retain state
//! between invocations holds a tracked task open until [`StartContext::shutdown`] or a signal
//! asks the daemon to stop.
//!
//! Graceful shutdown stops accepting application connections, cancels connections and drains
//! tracked work (bounded by [`ApplicationConfig::shutdown_drain`], default two seconds, with a
//! configurable post-abort grace from [`ApplicationConfig::shutdown_abort_grace`]), then awaits
//! [`ApplicationLifecycle::shutdown`] without a timeout. The address stays claimed throughout:
//! new application handshakes receive a shutting-down fault and ordinary client calls wait for
//! the replacement — retrying both shutting-down and cut-off handshakes — within
//! [`ApplicationConfig::start_timeout`]. [`Application::shutdown_daemon`] requests shutdown and
//! waits until cleanup has finished; internal control connections bypass the application
//! lifecycle callbacks and work tracking. Long cleanup belongs in
//! [`ApplicationLifecycle::shutdown`] (unbounded while the address is held) or tracked tasks with
//! a sufficient or unbounded [`ApplicationConfig::shutdown_drain`].
//!
//! # Errors and limits
//!
//! Framework failures and application errors cross the wire as a `Fault`: a custom error type
//! carries one `#[cotter(protocol)]` variant holding `cotter::rpc::Fault`. Fault kinds cover
//! cancellation, disconnection, unknown interface or method, decode/encode failures, internal
//! failures, protocol violations, re-export refusal, shutdown, incompatible daemons, parent-call
//! dependencies, promise unavailability, and resource limits. Per-connection budgets and
//! deadlines are grouped in `cotter::rpc::Limits`; it includes `in_flight`, `streams`,
//! `pending_questions`, `pending_calls`, `retained_answers`, `unacknowledged_calls`, `queued`,
//! `queued_bytes`, `queued_control_bytes`, `frame`, `drain`, `write`, `handshake`, and `idle`. [`ApplicationConfig`]
//! overrides the address, executable, spawn policy, start timeout, limits, opt-in idle timeout,
//! and daemon-side shutdown drain and abort grace.
//!
//! # Transports
//!
//! [`local`] picks Unix domain sockets or Windows named pipes for the current target. The
//! transport traits live in `cotter-transport` over `futures::io`, so the runtime stays above
//! them; `cotter-transport-unix` and `cotter-transport-named-pipe` hold the platform
//! implementations.

pub use cotter_derive::application;
pub use cotter_transport::{Address, AddressError, Connector, Listener, PipeName, UnixSocketPath};
#[cfg(windows)]
pub use cotter_transport_local::PipeIdentity;

mod app;
mod block_on;
mod control;
mod daemon;
mod link;
mod task;

pub use app::{
	Application, ApplicationConfig, ApplicationLifecycle, ApplicationRpc, ConnectionContext,
	ConnectionId, DAEMON_ENV_VAR, SpawnPolicy, StartContext,
};
pub use block_on::block_on;
pub use link::daemon_log_path;

/// The RPC vocabulary and derives: `#[cotter::rpc]`, `cotter::rpc::Error`, and the runtime types.
pub use cotter_rpc as rpc;
pub use cotter_rpc::rpc;

/// Runtime paths used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use cotter_rpc::__private::cotter_codec;
}

/// The local transport for the current target: Unix sockets, or named pipes on Windows.
pub mod local {
	pub use cotter_transport_local::{
		Listener as LocalListener, bind, connect, default_address, parse_address,
	};
}

/// The imports a typical application needs.
pub mod prelude {
	pub use crate::{
		Address, Application, ApplicationConfig, ApplicationLifecycle, ApplicationRpc,
		ConnectionContext, ConnectionId, SpawnPolicy, StartContext, block_on, rpc,
	};
}
