//! A Rust framework for applications split into a local daemon and foreground clients.
//!
//! A cotter application is one codebase that runs in two roles. The daemon holds the state that
//! matters — a counter, a board, a running job — and owns the local socket or named pipe clients
//! reach it through. Each client invocation is a normal process that calls the application's root
//! interface through [`Client`]; the daemon is started on demand and the same application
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
//! cotter = "0.3.0-alpha.1"
//! ```
//!
//! The facade is the only dependency an application needs. Applications that define their
//! protocol in a separate library crate depend on `cotter` there too, so the generated code and
//! the runtime agree on one set of crates.
//!
//! # Shape
//!
//! Implement the shared [`Application`] trait and the two invocation roles on the type
//! that implements the root RPC interface.
//!
//! ```rust,no_run
//! use std::process::ExitCode;
//!
//! use cotter::{
//!     Application, ApplicationClient, ApplicationServer, ClientContext, ServerInitContext,
//!     SpawnPolicy,
//!     rpc::{Fault, rpc},
//! };
//!
//! #[rpc]
//! trait Greet {
//!     async fn greet(&self, name: String) -> Result<String, Fault>;
//! }
//!
//! struct GreetApp;
//!
//! impl Greet for GreetApp {
//!     async fn greet(&self, name: String) -> Result<String, Fault> {
//!         Ok(format!("Hello, {name}!"))
//!     }
//! }
//!
//! #[cotter::application(rpc = crate::Greet)]
//! impl Application for GreetApp {
//!     type Error = Fault;
//! }
//!
//! impl ApplicationClient for GreetApp {
//!     async fn main(ctx: ClientContext<Self>) -> ExitCode {
//!         let name = std::env::args().nth(1).unwrap_or_else(|| "world".to_owned());
//!         let app = ctx.client(SpawnPolicy::Auto);
//!         match app.greet(name).await {
//!             Ok(message) => {
//!                 println!("{message}");
//!                 ExitCode::SUCCESS
//!             }
//!             Err(error) => {
//!                 eprintln!("{error}");
//!                 ExitCode::FAILURE
//!             }
//!         }
//!     }
//! }
//!
//! impl ApplicationServer for GreetApp {
//!     type MainState = ();
//!
//!     fn init(_: &mut ServerInitContext) -> Result<(Self, ()), Fault> {
//!         Ok((Self, ()))
//!     }
//! }
//!
//! #[cotter::main]
//! async fn main() -> ExitCode {
//!     GreetApp::run().await
//! }
//! ```
//!
//! [`Client`] performs no I/O when created. Its first method call dials the daemon, starts
//! one by re-executing the current binary if allowed, and completes the handshake. Clones
//! share the link. A disconnected link is re-established before the next call.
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
//! [`Application::run`] selects the role before any application argument parsing. The child
//! receives its address through [`DAEMON_ENV_VAR`]. Cotter calls [`ApplicationServer::init`]
//! on the process main thread, then starts the RPC worker and claims the endpoint. When the
//! worker is ready, [`ApplicationServer::main`] can drive a main-thread event loop. Its default
//! waits for shutdown. The daemon output goes to [`daemon_log_path`].
//!
//! Subprocesses inherit the daemon marker. An application launching another Cotter client from
//! its daemon should remove the marker with `Command::env_remove(cotter::DAEMON_ENV_VAR)`.
//!
//! Open connections and tasks spawned through [`ServerContext::spawn`] keep the daemon alive.
//! Use [`ServerInitContext::spawn`] to register tasks for the instance that wins the endpoint.
//! The daemon retires when its work empties after a served connection, or after the startup
//! grace passes without a connection. A tracked task can keep state alive between invocations.
//!
//! Graceful shutdown stops accepting application connections, cancels connections and drains
//! tracked work (bounded by [`ApplicationConfig::shutdown_drain`], default two seconds, with a
//! configurable post-abort grace from [`ApplicationConfig::shutdown_abort_grace`]), then awaits
//! [`ApplicationServer::shutdown`] without a timeout. The address stays claimed throughout:
//! new application handshakes receive a shutting-down fault and ordinary client calls wait for
//! the replacement — retrying both shutting-down and cut-off handshakes — within
//! [`ApplicationConfig::start_timeout`]. [`Client::shutdown_daemon`] requests shutdown and
//! waits until cleanup has finished; internal control connections bypass the application
//! lifecycle callbacks and work tracking. Long cleanup belongs in
//! [`ApplicationServer::shutdown`] (unbounded while the address is held) or tracked tasks with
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
//! implementations. On Unix the default endpoint is in a verified runtime directory or in
//! a private directory in the account home. On Windows each account and session has its own
//! pipe, and Cotter verifies the server's identity before using it.

pub use cotter_derive::{application, main};
pub use cotter_transport::{Address, AddressError, Connector, Listener, PipeName, UnixSocketPath};

mod app;
mod block_on;
mod control;
mod daemon;
mod link;
mod task;

pub use app::{
	Application, ApplicationClient, ApplicationConfig, ApplicationRpc, ApplicationServer, Client,
	ClientContext, ConnectionContext, ConnectionId, DAEMON_ENV_VAR, ServerContext, ServerInitContext,
	SpawnPolicy,
};
pub use block_on::block_on;
pub use link::daemon_log_path;

/// The RPC vocabulary and derives: `#[cotter::rpc]`, `cotter::rpc::Error`, and the runtime types.
pub use cotter_rpc as rpc;
pub use cotter_rpc::rpc;

/// Runtime paths used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use crate::block_on::entry;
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
		Address, Application, ApplicationClient, ApplicationConfig, ApplicationServer, Client,
		ClientContext, ConnectionContext, ConnectionId, ServerContext, ServerInitContext, SpawnPolicy,
		rpc,
	};
}
