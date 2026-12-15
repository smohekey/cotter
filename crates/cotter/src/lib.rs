//! A Rust framework for terminal applications that split into a long-lived local server and
//! attachable clients.
//!
//! A `cotter` application is a single codebase exposed in two roles. The server holds the state
//! that matters — a board, a queue, a running job, a document — and owns the local socket or pipe
//! clients reach it through. The clients are the CLI invocations and TUI sessions a user types
//! into: they attach, exchange calls through the application's own capability, and may detach and
//! reattach without ending what the server is holding.
//!
//! The name is the cotter pin: the small retaining pin that keeps a wheel on its axle, easy to
//! overlook and the reason the attached part stays attached. The awkward failures in a local
//! client/server application are rarely protocol errors — they are sockets left behind by a crashed
//! server, a TUI that dies and takes a session with it, and a daemon nobody can find. Retention is
//! the part of the problem worth naming after.
//!
//! # Installing
//!
//! ```toml
//! [dependencies]
//! cotter = { version = "0.1.0-alpha.1", features = ["client", "server"] }
//! ```
//!
//! Enable only the half an application runs; a crate that only defines a schema needs neither,
//! and generated bindings additionally depend on `capnp` itself.
//!
//! # Features
//!
//! Nothing is enabled by default; pick the halves an application actually runs.
//!
//! - `client` — `client::Client`, the callback API that owns the connection thread.
//! - `server` — `server::Server`, the session registry, and the dispatch helpers.
//! - `client` + `server` — the canonical case: one executable that serves when started as a daemon
//!   and acts as a client otherwise. `Client::connect_or_start` starts that daemon on demand, so a
//!   user never runs a `serve` command. `examples/counter` is built this way.
//!
//! The vocabulary — `SessionId`, `Address`, and `proto` — is always available, so a crate that
//! only defines a schema can depend on `cotter` without either half.
//!
//! # One executable
//!
//! The server is not something a user starts. The first client invocation finds nothing listening,
//! re-executes its own binary with [`DAEMON_FLAG`], detached from the terminal, and waits for it to
//! answer; later invocations find that daemon and use it. The binary's `main` therefore has two
//! short branches, and neither is a subcommand anyone types:
//!
//! ```text
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     if cotter::daemon_requested() {
//!         let address = cotter::local::daemon_address()
//!             .ok_or("the daemon flag was not followed by an address")??;
//!         return serve(&address);
//!     }
//!
//!     let address = cotter::local::default_address("my-app")?;
//!     let auto = cotter::client::AutoStart::current_executable()?;
//!     let (client, _origin) = cotter::client::Client::connect_or_start(&address, &auto)?;
//!     // ... the CLI or TUI proper, using `client`.
//!     Ok(())
//! }
//! ```
//!
//! A daemon started this way writes its output beside its socket — see
//! `client::daemon_log_path` — because there is no terminal left to read it from. By default it
//! runs until it is asked to stop; `server::Server::exit_when_empty` is what makes it leave once
//! its sessions are gone, which is usually what a client-started daemon wants.
//!
//! # Example
//!
//! cotter supplies the two halves and the endpoint between them; the application supplies one
//! schema and one capability. `examples/counter` is the compiling version of this sketch.
//!
//! ```text
//! // Server: cotter owns the socket, the session registry and shutdown.
//! let listener = cotter::local::bind(&address)?;
//! cotter::server::Server::new(|sessions| MyApp::capability(sessions))
//!     .serve_with_signals(listener)?;
//!
//! // Client: one callback per unit of work; capabilities never leave cotter's thread.
//! let client = cotter::client::Client::connect(&address)?;
//! let value = client.call(|backplane| async move {
//!     let app: app_capnp::Client = backplane.app().await?;
//!     let mut request = app.bump_request();
//!     request.get().set_by(1);
//!     Ok::<_, cotter::capnp::Error>(request.send().promise.await?.get()?.get_value())
//! })??;
//! ```
//!
//! # Composition
//!
//! cotter never sees an application's protocol. The application defines its own `.capnp` schema,
//! builds its root capability from `server::Sessions`, and its clients recover that capability
//! through `client::AppCapability` cast to their own generated type. `capnp` and `capnp_rpc`
//! are re-exported so an application's `impl` blocks use exactly the versions cotter was built
//! against.

pub use capnp;
#[cfg(any(feature = "client", feature = "server"))]
pub use capnp_rpc;
pub use cotter_core::{DAEMON_FLAG, SessionId, daemon_requested};
pub use cotter_derive::application;
pub use cotter_transport::{Address, AddressError, Connector, Listener, PipeName, UnixSocketPath};

mod app;
mod block_on;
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
	pub use cotter_codec;
}

/// cotter's wire surface: session lifecycle, and nothing about an application's messages.
pub use cotter_proto::cotter_capnp as proto;

/// The connected handle half of the framework.
#[cfg(feature = "client")]
pub mod client {
	pub use cotter_client::{AppCapability, AutoStart, Client, ClientError, Origin, daemon_log_path};
}

/// The daemon half of the framework.
#[cfg(feature = "server")]
pub mod server {
	pub use cotter_server::{
		Cancellation, CancellationSource, ExclusiveError, RunningServer, Server, Sessions,
		spawn_detached,
	};
}

/// The local transport for the current target: Unix sockets, or named pipes on Windows.
pub mod local {
	pub use cotter_transport_local::{
		Listener as LocalListener, bind, connect, daemon_address, default_address, parse_address,
	};
}

/// The imports a typical application needs.
pub mod prelude {
	pub use crate::{Address, SessionId};

	pub use crate::{
		Application, ApplicationConfig, ApplicationLifecycle, ApplicationRpc, ConnectionContext,
		ConnectionId, SpawnPolicy, StartContext, block_on, rpc,
	};

	#[cfg(feature = "client")]
	pub use crate::client::{AppCapability, Client};
	#[cfg(feature = "server")]
	pub use crate::server::{Server, Sessions};
}
