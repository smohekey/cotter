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
//! - `client` + `server` — an application that ships both binaries, which is the common case and
//!   what `examples/counter` does.
//!
//! The vocabulary — `SessionId`, `Address`, and `proto` — is always available, so a crate that
//! only defines a schema can depend on `cotter` without either half.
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
pub use cotter_core::SessionId;
pub use cotter_transport::{Address, AddressError, Connector, Listener, PipeName, UnixSocketPath};

/// cotter's wire surface: session lifecycle, and nothing about an application's messages.
pub use cotter_proto::cotter_capnp as proto;

/// The connected handle half of the framework.
#[cfg(feature = "client")]
pub mod client {
	pub use cotter_client::{AppCapability, Client, ClientError};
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
#[cfg(any(feature = "client", feature = "server"))]
pub mod local {
	pub use cotter_transport_local::Listener as LocalListener;
	pub use cotter_transport_local::{bind, connect, default_address};
}

/// The imports a typical application needs.
pub mod prelude {
	pub use crate::{Address, SessionId};

	#[cfg(feature = "client")]
	pub use crate::client::{AppCapability, Client};
	#[cfg(feature = "server")]
	pub use crate::server::{Server, Sessions};
}
