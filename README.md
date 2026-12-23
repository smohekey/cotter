# cotter

[![ci](https://github.com/smohekey/cotter/actions/workflows/ci.yml/badge.svg)](https://github.com/smohekey/cotter/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/cotter.svg)](https://crates.io/crates/cotter)
[![docs.rs](https://docs.rs/cotter/badge.svg)](https://docs.rs/cotter)
[![license](https://img.shields.io/crates/l/cotter.svg)](#license)

<https://github.com/smohekey/cotter>

<!-- cargo-rdme start -->

A Rust framework for applications split into a local daemon and foreground clients.

A cotter application is one codebase that runs in two roles. The daemon holds the state that
matters — a counter, a board, a running job — and owns the local socket or named pipe clients
reach it through. Each client invocation is a normal process that calls the application's root
interface through `Client`; the daemon is started on demand and the same application
code serves it.

The RPC layer is written in Rust, not in a `.capnp` schema. An application declares ordinary
traits with `#[rpc]`, implements them on its state type, and cotter generates the wire
structs, fingerprints, clients, and dispatch parts. Cap'n Proto is only the serialization
format.

## Installing

```toml
[dependencies]
cotter = "0.3.0-alpha.1"
```

The facade is the only dependency an application needs. Applications that define their
protocol in a separate library crate depend on `cotter` there too, so the generated code and
the runtime agree on one set of crates.

## Shape

Implement the shared `Application` trait and the two invocation roles on the type
that implements the root RPC interface.

```rust
use std::process::ExitCode;

use cotter::{
    Application, ApplicationClient, ApplicationServer, Client, ServerInitContext,
    rpc::{Fault, rpc},
};

#[rpc]
trait Greet {
    async fn greet(&self, name: String) -> Result<String, Fault>;
}

struct GreetApp;

impl Greet for GreetApp {
    async fn greet(&self, name: String) -> Result<String, Fault> {
        Ok(format!("Hello, {name}!"))
    }
}

#[cotter::application(rpc = crate::Greet)]
impl Application for GreetApp {
    type Error = Fault;
}

impl ApplicationClient for GreetApp {
    async fn main(app: Client<Self>) -> ExitCode {
        let name = std::env::args().nth(1).unwrap_or_else(|| "world".to_owned());
        match app.greet(name).await {
            Ok(message) => {
                println!("{message}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        }
    }
}

impl ApplicationServer for GreetApp {
    type MainState = ();

    fn init(_: &mut ServerInitContext) -> Result<(Self, ()), Fault> {
        Ok((Self, ()))
    }
}

#[cotter::main]
async fn main() -> ExitCode {
    GreetApp::run().await
}
```

`Client` performs no I/O when created. Its first method call dials the daemon, starts
one by re-executing the current binary if allowed, and completes the handshake. Clones
share the link. A disconnected link is re-established before the next call.

## Capabilities

RPC methods return `Result<T, E>` where `E: cotter::rpc::Error`. Parameters and results are
ordinary Rust values; a capability is a `Cap<T>` field carrying a handle for
another object exported by the peer. A root method can return a session capability, and the
client can call it through the same connection:

- Encoding a local capability exports it and grants the peer a reference; dropping the last
  reference sends a best-effort `Release`, and the server drops the object.
- A capability received from the peer can be called, but encoding it back is refused with
  `ReExportUnsupported`.
- Calls on a capability in a pending result can be pipelined before the parent call completes:
  `app.create().bump(1).await?` queues both calls without waiting for the session to exist.
  Structured result capabilities use generated pipeline views, streams can start on promised
  capabilities, and local capabilities dispatch in-process.
- Dropping a call cancels its handler unless the method is marked `#[cotter(detached)]`.

Applications that want sessions implement them on top of capabilities: an id map, attachment
objects with generation guards, an application-defined takeover policy, a sweep, and a
tracked keepalive task. Sessions are a pattern, not a framework concept.

## One executable

`Application::run` selects the role before any application argument parsing. Autostart
relaunches the current executable with `DAEMON_ENV_VAR` set and passes the endpoint and
startup channel in private launch data. It waits for the child to claim the endpoint and
cleans up an unclaimed launch on timeout or cancellation. For a direct launch, set
`COTTER_DAEMON` to the socket or pipe address. The daemon claims the endpoint before calling
`Application::config` or `ApplicationServer::init`. Unix autostart uses an inherited startup
channel and restores stdin to `/dev/null` before those hooks. Relative Unix socket paths resolve
against the daemon's launch directory. Cotter runs initialization on the process main thread,
then starts the RPC worker. `ApplicationServer::STARTUP_TIMEOUT` gives the daemon 30 seconds
by default to reach readiness after claiming its endpoint. The default server main loop waits
for shutdown. The daemon output goes to `daemon_log_path`.

On Unix, when a usable `XDG_RUNTIME_DIR` is unavailable, Cotter uses a private directory
under the account home. If the runtime mount is read-only, Cotter uses the runtime socket
while a daemon is listening there and tries the home endpoint when the listener is absent.
Once the runtime mount is writable again, new connections use the runtime endpoint. A daemon
still running under the account home can be reached with its explicit address.
The home directory defaults to `.cotter-<application name>` and can be set with
`Application::HOME_RUNTIME_DIRECTORY`. The socket, lock, and log filenames in that directory
are scoped by the system hostname. Hosts sharing an account home need distinct hostnames.
When upgrading from an unscoped home endpoint, stop the existing daemon by configuring its
previous `daemon.sock` path explicitly and calling `Client::shutdown_daemon`.

Subprocesses inherit the daemon marker. An application launching another Cotter client from
its daemon should remove the marker with `Command::env_remove(cotter::DAEMON_ENV_VAR)`.

Open connections and tasks spawned through `ServerContext::spawn` keep the daemon alive.
Use `ServerInitContext::spawn` to register tracked startup task factories on the worker runtime.
Once shutdown starts, `ServerContext::spawn` returns `SpawnError`. Await final cleanup
directly in `ApplicationServer::shutdown`.
The daemon retires when its work empties after a served connection, or after the startup
grace passes without a connection. A tracked task can keep state alive between invocations.

Graceful shutdown stops accepting application connections, cancels connections and drains
tracked work (bounded by `ApplicationConfig::shutdown_drain`, default two seconds, with a
configurable post-abort grace from `ApplicationConfig::shutdown_abort_grace`), then awaits
`ApplicationServer::shutdown` without a timeout. The worker then gives `ApplicationServer::main`
up to one second to finish. If the main thread is still blocked, Cotter terminates the daemon
with the address still claimed. During retirement, new application handshakes receive a
shutting-down fault and ordinary client calls wait for
the replacement — retrying both shutting-down and cut-off handshakes — within
`ApplicationConfig::start_timeout`. `Client::shutdown_daemon` uses that same budget to get
shutdown confirmation, then waits until cleanup has finished. Internal control connections
bypass the application lifecycle callbacks and work tracking. Long cleanup belongs in
`ApplicationServer::shutdown` (unbounded while the address is held) or tracked tasks with
a sufficient or unbounded `ApplicationConfig::shutdown_drain`. The worker runtime waits up to
one second for blocking tasks to finish. The entry runtime tears down on a separate thread,
and Cotter waits up to one second for that teardown before returning or resuming a panic.

## Errors and limits

Framework failures and application errors cross the wire as a `Fault`: a custom error type
carries one `#[cotter(protocol)]` variant holding `cotter::rpc::Fault`. Fault kinds cover
cancellation, disconnection, unknown interface or method, decode/encode failures, internal
failures, protocol violations, re-export refusal, shutdown, incompatible daemons, parent-call
dependencies, promise unavailability, and resource limits. Per-connection budgets and
deadlines are grouped in `cotter::rpc::Limits`; it includes `in_flight`, `streams`,
`pending_questions`, `pending_calls`, `retained_answers`, `unacknowledged_calls`, `queued`,
`queued_bytes`, `queued_control_bytes`, `frame`, `drain`, `write`, `handshake`, and `idle`. `ApplicationConfig`
overrides the address, spawn policy, start timeout, limits, opt-in idle timeout,
and daemon-side shutdown drain and abort grace.

## Transports

`local` picks Unix domain sockets or Windows named pipes for the current target. The
transport traits live in `cotter-transport` over `futures::io`, so the runtime stays above
them; `cotter-transport-unix` and `cotter-transport-named-pipe` hold the platform
implementations. On Unix the default endpoint is in a verified runtime directory or in
a private directory in the account home. Redox requires a usable verified runtime directory
for inferred addresses. Automatic creation of the private directory requires
atomic rename without replacement. An existing directory can be used if it passes the same
ownership and permissions checks. On Windows each account and session has its own pipe, and
Cotter verifies the server's identity before using it.

<!-- cargo-rdme end -->

## Streams

Methods marked `#[cotter(stream)]` return a typed stream that runs over the same connection:

```rust
use cotter::rpc::{Codec, Fault, Error, Stream, StreamMode, rpc};

#[derive(Codec)]
struct Event {
    seq: u32,
    message: String,
}

#[derive(Debug, Error)]
enum EventsError {
    Stopped,
    #[cotter(protocol)]
    Protocol(Fault),
}

#[rpc]
trait Events {
    #[cotter(stream)]
    async fn watch(&self, count: u32) -> Result<Stream<Event, EventsError>, EventsError>;
}
```

The service builds a local stream with `Stream::channel(mode)` (returning a `StreamSender` and
`Stream` pair) or `Stream::spawn(mode, |tx| async move { ... })`, which owns and cancels the
producer task with the stream. The producer chooses its buffering policy:

- `StreamMode::reliable(window)` applies credit-window backpressure; `send().await` waits for buffer
  space.
- `StreamMode::drop_oldest(capacity)` and `StreamMode::drop_newest(capacity)` drop on overflow
  without blocking the producer.
- `StreamMode::coalescing(capacity, merge)` merges the incoming item into the buffered tail when
  full.

The client receives a `Stream<T, E>` implementing `futures_core::Stream<Item = Result<T, E>>` and an
inherent `next().await`. Items are `Ok(T)`; an application error is a terminal `Err(E)` followed by
`None`, while a failed startup is the outer `Result::Err(E)`. Dropping the client stream cancels the
producer. Connection loss ends live streams with `Disconnected` and never replays them; explicit
shutdown ends them with `Fault::shutdown()`, and a clean half-close lets streams drain within the
connection drain deadline. Stream items may contain `Cap` fields with the same export/import and
release semantics as ordinary results. `Limits::streams` bounds concurrent streams and
`Limits::stream_window` bounds the requested window.

`examples/events/` is the minimal streaming example:

```sh
cargo run -p cotter-example-events -- watch 3
cargo run -p cotter-example-events -- watch 0
cargo run -p cotter-example-events -- fail 2
```

## Status

`0.3.0-alpha.1` previews the application roles and per-account endpoints.
`0.2.0` introduced the RPC v2 rewrite. Cap'n Proto is still the layout and serialization format, but
cotter no longer uses `capnp-rpc`: the protocol state machine, structural RPC layer, and
application runtime are written in Rust. Applications declare their protocol as ordinary traits
and never author a `.capnp` schema or run the Cap'n Proto compiler.

This is a breaking release. See [MIGRATION.md](MIGRATION.md) for the map from the legacy schema,
`AppCapability`, `Sessions`, `Client`, and `Server` APIs to the new traits, `Cap`,
`Application` and the invocation roles. The old `cotter-proto`, `cotter-core`,
`cotter-client`, and `cotter-server` crates are removed.

The workspace passes on Linux, macOS, and Windows. The Windows job is what runs the named-pipe
transport, because the examples and runtime tests exercise `cotter-transport-local` without
platform `cfg`s.

## Workspace layout

| Crate | Path | Role |
| --- | --- | --- |
| `cotter` | `crates/cotter` | Facade: `Application`, lifecycle, lazy link, daemon spawn/entry, `block_on`, transport re-exports, RPC re-exports. |
| `cotter-derive` | `crates/cotter-derive` | `#[cotter::application(rpc = crate::Root)]` bridge. |
| `cotter-rpc` | `crates/cotter-rpc` | Wire envelope, handshake, framing, capability tables, stream runtime, `Limits`, proxies and dispatch, error boundary. |
| `cotter-rpc-derive` | `crates/cotter-rpc-derive` | `#[rpc]` trait rewrite, `#[cotter(stream)]` methods, clients, dispatch parts, fingerprints, `#[derive(Error)]`. |
| `cotter-codec` | `crates/cotter-codec` | Cap'n Proto layout and encoding for plain Rust types, fingerprints, capability encode/decode context. |
| `cotter-codec-derive` | `crates/cotter-codec-derive` | `#[derive(Codec)]`. |
| `cotter-transport` | `crates/cotter-transport` | `Address`, and the runtime-neutral `Listener`/`Connector` traits over `futures::io`. |
| `cotter-transport-unix` | `crates/cotter-transport-unix` | Unix domain sockets: bind under a `.lock` file, dial, default address, `0600`. |
| `cotter-transport-named-pipe` | `crates/cotter-transport-named-pipe` | Windows named pipes: name claimed on first accept, one instance per client. |
| `cotter-transport-local` | `crates/cotter-transport-local` | Re-exports the platform transport and default address helpers. |
| `cotter-app-probe` | `crates/cotter-app-probe` | Process-level runtime tests (`publish = false`). |

`fuzz/` is a separate, workspace-excluded cargo-fuzz project with `decode_envelope` and
`decode_fault` targets; normal CI uses the `proptest` suites in `cotter-codec` and `cotter-rpc`.
The shared local-transport conformance suite runs against Unix sockets and Windows named pipes.

The examples are the end-to-end applications:

- `examples/greet/` — the minimal one-shot application: one root trait, two role implementations,
  `Deref`, `block_on`, and no daemon left behind. Run it with
  `cargo run -p cotter-example-greet -- cotter`.
- `examples/events/` — a minimal `#[cotter(stream)]` application: reliable server-to-client events, a
  startup error, and a terminal stream error. Try:
  `cargo run -p cotter-example-events -- watch 3`,
  `cargo run -p cotter-example-events -- watch 0`, or
  `cargo run -p cotter-example-events -- fail 2`.
- `examples/counter/` — the application-owned session pattern: create/attach/detach, session
  capabilities, generation guards, takeover, sweep, and a tracked keepalive task. Try:

```sh
cargo run -p cotter-example-counter -- attach
cargo run -p cotter-example-counter -- bump 1 --by 2
cargo run -p cotter-example-counter -- value 1
cargo run -p cotter-example-counter -- detach 1
cargo run -p cotter-example-counter -- sweep --idle-ms 0
cargo run -p cotter-example-counter -- stop
```

The counter example also honors `COTTER_COUNTER_ADDRESS` to point the demo at a non-default
endpoint (the CLI tests use it to isolate their daemon).

The `.capnp` fixtures used by the codec differential tests remain committed as generated Rust
bindings under `crates/cotter-codec/tests/fixture/`; no `.capnp` sources or C++ compiler are
needed to build the workspace.

## Decisions

- **Encoding, not RPC.** `capnp` remains the layout and serialization crate. Cotter's envelope and
  an application's protocol are ordinary Rust types and traits encoded to Cap'n Proto by cotter's
  derive; `capnp-rpc` is gone from the dependency graph.
- **Capabilities as values.** Capabilities cross the wire as `u64` handles in ordinary data fields,
  not as Cap'n Proto capability pointers. That keeps every service and future `Send` and lets the
  daemon run on a normal multi-threaded tokio runtime. Each connection keeps an export table with
  reference counts; encoding a capability grants a reference and `Release` drops it.
- **Bidirectional, with promise pipelining.** Both ends dispatch inbound calls and can pass
  callbacks; a capability received from the peer cannot be encoded back (`ReExportUnsupported`).
  Calls on capabilities in pending results chain directly (`app.create().bump(1).await?`) using
  promised-answer paths that resolve through structs, enums, and lists. Client methods are async
  and return owned values.
- **Streams are first-class.** `#[cotter(stream)]` methods return `Result<Stream<T, E>, E>`; items and
  terminal errors travel as dedicated stream frames with a producer-selected credit window or
  lossy/coalescing policy. A stream is tied to its connection: cancellation, shutdown, and
  disconnect have explicit outcomes, with no replay or reconnect magic.
- **One duplex endpoint.** `serve` and `ClientConnection` share an `Endpoint` that owns the
  ordered writer queue bounded by both envelope count and queued frame bytes, the outgoing request
  table, incoming cancellation tokens, the export table, and the connection state watch. Reader and
  writer failures tear down pending calls consistently; clean closes drain handlers up to a
  deadline.
- **Structural traits and fingerprints.** `#[rpc]` traits generate wire structs, async clients,
  object-safe dispatch parts, and runtime fingerprints covering the interface's wire identity,
  method ordinals, parameter/result shapes, list element sizes, union discriminants, capability
  interface identity, and the application error payload. The wire identity defaults to the Rust
  trait path. Pin the original path with `#[rpc(wire_id = "example_app::service::Service")]`
  to preserve it across a move or rename. Capability fields fingerprint interface identity plus
  method count to avoid recursive self-fingerprinting deadlocks.
- **Errors cross the boundary explicitly.** `Error::encode` consumes the application error and
  `Error::decode` reconstructs it; framework failures carry a `FaultKind`. An unreadable
  application payload becomes `Undecodable` rather than disappearing. Handshake fingerprint
  mismatches become `IncompatibleDaemon { reason, running, hint }` through a structured `Fault`.
- **Application face.** `Client<A>` is a lazy link that dereferences to the root client.
  `Application::run()` passes it to the foreground role. The first call dials and handshakes,
  starting the daemon if allowed by `ApplicationConfig::spawn_policy`. Concurrent first calls
  are single-flight. In-flight calls fail with `Disconnected` when the link dies and are never
  retried; the next call reconnects or respawns.
- **One executable, environment entry.** The client re-executes the current binary detached with
  `COTTER_DAEMON` in the environment to select daemon mode. Autostart passes the endpoint and
  handoff in private launch data. A direct launch sets `COTTER_DAEMON` to the address.
  Cotter claims the endpoint before preparing daemon state on the entry thread,
  then runs the optional server loop on the entry thread. Subprocesses inherit the marker;
  applications spawning Cotter clients should remove it with `env_remove`.
- **Lifetime is explicit work.** Open client connections and tasks spawned through
  `ServerContext::spawn` keep the daemon alive. Applications that need state across invocations
  hold a tracked keepalive task; `ServerContext::shutdown`, a signal, or
  `Client::shutdown_daemon` starts graceful shutdown. Shutdown keeps the address claimed
  until application cleanup finishes, and `Client::shutdown_daemon` waits for that
  completion. Internal control connections are separate from application lifecycle callbacks.
  The facade has no session registry, idle sweeper, or lifecycle notices; `counter` is the
  reference pattern for building those on capabilities.
- **Transports stay narrow.** `cotter-transport` holds `Address` and the `Listener`/`Connector`
  traits over `futures::io`; the Unix socket and Windows named-pipe crates implement them, and
  `cotter-transport-local` selects one by target. Platform details such as the single-instance
  lock, socket permissions, and named-pipe successor creation stay in those crates.
- **Codec fidelity is tested against `capnpc`.** Byte-level differential tests compare cotter's
  derived layout and encoding with committed `capnpc`-generated bindings. The C++ compiler is not
  part of a consumer's build or the workspace toolchain.
