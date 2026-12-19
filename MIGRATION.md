# Migrating Cotter applications

## From 0.2 to the application roles

- Move shared configuration and the RPC binding to an `Application` implementation.
  Rename the lazy `Application<A>` client handle to `Client<A>`.
- Put foreground argument parsing and command execution in `ApplicationClient::main`.
  Use `#[cotter::main] async fn main()` to call the application's `run().await`.
- Replace `ApplicationLifecycle::start` with `ApplicationServer::init`, which prepares the
  RPC service and its main-thread state. Register tracked tasks with `ServerInitContext::spawn`
  so Cotter starts them after the instance claims its endpoint. Move connection and shutdown
  hooks to `ApplicationServer`. GUI daemons can drive their loop from `ApplicationServer::main`.
- Stop the old daemon with the old binary before upgrading. Windows pipe names now include
  the account SID and session ID. On Unix, a verified private `XDG_RUNTIME_DIR` keeps the
  existing socket path. Otherwise the socket moves to a private directory in the account home
  (by default `.cotter-<application name>`). Ensure that home supports Unix sockets and the
  path fits the system limit. Explicit addresses are still available through
  `ApplicationConfig::address`.

## From 0.1 to Cotter 0.2

`0.2.0` replaces the Cap'n Proto RPC layer (`capnp-rpc`, `cotter-proto`, `cotter-core`,
`cotter-client`, `cotter-server`) with a Rust-native protocol and application face. This is a
breaking release; the old runtime crates are removed.

## Removed crates and files

- `cotter-proto` — the session/backplane schema and generated bindings are gone. Protocol types
  are now Rust structs and traits in your own crate.
- `cotter-core` — `SessionId`, `DAEMON_FLAG`, and `daemon_requested` are gone. Sessions are an
  application pattern (see `examples/counter`); the daemon marker is now
  `cotter::DAEMON_ENV_VAR` (`COTTER_DAEMON`) carrying the address in the environment.
- `cotter-client` — replaced by `cotter::Application<A>`, `ApplicationLifecycle`,
  `#[cotter::application]`, and `ApplicationConfig`.
- `cotter-server` — replaced by the `cotter` runtime (listener, accept loop, lifecycle callbacks,
  tracked tasks, graceful shutdown).
- `capnp-rpc` and all `.capnp` schemas — removed from the dependency graph. `xtask` is gone; no
  Cap'n Proto compiler is required.
- The `client` and `server` features of the `cotter` facade — the new runtime is always available.

## Concept mapping

| 0.1 (capnp-rpc) | 0.2 (Rust RPC v2) |
| --- | --- |
| `.capnp` schema + generated bindings | `#[cotter::rpc]` traits and ordinary Rust structs/enums; `#[derive(cotter::rpc::Error)]` for application errors |
| `capnp_rpc::new_client(service)` | `Object::new().implements_<trait>(service)` / `Object::new().with(...)` |
| `app_capnp::app::Client` | Generated `RootClient` / concrete interface client newtype |
| `backplane.app()` returning an untyped capability | Root RPC methods on `#[cotter::application(rpc = crate::Root)]` directly on `Application<App>` |
| `client.call(\|backplane\| async { ... })` | `block_on(app.method(...))` in a CLI, or `app.method(...).await` in a TUI/async main |
| `Client::connect_or_start` + `AutoStart` | `Application::<App>::new()` or `with_config(ApplicationConfig::new()...)` |
| `DAEMON_FLAG` (`--cotter-daemon <address>`) in argv | `COTTER_DAEMON=<address>` in the child's environment; `Application::new()` must be first in `main` |
| `Server::new(...).serve_with_signals(listener)` | `ApplicationLifecycle::start` + the runtime's accept loop/signal handling; no manual listener wiring |
| `Server::exit_when_empty` / `idle_timeout` | Tracked `StartContext::spawn` work keeps the daemon alive; application-owned sweep in `counter`; opt-in `Limits::idle` / `ApplicationConfig::idle_timeout` |
| `Sessions::exclusive` / session registry / takeover | Application-owned id map + capability per session with generation guards (see `examples/counter`) |
| `capnp::Error` in handlers | `cotter::rpc::Fault` or your own `#[derive(cotter::rpc::Error)]` enum with one `#[cotter(protocol)] Protocol(Fault)` variant |
| `cotter::capnp` / `cotter::capnp_rpc` re-exports | `cotter::rpc::{Handles, Object, Cap, Proxy, Fault, ...}`; the layout crate is hidden plumbing under `cotter::rpc::__private::capnp` if needed |

## Capabilities and sessions

Capabilities are now `Cap<ClientType>` fields in ordinary messages. A method returning
`Result<Cap<SessionClient>, Error>` exports a session object; the client calls it through the same
connection and dropping the last reference sends `Release`, which drops the server object. A
capability received from a peer cannot be encoded back (`ReExportUnsupported`), and there is no
promise pipelining.

The framework no longer owns a session registry. `examples/counter` shows the recommended
pattern: root `create`/`attach` methods returning a session capability, generation-guarded attachment
handles, an application-defined takeover policy, a sweep for detached sessions, and a tracked
keepalive task that holds the daemon open across one-shot CLI invocations.

## Behaviour changes

- **Daemon entry and logs:** the child is re-executed with `COTTER_DAEMON=<address>` in the
  environment rather than argv; output still appends beside the socket (`daemon_log_path`).
- **Limits:** `Limits { in_flight, queued, queued_bytes, frame, drain, write, handshake, idle }`;
  `queued_bytes` bounds the total encoded bytes buffered for the writer (at least `frame`), and
  `idle` is unbounded by default and opt-in via `ApplicationConfig::idle_timeout` / `Limits`.
- **Errors:** a handshake fingerprint mismatch or rejecting handshake frame becomes
  `FaultKind::IncompatibleDaemon` with structured `IncompatibleDaemon { reason, running, hint }`
  (`Fault::incompatible()`), never auto-repaired. Protocol faults, cancellation, and disconnection
  map through your error's `#[cotter(protocol)]` variant.
- **One executable:** `Application::new()` checks `COTTER_DAEMON` and runs the daemon if set;
  otherwise it returns a lazy client. A first call starts the daemon if absent unless
  `SpawnPolicy::Never` is configured.
- **No compiler step:** application crates need only `cotter`; `cotter-codec`/`cotter-rpc` are
  re-exported through the facade and their derives resolve through the consuming manifest.
