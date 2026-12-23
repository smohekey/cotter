# Migrating Cotter applications

## From 0.2 to the application roles

- Move shared configuration and the RPC binding to an `Application` implementation.
  Rename the lazy `Application<A>` client handle to `Client<A>`.
- Put foreground argument parsing and command execution in `ApplicationClient::main`.
  Use `#[cotter::main] async fn main()` to call the application's `run().await`.
- Accept the lazy `Client<Self>` in `ApplicationClient::main`. Choose the spawn policy in
  `Application::config`. The default policy is `SpawnPolicy::Auto`, which relaunches the current
  executable. Remove calls to `ApplicationConfig::executable`.
- Replace `ApplicationLifecycle::start` with `ApplicationServer::init`, which prepares the
  RPC service and its main-thread state after the daemon claims its endpoint. Register tracked
  work on the worker runtime with `ServerInitContext::spawn`. Move connection and shutdown hooks
  to `ApplicationServer`. GUI daemons can drive their loop from `ApplicationServer::main`.
- Stop the old daemon with the old binary before upgrading. Windows pipe names now include
  the account SID and session ID. On Unix, a verified private `XDG_RUNTIME_DIR` keeps the
  existing socket path. Otherwise the socket moves to a private directory in the account home
  (by default `.cotter-<application name>`). Ensure that home supports Unix sockets and the
  path fits the system limit. Explicit addresses are still available through
  `ApplicationConfig::address`.
- Enums that derive `cotter::rpc::Error` now implement `Display` and `std::error::Error`.
  Derive or implement `Debug` for the enum. Add `#[cotter(no_std_error)]` to keep manual
  standard trait implementations or to use the RPC derive on an enum without `Debug`.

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
capability received from a peer cannot be encoded back (`ReExportUnsupported`). `0.2.0` itself had
no promise pipelining; see the upgrade section below for the pipelining changes after `0.2.0`.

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

## Upgrading from 0.2.0 (promise pipelining / envelope v4)

Cotter 0.3 uses wire envelope version 4. Upgrade both peers together and stop the v3 daemon
with its old executable before launching the new version. Peers with different envelope
versions fail the handshake.

- **Direct capability calls.** Generated clients for `Cap<T>` no longer expose `Cap::client()`.
  `Cap<C>` dereferences to the generated client and is directly callable: use
  `session.bump(1).await?` instead of `session.client()?.bump(1).await?`. Local capabilities also
  dispatch in process through the same client methods, and `#[cotter(detached)]` methods keep
  running after their caller drops the future. Once a generated detached unary call has been
  polled, dropping its future stops sending `Cancel` and drains the reply in the background while
  releasing the call's client `in_flight` permit; its grant ledger and acknowledgement slot remain
  until `Return`. Background draining after startup uses only a weak node reference, so a detached
  caller does not retain the lazy link or keep its connection open. The wire `Call` carries that
  detached declaration so the server can defer cancellation of a pending promised target; the
  resolved target's actual detach policy still decides whether it runs. Generated trait methods on
  `Proxy` delegate to the same client methods.
- **Client construction.** Generated client newtypes no longer have `Client::new(Proxy)`. They
  implement `From<Proxy>`, so construct them with `proxy.into()` or `Client::from(proxy)`. This
  avoids colliding with an RPC method named `new`. Custom `Caller` implementations also accept
  the shared `CallStatus` argument in `send_call` and an optional parent status in `send_stream`.
- **Promise-returning unary methods.** Generated unary client methods return a concrete
  `cotter::rpc::RemoteFuture<T, E>` instead of an opaque future. It still implements
  `Future<Output = Result<T, E>>` and `Send`, and additionally dereferences to the generated
  pipeline view of `T`. Capabilities inside pending results can be called before the parent call
  returns, for example `app.create().bump(1).await?`. Structured views expose fields, variant
  accessors for enums, and `.at(index)` for lists. Streaming methods keep their async result
  shape and can start on promised capabilities.
- **Limits.** `Limits` gains `pending_questions`, `pending_calls`, `retained_answers`, and
  `unacknowledged_calls`. `pending_questions` bounds promised calls waiting for an earlier
  answer; `pending_calls` bounds accepted inbound calls waiting for an execution slot;
  `retained_answers` bounds completed answers kept for later dependent calls;
  `unacknowledged_calls` bounds sent calls still awaiting their `Return` so cancelled calls keep
  enough grant state to release unused capability parameters. Exhausting a pending-call or
  question budget fails the affected call with `FaultKind::ResourceLimit`; exhausting the
  acknowledgement budget or a control-frame backlog closes the connection rather than leaking
  references or `Finish` state. Required control frames also have a separate
  `queued_control_bytes` byte budget so rejection and cleanup frames remain deliverable under
  data backpressure without bypassing byte accounting. Inbound admission no longer blocks the
  connection reader, so
  reply, cancellation, and finish processing continue while handlers wait for execution slots.
  Success replies retain an answer only when encoding the result granted at least one capability
  handle, so scalar results do not consume `retained_answers` slots.
- **Faults.** `FaultKind` gains `Dependency`, `ResourceLimit`, and `PromiseUnavailable`. A parent
  application failure reaches a dependent call wrapped in `FaultKind::Dependency` with the
  original `Fault` in its payload, so `decode_error` never applies the child method's application
  error schema to the parent's error. The wire `Outcome::Dependency` carries the original fault
  once; clients wrap it locally as `FaultKind::Dependency`, and nested dependencies flatten to the
  original cause. Handlers that forward a dependency fault keep that compact wire form, including
  terminal stream errors. Use `Fault::dependency_cause()` to inspect it. A promise whose answer was not
  retained is reported as `ResourceLimit` to the dependent call once the parent outcome is known.
- **Capability lifetimes and ownership.** A direct call keeps an imported capability's lease
  until the call frame is queued, so dropping the `Cap` before polling the future cannot send
  `Release` first. Calls and replies carry explicit grant manifests; decoding rejects capability
  handles outside the frame's declared grants, and unused or unimported capability grants are
  released on rejection, decode failure, and dropped results; grants from
  stream frames whose consumer is gone use that same bounded control budget. Capabilities decoded
  from a unary reply or stream item also use bounded cleanup until the result is handed to the
  application, then downgrade to the ordinary best-effort release policy; discarded replies and
  failed decodes remain bounded until released. A retained answer is released with `Finish`, which
  is delivered through the bounded control path; calls whose `Return` confirms the answer was not
  retained omit `Finish`, preventing scalar calls from consuming the control budget. A handler
  cannot return a remote stream as a local stream reply; dispatch rejects it instead of exposing
  an unusable zero-window stream.
- **Lazy links.** A pipelined chain stays bound to the connection that sent its parent. If that
  connection closes, the chain fails with `Disconnected`; only new root calls reconnect under
  `Application`'s lazy link.
- **Generated paths and ordinals.** Generated pipeline view types live in the hidden
  `__Cotter…Pipeline` namespace, and named-variant field views use unambiguous length-delimited
  hidden names in the enum's own scope, so their field types resolve normally and they do not
  collide with user type names or other derived types. Promised-answer paths use the same pinned wire ordinals as
  the codec for struct fields and named enum variant fields. Enum pipeline accessors use
  snake_case; if two payload variants normalize to the same accessor (for example `Http` and
  `HTTP`), or a payload accessor cannot be a Rust method name (for example `SELF`), `#[derive(Codec)]`
  reports a compile error and one variant must be renamed. Local message dispatch uses
  message-scoped capability tables instead of a caller-wide table.
- **Supertrait client views.** A derived client converts to each direct RPC supertrait client,
  for example `let base: BaseClient = (&derived).into(); base.open().watch().await`. Transitive
  supertraits chain through each typed view (for example `RootClient::from(&base)`).
