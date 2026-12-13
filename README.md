# cotter

[![ci](https://github.com/smohekey/cotter/actions/workflows/ci.yml/badge.svg)](https://github.com/smohekey/cotter/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/cotter.svg)](https://crates.io/crates/cotter)
[![docs.rs](https://docs.rs/cotter/badge.svg)](https://docs.rs/cotter)
[![license](https://img.shields.io/crates/l/cotter.svg)](#license)

<https://github.com/smohekey/cotter>

<!-- cargo-rdme start -->

A Rust framework for terminal applications that split into a long-lived local server and
attachable clients.

A `cotter` application is a single codebase exposed in two roles. The server holds the state
that matters — a board, a queue, a running job, a document — and owns the local socket or pipe
clients reach it through. The clients are the CLI invocations and TUI sessions a user types
into: they attach, exchange calls through the application's own capability, and may detach and
reattach without ending what the server is holding.

The name is the cotter pin: the small retaining pin that keeps a wheel on its axle, easy to
overlook and the reason the attached part stays attached. The awkward failures in a local
client/server application are rarely protocol errors — they are sockets left behind by a crashed
server, a TUI that dies and takes a session with it, and a daemon nobody can find. Retention is
the part of the problem worth naming after.

## Installing

```toml
[dependencies]
cotter = { version = "0.1.0-alpha.1", features = ["client", "server"] }
```

Enable only the half an application runs; a crate that only defines a schema needs neither,
and generated bindings additionally depend on `capnp` itself.

## Features

Nothing is enabled by default; pick the halves an application actually runs.

- `client` — `client::Client`, the callback API that owns the connection thread.
- `server` — `server::Server`, the session registry, and the dispatch helpers.
- `client` + `server` — the canonical case: one executable that serves when started as a daemon
  and acts as a client otherwise. `Client::connect_or_start` starts that daemon on demand, so a
  user never runs a `serve` command. `examples/counter` is built this way.

The vocabulary — `SessionId`, `Address`, and `proto` — is always available, so a crate that
only defines a schema can depend on `cotter` without either half.

## One executable

The server is not something a user starts. The first client invocation finds nothing listening,
re-executes its own binary with [`DAEMON_FLAG`], detached from the terminal, and waits for it to
answer; later invocations find that daemon and use it. The binary's `main` therefore has two
short branches, and neither is a subcommand anyone types:

```text
fn main() -> Result<(), Box<dyn std::error::Error>> {
    if cotter::daemon_requested() {
        let address = cotter::local::daemon_address()
            .ok_or("the daemon flag was not followed by an address")??;
        return serve(&address);
    }

    let address = cotter::local::default_address("my-app")?;
    let auto = cotter::client::AutoStart::current_executable()?;
    let (client, _origin) = cotter::client::Client::connect_or_start(&address, &auto)?;
    // ... the CLI or TUI proper, using `client`.
    Ok(())
}
```

A daemon started this way writes its output beside its socket — see
`client::daemon_log_path` — because there is no terminal left to read it from. By default it
runs until it is asked to stop; `server::Server::exit_when_empty` is what makes it leave once
its sessions are gone, which is usually what a client-started daemon wants.

## Example

cotter supplies the two halves and the endpoint between them; the application supplies one
schema and one capability. `examples/counter` is the compiling version of this sketch.

```text
// Server: cotter owns the socket, the session registry and shutdown.
let listener = cotter::local::bind(&address)?;
cotter::server::Server::new(|sessions| MyApp::capability(sessions))
    .serve_with_signals(listener)?;

// Client: one callback per unit of work; capabilities never leave cotter's thread.
let client = cotter::client::Client::connect(&address)?;
let value = client.call(|backplane| async move {
    let app: app_capnp::Client = backplane.app().await?;
    let mut request = app.bump_request();
    request.get().set_by(1);
    Ok::<_, cotter::capnp::Error>(request.send().promise.await?.get()?.get_value())
})??;
```

## Composition

cotter never sees an application's protocol. The application defines its own `.capnp` schema,
builds its root capability from `server::Sessions`, and its clients recover that capability
through `client::AppCapability` cast to their own generated type. `capnp` and `capnp_rpc`
are re-exported so an application's `impl` blocks use exactly the versions cotter was built
against.

<!-- cargo-rdme end -->

## Status

`0.1.0-alpha.1` is published: the facade and the eight crates it depends on are on crates.io, each
with a docs.rs page. The alpha reserves the names and is usable; it does not promise a stable API.

What works, on Unix and Windows alike:

- one executable per application: a client starts the daemon itself, detached from the terminal,
  and `Server::exit_when_empty` lets it leave once its sessions are gone;
- one attachment per session, with `detach`, reattach, and a generation-guarded release;
- the application's own capability through `backplane.app()`, and `Sessions` for takeover;
- dispatch helpers: `spawn_detached`, `Cancellation`, and `Sessions::exclusive`;
- graceful shutdown with lifecycle notices, and an opt-in idle sweep;
- single-instance locking, a private socket directory, and stale-socket cleanup.

CI runs the suite on Linux, macOS and Windows — the Windows job is what executes the named-pipe
transport. Not in this alpha: client reconnect after a server restart, and an in-memory transport
for tests.

The reasoning behind each design choice is in [Decisions](#decisions); what changed is in
[CHANGELOG.md](CHANGELOG.md).

## Workspace layout

| Crate | Path | Role |
| --- | --- | --- |
| `cotter` | `crates/cotter` | Facade. One dependency, `client`/`server` features, `capnp` re-exported. |
| `cotter-core` | `crates/cotter-core` | Session identity only, runtime- and codec-agnostic. |
| `cotter-proto` | `crates/cotter-proto` | cotter's schema and its committed Cap'n Proto bindings; session lifecycle only. |
| `cotter-transport` | `crates/cotter-transport` | `Address`, and the `Listener`/`Connector` traits over `futures::io`. No platform. |
| `cotter-transport-unix` | `crates/cotter-transport-unix` | Unix domain sockets: bind under a `.lock` file, dial, default address, `0600`. |
| `cotter-transport-named-pipe` | `crates/cotter-transport-named-pipe` | Windows named pipes: name claimed on first accept, one instance per client. |
| `cotter-transport-local` | `crates/cotter-transport-local` | Re-exports the platform transport, so nothing above names a socket or a `cfg`. |
| `cotter-server` | `crates/cotter-server` | Listener, session registry, session lifetime, shutdown. |
| `cotter-client` | `crates/cotter-client` | Shared connected handle: dial, call, attach, reattach. |
| `cotter-tests` | `crates/cotter-tests` | Integration tests that need both halves. `publish = false`. |

`xtask/` is a workspace member that is not part of the library: it regenerates the Cap'n Proto
bindings and therefore needs the C++ `capnp` compiler. Nothing else does.

`examples/counter/` is a worked consumer: its own `counter.capnp`, its own capability, its own
state. It shows the two places a consumer meets the framework — `Sessions` on the server side,
`AppCapability` on the client side — and doubles as a runnable demo:

```sh
cargo run -p cotter-example-counter -- serve
cargo run -p cotter-example-counter -- bump 0 2    # mints session 1, prints "session 1: 2"
cargo run -p cotter-example-counter -- bump 1 3    # prints "session 1: 5"
cargo run -p cotter-example-counter -- value 1
```

Front-ends (`cotter-cli`, `cotter-tui`) join them in `crates/` when they exist. Rendering and
command parsing live there, never in the shared client crate.

Transport is split one level further. `cotter-transport` holds `Address` and the
`Listener`/`Connector` traits, expressed over `futures::io` so the runtime stays above them.
`cotter-transport-unix` and `cotter-transport-named-pipe` implement those traits — each crate is
empty and dependency-free off its own platform — and `cotter-transport-local` re-exports whichever
one this target has, so servers and clients never name a socket, a pipe, or a `cfg`.

## Decisions

- **Wire format and RPC: Cap'n Proto.** `cotter-proto` holds cotter's schema and its committed
  bindings; `capnp-rpc` supplies the protocol state machine, framing, and capability table. Its
  level-1 feature set — a trusted peer, no cryptographic security layer — is exactly what a local
  socket guarded by filesystem permissions wants. A spike (`spike/capnp-rpc`, investigation
  material, not project source) demonstrated the three properties that motivated the choice:
  sessions as capabilities, detach and reattach across connections, and server push through a
  capability the client supplies.
- **Protocol: composition, application-owned schemas.** cotter ships one small schema
  (`backplane`, `session`, `lifecycle-sink`, `detach-reason`) describing session lifecycle and
  nothing about application messages. An application defines its own schema and hands cotter its
  root capability through the untyped `capability` field of `backplane.app()`. The type parameter
  that recovers the typing lives in **cotter's Rust API**, not in the schema: `backplane.app::<App>()`
  casts once inside cotter, so
  application code writes no cast, generated types stay unparameterised, and non-Rust
  implementations do not have to instantiate a generic. Schema generics were evaluated and work,
  but they put `Client<App::Owned>` into every caller's signatures. No schema inheritance (Cap'n
  Proto has none) and no derive macro: the generated API stays idiomatic Cap'n Proto, and an
  application's protocol stays describable in another language.
- **Runtime: capnp-rpc on one thread.** `RpcSystem` is `!Send` (everything in it is `Rc`-based), so
  a thread per connection does not compile; one `LocalSet` drives every connection and the session
  registry lives beside it. That is acceptable for a local control socket. cotter hosts the reactor
  on its own thread, so an embedding application never has to run a `LocalSet` or know about one.
- **One attachment per session; sessions outlive clients.** `attach` refuses while a session is
  already attached. An attachment ends when the client drops its session capability — `capnp-rpc`
  reports the release, the server drops the handle, and the attachment is gone — or when the
  connection closes, or when `detach` says so. Because an attachment cannot outlive the entity that
  holds the capability, and a capability cannot leave the client's thread, a client holds a session
  for exactly the scope it obtained it in. Several simultaneous views of one session — a second TUI
  pane, a watcher — are a higher-layer concern the application builds on its own capability, not
  something the framework multiplexes.
- **Takeover is application policy; ending an attachment is a framework mechanism.** cotter never
  displaces an incumbent on its own. Instead the application's capability builder receives a
  `Sessions` handle whose `release` ends a session's attachment, so an application implements
  takeover as release-then-attach and decides when that is acceptable. The handle is a Rust API,
  deliberately not a wire method: a `kill(id)` on the backplane would let any client end any
  session. Attachments carry a generation, so a released client's handle can never end or disturb
  the attachment that replaced it.
- **Client API: a callback, not a handle.** `capnp-rpc`'s `RpcSystem` is `!Send` and so is every
  capability in it, so a capability cannot cross to the caller's thread. `cotter-client` therefore
  runs its own thread and takes closures: `client.call(|backplane| async { … })` executes on that
  thread with the bootstrap capability in hand, and returns only a `Send` result. Applications
  never start a reactor or see a capability escape a thread; the cost is that their work runs on
  cotter's thread, and a session is held for the scope of the closure that attached to it.
- **Dispatch detachment is a helper, not a proxy.** cotter cannot intercept calls into an
  application's own capability — it hands that capability to the client and never sees the calls —
  so it cannot wrap arbitrary handlers. Instead it exports `spawn_detached`, which runs a handler as
  its own task so a dropped call cannot tear the work in half, and `Cancellation`, whose signal an
  attachment fires when it ends. `Sessions::cancellation` hands that signal to a handler that knows
  its session, so the work can stop deliberately rather than be dropped by surprise. An application
  that uses the helpers gets correct-by-default, cancellable-deliberately handlers; one that does
  not inherits `capnp-rpc`'s cancel-on-disconnect behaviour, which the spike showed drops a handler
  mid-`await`. `Sessions::exclusive` bundles the three properties into one call: it takes the
  session's turn *inside* the spawned task, so handlers for one session cannot interleave, a dropped
  call cannot tear the work, and a dropped call cannot release the turn early.
- **Naming is the application's.** cotter addresses sessions by the id it assigns and keeps no
  name registry; an application that wants `attach("work")` resolves the name through its own root
  capability. That is also why the application capability hangs off `backplane.app()` rather than
  off `attach`: the entry point has to exist before any session id is known. cotter guarantees only
  that an id stays stable for the session's lifetime.
- **Idle sweep is opt-in, off by default, and lives in the server.** Session lifetime is not the
  transport's to decide: the whole premise is that a session outlives its connection, and a socket
  has no notion that sessions exist. `cotter-server` can therefore sweep *detached* sessions after
  a configured TTL, but only when the application asks for it. A sweep never touches an attached
  session, so it can never surprise a live client, and it can never deliver a lifecycle notice
  either — which is why `DetachReason` has no `reaped`.
- **Lifecycle notices are cotter's, and limited to outcomes cotter decides.** The sink carries
  `revoked` and `serverShutdown`: the two ways cotter can end an attachment while a client is still
  there to hear about it. Anything about other clients, or about application events, is the
  application's own capability calling back. A registration is scoped to one attachment rather than
  to the session, so a client that reattaches registers a fresh sink and the server never has to
  prune one left behind by a disconnection.
- **Transport: traits, then one crate per platform, then a local alias.** `cotter-transport` holds
  `Address` and the `Listener`/`Connector` traits over `futures::io`, so the runtime cannot leak
  into them. `cotter-transport-unix` and `cotter-transport-named-pipe` implement them and are
  tokio-bound; `cotter-transport-local` picks one by target. A transport impl yields connected
  `futures::io` streams, which is already what `capnp-rpc` consumes, so no compat adaptor appears
  above the transport.
- **A server is connectable before `start` returns.** `Server::start` blocks until the listener has
  prepared itself: on Unix that is already true after `bind`, and on Windows it is the moment the
  first pipe instance exists. Without it, a client dialling a just-started server would race the
  instance's creation.
- **The two platforms solve single-instance differently, because the platforms differ.** Unix
  binds under an advisory lock on `<socket>.lock` and chmods the socket `0600`. A named pipe has no
  lock file: the first instance created owns the name, which *is* the exclusivity, and a pipe
  instance serves exactly one client, so accepting prepares the successor before handing the
  current instance over.
- **Privacy differs, and the difference is documented rather than papered over.** Unix gives the
  `0600`-in-`0700` guarantee above. A named pipe carries the default Windows security descriptor,
  which lets other local users open it read-only — not the same promise. Remote clients are refused
  on both (`PIPE_REJECT_REMOTE_CLIENTS` is set, and Unix sockets are local by construction).
- **Discovery is boring and predictable.** `default_address` prefers `XDG_RUNTIME_DIR` and falls
  back to the temporary directory, and puts the socket inside a per-application directory created
  `0700`, so it is unreachable to other local users from the moment it exists; the `0600` chmod is
  then belt-and-braces. Addresses are validated against the platform's socket path limit at
  construction rather than at `bind`, and a server binds under an advisory lock on `<socket>.lock`,
  so a second instance fails before it touches the socket. Stale socket files are removed on bind,
  but a non-socket at the address is never deleted. A caller supplying their own path keeps the
  brief post-bind window, since the directory is theirs to secure.
- **A failed accept is retried, not fatal.** The accept loop backs off from 10 ms to 1 s and keeps
  serving, because accept failures are client-level or resource-level events (fd pressure, a
  Windows client that vanished mid-connect), and ending the process would drop every other session
  with them. Shutdown stays responsive while the loop waits.
- **Facade: one crate, halves opt-in.** `cotter` re-exports the vocabulary always, and the two
  halves behind `client` and `server` features with neither on by default, so an application
  declares exactly what it runs. It also re-exports `capnp` and `capnp-rpc`, because a consumer must
  write `impl` blocks against the same versions cotter was built with. One thing it cannot hide:
  generated bindings refer to `::capnp::…` absolutely, so any crate owning a schema depends on
  `capnp` itself.
- **One executable; the client starts the server.** A cotter application is not shipped as a
  separate daemon program, and a user never types `serve`. The first client invocation finds nothing
  listening, re-executes its own binary with cotter's `--cotter-daemon` flag — detached, as a new
  session on Unix and with `DETACHED_PROCESS` plus its own process group on Windows — and waits for
  the daemon to answer. Later invocations find it already running. Only a connect failure that means
  "nothing is there" starts one: a busy endpoint or a transport error is reported instead, so a
  running server is never disturbed. A daemon that exits before accepting a connection is reported
  with its exit status and log, not as a bare connect failure. Its output goes to a log beside the
  socket, because a detached process has no terminal; `Client::connect_or_start` and
  `local::daemon_address` are the two halves of the contract, and `DAEMON_FLAG` is the one argument
  between them.
- **A client-started daemon exits when it runs out of sessions.** `Server::exit_when_empty` is opt-in
  and off by default, like the idle sweep, because a server whose sessions are the point should not
  disappear on its own. It stops after a one-second empty grace, which covers the moment between the
  daemon reporting ready and its starter creating the first session. Session lifetime still decides
  when that is: the server is empty when the registry is, and only a sweep removes a session, so the
  two settings are meant to be used together.
- **Codegen: committed bindings.** `cotter-proto` has no build script, so depending on cotter needs
  only the `capnp` runtime crate — never the C++ compiler. `cargo run -p xtask` regenerates the
  bindings from the schema, and the result is reviewed and committed like any other source. The
  workspace MSRV is 1.87 because capnp 0.28 requires it.
- **No codec in the vocabulary.** `cotter-core` carries no serialization dependency: `SessionId`
  offers `Display` and `FromStr`, and capabilities are the only thing that crosses a connection.
- **Nothing survives a server restart.** Sessions live in memory, so a restarted server starts empty and
  a client's attach fails, exactly as it does for a swept session. Durability is the application's:
  it can persist its own state and resume through its own capability, which is the same boundary as
  naming. cotter therefore promises a session outlives its *clients*, not its server.

## Decisions still open

- **Authorisation.** On a local socket every client is the same user, so cotter cannot tell callers
  apart; whether a client may attach to a session it did not create is presumably yes, with any
  gating done inside the application's own capability. Worth confirming rather than assuming.

## Development

```sh
cargo fmt --all
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets

# After editing crates/cotter-proto/schema/cotter.capnp (needs the C++ capnp compiler):
cargo run -p xtask && cargo fmt --all

# After editing the facade's crate docs, which own this README's description section:
cargo rdme --manifest-path crates/cotter/Cargo.toml -r README.md \
    --intralinks-strip-links --heading-base-level 1 -f
```

The description section between the `cargo-rdme` markers is generated from `crates/cotter/src/lib.rs`
so the crate docs and the README cannot drift; CI fails if they do.

Formatting uses tabs and disables rustfmt's width heuristics; see `rustfmt.toml`. `cargo fmt` on
stable warns about the nightly-only `imports_granularity` option and skips it.

CI (`.github/workflows/ci.yml`) runs the same checks on Linux, macOS, and Windows, and checks the
declared 1.87 MSRV. The Windows job is the one that actually executes the named-pipe transport.

## Releasing

Every internal dependency carries both `path` (for development) and `version` (what a published
crate records). A release is therefore an ordered sequence at one shared version, publishing each
crate only once the ones it depends on are on crates.io:

```text
cotter-core            cotter-transport            cotter-proto
cotter-transport-unix  cotter-transport-named-pipe
cotter-transport-local
cotter-server          cotter-client
cotter
```

`cargo publish --dry-run -p <crate>` is the check before each step; a dependent crate fails with
`no matching package named ...` until its dependencies are up, which is expected. `xtask`,
`examples/counter` and `cotter-tests` are `publish = false`.

No publishable crate may dev-depend on another publishable crate. Cargo refuses to package a crate
whose dev-dependencies are not on the registry yet, so such a cycle blocks both forever — which is
why the tests that need a server and a client together live in `cotter-tests` rather than in either
half.

Only `cotter` is the supported surface. The internal crates are published because a published crate
cannot depend on an unpublished one, and should be treated as implementation detail. docs.rs builds
the facade with all features, since it has no default features.

Releases are driven by `release-plz` (`.github/workflows/release-plz.yml`): it opens a release pull
request that bumps the shared version and updates `CHANGELOG.md`, and merging that request publishes
every crate in dependency order and creates the tags and GitHub releases. It needs a
`CARGO_REGISTRY_TOKEN` repository secret.

## License

MIT OR Apache-2.0 — see [LICENSE-MIT](LICENSE-MIT) and [LICENSE-APACHE](LICENSE-APACHE).
