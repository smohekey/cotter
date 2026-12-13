# Changelog

Notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) with one version shared by every crate in
the workspace.

Entries are generated from conventional commits by `release-plz`; edit them before releasing if a
commit's wording does not read well.

## Unreleased

### Added

- The `cotter` facade, with `client` and `server` features and neither on by default.
- Server: session registry, attach/detach/reattach with one attachment per session, generation-guarded
  release, the embedding application's `Sessions` handle, opt-in idle sweep, and graceful shutdown
  that tells attached clients `ServerShutdown`.
- Dispatch helpers: `spawn_detached` so a dropped call cannot tear a handler in half, `Cancellation`
  tied to an attachment, and `Sessions::exclusive` for one handler per session at a time.
- Client: the callback API that owns the connection thread, `AppCapability` for recovering an
  application's own capability, and a re-entrancy guard.
- Transports: Unix domain sockets (single-instance lock, `0600` socket) and Windows named pipes (the
  name is the lock, one instance per client), behind `Listener`/`Connector` traits over `futures::io`.
- Wire format: a Cap'n Proto schema describing session lifecycle only, with bindings committed so
  consumers need no C++ compiler.
- `examples/counter`: a worked consumer with its own schema and capability.
