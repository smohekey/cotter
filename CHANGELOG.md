# Changelog

Each crate in this workspace is published separately, so each keeps its own changelog.
`release-plz` maintains them from conventional commits and updates them in the release pull
request. The facade's changelog is usually the one a reader wants:

- [`crates/cotter/CHANGELOG.md`](crates/cotter/CHANGELOG.md)

Per crate:

- [`crates/cotter-transport/CHANGELOG.md`](crates/cotter-transport/CHANGELOG.md)
- [`crates/cotter-transport-unix/CHANGELOG.md`](crates/cotter-transport-unix/CHANGELOG.md)
- [`crates/cotter-transport-named-pipe/CHANGELOG.md`](crates/cotter-transport-named-pipe/CHANGELOG.md)
- [`crates/cotter-transport-local/CHANGELOG.md`](crates/cotter-transport-local/CHANGELOG.md)

The RPC v2 crates (`cotter-codec`, `cotter-codec-derive`, `cotter-rpc`, `cotter-rpc-derive`,
and `cotter-derive`) are new in the 0.2.0 line; their changelogs start with the release that
publishes them.
