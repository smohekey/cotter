# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0-alpha.2](https://github.com/smohekey/cotter/compare/cotter-v0.3.0-alpha.1...cotter-v0.3.0-alpha.2) - 2026-12-26

### Added

- *(rpc)* support stable wire identities ([#32](https://github.com/smohekey/cotter/pull/32))

## [0.3.0-alpha.1](https://github.com/smohekey/cotter/compare/cotter-v0.2.0...cotter-v0.3.0-alpha.1) - 2026-12-23

### Added

- add restricted Windows named pipes ([#26](https://github.com/smohekey/cotter/pull/26))
- [**breaking**] add lazy promise pipelining ([#23](https://github.com/smohekey/cotter/pull/23))

### Other

- *(deps)* bump the cargo group across 1 directory with 5 updates ([#28](https://github.com/smohekey/cotter/pull/28))
- Split Cotter application roles and isolate local endpoints ([#21](https://github.com/smohekey/cotter/pull/21))

## [0.2.0](https://github.com/smohekey/cotter/compare/cotter-v0.2.0-alpha.5...cotter-v0.2.0) - 2026-12-18

### Other

- prepare 0.2.0 release ([#19](https://github.com/smohekey/cotter/pull/19))

## [0.2.0-alpha.5](https://github.com/smohekey/cotter/compare/cotter-v0.2.0-alpha.4...cotter-v0.2.0-alpha.5) - 2026-12-18

### Other

- [**breaking**] rename Capnp derive to Codec and normalize RPC attributes ([#17](https://github.com/smohekey/cotter/pull/17))

## [0.2.0-alpha.4](https://github.com/smohekey/cotter/compare/cotter-v0.2.0-alpha.3...cotter-v0.2.0-alpha.4) - 2026-12-16

### Added

- *(runtime)* make daemon shutdown awaitable and hold the address ([#13](https://github.com/smohekey/cotter/pull/13))

## [0.2.0-alpha.3](https://github.com/smohekey/cotter/compare/cotter-v0.2.0-alpha.2...cotter-v0.2.0-alpha.3) - 2026-12-16

### Added

- *(rpc)* add request streaming ([#9](https://github.com/smohekey/cotter/pull/9))

## [0.2.0-alpha.2](https://github.com/smohekey/cotter/compare/cotter-v0.2.0-alpha.1...cotter-v0.2.0-alpha.2) - 2026-12-16

### Other

- release v0.2.0-alpha.1 ([#3](https://github.com/smohekey/cotter/pull/3))

## [0.2.0-alpha.1](https://github.com/smohekey/cotter/compare/cotter-v0.1.0-alpha.1...cotter-v0.2.0-alpha.1) - 2026-12-15

### Added

- *(client)* start the daemon from the client, so one executable is enough ([#4](https://github.com/smohekey/cotter/pull/4))

### Other

- RPC v2: structural RPC, application runtime, and 0.2.0-alpha.1 ([#5](https://github.com/smohekey/cotter/pull/5))
- bring the README and changelogs up to date

## [0.1.0-alpha.1](https://github.com/smohekey/cotter/releases/tag/cotter-v0.1.0-alpha.1) - 2026-12-13

### Other

- *(release)* prepare the 0.1.0-alpha.1 publish
- *(facade)* show the server and client shape in the crate docs
- *(workspace)* bootstrap the cotter Rust workspace
