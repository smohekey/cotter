//! Integration tests that exercise a cotter server and client together.
//!
//! The tests live in `tests/`; this crate exists only to hold them somewhere that is not a
//! published crate, because a dev-dependency between two publishable crates is a cycle: cargo
//! refuses to package a crate whose dev-dependency is not on the registry yet, so neither could
//! ever be published before the other.
