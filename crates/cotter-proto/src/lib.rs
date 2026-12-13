//! Wire types exchanged between a `cotter` server and its clients.
//!
//! This crate is the whole of cotter's wire surface: session lifecycle, and nothing about an
//! application's messages. It is kept out of `cotter-core` so an application can depend on the
//! vocabulary without pulling in Cap'n Proto, and separate from `cotter-transport` so the same
//! messages can travel over more than one local transport.
//!
//! # Composition
//!
//! cotter never describes or inspects an application's protocol. The application's root
//! capability crosses this schema through [`cotter_capnp::backplane::AppResults`] as an untyped
//! `Capability`, and cotter's Rust API casts it back to the application's own client type through a
//! type parameter. The wire stays simple and language-neutral; the typing lives in the caller.
//!
//! Naming is the application's too. cotter addresses sessions by the id it assigns and keeps no
//! name registry; an application that wants `attach("work")` resolves the name through its own
//! root capability.
//!
//! # Generated code
//!
//! [`cotter_capnp`] is generated from `schema/cotter.capnp` and committed, so depending on this
//! crate needs only the `capnp` runtime crate — not the C++ compiler. Regenerate after editing the
//! schema with `cargo run -p xtask`, and review the resulting diff like any other source.

/// Generated bindings for `schema/cotter.capnp`.
pub mod cotter_capnp;

/// The protocol version this crate implements.
///
/// Cap'n Proto handles compatible schema evolution by itself, so this only has to change when
/// something breaks: a server advertises it during the handshake and refuses clients that speak a
/// different version.
pub const PROTOCOL_VERSION: u16 = 1;
