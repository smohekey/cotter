//! Local transport for `cotter` servers and clients.
//!
//! Everything a `cotter` application moves between roles stays on one machine, so the transport is
//! deliberately not a network protocol. This crate holds the vocabulary that describes it — the
//! [`Address`] type and the [`Listener`]/[`Connector`] traits — without choosing a platform.
//!
//! The traits are expressed over [`futures_io`] rather than a runtime's IO traits, so the runtime
//! decision stays in the crates that host a reactor. `cotter-transport-unix` and
//! `cotter-transport-named-pipe` implement them, and `cotter-transport-local` picks one by target
//! so servers and clients never name a platform.

mod address;
mod address_error;
mod connector;
mod listener;
mod pipe_name;
mod unix_socket_path;

pub use self::{
	address::Address, address_error::AddressError, connector::Connector, listener::Listener,
	pipe_name::PipeName, unix_socket_path::UnixSocketPath,
};
