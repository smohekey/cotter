//! A failed accept must not end the server.
//!
//! The server treats an accept error as a client-level or resource-level problem — fd pressure on
//! Unix, a Windows client that vanished between creating the pipe handle and connecting — so it
//! backs off and keeps serving. This test wraps the real listener in one that fails every other
//! accept and checks that two clients still attach.

use std::{
	cell::Cell,
	error::Error,
	io,
	time::{Duration, Instant},
};

use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use cotter_proto::cotter_capnp::backplane;
use cotter_server::Server;
use cotter_transport::{Address, Listener};
use futures_util::io::AsyncReadExt;

struct FlakyListener {
	inner: cotter_transport_local::Listener,
	fail_next: Cell<bool>,
}

impl Listener for FlakyListener {
	type Connection = <cotter_transport_local::Listener as Listener>::Connection;

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		if self.fail_next.replace(false) {
			return Err(io::Error::other("induced accept failure"));
		}
		self.fail_next.set(true);
		self.inner.accept().await
	}
}

fn address(name: &str) -> Address {
	let app = format!("cotter-accept-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

/// Connects, attaches a fresh session, and reports whether the server minted one.
async fn attach_once(address: &Address) -> Result<bool, Box<dyn Error>> {
	let stream = cotter_transport_local::connect(address).await?;
	let (reader, writer) = stream.split();
	let network =
		twoparty::VatNetwork::new(reader, writer, rpc_twoparty_capnp::Side::Client, Default::default());

	let mut rpc_system = RpcSystem::new(Box::new(network), None);
	let backplane: backplane::Client = rpc_system.bootstrap(rpc_twoparty_capnp::Side::Server);
	let task = tokio::task::spawn_local(rpc_system);

	let mut request = backplane.attach_request();
	request.get().set_id(0);
	let response = request.send().promise.await?;
	let created = response.get()?.get_created();

	task.abort();
	Ok(created)
}

#[test]
fn a_failed_accept_does_not_end_the_server() -> Result<(), Box<dyn Error>> {
	let address = address("flaky");
	let listener = cotter_transport_local::bind(&address)?;
	let server = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(FlakyListener {
		inner: listener,
		fail_next: Cell::new(false),
	})?;

	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	let local = tokio::task::LocalSet::new();

	let outcome = local.block_on(&runtime, async {
		// The first accept succeeds; the one after it fails and must be retried.
		assert!(attach_once(&address).await?, "first client should attach");
		assert!(attach_once(&address).await?, "second client should attach after a failed accept");
		Ok::<(), Box<dyn Error>>(())
	});

	server.shutdown()?;
	outcome
}

/// Fails every accept, so the server is always in (or growing towards) backoff.
struct AlwaysFailing;

impl Listener for AlwaysFailing {
	type Connection = <cotter_transport_local::Listener as Listener>::Connection;

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		Err(io::Error::other("induced accept failure"))
	}
}

#[test]
fn shutdown_is_prompt_while_backing_off() -> Result<(), Box<dyn Error>> {
	let server = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(AlwaysFailing)?;

	// Let the backoff reach its one-second ceiling: the sleeps before it sum to ~1.27s.
	std::thread::sleep(Duration::from_millis(1400));

	let started = Instant::now();
	server.shutdown()?;
	let elapsed = started.elapsed();

	assert!(
		elapsed < Duration::from_millis(700),
		"shutdown waited {elapsed:?} while the accept loop was backing off"
	);
	Ok(())
}
