//! End-to-end slice: a consumer drives a real server over the local transport.
//!
//! This is what a cotter application does with the crates, minus its own schema: it starts a
//! server with an application capability, connects as a client, and exercises the attachment rules.

use std::{error::Error, time::Duration};

use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use cotter_proto::cotter_capnp::{backplane, session};
use cotter_server::{RunningServer, Server};
use cotter_transport::Address;
use futures_util::io::AsyncReadExt;
use tokio::task::JoinHandle;

fn address(name: &str) -> Address {
	let app = format!("cotter-server-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

/// Starts a server, which returns only once the endpoint is connectable.
fn spawn_server(name: &str) -> (Address, RunningServer) {
	let address = address(name);
	let listener = cotter_transport_local::bind(&address).expect("bind");
	let server = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(listener)
	.expect("start");
	(address, server)
}

/// Starts a server with an idle sweep, which returns only once the endpoint is connectable.
fn spawn_sweeping_server(name: &str, idle: Duration) -> (Address, RunningServer) {
	let address = address(name);
	let listener = cotter_transport_local::bind(&address).expect("bind");
	let server = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.idle_timeout(idle)
	.start(listener)
	.expect("start");
	(address, server)
}

/// Connects and returns the bootstrap capability plus the task driving the connection, which the
/// caller can abort to simulate a client dying.
async fn connect(
	address: &Address,
) -> Result<(backplane::Client, JoinHandle<Result<(), capnp::Error>>), Box<dyn Error>> {
	let stream = cotter_transport_local::connect(address).await?;
	let (reader, writer) = stream.split();
	let network =
		twoparty::VatNetwork::new(reader, writer, rpc_twoparty_capnp::Side::Client, Default::default());

	let mut rpc_system = RpcSystem::new(Box::new(network), None);
	let backplane: backplane::Client = rpc_system.bootstrap(rpc_twoparty_capnp::Side::Server);
	let task = tokio::task::spawn_local(rpc_system);
	Ok((backplane, task))
}

async fn attach(
	backplane: &backplane::Client,
	id: u64,
) -> Result<(u64, bool, session::Client), capnp::Error> {
	let mut request = backplane.attach_request();
	request.get().set_id(id);
	let response = request.send().promise.await?;

	let created = response.get()?.get_created();
	let session = response.get()?.get_session()?;
	let session_id = session.id_request().send().promise.await?.get()?.get_id();
	Ok((session_id, created, session))
}

#[test]
fn attach_refuses_while_busy_then_reattaches() -> Result<(), Box<dyn Error>> {
	let (address, server) = spawn_server("busy");

	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	let local = tokio::task::LocalSet::new();

	local.block_on(&runtime, async {
		let (backplane, _task) = connect(&address).await?;

		let (id, created, session) = attach(&backplane, 0).await?;
		assert!(created, "attach(0) should mint a session");

		let mut again = backplane.attach_request();
		again.get().set_id(id);
		let error = match again.send().promise.await {
			Ok(_) => panic!("a second attach to a busy session should be refused"),
			Err(error) => error,
		};
		assert!(
			error.to_string().contains("already has a client attached"),
			"unexpected error: {error}"
		);

		// Detaching frees the session without closing the connection.
		session.detach_request().send().promise.await?;

		let (same_id, created, _session) = attach(&backplane, id).await?;
		assert_eq!(same_id, id, "reattaching must not mint a new session");
		assert!(!created);

		let sessions = backplane.sessions_request().send().promise.await?;
		assert!(sessions.get()?.get_ids()?.iter().any(|listed| listed == id));

		let app = backplane.app_request().send().promise.await?;
		assert!(app.get()?.has_capability(), "app() must hand out a capability");

		Ok::<(), Box<dyn Error>>(())
	})?;

	server.shutdown()?;
	Ok(())
}

#[test]
fn a_disconnect_does_not_release_a_successors_attachment() -> Result<(), Box<dyn Error>> {
	let (address, server) = spawn_server("successor");

	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	let local = tokio::task::LocalSet::new();

	local.block_on(&runtime, async {
		// A attaches, then detaches but stays connected.
		let (a, task_a) = connect(&address).await?;
		let (id, _, session_a) = attach(&a, 0).await?;
		session_a.detach_request().send().promise.await?;

		// B takes the session over.
		let (b, _task_b) = connect(&address).await?;
		let (_, created, _session_b) = attach(&b, id).await?;
		assert!(!created);

		// A leaves. Its leftover bookkeeping must not release B's attachment.
		task_a.abort();
		drop(a);
		tokio::time::sleep(Duration::from_millis(200)).await;

		let (c, _task_c) = connect(&address).await?;
		let error = match attach(&c, id).await {
			Ok(_) => panic!("A's disconnect released B's attachment"),
			Err(error) => error,
		};
		assert!(
			error.to_string().contains("already has a client attached"),
			"unexpected error: {error}"
		);

		Ok::<(), Box<dyn Error>>(())
	})?;

	server.shutdown()?;
	Ok(())
}

#[test]
fn the_idle_sweep_forgets_detached_sessions() -> Result<(), Box<dyn Error>> {
	let (address, server) = spawn_sweeping_server("sweep", Duration::from_millis(50));

	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	let local = tokio::task::LocalSet::new();

	local.block_on(&runtime, async {
		let (backplane, task) = connect(&address).await?;
		let (id, _, _session) = attach(&backplane, 0).await?;

		// Detach by dying, so the session is unattached and becomes sweepable. Polling with an
		// attach would re-attach it and reset the clock, so wait without touching it.
		task.abort();
		drop(backplane);
		tokio::time::sleep(Duration::from_millis(400)).await;

		let (backplane, _task) = connect(&address).await?;
		let error = match attach(&backplane, id).await {
			Ok(_) => panic!("the swept session should have been forgotten"),
			Err(error) => error.to_string(),
		};
		assert!(error.contains("no session"), "unexpected error: {error}");

		Ok::<(), Box<dyn Error>>(())
	})?;

	server.shutdown()?;
	Ok(())
}

#[test]
fn closing_a_connection_releases_its_attachment() -> Result<(), Box<dyn Error>> {
	let (address, server) = spawn_server("disconnect");

	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	let local = tokio::task::LocalSet::new();

	local.block_on(&runtime, async {
		let (backplane, task) = connect(&address).await?;
		let (id, _, _session) = attach(&backplane, 0).await?;

		// The client dies without detaching: dropping the task drops the RpcSystem and the socket.
		task.abort();
		drop(backplane);

		let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
		loop {
			let (backplane, _task) = connect(&address).await?;
			match attach(&backplane, id).await {
				Ok((same_id, created, _session)) => {
					assert_eq!(same_id, id);
					assert!(!created, "the session should have outlived its client");
					return Ok::<(), Box<dyn Error>>(());
				}
				Err(_) if tokio::time::Instant::now() < deadline => {
					tokio::time::sleep(Duration::from_millis(20)).await;
				}
				Err(error) => return Err(error.into()),
			}
		}
	})?;

	server.shutdown()?;
	Ok(())
}
