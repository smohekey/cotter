//! The client starts the daemon, and the daemon stops when it runs out of sessions.
//!
//! The daemon here is `src/bin/daemon.rs` in this same package, spawned through `AutoStart`, which
//! is exactly how an application's single executable serves when a client starts it.

use std::{
	error::Error,
	time::{Duration, Instant},
};

use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use cotter_client::{AutoStart, Client, ClientError, Origin, daemon_log_path};
use cotter_proto::cotter_capnp::backplane;
use cotter_server::Server;
use cotter_transport::Address;
use futures_util::io::AsyncReadExt;

fn address(name: &str) -> Address {
	let app = format!("cotter-autostart-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

fn auto_start() -> AutoStart {
	AutoStart::current_executable()
		.expect("current executable")
		.executable(env!("CARGO_BIN_EXE_daemon"))
		.timeout(Duration::from_secs(10))
}

/// A live attachment, holding its connection open for as long as it exists.
///
/// The connection is a capnp-rpc system spawned on a `LocalSet`, and the socket stays open — and
/// the session attached — as long as that task exists, even though nothing polls it.
struct Session {
	id: u64,
	// Declaration order is drop order: the task is cancelled when the local set goes, which closes
	// the socket, and the runtime outlives both.
	_task: tokio::task::JoinHandle<()>,
	_local: tokio::task::LocalSet,
	_runtime: tokio::runtime::Runtime,
}

impl Session {
	fn attach(address: &Address) -> Result<Self, Box<dyn Error>> {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
		let local = tokio::task::LocalSet::new();

		let (id, task) = local.block_on(&runtime, async {
			let stream = cotter_transport_local::connect(address).await?;
			let (reader, writer) = stream.split();
			let network = twoparty::VatNetwork::new(
				reader,
				writer,
				rpc_twoparty_capnp::Side::Client,
				Default::default(),
			);

			let mut rpc_system = RpcSystem::new(Box::new(network), None);
			let backplane: backplane::Client = rpc_system.bootstrap(rpc_twoparty_capnp::Side::Server);
			let task = tokio::task::spawn_local(async move {
				let _ = rpc_system.await;
			});

			let mut request = backplane.attach_request();
			request.get().set_id(0);
			let response = request.send().promise.await?;
			let id = response.get()?.get_session()?.id_request().send().promise.await?.get()?.get_id();

			Ok::<_, capnp::Error>((id, task))
		})?;

		Ok(Self {
			id,
			_task: task,
			_local: local,
			_runtime: runtime,
		})
	}
}

/// Waits until nothing is listening at `address`, which is what a daemon that stopped leaves.
fn wait_for_exit(address: &Address) -> bool {
	let deadline = Instant::now() + Duration::from_secs(10);
	loop {
		if Client::connect(address).is_err() {
			return true;
		}
		if Instant::now() >= deadline {
			return false;
		}
		std::thread::sleep(Duration::from_millis(50));
	}
}

#[test]
fn the_client_starts_the_daemon_only_once() -> Result<(), Box<dyn Error>> {
	let address = address("once");
	let auto = auto_start();

	let (_client, origin) = Client::connect_or_start(&address, &auto)?;
	assert_eq!(origin, Origin::Started, "the first call must start the daemon");

	// Keeping a session attached stops the daemon deciding it is idle while the test looks again.
	let session = Session::attach(&address)?;
	assert!(session.id > 0);

	let (_client, origin) = Client::connect_or_start(&address, &auto)?;
	assert_eq!(
		origin,
		Origin::AlreadyRunning,
		"a running daemon must never be started a second time"
	);

	drop(session);
	assert!(wait_for_exit(&address), "the daemon should exit once its session is gone");

	Ok(())
}

#[test]
fn the_daemon_exits_when_it_runs_out_of_sessions() -> Result<(), Box<dyn Error>> {
	let address = address("exit");
	let auto = auto_start();

	let (_client, origin) = Client::connect_or_start(&address, &auto)?;
	assert_eq!(origin, Origin::Started);

	let session = Session::attach(&address)?;
	assert!(session.id > 0);
	drop(session);

	// The session is swept after 300 ms, then the daemon waits out its one-second empty grace.
	assert!(wait_for_exit(&address), "the daemon should exit on its own");

	Ok(())
}

#[test]
fn a_signalled_server_returns_when_it_stops_on_its_own() -> Result<(), Box<dyn Error>> {
	// The shape `examples/counter` uses: one call that installs signal handling *and* has to notice
	// that the server stopped by itself, rather than waiting for a signal that will never come.
	let address = address("signals");
	let listener = cotter_transport_local::bind(&address)?;
	let started = Instant::now();

	let server = std::thread::spawn(move || {
		Server::new(|_sessions| {
			capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
		})
		.exit_when_empty()
		.serve_with_signals(listener)
	});

	// Nothing ever attaches, so the daemon is empty from the start.
	match server.join() {
		Ok(Ok(())) => {}
		Ok(Err(error)) => panic!("the server failed: {error}"),
		Err(_) => panic!("the server thread panicked"),
	}
	assert!(started.elapsed() < Duration::from_secs(10), "the server should return without a signal");

	Ok(())
}

#[test]
fn concurrent_starts_converge_on_one_daemon() -> Result<(), Box<dyn Error>> {
	let address = address("concurrent");
	let log = daemon_log_path(&address);
	let _ = std::fs::remove_file(&log);

	let mut threads = Vec::new();
	for _ in 0..4 {
		let address = address.clone();
		let auto = auto_start();
		threads.push(std::thread::spawn(move || Client::connect_or_start(&address, &auto)));
	}
	for thread in threads {
		match thread.join() {
			Ok(Ok(_)) => {}
			Ok(Err(error)) => panic!("a concurrent start failed: {error}"),
			Err(_) => panic!("a start thread panicked"),
		}
	}

	// Every client appends to the one log beside the socket; only the daemon that claimed the
	// endpoint gets as far as printing.
	let started = wait_for_log(&log, "cotter-daemon started");
	assert_eq!(started, 1, "exactly one daemon must win the endpoint: {log:?}");

	let session = Session::attach(&address)?;
	assert!(session.id > 0);
	drop(session);
	assert!(wait_for_exit(&address));

	Ok(())
}

fn wait_for_log(log: &std::path::Path, needle: &str) -> usize {
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		let contents = std::fs::read_to_string(log).unwrap_or_default();
		let count = contents.lines().filter(|line| line.contains(needle)).count();
		if count > 0 || Instant::now() >= deadline {
			return count;
		}
		std::thread::sleep(Duration::from_millis(50));
	}
}

#[test]
fn a_daemon_that_exits_early_is_reported_with_its_output() {
	let address = address("broken");
	let auto =
		auto_start().executable(env!("CARGO_BIN_EXE_broken_daemon")).timeout(Duration::from_secs(10));

	let started = Instant::now();
	let error = match Client::connect_or_start(&address, &auto) {
		Ok(_) => panic!("a daemon that never served cannot be connected to"),
		Err(error) => error,
	};

	assert!(matches!(error, ClientError::DaemonExited { .. }), "unexpected error: {error}");
	assert!(
		started.elapsed() < Duration::from_secs(6),
		"the exit should be reported promptly, not after the full timeout"
	);

	let log = daemon_log_path(&address);
	let contents = std::fs::read_to_string(&log).unwrap_or_default();
	assert!(
		contents.contains("refusing to serve"),
		"the daemon's output should be in {log:?}: {contents:?}"
	);
}
