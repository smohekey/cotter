//! `Server::start` must not return before the endpoint can be connected to.
//!
//! On Unix that is true for free: `bind` creates the socket and the kernel queues callers. On
//! Windows a named pipe does not exist until an instance is created, which is what `prepare` is
//! for. This test pins the contract in on both platforms.

use std::{
	error::Error,
	io,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use cotter_server::Server;
use cotter_transport::{Address, Listener};

/// Records that `prepare` ran, and fails if `accept` is reached first.
struct RecordingListener {
	inner: cotter_transport_local::Listener,
	prepared: Arc<AtomicBool>,
}

impl Listener for RecordingListener {
	type Connection = <cotter_transport_local::Listener as Listener>::Connection;

	fn prepare(&mut self) -> io::Result<()> {
		self.prepared.store(true, Ordering::SeqCst);
		self.inner.prepare()
	}

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		assert!(self.prepared.load(Ordering::SeqCst), "accept ran before prepare");
		self.inner.accept().await
	}
}

fn address(name: &str) -> Address {
	let app = format!("cotter-prepare-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

#[test]
fn start_returns_only_after_the_endpoint_is_prepared() -> Result<(), Box<dyn Error>> {
	let address = address("prepared");
	let listener = cotter_transport_local::bind(&address)?;
	let prepared = Arc::new(AtomicBool::new(false));

	let server = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(RecordingListener {
		inner: listener,
		prepared: Arc::clone(&prepared),
	})?;

	assert!(prepared.load(Ordering::SeqCst), "start returned before prepare ran");

	// The endpoint is dialable the moment `start` returns, with no retry loop and no sleep.
	let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
	runtime.block_on(async {
		let _stream = cotter_transport_local::connect(&address).await?;
		Ok::<(), io::Error>(())
	})?;

	server.shutdown()?;
	Ok(())
}

/// Fails during preparation, with an error whose OS code should survive the handover to `start`.
struct FailsToPrepare;

impl Listener for FailsToPrepare {
	type Connection = <cotter_transport_local::Listener as Listener>::Connection;

	fn prepare(&mut self) -> io::Result<()> {
		Err(io::Error::from_raw_os_error(13))
	}

	async fn accept(&mut self) -> io::Result<Self::Connection> {
		unreachable!("accept must not run when prepare failed")
	}
}

#[test]
fn prepare_failure_is_reported_intact() {
	let error = match Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(FailsToPrepare)
	{
		Ok(_) => panic!("prepare failed, so start must not succeed"),
		Err(error) => error,
	};

	// The raw OS code round-trips on every platform; only its `kind` mapping differs.
	assert_eq!(error.raw_os_error(), Some(13), "{error}");
}
