//! Shutdown tells attached clients why their attachment ended, and does not wait forever on one
//! that will not answer.

use std::{
	cell::RefCell,
	error::Error,
	rc::Rc,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::{Duration, Instant},
};

use capnp_rpc::new_client;
use cotter_client::Client;
use cotter_proto::cotter_capnp::{DetachReason, lifecycle_sink};
use cotter_server::{RunningServer, Server};
use cotter_transport::Address;
use tokio::sync::oneshot;

/// Records the reason the server gave, so the test can assert on it.
struct RecordingSink {
	reason: RefCell<Option<oneshot::Sender<DetachReason>>>,
}

impl lifecycle_sink::Server for RecordingSink {
	async fn detached(
		self: Rc<Self>,
		params: lifecycle_sink::DetachedParams,
		_results: lifecycle_sink::DetachedResults,
	) -> Result<(), capnp::Error> {
		let reason = params.get()?.get_reason()?;
		if let Some(sender) = self.reason.borrow_mut().take() {
			let _ = sender.send(reason);
		}
		Ok(())
	}
}

/// A sink that records being called and then never answers, to prove shutdown is bounded.
struct WedgedSink {
	called: Arc<AtomicBool>,
}

impl lifecycle_sink::Server for WedgedSink {
	async fn detached(
		self: Rc<Self>,
		_params: lifecycle_sink::DetachedParams,
		_results: lifecycle_sink::DetachedResults,
	) -> Result<(), capnp::Error> {
		self.called.store(true, Ordering::SeqCst);
		tokio::time::sleep(Duration::from_secs(5)).await;
		Ok(())
	}
}

fn address(name: &str) -> Address {
	let app = format!("cotter-shutdown-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

fn spawn_server(address: &Address) -> RunningServer {
	let listener = cotter_transport_local::bind(address).expect("bind");
	Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.start(listener)
	.expect("start")
}

#[test]
fn shutdown_tells_attached_clients() -> Result<(), Box<dyn Error + Send + Sync>> {
	let address = address("shutdown");
	let server = spawn_server(&address);

	let (watched, watched_rx) = std::sync::mpsc::channel::<()>();

	let client_thread = {
		let address = address.clone();
		std::thread::spawn(move || -> Result<DetachReason, Box<dyn Error + Send + Sync>> {
			let client = Client::connect(&address)?;
			let (notice, receiver) = oneshot::channel();

			let reason = client
				.call(move |backplane| async move {
					let mut request = backplane.attach_request();
					request.get().set_id(0);
					let response = request.send().promise.await?;
					let session = response.get()?.get_session()?;

					let sink: lifecycle_sink::Client = new_client(RecordingSink {
						reason: RefCell::new(Some(notice)),
					});
					let mut watch = session.watch_request();
					watch.get().set_sink(sink);
					watch.send().promise.await?;
					// Only now is the sink registered, so only now is a shutdown notice deliverable.
					let _ = watched.send(());

					let notice = tokio::time::timeout(Duration::from_secs(10), receiver)
						.await
						.map_err(|_| capnp::Error::failed("no shutdown notice".to_owned()))?
						.map_err(|_| capnp::Error::failed("sink went away".to_owned()))?;
					Ok::<_, capnp::Error>(notice)
				})?
				.map_err(|error| -> Box<dyn Error + Send + Sync> { Box::new(error) })?;

			Ok(reason)
		})
	};

	// Wait until the sink is registered, not merely until a session exists.
	watched_rx.recv_timeout(Duration::from_secs(10)).expect("the client never watched its session");
	server.shutdown()?;

	let reason = client_thread.join().expect("client thread")?;
	assert_eq!(reason, DetachReason::ServerShutdown);
	Ok(())
}

#[test]
fn shutdown_is_bounded_when_a_client_wedges() -> Result<(), Box<dyn Error + Send + Sync>> {
	let address = address("wedged");
	let server = spawn_server(&address);

	let called = Arc::new(AtomicBool::new(false));
	let (hold, held) = oneshot::channel::<()>();
	let (watched, watched_rx) = std::sync::mpsc::channel::<()>();

	let client_thread = {
		let address = address.clone();
		let called = Arc::clone(&called);
		std::thread::spawn(move || -> Result<(), Box<dyn Error + Send + Sync>> {
			let client = Client::connect(&address)?;
			client
				.call(move |backplane| async move {
					let mut request = backplane.attach_request();
					request.get().set_id(0);
					let response = request.send().promise.await?;
					let session = response.get()?.get_session()?;

					let sink: lifecycle_sink::Client = new_client(WedgedSink {
						called,
					});
					let mut watch = session.watch_request();
					watch.get().set_sink(sink);
					watch.send().promise.await?;
					let _ = watched.send(());

					// Stay attached and keep the sink alive until the test lets go.
					let _ = held.await;
					Ok::<_, capnp::Error>(())
				})?
				.map_err(|error| -> Box<dyn Error + Send + Sync> { Box::new(error) })?;
			Ok(())
		})
	};

	watched_rx.recv_timeout(Duration::from_secs(10)).expect("the client never watched its session");

	let started = Instant::now();
	server.shutdown()?;
	let elapsed = started.elapsed();

	assert!(called.load(Ordering::SeqCst), "the attached client's sink was never told");
	assert!(
		elapsed < Duration::from_secs(3),
		"shutdown waited {elapsed:?} on a sink that never answered"
	);

	drop(hold);
	client_thread.join().expect("client thread")?;
	Ok(())
}
