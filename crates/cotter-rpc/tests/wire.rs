//! End-to-end calls over an in-memory duplex.

use std::{
	io,
	pin::Pin,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	task::{Context, Poll},
	time::Duration,
};

use cotter_rpc::{
	Cap, CapClient, ClientConnection, Error, Fault, FaultKind, HandshakeResponse, Limits, Object,
	accept_with_policy, rpc, serve, serve_with, serve_with_shutdown,
};
use tokio::{
	io::{AsyncRead, AsyncWrite, DuplexStream},
	sync::Notify,
};

#[rpc]
trait Echo {
	async fn ping(&self, value: u32) -> Result<u32, Fault>;
	async fn fail(&self, message: String) -> Result<u32, Fault>;
	async fn boom(&self) -> Result<u32, Fault>;
}

struct EchoService;

impl Echo for EchoService {
	async fn ping(&self, value: u32) -> Result<u32, Fault> {
		Ok(value)
	}

	async fn fail(&self, message: String) -> Result<u32, Fault> {
		Err(Fault::internal(message))
	}

	async fn boom(&self) -> Result<u32, Fault> {
		panic!("boom")
	}
}

async fn echo_connection() -> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(client, server)
}

#[tokio::test]
async fn calls_round_trip_over_a_duplex() {
	let (client, server) = echo_connection().await;

	assert_eq!(client.ping(7).await.expect("ping"), 7);

	let error = client.fail("boom".to_owned()).await.expect_err("fail");
	assert_eq!(error.kind, FaultKind::Internal);
	assert_eq!(error.message, "boom");

	drop(client);
	tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("server timed out")
		.expect("server task")
		.expect("clean close");
}

#[tokio::test]
async fn concurrent_calls_are_resolved_by_request_id() {
	let (client, server) = echo_connection().await;

	let (first, second) = tokio::join!(client.ping(11), client.ping(22));
	assert_eq!(first.expect("first"), 11);
	assert_eq!(second.expect("second"), 22);

	drop(client);
	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

#[derive(Debug, PartialEq, Eq, Error)]
enum AppError {
	Refused(u32),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
trait Failing {
	async fn check(&self, code: u32) -> Result<(), AppError>;
}

struct FailingService;

impl Failing for FailingService {
	async fn check(&self, code: u32) -> Result<(), AppError> {
		Err(AppError::Refused(code))
	}
}

#[tokio::test]
async fn application_errors_cross_the_wire() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <FailingService as Failing>::interface_id();
	let object = Arc::new(Object::new().implements_failing(FailingService));
	let server = tokio::spawn(serve(server_io, object, application));

	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	assert_eq!(client.check(9).await, Err(AppError::Refused(9)));

	drop(client);
	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn handshake_rejects_a_different_fingerprint() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let server = tokio::spawn(serve(server_io, object, application));

	let error = ClientConnection::connect(client_io, application ^ 1)
		.await
		.expect_err("mismatch must be rejected");
	assert_eq!(error.kind, FaultKind::IncompatibleDaemon);
	let incompatible = error.incompatible().expect("structured incompatible-daemon fault");
	assert!(incompatible.reason.contains("handshake"), "{incompatible:?}");
	assert!(incompatible.running, "the daemon that answered is still running");
	assert!(!incompatible.hint.is_empty());

	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_shutting_down_handshake_maps_to_shutdown() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let server = tokio::spawn(async move {
		let accepted = accept_with_policy(server_io, Limits::default(), |peer| {
			assert_eq!(peer, application);
			HandshakeResponse::<()>::ShuttingDown
		})
		.await
		.expect("handshake");
		assert!(accepted.is_none());
	});

	let error = ClientConnection::connect(client_io, application)
		.await
		.expect_err("a retiring server rejects the handshake");
	assert_eq!(error.kind, FaultKind::Shutdown, "{error:?}");
	tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("server timed out")
		.expect("server task");
}

#[tokio::test]
async fn a_handshake_policy_can_accept_a_different_fingerprint() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let control = application ^ 0x55;
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let server_object = object.clone();
	let server = tokio::spawn(async move {
		let accepted = accept_with_policy(server_io, Limits::default(), |peer| {
			if peer == application {
				HandshakeResponse::Accept {
					application,
					object: server_object.clone(),
					tag: "app",
				}
			} else if peer == control {
				HandshakeResponse::Accept {
					application: control,
					object: server_object.clone(),
					tag: "control",
				}
			} else {
				HandshakeResponse::Reject {
					reason: "wrong peer".to_owned(),
					running: true,
				}
			}
		})
		.await
		.expect("handshake")
		.expect("accepted");
		assert_eq!(accepted.tag, "control");
		let _ = accepted.connection.run(None).await;
	});

	let client = ClientConnection::connect(client_io, control).await.expect("connect");
	assert_eq!(client.ping(7).await.expect("ping"), 7);
	drop(client);
	tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("server timed out")
		.expect("server task");
}

#[tokio::test]
async fn cancellation_shuts_down_a_served_connection_cleanly() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let shutdown = tokio_util::sync::CancellationToken::new();
	let server = tokio::spawn(serve_with_shutdown(
		server_io,
		object,
		application,
		Limits::default(),
		shutdown.clone(),
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	assert_eq!(client.ping(5).await.expect("ping"), 5);

	shutdown.cancel();
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");

	let error = tokio::time::timeout(Duration::from_secs(1), client.ping(6))
		.await
		.expect("call timed out")
		.expect_err("the shut-down connection must fail later calls");
	assert_eq!(error.kind, FaultKind::Disconnected);
}

#[tokio::test]
async fn an_idle_connection_closes_after_the_configured_timeout() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let limits = Limits {
		idle: Some(Duration::from_millis(50)),
		..Limits::default()
	};
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	assert_eq!(client.ping(1).await.expect("ping"), 1);

	// Keep the client alive and quiet: only the idle deadline can close the server connection.
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("the idle connection did not close")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
	let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
	while !client.is_closed() && tokio::time::Instant::now() < deadline {
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	assert!(client.is_closed());
}

#[rpc]
trait Slow {
	async fn nap(&self) -> Result<u32, Fault>;
}

struct SlowService;

impl Slow for SlowService {
	async fn nap(&self) -> Result<u32, Fault> {
		tokio::time::sleep(Duration::from_millis(120)).await;
		Ok(7)
	}
}

#[tokio::test]
async fn idle_does_not_close_a_connection_with_an_in_flight_call() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <SlowService as Slow>::interface_id();
	let object = Arc::new(Object::new().implements_slow(SlowService));
	let limits = Limits {
		idle: Some(Duration::from_millis(30)),
		..Limits::default()
	};
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client =
		ClientConnection::connect_with(client_io, application, limits).await.expect("connect");

	assert_eq!(client.nap().await.expect("the in-flight call must finish"), 7);
	drop(client);
	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_closed_connection_fails_later_calls() {
	let (client, server) = echo_connection().await;
	server.abort();

	let error = tokio::time::timeout(Duration::from_secs(1), client.ping(1))
		.await
		.expect("call timed out")
		.expect_err("a closed connection must fail the call");
	assert_eq!(error.kind, FaultKind::Disconnected);

	drop(client);
}

#[rpc]
trait Overlap {
	async fn slow(&self) -> Result<(), Fault>;
	async fn quick(&self) -> Result<(), Fault>;
}

struct OverlapService {
	notify: Arc<Notify>,
}

impl Overlap for OverlapService {
	async fn slow(&self) -> Result<(), Fault> {
		self.notify.notified().await;
		Ok(())
	}

	async fn quick(&self) -> Result<(), Fault> {
		self.notify.notify_one();
		Ok(())
	}
}

#[tokio::test]
async fn slow_handlers_do_not_block_later_calls() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <OverlapService as Overlap>::interface_id();
	let object = Arc::new(Object::new().implements_overlap(OverlapService {
		notify: Arc::new(Notify::new()),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let slow = client.slow();
	let quick = client.quick();
	let (slow, quick) =
		tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(slow, quick) })
			.await
			.expect("a slow handler blocked the quick one");
	slow.expect("slow");
	quick.expect("quick");

	drop(client);
	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_panicking_handler_returns_internal() {
	let (client, server) = echo_connection().await;

	let error = tokio::time::timeout(Duration::from_secs(1), client.boom())
		.await
		.expect("a panicking handler left the call pending")
		.expect_err("a panic must not produce a success");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("panicked"), "{error}");

	drop(client);
	let _ = tokio::time::timeout(Duration::from_secs(1), server).await;
}

struct FailingWriter {
	inner: DuplexStream,
	fail: Arc<AtomicBool>,
}

impl FailingWriter {
	fn new(inner: DuplexStream, fail: Arc<AtomicBool>) -> Self {
		Self {
			inner,
			fail,
		}
	}
}

impl AsyncRead for FailingWriter {
	fn poll_read(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		buffer: &mut tokio::io::ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(context, buffer)
	}
}

impl AsyncWrite for FailingWriter {
	fn poll_write(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		buffer: &[u8],
	) -> Poll<io::Result<usize>> {
		if self.fail.load(Ordering::SeqCst) {
			return Poll::Ready(Err(io::Error::new(
				io::ErrorKind::BrokenPipe,
				"test writer failure armed",
			)));
		}
		Pin::new(&mut self.inner).poll_write(context, buffer)
	}

	fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_flush(context)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_shutdown(context)
	}
}

/// A transport whose writes stop making progress once armed, for the write deadline.
struct StalledWriter {
	inner: DuplexStream,
	stall: Arc<AtomicBool>,
}

impl StalledWriter {
	fn new(inner: DuplexStream, stall: Arc<AtomicBool>) -> Self {
		Self {
			inner,
			stall,
		}
	}
}

impl AsyncRead for StalledWriter {
	fn poll_read(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		buffer: &mut tokio::io::ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(context, buffer)
	}
}

impl AsyncWrite for StalledWriter {
	fn poll_write(
		mut self: Pin<&mut Self>,
		_context: &mut Context<'_>,
		buffer: &[u8],
	) -> Poll<io::Result<usize>> {
		if self.stall.load(Ordering::SeqCst) {
			return Poll::Pending;
		}
		Pin::new(&mut self.inner).poll_write(_context, buffer)
	}

	fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_flush(context)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_shutdown(context)
	}
}

#[tokio::test]
async fn a_stalled_write_times_out_and_closes_the_connection() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let stall = Arc::new(AtomicBool::new(false));
	let limits = Limits {
		write: Some(Duration::from_millis(50)),
		..Limits::default()
	};
	let server = tokio::spawn(serve_with(
		StalledWriter::new(server_io, stall.clone()),
		object,
		application,
		limits,
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	stall.store(true, Ordering::SeqCst);

	let result =
		tokio::time::timeout(Duration::from_secs(1), client.ping(1)).await.expect("call timed out");
	assert!(result.is_err(), "a stalled response must not be delivered");

	let server = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	let error = server.expect_err("a stalled write must fail the connection");
	assert_eq!(error.kind, FaultKind::Disconnected);
	assert!(error.message.contains("timed out"), "{error:?}");

	drop(client);
}

#[rpc]
trait Big {
	async fn big(&self) -> Result<Vec<u8>, Fault>;
}

struct BigService;

impl Big for BigService {
	async fn big(&self) -> Result<Vec<u8>, Fault> {
		Ok(vec![0u8; 4096])
	}
}

#[tokio::test]
async fn a_failing_server_writer_stops_the_connection() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <BigService as Big>::interface_id();
	let object = Arc::new(Object::new().implements_big(BigService));
	let fail = Arc::new(AtomicBool::new(false));
	let server =
		tokio::spawn(serve(FailingWriter::new(server_io, fail.clone()), object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	fail.store(true, Ordering::SeqCst);

	let result =
		tokio::time::timeout(Duration::from_secs(1), client.big()).await.expect("call timed out");
	assert!(result.is_err(), "a lost response must not be delivered");

	let server = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(server.is_err(), "serve must report the writer fault");

	drop(client);
}

struct CancelGuard(Arc<Notify>);

impl Drop for CancelGuard {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

#[rpc]
trait Blocking {
	async fn wait(&self) -> Result<(), Fault>;
	async fn tick(&self) -> Result<(), Fault>;
}

struct BlockingService {
	started: Arc<Notify>,
	dropped: Arc<Notify>,
}

impl Blocking for BlockingService {
	async fn wait(&self) -> Result<(), Fault> {
		let _guard = CancelGuard(self.dropped.clone());
		self.started.notify_one();
		std::future::pending::<()>().await;
		Ok(())
	}

	async fn tick(&self) -> Result<(), Fault> {
		Ok(())
	}
}

#[tokio::test]
async fn a_writer_failure_aborts_in_flight_handlers() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <BlockingService as Blocking>::interface_id();
	let started = Arc::new(Notify::new());
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_blocking(BlockingService {
		started: started.clone(),
		dropped: dropped.clone(),
	}));
	let fail = Arc::new(AtomicBool::new(false));
	let server =
		tokio::spawn(serve(FailingWriter::new(server_io, fail.clone()), object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let waiting = tokio::spawn({
		let proxy = client.proxy().clone();
		async move { proxy.wait().await }
	});
	tokio::time::timeout(Duration::from_secs(1), started.notified())
		.await
		.expect("handler did not start");

	fail.store(true, Ordering::SeqCst);
	let _ = tokio::time::timeout(Duration::from_secs(1), client.tick()).await;
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the blocked handler was not aborted");

	let server = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(server.is_err(), "serve must report the writer fault");

	waiting.abort();
	drop(client);
}

#[tokio::test]
async fn dropping_a_call_cancels_the_handler() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <BlockingService as Blocking>::interface_id();
	let started = Arc::new(Notify::new());
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_blocking(BlockingService {
		started: started.clone(),
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let waiting = tokio::spawn({
		let proxy = client.proxy().clone();
		async move { proxy.wait().await }
	});
	tokio::time::timeout(Duration::from_secs(1), started.notified())
		.await
		.expect("handler did not start");
	waiting.abort();
	let _ = waiting.await;
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the handler was not cancelled");

	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[rpc]
trait Detached {
	#[cotter(detached)]
	async fn persist(&self) -> Result<(), Fault>;
	async fn probe(&self) -> Result<(), Fault>;
}

struct DetachedService {
	started: Arc<Notify>,
	release: Arc<Notify>,
	finished: Arc<Notify>,
}

impl Detached for DetachedService {
	async fn persist(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.release.notified().await;
		self.finished.notify_one();
		Ok(())
	}

	async fn probe(&self) -> Result<(), Fault> {
		Ok(())
	}
}

#[tokio::test]
async fn a_detached_handler_ignores_cancellation() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <DetachedService as Detached>::interface_id();
	let started = Arc::new(Notify::new());
	let release = Arc::new(Notify::new());
	let finished = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_detached(DetachedService {
		started: started.clone(),
		release: release.clone(),
		finished: finished.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let waiting = tokio::spawn({
		let proxy = client.proxy().clone();
		async move { proxy.persist().await }
	});
	tokio::time::timeout(Duration::from_secs(1), started.notified())
		.await
		.expect("handler did not start");
	waiting.abort();
	let _ = waiting.await;
	// The Cancel is queued before this call, so the server must have read and ignored it for the
	// detached method before answering the probe.
	client.probe().await.expect("probe");
	release.notify_one();
	tokio::time::timeout(Duration::from_secs(1), finished.notified())
		.await
		.expect("a detached handler was cancelled");

	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[rpc]
trait Session {
	async fn read(&self) -> Result<u32, Fault>;
}

struct SessionService {
	value: u32,
	dropped: Arc<Notify>,
}

impl Session for SessionService {
	async fn read(&self) -> Result<u32, Fault> {
		Ok(self.value)
	}
}

impl Drop for SessionService {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

#[rpc]
trait Opener {
	async fn open(&self, value: u32) -> Result<Cap<SessionClient>, Fault>;
}

struct OpenerService {
	dropped: Arc<Notify>,
}

impl Opener for OpenerService {
	async fn open(&self, value: u32) -> Result<Cap<SessionClient>, Fault> {
		let session = SessionService {
			value,
			dropped: self.dropped.clone(),
		};
		Ok(Cap::local(Arc::new(Object::new().implements_session(session))))
	}
}

#[rpc]
trait Pair {
	async fn first(&self) -> Result<Cap<SessionClient>, Fault>;
	async fn second(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct PairService {
	session: Arc<Object>,
}

impl Pair for PairService {
	async fn first(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(Cap::local(self.session.clone()))
	}

	async fn second(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(Cap::local(self.session.clone()))
	}
}

async fn opener_connection()
-> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>, Arc<Notify>) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <OpenerService as Opener>::interface_id();
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_opener(OpenerService {
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(client, server, dropped)
}

#[tokio::test]
async fn a_returned_capability_can_be_called_and_released() {
	let (client, server, dropped) = opener_connection().await;

	let capability = client.open(7).await.expect("open");
	assert_eq!(capability.read().await.expect("read"), 7);

	drop(capability);
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the released session was not dropped");

	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn a_released_capability_is_no_longer_callable() {
	let (client, server, dropped) = opener_connection().await;

	let capability = client.open(7).await.expect("open");
	let proxy = CapClient::proxy(&*capability).clone();
	drop(capability);

	// The proxy clone carries the import lease, so the capability stays usable until it drops.
	assert_eq!(proxy.read().await.expect("leased capability"), 7);
	drop(proxy);
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the released capability should drop the server object");

	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn a_direct_call_keeps_its_imported_capability_alive_after_the_cap_drops() {
	let (client, server, dropped) = opener_connection().await;
	let capability = client.open(7).await.expect("open");
	let call = capability.read();
	drop(capability);
	assert_eq!(call.await.expect("the lease keeps the handle alive"), 7);
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the capability should be released once the call is queued");
	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn one_object_is_exported_once_and_released_per_reference() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <PairService as Pair>::interface_id();
	let session = Arc::new(Object::new().implements_session(SessionService {
		value: 3,
		dropped: Arc::new(Notify::new()),
	}));
	let object = Arc::new(Object::new().implements_pair(PairService {
		session,
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let first = client.first().await.expect("first");
	let second = client.second().await.expect("second");
	assert_eq!(
		CapClient::proxy(&*first).target(),
		CapClient::proxy(&*second).target(),
		"the same object must reuse one handle",
	);

	let proxy = CapClient::proxy(&*first).clone();
	let raw = client.proxy_for(CapClient::proxy(&*first).target());
	drop(first);
	assert_eq!(proxy.read().await.expect("the lease holds one reference"), 3);
	drop(second);
	assert_eq!(proxy.read().await.expect("the lease still holds its reference"), 3);
	drop(proxy);
	let error = raw.read().await.expect_err("both references are released");
	assert_eq!(error.kind, FaultKind::Protocol);

	drop(client);
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn closing_the_connection_drops_the_root_export() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <SessionService as Session>::interface_id();
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_session(SessionService {
		value: 1,
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	drop(client);
	tokio::time::timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the root export was not dropped");
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn zero_limits_are_rejected() {
	let (client_io, _server_io) = tokio::io::duplex(64);
	let limits = Limits {
		in_flight: 0,
		..Limits::default()
	};
	let error = ClientConnection::connect_with(client_io, 0, limits)
		.await
		.expect_err("zero in-flight calls must be rejected");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("limits"), "{error:?}");

	let (client_io, _server_io) = tokio::io::duplex(64);
	let limits = Limits {
		queued_bytes: 0,
		..Limits::default()
	};
	let error = ClientConnection::connect_with(client_io, 0, limits)
		.await
		.expect_err("zero queued bytes must be rejected");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("queued_bytes"), "{error:?}");

	let (client_io, _server_io) = tokio::io::duplex(64);
	let limits = Limits {
		frame: 1024,
		queued_bytes: 512,
		..Limits::default()
	};
	let error = ClientConnection::connect_with(client_io, 0, limits)
		.await
		.expect_err("a byte budget below the frame limit must be rejected");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("at least frame"), "{error:?}");

	let (client_io, _server_io) = tokio::io::duplex(64);
	let limits = Limits {
		queued_control_bytes: 0,
		..Limits::default()
	};
	let error = ClientConnection::connect_with(client_io, 0, limits)
		.await
		.expect_err("zero queued control bytes must be rejected");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("queued_control_bytes"), "{error:?}");

	let (client_io, _server_io) = tokio::io::duplex(64);
	let limits = Limits {
		frame: 1024,
		queued_bytes: 1024,
		queued_control_bytes: 512,
		..Limits::default()
	};
	let error = ClientConnection::connect_with(client_io, 0, limits)
		.await
		.expect_err("a control byte budget below the frame limit must be rejected");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("queued_control_bytes"), "{error:?}");
}

#[tokio::test]
async fn a_small_frame_limit_fails_the_call() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <EchoService as Echo>::interface_id();
	let object = Arc::new(Object::new().implements_echo(EchoService));
	let limits = Limits {
		frame: 256,
		..Limits::default()
	};
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client =
		ClientConnection::connect_with(client_io, application, limits).await.expect("connect");

	let error =
		client.fail("x".repeat(1024)).await.expect_err("the parameters exceed the frame limit");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("bytes"), "{error:?}");

	// The failed write closed the connection.
	let error = client.ping(1).await.expect_err("the connection closed");
	assert_eq!(error.kind, FaultKind::Disconnected);

	// The failed write must also release the transport, even if the reader task had not started
	// before the connection stopped; otherwise the server never sees EOF.
	let result = tokio::time::timeout(Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn zero_deadlines_are_rejected() {
	for limits in [
		Limits {
			write: Some(Duration::ZERO),
			..Limits::default()
		},
		Limits {
			handshake: Some(Duration::ZERO),
			..Limits::default()
		},
	] {
		let (client_io, _server_io) = tokio::io::duplex(64);
		let error = ClientConnection::connect_with(client_io, 0, limits)
			.await
			.expect_err("a zero deadline must be rejected");
		assert_eq!(error.kind, FaultKind::Internal);
		assert!(error.message.contains("non-zero"), "{error:?}");
	}
}
