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

use cotter_rpc::{ClientConnection, Error, Fault, FaultKind, Object, rpc, serve};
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
	let object = Arc::new(Object::new(1).implements_echo(EchoService));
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
	let object = Arc::new(Object::new(1).implements_failing(FailingService));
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
	let object = Arc::new(Object::new(1).implements_echo(EchoService));
	let server = tokio::spawn(serve(server_io, object, application));

	let error = ClientConnection::connect(client_io, application ^ 1)
		.await
		.expect_err("mismatch must be rejected");
	assert_eq!(error.kind, FaultKind::Protocol);
	assert!(error.to_string().contains("handshake"), "{error}");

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
	let object = Arc::new(Object::new(1).implements_overlap(OverlapService {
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
	let object = Arc::new(Object::new(1).implements_big(BigService));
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
	let object = Arc::new(Object::new(1).implements_blocking(BlockingService {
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
	let object = Arc::new(Object::new(1).implements_blocking(BlockingService {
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
	#[detached]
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
	let object = Arc::new(Object::new(1).implements_detached(DetachedService {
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
