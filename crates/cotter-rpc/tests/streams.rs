//! Stream framing, backpressure, cancellation, terminal errors, and capabilities in items.

use std::{
	panic::AssertUnwindSafe,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	time::Duration,
};

use cotter_codec::{
	Codec, DecodeStruct, EncodeStruct, Field,
	fingerprint::Fingerprinter,
	union_layout::{FieldPlacement, Spec},
};
use cotter_rpc::{
	BoxFuture, Cap, CapClient, CapInterface, ClientConnection, Fault, FaultKind, Handles, Limits,
	Object, Part, Proxy, Reply, Stream, StreamMode, rpc, serve_with, serve_with_shutdown,
};
use futures_util::{FutureExt, StreamExt};
use tokio::{
	io::duplex,
	sync::Notify,
	time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const STREAM_INTERFACE: u64 = 0x5354_5245_414d;

#[derive(Codec, Clone, Debug, PartialEq)]
struct Event {
	seq: u32,
	text: String,
}

fn event(seq: u32) -> Event {
	Event {
		seq,
		text: format!("event-{seq}"),
	}
}

#[derive(Clone)]
struct DummyClient(Proxy);

impl CapInterface for DummyClient {
	fn cap_interface_id() -> u64 {
		0x4444_4444_4444_4444
	}
}

impl CapClient for DummyClient {
	fn from_proxy(proxy: Proxy) -> Self {
		Self(proxy)
	}

	fn proxy(&self) -> &Proxy {
		&self.0
	}
}

#[derive(Codec)]
struct CapEvent {
	seq: u32,
	cap: Cap<DummyClient>,
}

enum Mode {
	Reliable,
	StartupError,
	TerminalError,
	CancelProducer {
		dropped: Arc<Notify>,
	},
	Backpressure {
		sent: Arc<AtomicUsize>,
	},
	Capability {
		dropped: Arc<Notify>,
	},
	Infinite,
	ProducerPanic,
	EncodePanic,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PanicItem;

impl Field for PanicItem {
	const SPEC: Spec = Spec::Data(5);

	fn encode(
		&self,
		_builder: &mut EncodeStruct<'_>,
		_placement: &FieldPlacement,
	) -> cotter_codec::Result<()> {
		panic!("encode panicked");
	}

	fn decode(_reader: &DecodeStruct<'_>, _placement: &FieldPlacement) -> cotter_codec::Result<Self> {
		Ok(Self)
	}

	fn fingerprint(_state: &mut Fingerprinter) {}
}

struct StreamPart {
	mode: Arc<Mode>,
}

impl StreamPart {
	fn new(mode: Mode) -> Arc<Self> {
		Arc::new(Self {
			mode: Arc::new(mode),
		})
	}
}

impl Part for StreamPart {
	fn interface(&self) -> u64 {
		STREAM_INTERFACE
	}

	fn dispatch<'a>(
		&'a self,
		method: u16,
		_params: &'a [u8],
		_handles: &'a dyn Handles,
	) -> BoxFuture<'a, Result<Reply, Fault>> {
		let mode = self.mode.clone();
		Box::pin(async move {
			if method == 9 {
				panic!("stream startup panicked");
			}
			match (method, &*mode) {
				(0, Mode::Reliable) => {
					let stream = Stream::<Event, Fault>::spawn(StreamMode::reliable(2), |tx| async move {
						for seq in 0..4 {
							tx.send(event(seq)).await.map_err(|_| Fault::internal("closed"))?;
						}
						Ok(())
					});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(1, Mode::StartupError) => Err(Fault::internal("cannot watch")),
				(2, Mode::TerminalError) => {
					let stream = Stream::<Event, Fault>::spawn(StreamMode::reliable(2), |tx| async move {
						tx.send(event(0)).await.map_err(|_| Fault::internal("closed"))?;
						Err(Fault::internal("stream failed"))
					});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(
					3,
					Mode::CancelProducer {
						dropped,
					},
				) => {
					let dropped = dropped.clone();
					let stream =
						Stream::<Event, Fault>::spawn(StreamMode::reliable(2), move |tx| async move {
							let _guard = DropNotify(dropped);
							tx.send(event(0)).await.map_err(|_| Fault::internal("closed"))?;
							std::future::pending::<Result<(), Fault>>().await
						});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(
					4,
					Mode::Backpressure {
						sent,
					},
				) => {
					let sent = sent.clone();
					let stream =
						Stream::<Event, Fault>::spawn(StreamMode::reliable(1), move |tx| async move {
							for seq in 0..6 {
								tx.send(event(seq)).await.map_err(|_| Fault::internal("closed"))?;
								sent.fetch_add(1, Ordering::SeqCst);
							}
							Ok(())
						});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(
					5,
					Mode::Capability {
						dropped,
					},
				) => {
					let cap = Cap::local(Arc::new(Object::new().with(Arc::new(DropPart {
						dropped: dropped.clone(),
					}))));
					let stream =
						Stream::<CapEvent, Fault>::spawn(StreamMode::reliable(1), move |tx| async move {
							tx.send(CapEvent {
								seq: 7,
								cap,
							})
							.await
							.map_err(|_| Fault::internal("closed"))?;
							Ok(())
						});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(6, Mode::Infinite) => {
					let stream =
						Stream::<Event, Fault>::spawn(StreamMode::reliable(2), move |tx| async move {
							tx.send(event(0)).await.map_err(|_| Fault::internal("closed"))?;
							std::future::pending::<Result<(), Fault>>().await
						});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(7, Mode::ProducerPanic) => {
					let stream = Stream::<Event, Fault>::spawn(StreamMode::reliable(1), |_tx| async move {
						panic!("producer panicked");
						#[allow(unreachable_code)]
						Ok::<(), Fault>(())
					});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				(8, Mode::EncodePanic) => {
					let stream =
						Stream::<PanicItem, Fault>::spawn(StreamMode::reliable(1), move |tx| async move {
							tx.send(PanicItem).await.map_err(|_| Fault::internal("closed"))?;
							Ok(())
						});
					Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
				}
				_ => Err(Fault::unknown_method(STREAM_INTERFACE, method)),
			}
		})
	}
}

struct DropNotify(Arc<Notify>);

impl Drop for DropNotify {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

struct DropPart {
	dropped: Arc<Notify>,
}

impl Part for DropPart {
	fn interface(&self) -> u64 {
		0xdead_beef
	}

	fn dispatch<'a>(
		&'a self,
		_method: u16,
		_params: &'a [u8],
		_handles: &'a dyn Handles,
	) -> BoxFuture<'a, Result<Reply, Fault>> {
		Box::pin(async { Err(Fault::unknown_method(0xdead_beef, 0)) })
	}
}

impl Drop for DropPart {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

fn no_params() -> cotter_rpc::Encoder {
	Box::new(|_| Ok(Vec::new()))
}

async fn connection(
	part: Arc<dyn Part>,
	limits: Limits,
) -> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = duplex(64 * 1024);
	let object = Arc::new(Object::new().with(part));
	let server = tokio::spawn(serve_with(server_io, object, STREAM_INTERFACE, limits));
	let client =
		ClientConnection::connect_with(client_io, STREAM_INTERFACE, limits).await.expect("connect");
	(client, server)
}

#[tokio::test]
async fn reliable_stream_yields_items_then_ends() {
	let part = StreamPart::new(Mode::Reliable);
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 0, no_params())
		.await
		.expect("open stream");

	for seq in 0..4 {
		assert_eq!(stream.next().await, Some(Ok(event(seq))));
	}
	assert_eq!(stream.next().await, None);
	assert_eq!(stream.next().await, None);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn startup_error_returns_from_the_call() {
	let part = StreamPart::new(Mode::StartupError);
	let (client, server) = connection(part, Limits::default()).await;
	let error = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 1, no_params())
		.await
		.expect_err("startup should fail");
	assert_eq!(error.kind, FaultKind::Internal);
	assert_eq!(error.message, "cannot watch");

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn terminal_error_is_the_last_item() {
	let part = StreamPart::new(Mode::TerminalError);
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 2, no_params())
		.await
		.expect("open stream");

	assert_eq!(stream.next().await, Some(Ok(event(0))));
	let error = stream.next().await.expect("terminal error").expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Internal);
	assert_eq!(error.message, "stream failed");
	assert_eq!(stream.next().await, None);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn dropping_a_stream_cancels_the_producer() {
	let dropped = Arc::new(Notify::new());
	let part = StreamPart::new(Mode::CancelProducer {
		dropped: dropped.clone(),
	});
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 3, no_params())
		.await
		.expect("open stream");
	assert_eq!(stream.next().await, Some(Ok(event(0))));
	drop(stream);

	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the producer was not cancelled");

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn reliable_stream_applies_credit_backpressure() {
	let sent = Arc::new(AtomicUsize::new(0));
	let part = StreamPart::new(Mode::Backpressure {
		sent: sent.clone(),
	});
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 4, no_params())
		.await
		.expect("open stream");

	timeout(Duration::from_secs(1), async {
		while sent.load(Ordering::SeqCst) < 2 {
			sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("the producer did not reach the window");
	sleep(Duration::from_millis(50)).await;
	assert_eq!(sent.load(Ordering::SeqCst), 2, "the producer should block on the full window");

	for seq in 0..6 {
		assert_eq!(stream.next().await, Some(Ok(event(seq))));
	}
	assert_eq!(stream.next().await, None);
	assert_eq!(sent.load(Ordering::SeqCst), 6);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn lossy_and_coalescing_modes_apply_their_policy() {
	let (tx, mut stream) = Stream::<u32, Fault>::drop_newest(1);
	tx.send(1).await.expect("send");
	tx.send(2).await.expect("send");
	tx.send(3).await.expect("send");
	tx.close();
	assert_eq!(StreamExt::next(&mut stream).await, Some(Ok(1)));
	assert_eq!(StreamExt::next(&mut stream).await, None);

	let (tx, mut stream) = Stream::<u32, Fault>::drop_oldest(1);
	tx.send(1).await.expect("send");
	tx.send(2).await.expect("send");
	tx.send(3).await.expect("send");
	tx.close();
	assert_eq!(StreamExt::next(&mut stream).await, Some(Ok(3)));
	assert_eq!(StreamExt::next(&mut stream).await, None);

	let (tx, mut stream) = Stream::<u32, Fault>::coalescing(1, |old, new| old + new);
	tx.send(1).await.expect("send");
	tx.send(2).await.expect("send");
	tx.send(3).await.expect("send");
	tx.close();
	assert_eq!(StreamExt::next(&mut stream).await, Some(Ok(6)));
	assert_eq!(StreamExt::next(&mut stream).await, None);
}

#[tokio::test]
async fn capabilities_in_stream_items_are_released() {
	let dropped = Arc::new(Notify::new());
	let part = StreamPart::new(Mode::Capability {
		dropped: dropped.clone(),
	});
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<CapEvent, Fault>(STREAM_INTERFACE, 5, no_params())
		.await
		.expect("open stream");

	let event = stream.next().await.expect("item").expect("item");
	assert_eq!(event.seq, 7);
	assert!(cotter_rpc::capability_is_remote(&event.cap), "the capability should be remote");
	drop(event);

	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the stream capability was not released");

	drop(stream);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn local_stream_encoder_panics_terminate_the_stream() {
	let part = StreamPart::new(Mode::EncodePanic);
	let capability = Cap::<DummyClient>::local(std::sync::Arc::new(Object::new().with(part)));
	let mut stream = CapClient::proxy(&*capability)
		.stream::<PanicItem, Fault>(STREAM_INTERFACE, 8, no_params())
		.await
		.expect("open local stream");
	let item = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("local stream hung after encoder panic")
		.expect("terminal item");
	match item {
		Err(error) => assert_eq!(error.kind, FaultKind::Internal, "{error:?}"),
		Ok(_) => panic!("a panicking encoder must not yield an item"),
	}
	assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn local_stream_decoder_panics_terminate_the_stream() {
	let part = StreamPart::new(Mode::Reliable);
	let capability = Cap::<DummyClient>::local(std::sync::Arc::new(Object::new().with(part)));
	let raw: cotter_rpc::RawStream = CapClient::proxy(&*capability)
		.stream_raw(
			STREAM_INTERFACE,
			0,
			no_params(),
			std::sync::Arc::new(|_, _| panic!("decoder panicked")),
		)
		.await
		.expect("open local stream");
	let mut stream = Stream::<Event, Fault>::from_raw(raw);
	let item = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("local stream hung after decoder panic")
		.expect("terminal item");
	match item {
		Err(error) => assert_eq!(error.kind, FaultKind::Internal, "{error:?}"),
		Ok(_) => panic!("a panicking decoder must not yield an item"),
	}
	assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn local_stream_startup_panics_return_an_internal_fault() {
	let part = StreamPart::new(Mode::Reliable);
	let capability = Cap::<DummyClient>::local(std::sync::Arc::new(Object::new().with(part)));
	let error = CapClient::proxy(&*capability)
		.stream::<Event, Fault>(STREAM_INTERFACE, 9, no_params())
		.await
		.expect_err("a panicking stream startup must not unwind the caller");
	assert_eq!(error.kind, FaultKind::Internal, "{error:?}");

	let mut stream = CapClient::proxy(&*capability)
		.stream::<Event, Fault>(STREAM_INTERFACE, 0, no_params())
		.await
		.expect("the local capability must remain usable");
	assert_eq!(stream.next().await.expect("item").expect("item").seq, 0);
}

#[tokio::test]
async fn disconnect_fails_an_active_stream_with_a_terminal_error() {
	let (client_io, server_io) = duplex(64 * 1024);
	let part = StreamPart::new(Mode::Infinite);
	let object = Arc::new(Object::new().with(part));
	let shutdown = CancellationToken::new();
	let server = tokio::spawn(serve_with_shutdown(
		server_io,
		object,
		STREAM_INTERFACE,
		Limits::default(),
		shutdown.clone(),
	));
	let client = ClientConnection::connect(client_io, STREAM_INTERFACE).await.expect("connect");
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 6, no_params())
		.await
		.expect("open stream");
	assert_eq!(stream.next().await, Some(Ok(event(0))));

	shutdown.cancel();
	let result = timeout(Duration::from_secs(1), server)
		.await
		.expect("server did not stop")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");

	let error = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("terminal item timed out")
		.expect("terminal item")
		.expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Shutdown);
	assert_eq!(stream.next().await, None);
}

#[tokio::test]
async fn a_window_above_the_client_limit_is_rejected() {
	let (client_io, server_io) = duplex(64 * 1024);
	let part = StreamPart::new(Mode::Reliable);
	let object = Arc::new(Object::new().with(part));
	let server = tokio::spawn(serve_with(server_io, object, STREAM_INTERFACE, Limits::default()));
	let client_limits = Limits {
		stream_window: 1,
		..Limits::default()
	};
	let client = ClientConnection::connect_with(client_io, STREAM_INTERFACE, client_limits)
		.await
		.expect("connect");
	let error = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 0, no_params())
		.await
		.expect_err("window must be rejected");
	assert_eq!(error.kind, FaultKind::Protocol);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_panicking_spawned_producer_ends_with_internal_error() {
	let part = StreamPart::new(Mode::ProducerPanic);
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<Event, Fault>(STREAM_INTERFACE, 7, no_params())
		.await
		.expect("open stream");

	let error = stream.next().await.expect("terminal item").expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("producer panicked"), "{error}");
	assert_eq!(stream.next().await, None);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_panicking_item_encode_ends_the_stream_not_the_connection() {
	let part = StreamPart::new(Mode::EncodePanic);
	let (client, server) = connection(part, Limits::default()).await;
	let mut stream = client
		.proxy()
		.stream::<PanicItem, Fault>(STREAM_INTERFACE, 8, no_params())
		.await
		.expect("open stream");

	let error = stream.next().await.expect("terminal item").expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("encode panicked"), "{error}");
	assert_eq!(stream.next().await, None);

	// The connection remains usable after the pump panic.
	let mut second = client
		.proxy()
		.stream::<PanicItem, Fault>(STREAM_INTERFACE, 8, no_params())
		.await
		.expect("open second stream");
	let error = second.next().await.expect("terminal item").expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Internal);
	assert_eq!(second.next().await, None);

	drop(second);
	drop(stream);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_panicking_coalescing_merge_recovers_without_aborting() {
	let (tx, mut stream) = Stream::<u32, Fault>::coalescing(1, |_, _| panic!("merge panicked"));
	tx.send(1).await.expect("fill the buffer");
	let panic = AssertUnwindSafe(tx.send(2)).catch_unwind().await;
	assert!(panic.is_err(), "the merge closure should have panicked");

	tx.send(3).await.expect("the recovered stream should still accept items");
	tx.fail(Fault::internal("after merge panic"));
	assert_eq!(stream.next().await, Some(Ok(3)));
	let error = stream.next().await.expect("terminal error").expect_err("terminal error");
	assert_eq!(error.kind, FaultKind::Internal);
	assert_eq!(error.message, "after merge panic");
	assert_eq!(stream.next().await, None);
}

#[rpc]
trait LocalStreamSource {
	#[cotter(stream)]
	async fn watch(&self) -> Result<Stream<Event, Fault>, Fault>;
}

struct LocalStreamSourceService;

impl LocalStreamSource for LocalStreamSourceService {
	async fn watch(&self) -> Result<Stream<Event, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(1), |tx| async move {
			tx.send(event(1)).await.map_err(|_| Fault::internal("closed"))?;
			Ok(())
		}))
	}
}

#[rpc]
trait LocalStreamForwarder {
	#[cotter(stream)]
	async fn watch(&self) -> Result<Stream<Event, Fault>, Fault>;
}

struct LocalStreamForwarderService {
	source: Cap<LocalStreamSourceClient>,
}

impl LocalStreamForwarder for LocalStreamForwarderService {
	async fn watch(&self) -> Result<Stream<Event, Fault>, Fault> {
		self.source.watch().await
	}
}

#[tokio::test]
async fn a_local_handler_cannot_return_a_downstream_remote_stream() {
	let source = Cap::<LocalStreamSourceClient>::local(Arc::new(
		Object::new().implements_local_stream_source(LocalStreamSourceService),
	));
	let forwarder = Cap::<LocalStreamForwarderClient>::local(Arc::new(
		Object::new().implements_local_stream_forwarder(LocalStreamForwarderService {
			source,
		}),
	));
	let error = timeout(Duration::from_secs(1), forwarder.watch())
		.await
		.expect("local forwarded stream hung")
		.expect_err("a remote stream cannot be returned from a local handler");
	assert_eq!(error.kind, FaultKind::Internal, "{error:?}");
}
