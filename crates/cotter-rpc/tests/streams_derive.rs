//! Generated `#[cotter(stream)]` methods: proxy, dispatch, application errors, and bidirectional streams.

use std::{sync::Arc, time::Duration};

use cotter_codec::Codec;
use cotter_rpc::{
	Cap, ClientConnection, Error, Fault, Object, Proxy, Stream, StreamMode, rpc, serve,
};
use tokio::{io::duplex, time::timeout};

#[derive(Codec, Clone, Debug, PartialEq, Eq)]
struct Event {
	seq: u32,
}

fn event(seq: u32) -> Event {
	Event {
		seq,
	}
}

#[derive(Debug, PartialEq, Eq, Error)]
enum WatchError {
	Closed,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
trait Watcher {
	#[cotter(stream)]
	async fn watch(&self, count: u32) -> Result<Stream<Event, WatchError>, WatchError>;

	#[cotter(stream)]
	async fn startup_error(&self) -> Result<Stream<Event, WatchError>, WatchError>;

	#[cotter(stream)]
	async fn terminal_error(&self) -> Result<Stream<Event, WatchError>, WatchError>;
}

struct WatcherService;

impl Watcher for WatcherService {
	async fn watch(&self, count: u32) -> Result<Stream<Event, WatchError>, WatchError> {
		Ok(Stream::spawn(StreamMode::reliable(2), move |tx| async move {
			for seq in 0..count {
				tx.send(event(seq)).await.map_err(|_| WatchError::Closed)?;
			}
			Ok(())
		}))
	}

	async fn startup_error(&self) -> Result<Stream<Event, WatchError>, WatchError> {
		Err(WatchError::Closed)
	}

	async fn terminal_error(&self) -> Result<Stream<Event, WatchError>, WatchError> {
		Ok(Stream::spawn(StreamMode::reliable(2), |tx| async move {
			tx.send(event(0)).await.map_err(|_| WatchError::Closed)?;
			Err(WatchError::Closed)
		}))
	}
}

async fn watcher_connection() -> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = duplex(64 * 1024);
	let application = <WatcherService as Watcher>::interface_id();
	let object = Arc::new(Object::new().implements_watcher(WatcherService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(client, server)
}

#[tokio::test]
async fn a_generated_stream_method_delivers_items_and_ends() {
	let (client, server) = watcher_connection().await;
	let mut stream = client.watch(3).await.expect("watch");
	for seq in 0..3 {
		assert_eq!(stream.next().await, Some(Ok(event(seq))));
	}
	assert_eq!(stream.next().await, None);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn generated_stream_errors_map_the_application_error_type() {
	let (client, server) = watcher_connection().await;
	let error = client.startup_error().await.expect_err("startup error");
	assert_eq!(error, WatchError::Closed);

	let mut stream = client.terminal_error().await.expect("terminal stream");
	assert_eq!(stream.next().await, Some(Ok(event(0))));
	let error = stream.next().await.expect("terminal error").expect_err("terminal error");
	assert_eq!(error, WatchError::Closed);
	assert_eq!(stream.next().await, None);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait EventFeed {
	#[cotter(stream)]
	async fn feed(&self, count: u32) -> Result<Stream<Event, Fault>, Fault>;
}

struct ClientFeed;

impl EventFeed for ClientFeed {
	async fn feed(&self, count: u32) -> Result<Stream<Event, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(2), move |tx| async move {
			for seq in 0..count {
				tx.send(event(seq)).await.map_err(|_| Fault::internal("closed"))?;
			}
			Ok(())
		}))
	}
}

#[rpc]
trait Collector {
	async fn collect(&self, feed: Cap<EventFeedClient>, count: u32) -> Result<Vec<u32>, Fault>;
}

struct CollectorService;

impl Collector for CollectorService {
	async fn collect(&self, feed: Cap<EventFeedClient>, count: u32) -> Result<Vec<u32>, Fault> {
		let proxy = feed.client().expect("a remote feed");
		let mut stream = proxy.feed(count).await?;
		let mut values = Vec::new();
		while let Some(item) = stream.next().await {
			values.push(item?.seq);
		}
		Ok(values)
	}
}

#[tokio::test]
async fn a_client_implemented_interface_can_return_a_stream() {
	let (client_io, server_io) = duplex(64 * 1024);
	let application = <CollectorService as Collector>::interface_id();
	let object = Arc::new(Object::new().implements_collector(CollectorService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let feed = Cap::local(Arc::new(Object::new().implements_event_feed(ClientFeed)));
	assert_eq!(client.collect(feed, 3).await.expect("collect"), vec![0, 1, 2]);

	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait PinnedStream {
	#[cotter(stream)]
	#[cotter(ordinal = 1)]
	async fn second(&self) -> Result<Stream<u32, Fault>, Fault>;

	#[cotter(stream)]
	#[cotter(ordinal = 0)]
	async fn first(&self) -> Result<Stream<u32, Fault>, Fault>;
}

#[test]
fn pinned_stream_method_ordinals_are_preserved() {
	assert_eq!(<Proxy as PinnedStream>::__COTTER_METHOD_FIRST, 0);
	assert_eq!(<Proxy as PinnedStream>::__COTTER_METHOD_SECOND, 1);
}

#[rpc]
trait StreamShape {
	#[cotter(stream)]
	async fn take(&self) -> Result<Stream<u32, Fault>, Fault>;
}

#[test]
fn stream_interface_fingerprints_are_deterministic_and_nonzero() {
	let first = <Proxy as StreamShape>::interface_id();
	assert_eq!(first, <Proxy as StreamShape>::interface_id());
	assert_ne!(first, 0);
}
