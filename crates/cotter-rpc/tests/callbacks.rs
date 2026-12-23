//! Capabilities in both directions: client callbacks the server calls, releases, and re-export.

use std::{
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	time::Duration,
};

use cotter_rpc::Limits;
use cotter_rpc::{Cap, ClientConnection, Fault, FaultKind, Object, rpc, serve};
use tokio::{
	sync::{Notify, Semaphore},
	time::timeout,
};

#[rpc]
trait Callback {
	async fn double(&self, value: u32) -> Result<u32, Fault>;
	async fn slow(&self) -> Result<(), Fault>;
	#[cotter(detached)]
	async fn persist(&self) -> Result<(), Fault>;
	async fn produce(&self) -> Result<Cap<CallbackClient>, Fault>;
	async fn consume(&self, callback: Cap<CallbackClient>) -> Result<(), Fault>;
}

#[rpc]
trait Root {
	async fn use_callback(&self, callback: Cap<CallbackClient>, value: u32) -> Result<u32, Fault>;
	async fn use_many(
		&self,
		callbacks: Vec<Cap<CallbackClient>>,
		maybe: Option<Cap<CallbackClient>>,
	) -> Result<u32, Fault>;
	async fn echo_callback(
		&self,
		callback: Cap<CallbackClient>,
	) -> Result<Cap<CallbackClient>, Fault>;
	async fn call_slow(&self, callback: Cap<CallbackClient>) -> Result<(), Fault>;
	async fn call_persist(&self, callback: Cap<CallbackClient>) -> Result<(), Fault>;
	async fn call_produce(&self, callback: Cap<CallbackClient>) -> Result<u32, Fault>;
	async fn alive(&self) -> Result<u32, Fault>;
	async fn hold(&self) -> Result<(), Fault>;
	async fn fail_callback(&self) -> Result<Cap<CallbackClient>, Fault>;
}

struct CallbackService {
	started: Arc<Notify>,
	dropped: Arc<Notify>,
	release: Arc<Notify>,
	finished: Arc<Notify>,
	produced: Arc<Notify>,
}

impl CallbackService {
	fn new() -> Self {
		Self {
			started: Arc::new(Notify::new()),
			dropped: Arc::new(Notify::new()),
			release: Arc::new(Notify::new()),
			finished: Arc::new(Notify::new()),
			produced: Arc::new(Notify::new()),
		}
	}
}

impl Callback for CallbackService {
	async fn double(&self, value: u32) -> Result<u32, Fault> {
		Ok(value * 2)
	}

	async fn slow(&self) -> Result<(), Fault> {
		let _guard = DropNotify(self.dropped.clone());
		self.started.notify_one();
		std::future::pending::<()>().await;
		Ok(())
	}

	async fn persist(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.release.notified().await;
		self.finished.notify_one();
		Ok(())
	}

	async fn produce(&self) -> Result<Cap<CallbackClient>, Fault> {
		let produced = CallbackService {
			started: Arc::new(Notify::new()),
			// The produced object's drop is reported on this service's `produced`.
			dropped: self.produced.clone(),
			release: Arc::new(Notify::new()),
			finished: Arc::new(Notify::new()),
			produced: Arc::new(Notify::new()),
		};
		Ok(Cap::local(Arc::new(Object::new().implements_callback(produced))))
	}

	async fn consume(&self, _callback: Cap<CallbackClient>) -> Result<(), Fault> {
		Ok(())
	}
}

impl Drop for CallbackService {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

struct DropNotify(Arc<Notify>);

impl Drop for DropNotify {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

struct RootService {
	started: Arc<AtomicUsize>,
	release: Arc<Semaphore>,
	persist_dropped: Arc<Notify>,
}

impl RootService {
	fn new() -> Self {
		Self {
			started: Arc::new(AtomicUsize::new(0)),
			release: Arc::new(Semaphore::new(0)),
			persist_dropped: Arc::new(Notify::new()),
		}
	}
}

impl Root for RootService {
	async fn use_callback(&self, callback: Cap<CallbackClient>, value: u32) -> Result<u32, Fault> {
		callback.double(value).await
	}

	async fn use_many(
		&self,
		callbacks: Vec<Cap<CallbackClient>>,
		maybe: Option<Cap<CallbackClient>>,
	) -> Result<u32, Fault> {
		let mut total = 0;
		for (index, callback) in callbacks.iter().enumerate() {
			total += callback.double(index as u32).await?;
		}
		if let Some(callback) = maybe {
			total += callback.double(10).await?;
		}
		Ok(total)
	}

	async fn echo_callback(
		&self,
		callback: Cap<CallbackClient>,
	) -> Result<Cap<CallbackClient>, Fault> {
		Ok(callback)
	}

	async fn call_slow(&self, callback: Cap<CallbackClient>) -> Result<(), Fault> {
		callback.slow().await
	}

	async fn call_persist(&self, callback: Cap<CallbackClient>) -> Result<(), Fault> {
		let _dropped = DropNotify(self.persist_dropped.clone());
		callback.persist().await
	}

	async fn call_produce(&self, callback: Cap<CallbackClient>) -> Result<u32, Fault> {
		let produced = callback.produce().await?;
		produced.double(5).await
	}

	async fn alive(&self) -> Result<u32, Fault> {
		Ok(1)
	}

	async fn hold(&self) -> Result<(), Fault> {
		self.started.fetch_add(1, Ordering::SeqCst);
		let permit = self.release.acquire().await.expect("the test released the holds");
		drop(permit);
		Ok(())
	}

	async fn fail_callback(&self) -> Result<Cap<CallbackClient>, Fault> {
		Err(Fault::protocol("no callback"))
	}
}

async fn root_connection() -> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	root_connection_with(RootService::new()).await
}

async fn root_connection_with(
	service: RootService,
) -> (ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(service));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(client, server)
}

fn callback(service: CallbackService) -> Cap<CallbackClient> {
	Cap::local(Arc::new(Object::new().implements_callback(service)))
}

async fn shutdown(client: ClientConnection, server: tokio::task::JoinHandle<Result<(), Fault>>) {
	drop(client);
	let result =
		timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
	assert!(result.is_ok(), "{result:?}");
}

#[tokio::test]
async fn the_server_calls_a_client_callback() {
	let (client, server) = root_connection().await;
	let capability = callback(CallbackService::new());
	assert_eq!(client.use_callback(capability, 21).await.expect("call"), 42);
	shutdown(client, server).await;
}

#[tokio::test]
async fn nested_capability_parameters_round_trip() {
	let (client, server) = root_connection().await;
	let callbacks = vec![callback(CallbackService::new()), callback(CallbackService::new())];
	let maybe = callback(CallbackService::new());
	// double(0) + double(1) + double(10)
	assert_eq!(client.use_many(callbacks, Some(maybe)).await.expect("call"), 22);
	shutdown(client, server).await;
}

#[tokio::test]
async fn releasing_the_last_capability_drops_the_client_object() {
	let (client, server) = root_connection().await;
	let service = CallbackService::new();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	assert_eq!(client.use_callback(capability.clone(), 1).await.expect("call"), 2);
	drop(capability);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the released callback was not dropped");
	shutdown(client, server).await;
}

#[tokio::test]
async fn dropping_the_call_cancels_the_callback_handler() {
	let (client, server) = root_connection().await;
	let service = CallbackService::new();
	let started = service.started.clone();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	let call = tokio::spawn({
		let proxy = client.proxy().clone();
		async move { proxy.call_slow(capability).await }
	});
	timeout(Duration::from_secs(1), started.notified()).await.expect("the callback did not start");
	call.abort();
	let _ = call.await;
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the callback was not cancelled");
	shutdown(client, server).await;
}

#[tokio::test]
async fn a_detached_callback_survives_cancellation() {
	let root = RootService::new();
	let persist_dropped = root.persist_dropped.clone();
	let (client, server) = root_connection_with(root).await;
	let service = CallbackService::new();
	let started = service.started.clone();
	let release = service.release.clone();
	let finished = service.finished.clone();
	let capability = callback(service);
	let call = tokio::spawn({
		let proxy = client.proxy().clone();
		let capability = capability.clone();
		async move { proxy.call_persist(capability).await }
	});
	timeout(Duration::from_secs(1), started.notified()).await.expect("the callback did not start");
	call.abort();
	let _ = call.await;
	// Wait for the server to drop its outgoing call while the detached callback is still running.
	timeout(Duration::from_secs(1), persist_dropped.notified())
		.await
		.expect("the server did not drop its outgoing call");
	let value = timeout(Duration::from_secs(1), client.use_callback(capability, 1))
		.await
		.expect("callback barrier timed out")
		.expect("callback barrier failed");
	assert_eq!(value, 2);
	release.notify_one();
	timeout(Duration::from_secs(1), finished.notified())
		.await
		.expect("a detached callback was cancelled");
	shutdown(client, server).await;
}

#[tokio::test]
async fn a_callback_can_return_a_capability() {
	let (client, server) = root_connection().await;
	let service = CallbackService::new();
	let produced = service.produced.clone();
	let capability = callback(service);
	assert_eq!(client.call_produce(capability).await.expect("call"), 10);
	timeout(Duration::from_secs(1), produced.notified())
		.await
		.expect("the produced capability was not released");
	shutdown(client, server).await;
}

#[tokio::test]
async fn an_abandoned_call_does_not_export_its_parameters() {
	let service = RootService::new();
	let started = service.started.clone();
	let release = service.release.clone();
	let (client, server) = root_connection_with(service).await;

	// Fill the in-flight budget so the next call waits for a permit.
	let mut holds = Vec::new();
	for _ in 0..Limits::default().in_flight {
		let proxy = client.proxy().clone();
		holds.push(tokio::spawn(async move { proxy.hold().await }));
	}
	timeout(Duration::from_secs(1), async {
		while started.load(Ordering::SeqCst) < Limits::default().in_flight {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("the holding calls did not start");

	// The abandoned call never reaches the encoder, so its callback is never exported.
	let service = CallbackService::new();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	let proxy = client.proxy().clone();
	let mut pending = Box::pin(proxy.use_callback(capability, 1));
	assert!(futures_util::poll!(pending.as_mut()).is_pending());
	drop(pending);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the abandoned call exported its callback");

	release.add_permits(Limits::default().in_flight);
	for hold in holds {
		let _ = hold.await;
	}
	shutdown(client, server).await;
}

#[tokio::test]
async fn re_exporting_a_capability_is_refused() {
	let (client, server) = root_connection().await;
	let service = CallbackService::new();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	let error =
		client.echo_callback(capability.clone()).await.expect_err("re-export must be refused");
	assert_eq!(error.kind, FaultKind::ReExportUnsupported);
	drop(capability);
	timeout(Duration::from_secs(1), dropped.notified()).await.expect("the callback was not released");
	shutdown(client, server).await;
}

#[test]
fn a_self_referential_capability_interface_computes_its_fingerprint() {
	// `Callback::produce` returns `Cap<CallbackClient>`; computing the id must not recurse.
	assert_ne!(<CallbackService as Callback>::interface_id(), 0);
}

#[tokio::test]
async fn a_rejected_promised_child_releases_its_capability_parameters() {
	let (client, server) = root_connection().await;
	let service = CallbackService::new();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	let root = RootClient::from(client.proxy().clone());
	let error = root
		.fail_callback()
		.consume(capability)
		.await
		.expect_err("the parent failure must fail the child");
	assert!(error.message.contains("no callback"), "{error:?}");
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the rejected child leaked its capability parameter");
	shutdown(client, server).await;
}

#[rpc]
trait GatedCallbackRoot {
	async fn create(&self) -> Result<Cap<CallbackClient>, Fault>;
}

struct GatedCallbackService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl GatedCallbackRoot for GatedCallbackService {
	async fn create(&self) -> Result<Cap<CallbackClient>, Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(callback(CallbackService::new()))
	}
}

#[tokio::test]
async fn cancelling_a_promised_child_releases_its_capability_parameters() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <GatedCallbackService as GatedCallbackRoot>::interface_id();
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_gated_callback_root(GatedCallbackService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = GatedCallbackRootClient::from(client.proxy().clone());

	let service = CallbackService::new();
	let dropped = service.dropped.clone();
	let capability = callback(service);
	let parent = root.create();
	let mut child = Box::pin(parent.consume(capability));
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	drop(child);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the cancelled child leaked its capability parameters");
	gate.notify_one();
	tokio::time::sleep(Duration::from_millis(20)).await;
	drop(parent);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}
