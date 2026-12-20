//! Promise pipelining over a real duplex connection.

use std::{
	sync::{
		Arc, Mutex,
		atomic::{AtomicU64, AtomicUsize, Ordering},
	},
	time::Duration,
};

use cotter_codec::Codec;
use cotter_rpc::{
	BoxFuture, CallTarget, Caller, Cap, CapClient, ClientConnection, Encoder, Fault, FaultKind,
	Limits, Object, PromisedOp, Proxy, ResponseFuture, SentCall, Stream, StreamMode, rpc, serve,
	serve_with, serve_with_shutdown,
};
use tokio::{
	sync::Notify,
	time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

#[rpc]
trait Session {
	async fn bump(&self, by: u64) -> Result<u64, Fault>;

	async fn unavailable(&self) -> Result<(), Fault>;

	#[cotter(stream)]
	async fn watch(&self, count: u32) -> Result<Stream<u32, Fault>, Fault>;
}

struct SessionService {
	value: u64,
	dropped: Option<Arc<Notify>>,
}

impl Drop for SessionService {
	fn drop(&mut self) {
		if let Some(dropped) = &self.dropped {
			dropped.notify_one();
		}
	}
}

impl Session for SessionService {
	async fn bump(&self, by: u64) -> Result<u64, Fault> {
		Ok(self.value + by)
	}

	async fn unavailable(&self) -> Result<(), Fault> {
		Err(Fault::promise_unavailable("service unavailable"))
	}

	async fn watch(&self, count: u32) -> Result<Stream<u32, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(2), move |tx| async move {
			for value in 0..count {
				tx.send(value).await.map_err(|_| Fault::internal("closed"))?;
			}
			Ok(())
		}))
	}
}

fn session(value: u64) -> Cap<SessionClient> {
	session_with_drop(value, None)
}

fn session_with_drop(value: u64, dropped: Option<Arc<Notify>>) -> Cap<SessionClient> {
	Cap::local(Arc::new(Object::new().implements_session(SessionService {
		value,
		dropped,
	})))
}

#[rpc]
trait Root {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault>;
	async fn fail(&self) -> Result<Cap<SessionClient>, Fault>;
	async fn scalar(&self) -> Result<u32, Fault>;
	async fn empty_caps(&self) -> Result<Vec<Cap<SessionClient>>, Fault>;
	#[cotter(stream)]
	async fn fail_stream(&self) -> Result<Stream<u32, Fault>, Fault>;
}

struct RootService;

impl Root for RootService {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session(5))
	}

	async fn fail(&self) -> Result<Cap<SessionClient>, Fault> {
		Err(Fault::protocol("no session"))
	}

	async fn scalar(&self) -> Result<u32, Fault> {
		Ok(11)
	}

	async fn empty_caps(&self) -> Result<Vec<Cap<SessionClient>>, Fault> {
		Ok(Vec::new())
	}

	async fn fail_stream(&self) -> Result<Stream<u32, Fault>, Fault> {
		Err(Fault::protocol("no stream"))
	}
}

#[derive(Codec, Clone, Debug)]
struct OpenResult {
	session: Cap<SessionClient>,
}

#[derive(Codec, Clone, Debug)]
struct OpenList {
	sessions: Vec<Cap<SessionClient>>,
}

#[derive(Codec, Clone, Debug)]
enum Choice {
	Session(Cap<SessionClient>),
	Empty,
}

#[derive(Codec, Clone, Debug)]
struct OpenChoice {
	#[cotter(union)]
	choice: Choice,
}

#[derive(Codec, Clone, Debug)]
enum NamedChoice {
	Session {
		cap: Cap<SessionClient>,
	},
	Empty,
}

#[derive(Codec, Clone, Debug)]
struct OpenNamedChoice {
	#[cotter(union)]
	choice: NamedChoice,
}

#[rpc]
trait StructuredRoot {
	async fn open(&self) -> Result<OpenResult, Fault>;
	async fn open_list(&self) -> Result<OpenList, Fault>;
	async fn choose(&self) -> Result<OpenChoice, Fault>;
	async fn choose_named(&self) -> Result<OpenNamedChoice, Fault>;
}

struct StructuredService;

impl StructuredRoot for StructuredService {
	async fn open(&self) -> Result<OpenResult, Fault> {
		Ok(OpenResult {
			session: session(7),
		})
	}

	async fn open_list(&self) -> Result<OpenList, Fault> {
		Ok(OpenList {
			sessions: vec![session(11), session(12)],
		})
	}

	async fn choose(&self) -> Result<OpenChoice, Fault> {
		Ok(OpenChoice {
			choice: Choice::Session(session(13)),
		})
	}

	async fn choose_named(&self) -> Result<OpenNamedChoice, Fault> {
		Ok(OpenNamedChoice {
			choice: NamedChoice::Session {
				cap: session(14),
			},
		})
	}
}

async fn connect_root() -> (RootClient, ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>)
{
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(RootClient::from(client.proxy().clone()), client, server)
}

async fn connect_structured()
-> (StructuredRootClient, ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <StructuredService as StructuredRoot>::interface_id();
	let object = Arc::new(Object::new().implements_structured_root(StructuredService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(StructuredRootClient::from(client.proxy().clone()), client, server)
}

#[tokio::test]
async fn a_pipelined_call_chains_before_the_parent_completes() {
	let (root, _client, server) = connect_root().await;

	let value =
		timeout(Duration::from_secs(1), root.create().bump(1)).await.expect("timed out").expect("bump");
	assert_eq!(value, 6);

	let create = root.create();
	assert_eq!(create.bump(2).await.expect("pipelined bump"), 7);
	let session = create.await.expect("create");
	assert_eq!(session.bump(3).await.expect("resolved bump"), 8);

	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn dropping_the_parent_future_keeps_pipelined_children_alive() {
	let (root, _client, server) = connect_root().await;
	let create = root.create();
	let bump = create.bump(4);
	drop(create);
	assert_eq!(timeout(Duration::from_secs(1), bump).await.expect("timed out").expect("bump"), 9);
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_failed_parent_propagates_its_fault_to_pipelined_children() {
	let (root, _client, server) = connect_root().await;
	let error = timeout(Duration::from_secs(1), root.fail().bump(1))
		.await
		.expect("timed out")
		.expect_err("the failed parent must fail its child");
	assert!(error.message.contains("no session"), "{error:?}");
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_stream_can_start_on_a_promised_capability() {
	let (root, _client, server) = connect_root().await;
	let mut stream = timeout(Duration::from_secs(1), root.create().watch(3))
		.await
		.expect("timed out")
		.expect("watch");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1, 2]);
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_pipelined_struct_path_resolves_a_capability_field() {
	let (root, _client, server) = connect_structured().await;
	let value = timeout(Duration::from_secs(1), root.open().session.bump(2))
		.await
		.expect("timed out")
		.expect("bump");
	assert_eq!(value, 9);

	let first = timeout(Duration::from_secs(1), root.open_list().sessions.at(0).bump(1))
		.await
		.expect("timed out")
		.expect("bump");
	assert_eq!(first, 12);
	let second = timeout(Duration::from_secs(1), root.open_list().sessions.at(1).bump(1))
		.await
		.expect("timed out")
		.expect("bump");
	assert_eq!(second, 13);

	let chosen = timeout(Duration::from_secs(1), root.choose().choice.session().bump(2))
		.await
		.expect("timed out")
		.expect("bump");
	assert_eq!(chosen, 15);

	let named = timeout(Duration::from_secs(1), root.choose_named().choice.session().cap.bump(2))
		.await
		.expect("timed out")
		.expect("bump");
	assert_eq!(named, 16);

	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn local_capabilities_dispatch_in_process() {
	let local = session(20);
	assert_eq!(local.bump(2).await.expect("bump"), 22);
	let mut stream = local.watch(2).await.expect("watch");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);
}

#[tokio::test]
async fn local_capabilities_also_pipeline() {
	let local_root = Cap::<RootClient>::local(Arc::new(Object::new().implements_root(RootService)));
	assert_eq!(local_root.create().bump(2).await.expect("bump"), 7);
	let mut stream = local_root.create().watch(2).await.expect("watch");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);
}

struct RecordingCaller {
	next: AtomicU64,
	targets: Mutex<Vec<CallTarget>>,
}

impl Caller for RecordingCaller {
	fn allocate_request(&self) -> u64 {
		self.next.fetch_add(1, Ordering::Relaxed)
	}

	fn send_call(
		self: Arc<Self>,
		_request: u64,
		target: CallTarget,
		_interface: u64,
		_method: u16,
		_params: Encoder,
		_status: Arc<cotter_rpc::CallStatus>,
		_detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		self.targets.lock().unwrap().push(target);
		Box::pin(async move {
			let response: ResponseFuture = Box::pin(std::future::pending());
			Ok(SentCall {
				response,
				caller: self,
			})
		})
	}
}

#[tokio::test]
async fn the_child_call_is_sent_before_the_parent_reply_arrives() {
	let caller = Arc::new(RecordingCaller {
		next: AtomicU64::new(0),
		targets: Mutex::new(Vec::new()),
	});
	let proxy = Proxy::new(caller.clone(), 1);
	let root = RootClient::from(proxy);
	let mut future = Box::pin(root.create().bump(1));
	assert!(futures_util::poll!(future.as_mut()).is_pending());
	let targets = caller.targets.lock().unwrap().clone();
	assert_eq!(targets.len(), 2, "both calls must be queued before any reply");
	assert_eq!(targets[0], CallTarget::Handle(1));
	assert!(matches!(
		&targets[1],
		CallTarget::Promised(answer) if answer.request == 0 && answer.path.is_empty()
	));
}

#[rpc]
trait GatedRoot {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct GatedService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl GatedRoot for GatedService {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(session(5))
	}
}

#[tokio::test]
async fn a_pipelined_chain_completes_with_one_in_flight_call() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <GatedService as GatedRoot>::interface_id();
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_gated_root(GatedService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let limits = Limits {
		in_flight: 1,
		queued: 1,
		..Limits::default()
	};
	let client =
		ClientConnection::connect_with(client_io, application, limits).await.expect("connect");
	let root = GatedRootClient::from(client.proxy().clone());

	let parent = root.create();
	let child = parent.bump(1);
	let task = tokio::spawn(child);
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	gate.notify_one();
	let value =
		timeout(Duration::from_secs(1), task).await.expect("timed out").expect("task").expect("bump");
	assert_eq!(value, 6);
	drop(parent);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn pending_question_limit_rejects_and_recovers_after_cancel() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <GatedService as GatedRoot>::interface_id();
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_gated_root(GatedService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let limits = Limits {
		pending_questions: 1,
		..Limits::default()
	};
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = GatedRootClient::from(client.proxy().clone());

	let parent = root.create();
	let first = parent.bump(1);
	let second = parent.bump(2);
	let first_task = tokio::spawn(first);
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	sleep(Duration::from_millis(20)).await;

	let error = timeout(Duration::from_secs(1), second)
		.await
		.expect("timed out")
		.expect_err("the pending limit must reject a second waiter");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	first_task.abort();
	let _ = first_task.await;
	sleep(Duration::from_millis(20)).await;

	let third = parent.bump(3);
	let task = tokio::spawn(third);
	sleep(Duration::from_millis(20)).await;
	gate.notify_one();
	let value =
		timeout(Duration::from_secs(1), task).await.expect("timed out").expect("task").expect("bump");
	assert_eq!(value, 8);
	drop(parent);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

async fn connect_root_with_limits(
	limits: Limits,
) -> (RootClient, ClientConnection, tokio::task::JoinHandle<Result<(), Fault>>) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	(RootClient::from(client.proxy().clone()), client, server)
}

#[tokio::test]
async fn retained_answer_limit_fails_only_late_dependents() {
	let (root, _client, server) = connect_root_with_limits(Limits {
		retained_answers: 1,
		..Limits::default()
	})
	.await;

	let first = root.create();
	let first_view: Cap<SessionClient> = first.clone();
	assert!(first.await.expect("first").bump(0).await.is_ok());
	// The first view keeps the parent answer retained.

	let second = root.create();
	let second_view: Cap<SessionClient> = second.clone();
	let mut second = Box::pin(second);
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	// Leave the parent response unread while the reader publishes retention status.
	sleep(Duration::from_millis(30)).await;
	let error = second_view.bump(1).await.expect_err("late dependent needs a retained answer");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");
	let concrete = second.await.expect("second result");
	assert_eq!(concrete.bump(0).await.expect("second concrete"), 5);

	drop(first_view);
	let third = root.create();
	let third_view: Cap<SessionClient> = third.clone();
	assert!(third.await.expect("third").bump(0).await.is_ok());
	assert_eq!(third_view.bump(1).await.expect("third pipelined"), 6);

	drop(second_view);
	drop(third_view);
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

struct GateCaller {
	next: AtomicU64,
	gate: Arc<Notify>,
	targets: Mutex<Vec<CallTarget>>,
	sent: Arc<Notify>,
}

impl Caller for GateCaller {
	fn allocate_request(&self) -> u64 {
		self.next.fetch_add(1, Ordering::Relaxed)
	}

	fn send_call(
		self: Arc<Self>,
		_request: u64,
		target: CallTarget,
		_interface: u64,
		_method: u16,
		_params: Encoder,
		_status: Arc<cotter_rpc::CallStatus>,
		_detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		self.targets.lock().unwrap().push(target.clone());
		Box::pin(async move {
			// The parent call waits here so the first child can be dropped mid-startup.
			if matches!(target, CallTarget::Handle(1)) {
				self.gate.notified().await;
				self.sent.notify_one();
			}
			let response: ResponseFuture = Box::pin(std::future::pending());
			Ok(SentCall {
				response,
				caller: self,
			})
		})
	}
}

#[tokio::test]
async fn cancelling_a_startup_leader_lets_a_sibling_resume_it() {
	let gate = Arc::new(Notify::new());
	let sent = Arc::new(Notify::new());
	let caller = Arc::new(GateCaller {
		next: AtomicU64::new(0),
		gate: gate.clone(),
		targets: Mutex::new(Vec::new()),
		sent: sent.clone(),
	});
	let root = RootClient::from(Proxy::new(caller.clone(), 1));
	let parent = root.create();
	let first = parent.bump(1);
	let second = parent.bump(2);
	let mut first = Box::pin(first);
	assert!(futures_util::poll!(first.as_mut()).is_pending());
	drop(first);
	let mut second = Box::pin(second);
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	gate.notify_one();
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	timeout(Duration::from_secs(1), sent.notified()).await.expect("parent was not resumed");
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	let targets = caller.targets.lock().unwrap().clone();
	assert!(matches!(&targets[0], CallTarget::Handle(1)), "{targets:?}");
	assert!(
		matches!(&targets[1], CallTarget::Promised(answer) if answer.request == 0 && answer.path.is_empty()),
		"{targets:?}"
	);
}

#[tokio::test]
async fn a_discarded_parent_result_releases_returned_capabilities() {
	let dropped = Arc::new(Notify::new());
	// A dedicated connection whose root returns a tracked capability.
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <DropCapService as DropCapRoot>::interface_id();
	let object = Arc::new(Object::new().implements_drop_cap_root(DropCapService {
		dropped: dropped.clone(),
	}));
	let server2 = tokio::spawn(serve(server_io, object, application));
	let client2 = ClientConnection::connect(client_io, application).await.expect("connect");
	let root2 = DropCapRootClient::from(client2.proxy().clone());

	let mut future = Box::pin(root2.create());
	assert!(futures_util::poll!(future.as_mut()).is_pending());
	// Let the reply reach the pending entry, then drop without decoding it.
	sleep(Duration::from_millis(30)).await;
	drop(future);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the discarded result capability was not released");
	drop(root2);
	drop(client2);
	let _ = timeout(Duration::from_secs(1), server2).await;
}

#[rpc]
trait DropCapRoot {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct DropCapService {
	dropped: Arc<Notify>,
}

impl DropCapRoot for DropCapService {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session_with_drop(5, Some(self.dropped.clone())))
	}
}

#[derive(Debug, PartialEq, Eq, cotter_rpc::Error)]
enum ParentError {
	ParentOnly(u32),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[derive(Debug, PartialEq, Eq, cotter_rpc::Error)]
enum ChildError {
	ChildOnly(u32),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
trait ErrorChild {
	async fn value(&self) -> Result<u32, ChildError>;
}

#[rpc]
trait ErrorRoot {
	async fn create(&self) -> Result<Cap<ErrorChildClient>, ParentError>;
}

struct ErrorRootService;

impl ErrorRoot for ErrorRootService {
	async fn create(&self) -> Result<Cap<ErrorChildClient>, ParentError> {
		Err(ParentError::ParentOnly(7))
	}
}

#[tokio::test]
async fn a_parent_failure_is_not_decoded_with_the_child_schema() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <ErrorRootService as ErrorRoot>::interface_id();
	let object = Arc::new(Object::new().implements_error_root(ErrorRootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ErrorRootClient::from(client.proxy().clone());

	let error = root.create().value().await.expect_err("parent must fail");
	match error {
		ChildError::Protocol(fault) => {
			assert_eq!(fault.kind, FaultKind::Dependency, "{fault:?}");
			let cause = fault.dependency_cause().expect("nested cause");
			assert!(matches!(cause.kind, FaultKind::Application), "{cause:?}");
			assert!(!cause.app.is_empty());
		}
		other => panic!("expected a protocol dependency fault, got {other:?}"),
	}
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[derive(Codec, Clone, Debug)]
struct PinnedOpen {
	#[cotter(ordinal = 1)]
	late: Cap<SessionClient>,
	#[cotter(ordinal = 0)]
	early: Cap<SessionClient>,
}

#[rpc]
trait PinnedRoot {
	async fn pinned(&self) -> Result<PinnedOpen, Fault>;
}

struct PinnedService;

impl PinnedRoot for PinnedService {
	async fn pinned(&self) -> Result<PinnedOpen, Fault> {
		Ok(PinnedOpen {
			late: session(10),
			early: session(20),
		})
	}
}

#[tokio::test]
async fn promised_paths_use_pinned_wire_ordinals() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <PinnedService as PinnedRoot>::interface_id();
	let object = Arc::new(Object::new().implements_pinned_root(PinnedService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = PinnedRootClient::from(client.proxy().clone());

	assert_eq!(root.pinned().late.bump(1).await.expect("late"), 11);
	assert_eq!(root.pinned().early.bump(1).await.expect("early"), 21);
	// The generated client path for `late` is its wire ordinal (1), not declaration index 0.
	let pinned = PinnedOpen {
		late: session(0),
		early: session(0),
	};
	let resolved = cotter_codec::__private::pipeline::PromisePath::resolve_promise(
		&pinned,
		&[PromisedOp::field(1)],
	)
	.expect("path");
	assert!(resolved.is_some());
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn local_returned_capabilities_are_not_retained_by_dispatch() {
	let dropped = Arc::new(Notify::new());
	let service = LocalDropCapService {
		dropped: dropped.clone(),
	};
	let root =
		Cap::<LocalDropCapClient>::local(Arc::new(Object::new().implements_local_drop_cap(service)));
	let capability = root.create().await.expect("create");
	drop(root);
	drop(capability);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the local dispatch table retained the returned capability");
}

#[rpc]
trait LocalDropCap {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct LocalDropCapService {
	dropped: Arc<Notify>,
}

impl LocalDropCap for LocalDropCapService {
	async fn create(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session_with_drop(5, Some(self.dropped.clone())))
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_parent_completion_and_child_registration_stay_consistent() {
	let (root, _client, server) = connect_root().await;
	let mut tasks = Vec::new();
	for _ in 0..128 {
		let root = root.clone();
		tasks.push(tokio::spawn(async move { root.create().bump(1).await.expect("pipelined bump") }));
	}
	for task in tasks {
		assert_eq!(timeout(Duration::from_secs(2), task).await.expect("timed out").expect("task"), 6);
	}
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

struct RecordingLink {
	connection: Arc<ClientConnection>,
	next: AtomicU64,
	targets: Mutex<Vec<CallTarget>>,
}

impl Caller for RecordingLink {
	fn allocate_request(&self) -> u64 {
		self.next.fetch_add(1, Ordering::Relaxed)
	}

	fn finish_request(&self, request: u64) {
		self.connection.proxy().finish_request_at(request);
	}

	fn send_call(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		status: Arc<cotter_rpc::CallStatus>,
		detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		let connection = self.connection.clone();
		let caller = self.clone() as Arc<dyn Caller>;
		Box::pin(async move {
			let recorded = target.clone();
			let sent = connection
				.proxy()
				.send_call_at(request, target, interface, method, params, status, detached)
				.await?;
			self.targets.lock().unwrap().push(recorded);
			Ok(SentCall {
				response: sent.response,
				caller,
			})
		})
	}

	#[allow(clippy::too_many_arguments)]
	fn send_stream(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		decoder: cotter_rpc::StreamDecoder,
		parent_status: Option<Arc<cotter_rpc::CallStatus>>,
	) -> BoxFuture<'static, Result<cotter_rpc::RawStream, Fault>> {
		let connection = self.connection.clone();
		Box::pin(async move {
			connection
				.proxy()
				.send_stream_at(request, target, interface, method, params, decoder, parent_status)
				.await
		})
	}
}

#[tokio::test]
async fn a_real_duplex_connection_queues_both_calls_before_the_parent_reply() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <GatedService as GatedRoot>::interface_id();
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_gated_root(GatedService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let connection =
		Arc::new(ClientConnection::connect(client_io, application).await.expect("connect"));
	let link = Arc::new(RecordingLink {
		connection: connection.clone(),
		next: AtomicU64::new(0),
		targets: Mutex::new(Vec::new()),
	});
	let root = GatedRootClient::from(Proxy::new(link.clone(), 1));

	let parent = root.create();
	let child = parent.bump(1);
	let task = tokio::spawn(child);
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	let targets = timeout(Duration::from_secs(1), async {
		loop {
			let targets = link.targets.lock().unwrap().clone();
			if targets.len() == 2 {
				break targets;
			}
			sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("both calls were not queued while the parent was pending");
	assert!(matches!(&targets[0], CallTarget::Handle(1)), "{targets:?}");
	assert!(
		matches!(&targets[1], CallTarget::Promised(answer) if answer.request == 0 && answer.path.is_empty()),
		"{targets:?}"
	);
	gate.notify_one();
	assert_eq!(
		timeout(Duration::from_secs(1), task).await.expect("timed out").expect("task").expect("bump"),
		6
	);
	drop(parent);
	drop(root);
	drop(link);
	drop(connection);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_dropped_unpolled_parent_is_drained_when_a_child_starts_it() {
	let dropped = Arc::new(Notify::new());
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <DropCapService as DropCapRoot>::interface_id();
	let object = Arc::new(Object::new().implements_drop_cap_root(DropCapService {
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = DropCapRootClient::from(client.proxy().clone());

	let parent = root.create();
	let view: Cap<SessionClient> = parent.clone();
	drop(parent);
	assert_eq!(view.bump(1).await.expect("child"), 6);
	drop(view);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the parent result was not drained and released");
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn failed_stream_starts_do_not_consume_retained_answers() {
	let (root, _client, server) = connect_root_with_limits(Limits {
		retained_answers: 1,
		..Limits::default()
	})
	.await;
	for _ in 0..3 {
		let error = root.fail_stream().await.expect_err("stream startup must fail");
		assert!(error.message.contains("no stream"), "{error:?}");
	}
	let parent = root.create();
	let view: Cap<SessionClient> = parent.clone();
	assert!(parent.await.expect("parent").bump(0).await.is_ok());
	assert_eq!(view.bump(1).await.expect("retained answer"), 6);
	drop(view);
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn dropping_a_delivered_stream_start_frees_the_stream_slot() {
	let (root, _client, server) = connect_root_with_limits(Limits {
		streams: 1,
		..Limits::default()
	})
	.await;

	let parent = root.create();
	let first = parent.watch(2);
	let mut first = Box::pin(first);
	assert!(futures_util::poll!(first.as_mut()).is_pending());
	// Let the descriptor reach the start future, then drop it without polling again.
	sleep(Duration::from_millis(30)).await;
	drop(first);
	drop(parent);
	sleep(Duration::from_millis(30)).await;

	let mut stream = timeout(Duration::from_secs(1), async {
		loop {
			match root.create().watch(2).await {
				Ok(stream) => break stream,
				Err(error) if error.message.contains("stream limit") => {
					sleep(Duration::from_millis(5)).await;
				}
				Err(error) => panic!("second stream failed: {error:?}"),
			}
		}
	})
	.await
	.expect("the dropped start did not free the stream slot");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

struct NotifyOnDrop(Arc<Notify>);

impl Drop for NotifyOnDrop {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

#[rpc]
trait HangingRoot {
	async fn open(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct HangingService {
	started: Arc<Notify>,
	dropped: Arc<Notify>,
}

impl HangingRoot for HangingService {
	async fn open(&self) -> Result<Cap<SessionClient>, Fault> {
		let _guard = NotifyOnDrop(self.dropped.clone());
		self.started.notify_one();
		std::future::pending::<()>().await;
		Ok(session(5))
	}
}

#[tokio::test]
async fn dropping_the_last_dependent_cancels_a_draining_parent() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <HangingService as HangingRoot>::interface_id();
	let started = Arc::new(Notify::new());
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_hanging_root(HangingService {
		started: started.clone(),
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = HangingRootClient::from(client.proxy().clone());

	let parent = root.open();
	let child = parent.bump(1);
	let mut child = Box::pin(child);
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("handler did not start");
	drop(parent);
	drop(child);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("the draining parent was not cancelled");
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalDetachedRoot {
	#[cotter(detached)]
	async fn delayed_value(&self) -> Result<u32, Fault>;
	#[cotter(detached)]
	async fn delayed_cap(&self) -> Result<Cap<SessionClient>, Fault>;
	async fn cancelable(&self) -> Result<u32, Fault>;
}

struct LocalDetachedService {
	value_started: Arc<Notify>,
	value_gate: Arc<Notify>,
	value_finished: Arc<Notify>,
	cap_started: Arc<Notify>,
	cap_gate: Arc<Notify>,
	cancel_started: Arc<Notify>,
	cancel_dropped: Arc<Notify>,
}

impl LocalDetachedRoot for LocalDetachedService {
	async fn delayed_value(&self) -> Result<u32, Fault> {
		self.value_started.notify_one();
		self.value_gate.notified().await;
		self.value_finished.notify_one();
		Ok(7)
	}

	async fn delayed_cap(&self) -> Result<Cap<SessionClient>, Fault> {
		self.cap_started.notify_one();
		self.cap_gate.notified().await;
		Ok(session(5))
	}

	async fn cancelable(&self) -> Result<u32, Fault> {
		let _guard = NotifyOnDrop(self.cancel_dropped.clone());
		self.cancel_started.notify_one();
		std::future::pending::<()>().await;
		Ok(0)
	}
}

fn local_detached_root() -> (Cap<LocalDetachedRootClient>, Arc<LocalDetachedService>) {
	let service = Arc::new(LocalDetachedService {
		value_started: Arc::new(Notify::new()),
		value_gate: Arc::new(Notify::new()),
		value_finished: Arc::new(Notify::new()),
		cap_started: Arc::new(Notify::new()),
		cap_gate: Arc::new(Notify::new()),
		cancel_started: Arc::new(Notify::new()),
		cancel_dropped: Arc::new(Notify::new()),
	});
	let root = Cap::<LocalDetachedRootClient>::local(Arc::new(
		Object::new().implements_local_detached_root_shared(service.clone()),
	));
	(root, service)
}

#[tokio::test]
async fn a_detached_local_call_continues_after_its_future_is_dropped() {
	let (root, service) = local_detached_root();
	let mut future = Box::pin(root.delayed_value());
	assert!(futures_util::poll!(future.as_mut()).is_pending());
	timeout(Duration::from_secs(1), service.value_started.notified()).await.expect("not started");
	drop(future);
	service.value_gate.notify_one();
	timeout(Duration::from_secs(1), service.value_finished.notified())
		.await
		.expect("the detached local handler was cancelled");
}

#[tokio::test]
async fn a_non_detached_local_call_is_cancelled_when_its_future_is_dropped() {
	let (root, service) = local_detached_root();
	let mut future = Box::pin(root.cancelable());
	assert!(futures_util::poll!(future.as_mut()).is_pending());
	timeout(Duration::from_secs(1), service.cancel_started.notified()).await.expect("not started");
	drop(future);
	timeout(Duration::from_secs(1), service.cancel_dropped.notified())
		.await
		.expect("the non-detached local handler was not cancelled");
}

#[tokio::test]
async fn a_child_can_pipeline_on_a_detached_local_parent() {
	let (root, service) = local_detached_root();
	let parent = root.delayed_cap();
	let view: Cap<SessionClient> = parent.clone();
	let child = view.bump(2);
	let task = tokio::spawn(child);
	timeout(Duration::from_secs(1), service.cap_started.notified()).await.expect("not started");
	service.cap_gate.notify_one();
	let value =
		timeout(Duration::from_secs(1), task).await.expect("timed out").expect("task").expect("bump");
	assert_eq!(value, 7);
}

#[allow(clippy::large_enum_variant)]
#[derive(Codec, Clone, Debug)]
enum HygieneChoice {
	Named {
		next: Cap<SessionClient>,
		rest: Cap<SessionClient>,
	},
	Empty,
}

#[derive(Codec, Clone, Debug)]
struct OpenHygiene {
	#[cotter(union)]
	choice: HygieneChoice,
}

#[rpc]
trait HygieneRoot {
	async fn hygiene(&self) -> Result<OpenHygiene, Fault>;
	async fn new(&self) -> Result<u32, Fault>;
}

struct HygieneService;

impl HygieneRoot for HygieneService {
	async fn hygiene(&self) -> Result<OpenHygiene, Fault> {
		Ok(OpenHygiene {
			choice: HygieneChoice::Named {
				next: session(10),
				rest: session(20),
			},
		})
	}

	async fn new(&self) -> Result<u32, Fault> {
		Ok(7)
	}
}

#[tokio::test]
async fn generated_names_do_not_collide_with_rpc_and_enum_fields() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <HygieneService as HygieneRoot>::interface_id();
	let object = Arc::new(Object::new().implements_hygiene_root(HygieneService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root: HygieneRootClient = client.proxy().clone().into();

	assert_eq!(root.new().await.expect("new method"), 7);
	assert_eq!(root.hygiene().choice.named().next.bump(1).await.expect("next"), 11);
	assert_eq!(root.hygiene().choice.named().rest.bump(1).await.expect("rest"), 21);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait Branch {
	async fn branch(&self, stage: u8) -> Result<Cap<BranchClient>, Fault>;
	async fn leaf(&self) -> Result<u32, Fault>;
	async fn barrier(&self) -> Result<(), Fault>;
}

struct BranchGates {
	parent_started: Arc<Notify>,
	parent_gate: Arc<Notify>,
	child_started: Arc<Notify>,
	child_gate: Arc<Notify>,
}

#[derive(Clone)]
struct BranchService {
	gates: Arc<BranchGates>,
}

impl Branch for BranchService {
	async fn branch(&self, stage: u8) -> Result<Cap<BranchClient>, Fault> {
		match stage {
			1 => {
				self.gates.parent_started.notify_one();
				self.gates.parent_gate.notified().await;
			}
			2 => {
				self.gates.child_started.notify_one();
				self.gates.child_gate.notified().await;
			}
			_ => {}
		}
		Ok(Cap::local(Arc::new(Object::new().implements_branch(self.clone()))))
	}

	async fn leaf(&self) -> Result<u32, Fault> {
		Ok(47)
	}

	async fn barrier(&self) -> Result<(), Fault> {
		Ok(())
	}
}

#[tokio::test]
async fn an_already_sent_child_does_not_recheck_an_unretained_grandparent() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let gates = Arc::new(BranchGates {
		parent_started: Arc::new(Notify::new()),
		parent_gate: Arc::new(Notify::new()),
		child_started: Arc::new(Notify::new()),
		child_gate: Arc::new(Notify::new()),
	});
	let object = Arc::new(Object::new().implements_branch(BranchService {
		gates: gates.clone(),
	}));
	let application = <BranchService as Branch>::interface_id();
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = BranchClient::from(client.proxy().clone());

	// Occupy the single retained-answer slot through a live pipeline view.
	let occupying = root.branch(0);
	let occupying_view: Cap<BranchClient> = occupying.clone();
	let occupying_session = occupying.await.expect("occupying branch");
	assert_eq!(occupying_session.leaf().await.expect("occupying leaf"), 47);

	let parent = root.branch(1);
	let child = parent.branch(2);
	let child_view: Cap<BranchClient> = child.clone();
	let child_task = tokio::spawn(child);
	timeout(Duration::from_secs(1), gates.parent_started.notified())
		.await
		.expect("parent did not start");
	sleep(Duration::from_millis(20)).await;
	// The parent answer is not retained because `occupying_view` holds the only slot.
	gates.parent_gate.notify_one();
	let parent_session = parent.await.expect("parent result");
	assert_eq!(parent_session.leaf().await.expect("concrete parent"), 47);

	timeout(Duration::from_secs(1), gates.child_started.notified())
		.await
		.expect("the already-sent child did not dispatch from its resolved promise");
	drop(occupying_view);
	root.barrier().await.expect("barrier after Finish");
	// The child's own answer is now retained, while the grandparent's was not.
	gates.child_gate.notify_one();
	let child_session =
		timeout(Duration::from_secs(1), child_task).await.expect("child timed out").expect("task");
	let child_session = child_session.expect("child result");
	assert_eq!(child_session.leaf().await.expect("concrete child"), 47);
	assert_eq!(child_view.leaf().await.expect("pipelined child view"), 47);

	drop(child_view);
	drop(child_session);
	drop(parent_session);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_failed_parent_fails_a_promised_stream_with_its_fault() {
	let (root, _client, server) = connect_root().await;
	let error = timeout(Duration::from_secs(1), root.fail().watch(2))
		.await
		.expect("timed out")
		.expect_err("the failed parent must fail its stream");
	assert_eq!(error.kind, FaultKind::Protocol, "{error:?}");
	assert!(error.message.contains("no session"), "{error:?}");
	drop(root);
	drop(_client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait StreamGateRoot {
	async fn open(&self, stage: u8) -> Result<Cap<SessionClient>, Fault>;
}

struct StreamGateService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl StreamGateRoot for StreamGateService {
	async fn open(&self, stage: u8) -> Result<Cap<SessionClient>, Fault> {
		if stage == 1 {
			self.started.notify_one();
			self.gate.notified().await;
		}
		Ok(session(30))
	}
}

#[tokio::test]
async fn promised_stream_backpressure_resolves_an_unretained_parent_as_resource_limit() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let application = <StreamGateService as StreamGateRoot>::interface_id();
	let object = Arc::new(Object::new().implements_stream_gate_root(StreamGateService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			queued: 2,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = StreamGateRootClient::from(client.proxy().clone());

	let occupying = root.open(0);
	let occupying_view: Cap<SessionClient> = occupying.clone();
	let occupying_session = occupying.await.expect("occupying open");
	assert_eq!(occupying_session.bump(0).await.expect("occupying bump"), 30);

	let parent = root.open(1);
	let parent_view: Cap<SessionClient> = parent.clone();
	let mut watch = Box::pin(parent_view.watch(2));
	assert!(futures_util::poll!(watch.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	gate.notify_one();
	let error = timeout(Duration::from_secs(1), watch)
		.await
		.expect("stream startup timed out")
		.expect_err("an unretained parent must fail its promised stream");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	drop(parent_view);
	drop(parent);
	drop(occupying_view);
	drop(occupying_session);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthy_calls_with_single_in_flight_and_acknowledgement_slots_do_not_race() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			unacknowledged_calls: 1,
			queued: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = RootClient::from(client.proxy().clone());
	let mut tasks = Vec::new();
	for _ in 0..128 {
		let root = root.clone();
		tasks.push(tokio::spawn(async move {
			let session = root.create().await.expect("healthy call");
			assert_eq!(session.bump(0).await.expect("session bump"), 5);
		}));
	}
	for task in tasks {
		timeout(Duration::from_secs(2), task).await.expect("timed out").expect("task");
	}
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait StreamStartGate {
	#[cotter(stream)]
	async fn fail(&self) -> Result<Stream<u32, Fault>, Fault>;
	#[cotter(stream)]
	async fn good(&self) -> Result<Stream<u32, Fault>, Fault>;
}

struct StreamStartGateService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl StreamStartGate for StreamStartGateService {
	async fn fail(&self) -> Result<Stream<u32, Fault>, Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Err(Fault::protocol("stream failed at startup"))
	}

	async fn good(&self) -> Result<Stream<u32, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(2), |tx| async move {
			for value in 0..2 {
				tx.send(value).await.map_err(|_| Fault::internal("closed"))?;
			}
			Ok(())
		}))
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_stream_start_frees_its_slot_before_waking_the_next_start() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let application = <StreamStartGateService as StreamStartGate>::interface_id();
	let object = Arc::new(Object::new().implements_stream_start_gate(StreamStartGateService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			streams: 1,
			queued: 4,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = StreamStartGateClient::from(client.proxy().clone());

	let fail = tokio::spawn(root.fail());
	timeout(Duration::from_secs(1), started.notified()).await.expect("failing start did not run");
	let mut good = Box::pin(root.good());
	assert!(futures_util::poll!(good.as_mut()).is_pending());
	gate.notify_one();
	let error = timeout(Duration::from_secs(1), fail)
		.await
		.expect("failing start timed out")
		.expect("task")
		.expect_err("the first start must fail");
	assert_eq!(error.kind, FaultKind::Protocol, "{error:?}");

	let mut stream = timeout(Duration::from_secs(1), good)
		.await
		.expect("the waiting start timed out")
		.expect("the failed start left a stale stream registration");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn scalar_and_empty_promised_results_do_not_consume_retained_slots() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = RootClient::from(client.proxy().clone());

	let mut scalar = Box::pin(root.scalar());
	assert_eq!(scalar.as_mut().await.expect("scalar"), 11);
	let mut empty = Box::pin(root.empty_caps());
	assert!(empty.as_mut().await.expect("empty caps").is_empty());

	let parent = root.create();
	let view: Cap<SessionClient> = parent.clone();
	assert_eq!(parent.await.expect("parent").bump(0).await.expect("concrete bump"), 5);
	assert_eq!(view.bump(1).await.expect("pipelined bump after scalar results"), 6);

	drop(scalar);
	drop(empty);
	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait DetachedRecorded {
	#[cotter(detached)]
	async fn record(&self) -> Result<(), Fault>;
}

struct DetachedRecordedService {
	recorded: Arc<Notify>,
}

impl DetachedRecorded for DetachedRecordedService {
	async fn record(&self) -> Result<(), Fault> {
		self.recorded.notify_one();
		Ok(())
	}
}

#[rpc]
trait DetachedRecordRoot {
	async fn open(&self) -> Result<Cap<DetachedRecordedClient>, Fault>;
	async fn barrier(&self) -> Result<(), Fault>;
}

struct DetachedRecordRootService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl DetachedRecordRoot for DetachedRecordRootService {
	async fn open(&self) -> Result<Cap<DetachedRecordedClient>, Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(Cap::local(Arc::new(Object::new().implements_detached_recorded(DetachedRecordedService {
			recorded: self.recorded.clone(),
		}))))
	}

	async fn barrier(&self) -> Result<(), Fault> {
		Ok(())
	}
}

#[tokio::test]
async fn dropping_a_promised_detached_call_keeps_it_running() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <DetachedRecordRootService as DetachedRecordRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_record_root(DetachedRecordRootService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = DetachedRecordRootClient::from(client.proxy().clone());

	let parent = root.open();
	let mut child = Box::pin(parent.record());
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	sleep(Duration::from_millis(20)).await;
	drop(child);
	root.barrier().await.expect("barrier");
	gate.notify_one();
	let _cap =
		timeout(Duration::from_secs(1), parent).await.expect("parent timed out").expect("open");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the detached promised call was cancelled");
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalRecorded {
	#[cotter(detached)]
	async fn record(&self) -> Result<(), Fault>;
}

struct LocalRecordedService {
	recorded: Arc<Notify>,
}

impl LocalRecorded for LocalRecordedService {
	async fn record(&self) -> Result<(), Fault> {
		self.recorded.notify_one();
		Ok(())
	}
}

#[rpc]
trait LocalRecordRoot {
	async fn open(&self) -> Result<Cap<LocalRecordedClient>, Fault>;
}

struct LocalRecordRootService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl LocalRecordRoot for LocalRecordRootService {
	async fn open(&self) -> Result<Cap<LocalRecordedClient>, Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(Cap::local(Arc::new(Object::new().implements_local_recorded(LocalRecordedService {
			recorded: self.recorded.clone(),
		}))))
	}
}

#[tokio::test]
async fn dropping_a_local_promised_detached_call_keeps_it_running() {
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let root = Cap::<LocalRecordRootClient>::local(Arc::new(
		Object::new().implements_local_record_root(LocalRecordRootService {
			started: started.clone(),
			gate: gate.clone(),
			recorded: recorded.clone(),
		}),
	));
	let parent = root.open();
	let mut child = Box::pin(parent.record());
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	drop(child);
	gate.notify_one();
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the detached local promised call was cancelled");
	let _cap =
		timeout(Duration::from_secs(1), parent).await.expect("parent timed out").expect("open");
}

#[rpc]
trait NearLimitRoot {
	async fn fail_near_limit(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct NearLimitService;

impl NearLimitRoot for NearLimitService {
	async fn fail_near_limit(&self) -> Result<Cap<SessionClient>, Fault> {
		Err(Fault::application("x".repeat(750), Vec::new()))
	}
}

#[tokio::test]
async fn dependency_faults_near_the_frame_limit_keep_the_original_cause() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <NearLimitService as NearLimitRoot>::interface_id();
	let limits = Limits {
		frame: 1024,
		..Limits::default()
	};
	let object = Arc::new(Object::new().implements_near_limit_root(NearLimitService));
	let server = tokio::spawn(serve_with(server_io, object, application, limits));
	let client =
		ClientConnection::connect_with(client_io, application, limits).await.expect("connect");
	let root = NearLimitRootClient::from(client.proxy().clone());

	let direct = root.fail_near_limit().await.expect_err("direct parent failure");
	assert_eq!(direct.kind, FaultKind::Application, "{direct:?}");
	assert_eq!(direct.message.len(), 750);

	let dependency = root.fail_near_limit().bump(1).await.expect_err("pipelined failure");
	assert_eq!(dependency.kind, FaultKind::Dependency, "{dependency:?}");
	let cause = dependency.dependency_cause().expect("original parent fault");
	assert_eq!(cause.kind, FaultKind::Application, "{cause:?}");
	assert_eq!(cause.message, direct.message);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

struct PausedWriter {
	inner: tokio::io::DuplexStream,
	paused: Arc<std::sync::atomic::AtomicBool>,
}

impl tokio::io::AsyncRead for PausedWriter {
	fn poll_read(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &mut tokio::io::ReadBuf<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
	}
}

impl tokio::io::AsyncWrite for PausedWriter {
	fn poll_write(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &[u8],
	) -> std::task::Poll<std::io::Result<usize>> {
		if self.paused.load(Ordering::Relaxed) {
			std::task::Poll::Pending
		} else {
			std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
		}
	}

	fn poll_flush(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.inner).poll_flush(cx)
	}

	fn poll_shutdown(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
	}
}

#[rpc]
trait ScalarRoot {
	async fn scalar(&self) -> Result<u32, Fault>;
}

struct ScalarService {
	started: Arc<tokio::sync::Semaphore>,
	finish: Arc<tokio::sync::Semaphore>,
}

impl ScalarRoot for ScalarService {
	async fn scalar(&self) -> Result<u32, Fault> {
		self.started.add_permits(1);
		self.finish.acquire().await.expect("finish permit").forget();
		Ok(1)
	}
}

#[tokio::test]
async fn successful_scalar_calls_do_not_overflow_the_control_budget() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(tokio::sync::Semaphore::new(0));
	let finish = Arc::new(tokio::sync::Semaphore::new(0));
	let paused = Arc::new(std::sync::atomic::AtomicBool::new(false));
	let application = <ScalarService as ScalarRoot>::interface_id();
	let object = Arc::new(Object::new().implements_scalar_root(ScalarService {
		started: started.clone(),
		finish: finish.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		PausedWriter {
			inner: client_io,
			paused: paused.clone(),
		},
		application,
		Limits {
			queued: 1,
			retained_answers: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = ScalarRootClient::from(client.proxy().clone());

	let calls: Vec<_> = (0..3).map(|_| tokio::spawn(root.scalar())).collect();
	timeout(Duration::from_secs(1), started.acquire_many(3))
		.await
		.expect("calls did not start")
		.expect("permits")
		.forget();
	paused.store(true, Ordering::Relaxed);
	finish.add_permits(3);
	for call in calls {
		assert_eq!(
			timeout(Duration::from_secs(1), call).await.expect("timed out").expect("task"),
			Ok(1)
		);
	}
	assert!(!client.is_closed(), "unretained scalar calls must not exhaust the control budget");

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn dropping_a_retained_promise_unavailable_reply_releases_its_slot() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 2,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = RootClient::from(client.proxy().clone());

	// Keep this parent's retained answer alive so the failed child's answer can only be
	// retained when the second slot is free.
	let failed_parent = root.create();
	let failed_view: Cap<SessionClient> = failed_parent.clone();
	let error = failed_view.unavailable().await.expect_err("unavailable");
	assert_eq!(error.kind, FaultKind::PromiseUnavailable, "{error:?}");
	sleep(Duration::from_millis(20)).await;

	let pipeline = root.create();
	let pipeline_view: Cap<SessionClient> = pipeline.clone();
	let _session =
		timeout(Duration::from_secs(1), pipeline).await.expect("parent timed out").expect("create");
	assert_eq!(
		timeout(Duration::from_secs(1), pipeline_view.bump(1)).await.expect("timed out").expect("bump"),
		6,
		"the failed child retained its answer slot instead of sending Finish"
	);
	drop(failed_view);
	drop(failed_parent);
	drop(pipeline_view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait DetachedPermitRoot {
	#[cotter(detached)]
	async fn hold(&self) -> Result<(), Fault>;
	async fn release(&self) -> Result<u32, Fault>;
}

struct DetachedPermitService {
	started: Arc<Notify>,
	released: Arc<Notify>,
}

impl DetachedPermitRoot for DetachedPermitService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.released.notified().await;
		Ok(())
	}

	async fn release(&self) -> Result<u32, Fault> {
		self.released.notify_one();
		Ok(1)
	}
}

#[tokio::test]
async fn dropping_a_detached_call_releases_its_client_in_flight_permit() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let released = Arc::new(Notify::new());
	let application = <DetachedPermitService as DetachedPermitRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_permit_root(DetachedPermitService {
		started: started.clone(),
		released: released.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = DetachedPermitRootClient::from(client.proxy().clone());

	let mut hold = Box::pin(root.hold());
	assert!(futures_util::poll!(hold.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified())
		.await
		.expect("detached handler did not start");
	drop(hold);
	let released = timeout(Duration::from_secs(1), root.release())
		.await
		.expect("a following call was blocked by the detached call's execution permit")
		.expect("release");
	assert_eq!(released, 1);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn dropping_a_promised_detached_call_off_runtime_keeps_it_running() {
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let root = Cap::<LocalRecordRootClient>::local(Arc::new(
		Object::new().implements_local_record_root(LocalRecordRootService {
			started: started.clone(),
			gate: gate.clone(),
			recorded: recorded.clone(),
		}),
	));
	let parent = root.open();
	let mut child = Box::pin(parent.record());
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	std::thread::spawn(move || drop(child)).join().expect("drop thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the detached local promised call was lost when dropped off-runtime");
	let _cap =
		timeout(Duration::from_secs(1), parent).await.expect("parent timed out").expect("open");
}

#[rpc]
trait RelayRoot {
	async fn relay(&self) -> Result<u64, Fault>;
}

struct RelayService {
	upstream: NearLimitRootClient,
}

impl RelayRoot for RelayService {
	async fn relay(&self) -> Result<u64, Fault> {
		self.upstream.fail_near_limit().bump(1).await
	}
}

#[tokio::test]
async fn a_relay_forwarding_a_dependency_fault_stays_connected() {
	let limits = Limits {
		frame: 1024,
		..Limits::default()
	};
	let upstream_application = <NearLimitService as NearLimitRoot>::interface_id();
	let (up_stream, up_io) = tokio::io::duplex(64 * 1024);
	let upstream_server = tokio::spawn(serve_with(
		up_io,
		Arc::new(Object::new().implements_near_limit_root(NearLimitService)),
		upstream_application,
		limits,
	));
	let upstream_client = ClientConnection::connect_with(up_stream, upstream_application, limits)
		.await
		.expect("connect upstream");
	let upstream = NearLimitRootClient::from(upstream_client.proxy().clone());

	let relay_application = <RelayService as RelayRoot>::interface_id();
	let (down_stream, down_io) = tokio::io::duplex(64 * 1024);
	let relay_server = tokio::spawn(serve_with(
		down_io,
		Arc::new(Object::new().implements_relay_root(RelayService {
			upstream,
		})),
		relay_application,
		limits,
	));
	let relay_client = ClientConnection::connect_with(down_stream, relay_application, limits)
		.await
		.expect("connect relay");
	let relay = RelayRootClient::from(relay_client.proxy().clone());

	let error = relay.relay().await.expect_err("forwarded dependency failure");
	assert_eq!(error.kind, FaultKind::Dependency, "{error:?}");
	assert_eq!(error.dependency_cause().expect("cause").kind, FaultKind::Application);

	drop(relay);
	drop(relay_client);
	let relay_result =
		timeout(Duration::from_secs(1), relay_server).await.expect("relay timeout").expect("task");
	assert!(
		relay_result.is_ok(),
		"forwarding the fault closed the relay connection: {relay_result:?}"
	);
	drop(upstream_client);
	let _ = timeout(Duration::from_secs(1), upstream_server).await;
}

#[tokio::test]
async fn generated_proxy_trait_methods_keep_promised_detached_calls_running() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <DetachedRecordRootService as DetachedRecordRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_record_root(DetachedRecordRootService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = DetachedRecordRootClient::from(client.proxy().clone());

	let parent = root.open();
	let view: Cap<DetachedRecordedClient> = parent.clone();
	let proxy = CapClient::proxy(&*view).clone();
	let mut child = Box::pin(DetachedRecorded::record(&proxy));
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	sleep(Duration::from_millis(20)).await;
	drop(child);
	root.barrier().await.expect("barrier");
	gate.notify_one();
	let _cap =
		timeout(Duration::from_secs(1), parent).await.expect("parent timed out").expect("open");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the generated Proxy trait call cancelled a detached method");
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait StreamRelayRoot {
	#[cotter(stream)]
	async fn relay(&self) -> Result<Stream<u32, Fault>, Fault>;
	async fn ping(&self) -> Result<u32, Fault>;
}

struct StreamRelayService {
	upstream: NearLimitRootClient,
}

impl StreamRelayRoot for StreamRelayService {
	async fn relay(&self) -> Result<Stream<u32, Fault>, Fault> {
		let upstream = self.upstream.clone();
		Ok(Stream::spawn(StreamMode::reliable(1), move |_tx| async move {
			upstream.fail_near_limit().bump(1).await?;
			Ok(())
		}))
	}

	async fn ping(&self) -> Result<u32, Fault> {
		Ok(7)
	}
}

#[tokio::test]
async fn a_stream_terminal_dependency_fault_keeps_the_connection_alive() {
	let limits = Limits {
		frame: 1024,
		..Limits::default()
	};
	let upstream_application = <NearLimitService as NearLimitRoot>::interface_id();
	let (up_stream, up_io) = tokio::io::duplex(64 * 1024);
	let upstream_server = tokio::spawn(serve_with(
		up_io,
		Arc::new(Object::new().implements_near_limit_root(NearLimitService)),
		upstream_application,
		limits,
	));
	let upstream_client = ClientConnection::connect_with(up_stream, upstream_application, limits)
		.await
		.expect("connect upstream");
	let upstream = NearLimitRootClient::from(upstream_client.proxy().clone());

	let relay_application = <StreamRelayService as StreamRelayRoot>::interface_id();
	let (down_stream, down_io) = tokio::io::duplex(64 * 1024);
	let relay_server = tokio::spawn(serve_with(
		down_io,
		Arc::new(Object::new().implements_stream_relay_root(StreamRelayService {
			upstream,
		})),
		relay_application,
		limits,
	));
	let relay_client = ClientConnection::connect_with(down_stream, relay_application, limits)
		.await
		.expect("connect relay");
	let relay = StreamRelayRootClient::from(relay_client.proxy().clone());

	let mut stream = relay.relay().await.expect("open relay stream");
	let item = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("stream timed out")
		.expect("terminal item");
	let error = item.expect_err("the upstream failure must terminate the stream");
	assert_eq!(error.kind, FaultKind::Dependency, "{error:?}");
	let cause = error.dependency_cause().expect("original parent fault");
	assert_eq!(cause.kind, FaultKind::Application, "{cause:?}");
	assert_eq!(cause.message.len(), 750);
	assert_eq!(relay.ping().await.expect("connection must remain usable"), 7);

	drop(stream);
	drop(relay);
	drop(relay_client);
	let relay_result =
		timeout(Duration::from_secs(1), relay_server).await.expect("relay timeout").expect("task");
	assert!(relay_result.is_ok(), "stream fault closed the relay connection: {relay_result:?}");
	drop(upstream_client);
	let _ = timeout(Duration::from_secs(1), upstream_server).await;
}

#[rpc]
trait DetachedParentPermitRoot {
	#[cotter(detached)]
	async fn open(&self) -> Result<Cap<DetachedRecordedClient>, Fault>;
	async fn release(&self) -> Result<u32, Fault>;
}

struct DetachedParentPermitService {
	started: Arc<Notify>,
	released: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl DetachedParentPermitRoot for DetachedParentPermitService {
	async fn open(&self) -> Result<Cap<DetachedRecordedClient>, Fault> {
		self.started.notify_one();
		self.released.notified().await;
		Ok(Cap::local(Arc::new(Object::new().implements_detached_recorded(DetachedRecordedService {
			recorded: self.recorded.clone(),
		}))))
	}

	async fn release(&self) -> Result<u32, Fault> {
		self.released.notify_one();
		Ok(1)
	}
}

#[tokio::test]
async fn a_dependent_starting_an_abandoned_detached_parent_releases_its_permit() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let released = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <DetachedParentPermitService as DetachedParentPermitRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_detached_parent_permit_root(DetachedParentPermitService {
			started: started.clone(),
			released: released.clone(),
			recorded: recorded.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = DetachedParentPermitRootClient::from(client.proxy().clone());

	let parent = root.open();
	let mut child = Box::pin(parent.record());
	drop(parent);
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	drop(child);
	let released = timeout(Duration::from_secs(1), root.release())
		.await
		.expect("the abandoned detached parent blocked the release call")
		.expect("release");
	assert_eq!(released, 1);
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the dependent call did not continue");
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait CallbackPipeliningRoot {
	async fn open_after_callback(
		&self,
		callback: Cap<SessionClient>,
	) -> Result<Cap<SessionClient>, Fault>;
}

struct CallbackPipeliningService {
	gate: Arc<Notify>,
}

impl CallbackPipeliningRoot for CallbackPipeliningService {
	async fn open_after_callback(
		&self,
		callback: Cap<SessionClient>,
	) -> Result<Cap<SessionClient>, Fault> {
		self.gate.notified().await;
		callback.bump(1).await?;
		Ok(session(5))
	}
}

#[tokio::test]
async fn a_parent_callback_can_run_while_pipelined_calls_use_both_directions() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let gate = Arc::new(Notify::new());
	let application = <CallbackPipeliningService as CallbackPipeliningRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_callback_pipelining_root(CallbackPipeliningService {
			gate: gate.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 2,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = CallbackPipeliningRootClient::from(client.proxy().clone());

	let parent = root.open_after_callback(session(0));
	let mut child = Box::pin(parent.bump(2));
	assert!(
		futures_util::poll!(child.as_mut()).is_pending(),
		"the parent and pipelined child should both be queued"
	);
	gate.notify_one();
	assert_eq!(
		timeout(Duration::from_secs(1), child)
			.await
			.expect("the callback deadlocked behind pipelined outbound calls")
			.expect("pipelined bump"),
		7
	);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait OffRuntimeParentRoot {
	async fn open(&self) -> Result<Cap<SessionClient>, Fault>;
	async fn release(&self) -> Result<u32, Fault>;
}

struct OffRuntimeParentService {
	started: Arc<Notify>,
	released: Arc<Notify>,
}

impl OffRuntimeParentRoot for OffRuntimeParentService {
	async fn open(&self) -> Result<Cap<SessionClient>, Fault> {
		self.started.notify_one();
		self.released.notified().await;
		Ok(session(5))
	}

	async fn release(&self) -> Result<u32, Fault> {
		self.released.notify_one();
		Ok(1)
	}
}

#[tokio::test]
async fn dropping_a_non_detached_parent_off_runtime_drains_for_dependents() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let released = Arc::new(Notify::new());
	let application = <OffRuntimeParentService as OffRuntimeParentRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_off_runtime_parent_root(OffRuntimeParentService {
			started: started.clone(),
			released: released.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = OffRuntimeParentRootClient::from(client.proxy().clone());

	let parent = root.open();
	let view: Cap<SessionClient> = parent.clone();
	let mut parent = Box::pin(parent);
	assert!(futures_util::poll!(parent.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	std::thread::spawn(move || drop(parent)).join().expect("drop thread");
	assert_eq!(
		timeout(Duration::from_secs(1), root.release())
			.await
			.expect("release timed out")
			.expect("release"),
		1
	);
	assert_eq!(
		timeout(Duration::from_secs(1), view.bump(2))
			.await
			.expect("dependent timed out after the off-runtime parent drop")
			.expect("dependent bump"),
		7
	);

	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait RetainedLeaf {
	async fn ping(&self) -> Result<u32, Fault>;
}

struct PlainRetainedLeaf;

impl RetainedLeaf for PlainRetainedLeaf {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(99)
	}
}

struct RetainedLeafService {
	_upstream: Cap<RetainedLeafClient>,
	_connection: Option<Arc<ClientConnection>>,
	dropped: Arc<Notify>,
}

impl RetainedLeaf for RetainedLeafService {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(42)
	}
}

impl Drop for RetainedLeafService {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

#[rpc]
trait RetainedFactory {
	async fn make(&self, upstream: Cap<RetainedLeafClient>)
	-> Result<Cap<RetainedLeafClient>, Fault>;
}

struct RetainedFactoryService {
	dropped: Arc<Notify>,
	connection: Option<std::sync::Weak<ClientConnection>>,
}

impl RetainedFactory for RetainedFactoryService {
	async fn make(
		&self,
		upstream: Cap<RetainedLeafClient>,
	) -> Result<Cap<RetainedLeafClient>, Fault> {
		let connection = self
			.connection
			.as_ref()
			.map(|connection| connection.upgrade().expect("the client connection is still alive"));
		Ok(Cap::local(Arc::new(Object::new().implements_retained_leaf(RetainedLeafService {
			_upstream: upstream,
			_connection: connection,
			dropped: self.dropped.clone(),
		}))))
	}
}

#[rpc]
trait RetainedRoot {
	async fn begin(&self, factory: Cap<RetainedFactoryClient>) -> Result<(), Fault>;
}

struct RetainedRootService {
	held: Arc<Mutex<Option<Cap<RetainedLeafClient>>>>,
}

impl RetainedRoot for RetainedRootService {
	async fn begin(&self, factory: Cap<RetainedFactoryClient>) -> Result<(), Fault> {
		let upstream = Cap::local(Arc::new(Object::new().implements_retained_leaf(PlainRetainedLeaf)));
		let reply = factory.make(upstream);
		let view: Cap<RetainedLeafClient> = reply.clone();
		let returned = reply.await?;
		assert_eq!(view.ping().await?, 42);
		drop(returned);
		*self.held.lock().unwrap() = Some(view);
		Ok(())
	}
}

#[tokio::test]
async fn closing_a_client_releases_retained_callback_results() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let dropped = Arc::new(Notify::new());
	let held = Arc::new(Mutex::new(None));
	let application = <RetainedRootService as RetainedRoot>::interface_id();
	let object = Arc::new(Object::new().implements_retained_root(RetainedRootService {
		held: held.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = RetainedRootClient::from(client.proxy().clone());
	let factory = Cap::<RetainedFactoryClient>::local(Arc::new(
		Object::new().implements_retained_factory(RetainedFactoryService {
			dropped: dropped.clone(),
			connection: None,
		}),
	));

	timeout(Duration::from_secs(1), root.begin(factory))
		.await
		.expect("begin timed out")
		.expect("begin");
	assert!(
		timeout(Duration::from_millis(20), dropped.notified()).await.is_err(),
		"the server-side retention view must keep the callback result alive"
	);
	drop(root);
	drop(client);
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("closing the connection leaked a retained callback result");
	assert!(held.lock().unwrap().is_some(), "the finish view must still be held");
	drop(held.lock().unwrap().take());
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[test]
fn finish_releases_a_retained_result_holding_the_last_connection_handle() {
	let (send, receive) = std::sync::mpsc::channel();
	let worker = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let outcome = runtime.block_on(async {
			let (client_io, server_io) = tokio::io::duplex(64 * 1024);
			let dropped = Arc::new(Notify::new());
			let held = Arc::new(Mutex::new(None));
			let application = <RetainedRootService as RetainedRoot>::interface_id();
			let object = Arc::new(Object::new().implements_retained_root(RetainedRootService {
				held: held.clone(),
			}));
			let server = tokio::spawn(serve(server_io, object, application));
			let client =
				Arc::new(ClientConnection::connect(client_io, application).await.expect("connect"));
			let weak = Arc::downgrade(&client);
			let root = RetainedRootClient::from(client.proxy().clone());
			let factory = Cap::<RetainedFactoryClient>::local(Arc::new(
				Object::new().implements_retained_factory(RetainedFactoryService {
					dropped: dropped.clone(),
					connection: Some(weak.clone()),
				}),
			));

			timeout(Duration::from_secs(1), root.begin(factory))
				.await
				.map_err(|_| "begin timed out".to_owned())?
				.map_err(|fault| format!("begin failed: {fault:?}"))?;
			drop(root);
			drop(client);
			if weak.upgrade().is_none() {
				return Err("the retained callback result did not keep the connection alive".to_owned());
			}
			drop(held.lock().unwrap().take());
			timeout(Duration::from_secs(1), dropped.notified())
				.await
				.map_err(|_| "Finish deadlocked while dropping the retained result".to_owned())?;
			timeout(Duration::from_secs(1), async {
				while weak.upgrade().is_some() {
					sleep(Duration::from_millis(1)).await;
				}
			})
			.await
			.map_err(|_| "the retained result did not release the connection".to_owned())?;
			let server_result = timeout(Duration::from_secs(1), server)
				.await
				.map_err(|_| "the peer did not observe connection closure".to_owned())?
				.map_err(|error| format!("server task failed: {error}"))?;
			server_result.map_err(|fault| format!("server saw an error on close: {fault:?}"))
		});
		let _ = send.send(outcome);
	});

	match receive.recv_timeout(Duration::from_secs(3)) {
		Ok(Ok(())) => {
			worker.join().expect("worker thread");
		}
		Ok(Err(message)) => panic!("{message}"),
		Err(error) => panic!("Finish cleanup deadlocked or exited without completing: {error}"),
	}
}
#[tokio::test]
async fn dropping_a_parent_on_a_live_runtime_uses_that_runtime() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let released = Arc::new(Notify::new());
	let application = <OffRuntimeParentService as OffRuntimeParentRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_off_runtime_parent_root(OffRuntimeParentService {
			started: started.clone(),
			released: released.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = OffRuntimeParentRootClient::from(client.proxy().clone());

	let parent = root.open();
	let view: Cap<SessionClient> = parent.clone();
	let parent = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut parent = Box::pin(parent);
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(parent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		parent
	})
	.join()
	.expect("poll thread");
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	drop(parent);
	assert_eq!(
		timeout(Duration::from_secs(1), root.release())
			.await
			.expect("release timed out")
			.expect("release"),
		1
	);
	assert_eq!(
		timeout(Duration::from_secs(1), view.bump(2))
			.await
			.expect("dependent timed out after the live-runtime drop")
			.expect("dependent bump"),
		7
	);

	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait ForwardedDependencyRoot {
	async fn forward(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct ForwardedDependencyService {
	gate: Arc<Notify>,
}

impl ForwardedDependencyRoot for ForwardedDependencyService {
	async fn forward(&self) -> Result<Cap<SessionClient>, Fault> {
		self.gate.notified().await;
		Err(Fault::dependency(Fault::protocol("original cause")))
	}
}

#[tokio::test]
async fn forwarded_non_application_dependencies_match_for_early_and_late_dependents() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let gate = Arc::new(Notify::new());
	let application = <ForwardedDependencyService as ForwardedDependencyRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_dependency_root(ForwardedDependencyService {
			gate: gate.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ForwardedDependencyRootClient::from(client.proxy().clone());

	let parent = root.forward();
	let view: Cap<SessionClient> = parent.clone();
	let parent = Box::pin(parent);
	let mut early = Box::pin(view.bump(1));
	assert!(futures_util::poll!(early.as_mut()).is_pending());
	gate.notify_one();

	let direct = timeout(Duration::from_secs(1), parent)
		.await
		.expect("parent timed out")
		.expect_err("forwarded failure");
	let early = timeout(Duration::from_secs(1), early)
		.await
		.expect("early child timed out")
		.expect_err("early child failure");
	let late = timeout(Duration::from_secs(1), view.bump(2))
		.await
		.expect("late child timed out")
		.expect_err("late child failure");
	for fault in [direct, early, late] {
		assert_eq!(fault.kind, FaultKind::Dependency, "{fault:?}");
		let cause = fault.dependency_cause().expect("original cause");
		assert_eq!(cause.kind, FaultKind::Protocol, "{cause:?}");
		assert_eq!(cause.message, "original cause");
	}

	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

struct AbortReturnedService {
	_callback: Cap<SessionClient>,
	dropped: Arc<Notify>,
}

impl RetainedLeaf for AbortReturnedService {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(42)
	}
}

impl Drop for AbortReturnedService {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

#[rpc]
trait AbortRoot {
	async fn open(&self, callback: Cap<SessionClient>) -> Result<Cap<RetainedLeafClient>, Fault>;
}

struct AbortRootService {
	dropped: Arc<Notify>,
}

impl AbortRoot for AbortRootService {
	async fn open(&self, callback: Cap<SessionClient>) -> Result<Cap<RetainedLeafClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_retained_leaf(AbortReturnedService {
			_callback: callback,
			dropped: self.dropped.clone(),
		}))))
	}
}

#[tokio::test]
async fn aborting_a_server_task_releases_retained_answers() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let dropped = Arc::new(Notify::new());
	let application = <AbortRootService as AbortRoot>::interface_id();
	let object = Arc::new(Object::new().implements_abort_root(AbortRootService {
		dropped: dropped.clone(),
	}));
	let mut server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = AbortRootClient::from(client.proxy().clone());
	let parent = root.open(session(0));
	let view: Cap<RetainedLeafClient> = parent.clone();
	let returned = parent.await.expect("open");
	drop(returned);
	assert_eq!(view.ping().await.expect("pipelined ping"), 42);
	assert!(
		timeout(Duration::from_millis(20), dropped.notified()).await.is_err(),
		"the retained answer must still hold the returned object"
	);
	server.abort();
	assert!((&mut server).await.expect_err("aborted task").is_cancelled());
	timeout(Duration::from_secs(1), dropped.notified())
		.await
		.expect("aborting the server task leaked a retained answer");
	drop(view);
	drop(root);
	drop(client);
}

#[tokio::test]
async fn dropping_a_parent_off_runtime_uses_the_connection_runtime_after_first_runtime_stops() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let released = Arc::new(Notify::new());
	let application = <OffRuntimeParentService as OffRuntimeParentRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_off_runtime_parent_root(OffRuntimeParentService {
			started: started.clone(),
			released: released.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = OffRuntimeParentRootClient::from(client.proxy().clone());

	let parent = root.open();
	let view: Cap<SessionClient> = parent.clone();
	let parent = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut parent = Box::pin(parent);
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(parent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
		parent
	})
	.join()
	.expect("poll thread");
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	std::thread::spawn(move || drop(parent)).join().expect("drop thread");
	assert_eq!(
		timeout(Duration::from_secs(1), root.release())
			.await
			.expect("release timed out")
			.expect("release"),
		1
	);
	assert_eq!(
		timeout(Duration::from_secs(1), view.bump(2))
			.await
			.expect("dependent timed out after the off-runtime drop")
			.expect("dependent bump"),
		7
	);

	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait AbortStreamFeed {
	#[cotter(stream)]
	async fn watch(&self) -> Result<Stream<u32, Fault>, Fault>;
}

struct AbortStreamFeedService;

impl AbortStreamFeed for AbortStreamFeedService {
	async fn watch(&self) -> Result<Stream<u32, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(1), |tx| async move {
			tx.send(1).await.map_err(|_| Fault::internal("closed"))?;
			std::future::pending::<()>().await;
			Ok(())
		}))
	}
}

#[rpc]
trait AbortStreamRoot {
	async fn begin(&self, feed: Cap<AbortStreamFeedClient>) -> Result<(), Fault>;
}

struct AbortStreamRootService {
	streams: Arc<Mutex<Option<Stream<u32, Fault>>>>,
}

impl AbortStreamRoot for AbortStreamRootService {
	async fn begin(&self, feed: Cap<AbortStreamFeedClient>) -> Result<(), Fault> {
		let stream = feed.watch().await?;
		*self.streams.lock().unwrap() = Some(stream);
		Ok(())
	}
}

#[tokio::test]
async fn aborting_a_server_task_fails_active_callback_streams() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let streams = Arc::new(Mutex::new(None));
	let application = <AbortStreamRootService as AbortStreamRoot>::interface_id();
	let object = Arc::new(Object::new().implements_abort_stream_root(AbortStreamRootService {
		streams: streams.clone(),
	}));
	let mut server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = AbortStreamRootClient::from(client.proxy().clone());
	let feed = Cap::<AbortStreamFeedClient>::local(Arc::new(
		Object::new().implements_abort_stream_feed(AbortStreamFeedService),
	));
	timeout(Duration::from_secs(1), root.begin(feed)).await.expect("begin timed out").expect("begin");
	let mut stream = streams.lock().unwrap().take().expect("server-side stream");
	let first = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("stream item timed out")
		.expect("stream item");
	assert_eq!(first.expect("item"), 1);
	server.abort();
	assert!((&mut server).await.expect_err("aborted task").is_cancelled());
	let terminal = timeout(Duration::from_secs(1), stream.next())
		.await
		.expect("aborting the server task left an outbound stream pending");
	match terminal {
		Some(Err(fault)) => assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}"),
		other => panic!("expected a disconnected stream terminal, got {other:?}"),
	}
	drop(stream);
	drop(root);
	drop(client);
}

#[rpc]
trait BackpressuredDetachedRoot {
	async fn hold(&self) -> Result<(), Fault>;
	#[cotter(detached)]
	async fn record(&self) -> Result<(), Fault>;
}

struct BackpressuredDetachedService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl BackpressuredDetachedRoot for BackpressuredDetachedService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}

	async fn record(&self) -> Result<(), Fault> {
		self.recorded.notify_one();
		Ok(())
	}
}

#[tokio::test]
async fn dropping_a_backpressured_detached_call_uses_the_connection_runtime() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <BackpressuredDetachedService as BackpressuredDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_backpressured_detached_root(BackpressuredDetachedService {
			started: started.clone(),
			gate: gate.clone(),
			recorded: recorded.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = BackpressuredDetachedRootClient::from(client.proxy().clone());
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let detached = Box::pin(root.record());
	let detached = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut detached = Box::pin(detached);
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(detached.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
		detached
	})
	.join()
	.expect("poll thread");
	std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(async move {
			drop(detached);
		});
	})
	.join()
	.expect("drop thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the backpressured detached call did not run on the connection runtime");

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait DetachedStartupRoot {
	async fn hold(&self) -> Result<(), Fault>;
	#[cotter(detached)]
	async fn open(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct DetachedStartupService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl DetachedStartupRoot for DetachedStartupService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}

	async fn open(&self) -> Result<Cap<SessionClient>, Fault> {
		self.recorded.notify_one();
		Ok(session(5))
	}
}

#[tokio::test]
async fn a_dependent_poll_keeps_an_unpolled_detached_parent_running() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <DetachedStartupService as DetachedStartupRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_startup_root(DetachedStartupService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = DetachedStartupRootClient::from(client.proxy().clone());
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let mut child = Box::pin(root.open().bump(1));
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	drop(child);
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the detached parent did not continue after its dependent was dropped");

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait ChainNode {
	async fn next(&self) -> Result<Cap<ChainNodeClient>, Fault>;
	async fn value(&self) -> Result<u32, Fault>;
	#[cotter(stream)]
	async fn watch(&self, count: u32) -> Result<Stream<u32, Fault>, Fault>;
}

struct ChainNodeService {
	value: u32,
}

impl ChainNode for ChainNodeService {
	async fn next(&self) -> Result<Cap<ChainNodeClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_chain_node(ChainNodeService {
			value: self.value + 1,
		}))))
	}

	async fn value(&self) -> Result<u32, Fault> {
		Ok(self.value)
	}

	async fn watch(&self, count: u32) -> Result<Stream<u32, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(1), move |tx| async move {
			for value in 0..count {
				tx.send(value).await.map_err(|_| Fault::internal("closed"))?;
			}
			Ok(())
		}))
	}
}

#[rpc]
trait ChainRoot {
	async fn open_chain(&self) -> Result<Cap<ChainNodeClient>, Fault>;
}

struct ChainRootService;

impl ChainRoot for ChainRootService {
	async fn open_chain(&self) -> Result<Cap<ChainNodeClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_chain_node(ChainNodeService {
			value: 1,
		}))))
	}
}

#[rpc]
trait LocalChainWrapper {
	async fn open_chain(&self) -> Result<Cap<ChainNodeClient>, Fault>;
}

struct LocalChainWrapperService {
	remote: ChainRootClient,
}

impl LocalChainWrapper for LocalChainWrapperService {
	async fn open_chain(&self) -> Result<Cap<ChainNodeClient>, Fault> {
		self.remote.open_chain().await
	}
}

#[tokio::test]
async fn local_wrapper_promises_can_dispatch_imported_capabilities() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <ChainRootService as ChainRoot>::interface_id();
	let object = Arc::new(Object::new().implements_chain_root(ChainRootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let remote = ChainRootClient::from(client.proxy().clone());
	let local = Cap::<LocalChainWrapperClient>::local(Arc::new(
		Object::new().implements_local_chain_wrapper(LocalChainWrapperService {
			remote,
		}),
	));

	let concrete = local.open_chain().await.expect("open");
	assert_eq!(concrete.next().await.expect("next").value().await.expect("value"), 2);
	assert_eq!(
		timeout(Duration::from_secs(1), local.open_chain().next().next().value())
			.await
			.expect("pipeline timed out")
			.expect("deep pipeline"),
		3
	);
	let mut stream = timeout(Duration::from_secs(1), local.open_chain().watch(2))
		.await
		.expect("stream timed out")
		.expect("pipelined stream");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);

	drop(local);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_detached_parent_polled_before_its_drop_keeps_running() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <DetachedStartupService as DetachedStartupRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_startup_root(DetachedStartupService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = DetachedStartupRootClient::from(client.proxy().clone());
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let parent = root.open();
	let mut child = Box::pin(parent.bump(1));
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	drop(parent);
	drop(child);
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the detached parent did not continue after being dropped");

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait SlowLeaf {
	#[cotter(detached)]
	async fn record(&self) -> Result<(), Fault>;
}

struct SlowLeafService {
	recorded: Arc<Notify>,
}

impl SlowLeaf for SlowLeafService {
	async fn record(&self) -> Result<(), Fault> {
		self.recorded.notify_one();
		Ok(())
	}
}

#[rpc]
trait SlowRoot {
	async fn hold(&self) -> Result<(), Fault>;
	async fn leaf(&self) -> Result<Cap<SlowLeafClient>, Fault>;
}

struct SlowRootService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<Notify>,
}

impl SlowRoot for SlowRootService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}

	async fn leaf(&self) -> Result<Cap<SlowLeafClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_slow_leaf(SlowLeafService {
			recorded: self.recorded.clone(),
		}))))
	}
}

#[rpc]
trait LocalSlowWrapper {
	async fn leaf(&self) -> Result<Cap<SlowLeafClient>, Fault>;
}

struct LocalSlowWrapperService {
	leaf: Cap<SlowLeafClient>,
}

impl LocalSlowWrapper for LocalSlowWrapperService {
	async fn leaf(&self) -> Result<Cap<SlowLeafClient>, Fault> {
		Ok(self.leaf.clone())
	}
}

#[tokio::test]
async fn forwarding_publishes_the_remote_runtime_before_admission() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <SlowRootService as SlowRoot>::interface_id();
	let object = Arc::new(Object::new().implements_slow_root(SlowRootService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = SlowRootClient::from(client.proxy().clone());
	let leaf = root.leaf().await.expect("leaf");
	let local = Cap::<LocalSlowWrapperClient>::local(Arc::new(
		Object::new().implements_local_slow_wrapper(LocalSlowWrapperService {
			leaf,
		}),
	));
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let detached = Box::pin(local.leaf().record());
	let detached = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut detached = Box::pin(detached);
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(detached.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
		detached
	})
	.join()
	.expect("poll thread");
	std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(async move {
			drop(detached);
		});
	})
	.join()
	.expect("drop thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the forwarded detached call did not run after its first runtime stopped");

	drop(local);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalChainEcho {
	async fn echo(&self, node: Cap<ChainNodeClient>) -> Result<Cap<ChainNodeClient>, Fault>;
}

struct LocalChainEchoService;

impl LocalChainEcho for LocalChainEchoService {
	async fn echo(&self, node: Cap<ChainNodeClient>) -> Result<Cap<ChainNodeClient>, Fault> {
		Ok(node)
	}
}

#[tokio::test]
async fn local_helpers_can_return_promised_capabilities() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <ChainRootService as ChainRoot>::interface_id();
	let object = Arc::new(Object::new().implements_chain_root(ChainRootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ChainRootClient::from(client.proxy().clone());
	let parent = root.open_chain();
	let view: Cap<ChainNodeClient> = parent.clone();
	let local = Cap::<LocalChainEchoClient>::local(Arc::new(
		Object::new().implements_local_chain_echo(LocalChainEchoService),
	));

	let forwarded = local.echo(view.clone()).await.expect("echo");
	assert_eq!(forwarded.value().await.expect("value"), 1);
	assert_eq!(
		timeout(Duration::from_secs(1), local.echo(view.clone()).next().next().value())
			.await
			.expect("pipeline timed out")
			.expect("deep pipeline"),
		3
	);
	let mut stream = timeout(Duration::from_secs(1), local.echo(view).watch(2))
		.await
		.expect("stream timed out")
		.expect("pipelined stream");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);
	drop(parent);

	drop(local);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait BlockingCallback {
	async fn wait(&self) -> Result<(), Fault>;
}

struct BlockingCallbackService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl BlockingCallback for BlockingCallbackService {
	async fn wait(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}
}

#[rpc]
trait DetachedCallbackRoot {
	#[cotter(detached)]
	async fn run(&self, callback: Cap<BlockingCallbackClient>) -> Result<(), Fault>;
	async fn ping(&self) -> Result<u32, Fault>;
}

struct DetachedCallbackService {
	completed: Arc<Notify>,
}

impl DetachedCallbackRoot for DetachedCallbackService {
	async fn run(&self, callback: Cap<BlockingCallbackClient>) -> Result<(), Fault> {
		callback.wait().await?;
		self.completed.notify_one();
		Ok(())
	}

	async fn ping(&self) -> Result<u32, Fault> {
		Ok(7)
	}
}

#[tokio::test]
async fn a_detached_handler_waiting_for_a_callback_does_not_block_admission() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let completed = Arc::new(Notify::new());
	let application = <DetachedCallbackService as DetachedCallbackRoot>::interface_id();
	let object = Arc::new(Object::new().implements_detached_callback_root(DetachedCallbackService {
		completed: completed.clone(),
	}));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = DetachedCallbackRootClient::from(client.proxy().clone());
	let callback = Cap::<BlockingCallbackClient>::local(Arc::new(
		Object::new().implements_blocking_callback(BlockingCallbackService {
			started: started.clone(),
			gate: gate.clone(),
		}),
	));

	let mut detached = Box::pin(root.run(callback));
	assert!(futures_util::poll!(detached.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified())
		.await
		.expect("the server handler did not reach the callback");
	drop(detached);

	let mut ping = Box::pin(root.ping());
	assert!(futures_util::poll!(ping.as_mut()).is_pending());
	gate.notify_one();
	assert_eq!(
		timeout(Duration::from_secs(1), ping)
			.await
			.expect("the connection reader deadlocked behind the execution permit")
			.expect("ping"),
		7
	);
	timeout(Duration::from_secs(1), completed.notified())
		.await
		.expect("the detached handler did not finish");

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait PendingAdmissionRoot {
	async fn hold(&self) -> Result<(), Fault>;
	async fn value(&self) -> Result<u32, Fault>;
	async fn record(&self) -> Result<u32, Fault>;
}

struct PendingAdmissionService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	recorded: Arc<AtomicUsize>,
}

impl PendingAdmissionRoot for PendingAdmissionService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}

	async fn value(&self) -> Result<u32, Fault> {
		Ok(9)
	}

	async fn record(&self) -> Result<u32, Fault> {
		self.recorded.fetch_add(1, Ordering::SeqCst);
		Ok(10)
	}
}

async fn pending_admission_fixture() -> (
	PendingAdmissionRootClient,
	ClientConnection,
	tokio::task::JoinHandle<Result<(), Fault>>,
	Arc<Notify>,
	Arc<Notify>,
	Arc<AtomicUsize>,
) {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(AtomicUsize::new(0));
	let application = <PendingAdmissionService as PendingAdmissionRoot>::interface_id();
	let object = Arc::new(Object::new().implements_pending_admission_root(PendingAdmissionService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			in_flight: 1,
			pending_calls: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 4,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = PendingAdmissionRootClient::from(client.proxy().clone());
	(root, client, server, started, gate, recorded)
}

#[tokio::test]
async fn pending_inbound_calls_are_bounded_and_recover() {
	let (root, client, server, started, gate, _recorded) = pending_admission_fixture().await;
	let mut hold = Box::pin(root.hold());
	assert!(futures_util::poll!(hold.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("the holder did not start");

	let mut second = Box::pin(root.value());
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	sleep(Duration::from_millis(20)).await;
	let error = timeout(Duration::from_secs(1), root.value())
		.await
		.expect("overflow call timed out")
		.expect_err("the pending call limit must reject the next call");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	gate.notify_one();
	timeout(Duration::from_secs(1), hold).await.expect("holder timed out").expect("hold");
	assert_eq!(
		timeout(Duration::from_secs(1), second)
			.await
			.expect("queued call timed out")
			.expect("queued value"),
		9
	);
	assert_eq!(root.value().await.expect("later value"), 9);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_cancelled_pending_direct_call_never_starts_its_handler() {
	let (root, client, server, started, gate, recorded) = pending_admission_fixture().await;
	let mut hold = Box::pin(root.hold());
	assert!(futures_util::poll!(hold.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("the holder did not start");

	let mut cancelled = Box::pin(root.record());
	assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
	sleep(Duration::from_millis(20)).await;
	drop(cancelled);
	sleep(Duration::from_millis(20)).await;
	gate.notify_one();
	timeout(Duration::from_secs(1), hold).await.expect("holder timed out").expect("hold");
	sleep(Duration::from_millis(20)).await;
	assert_eq!(recorded.load(Ordering::SeqCst), 0, "the cancelled handler must not run");
	assert_eq!(root.record().await.expect("later record"), 10);
	assert_eq!(recorded.load(Ordering::SeqCst), 1);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalSlowEcho {
	async fn echo(&self, leaf: Cap<SlowLeafClient>) -> Result<Cap<SlowLeafClient>, Fault>;
}

struct LocalSlowEchoService;

impl LocalSlowEcho for LocalSlowEchoService {
	async fn echo(&self, leaf: Cap<SlowLeafClient>) -> Result<Cap<SlowLeafClient>, Fault> {
		Ok(leaf)
	}
}

#[tokio::test]
async fn forwarding_publishes_the_runtime_before_the_remote_parent_queues() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let recorded = Arc::new(Notify::new());
	let application = <SlowRootService as SlowRoot>::interface_id();
	let object = Arc::new(Object::new().implements_slow_root(SlowRootService {
		started: started.clone(),
		gate: gate.clone(),
		recorded: recorded.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = SlowRootClient::from(client.proxy().clone());
	let local = Cap::<LocalSlowEchoClient>::local(Arc::new(
		Object::new().implements_local_slow_echo(LocalSlowEchoService),
	));
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let parent = root.leaf();
	let view: Cap<SlowLeafClient> = parent.clone();
	let detached = Box::pin(local.echo(view).record());
	let detached = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut detached = Box::pin(detached);
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(detached.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
		detached
	})
	.join()
	.expect("poll thread");
	drop(detached);
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), recorded.notified())
		.await
		.expect("the forwarded call did not run after its parent wait and runtime stopped");

	drop(parent);
	drop(local);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalSessionEcho {
	async fn echo(&self, session: Cap<SessionClient>) -> Result<Cap<SessionClient>, Fault>;
}

struct LocalSessionEchoService;

impl LocalSessionEcho for LocalSessionEchoService {
	async fn echo(&self, session: Cap<SessionClient>) -> Result<Cap<SessionClient>, Fault> {
		Ok(session)
	}
}

#[tokio::test]
async fn forwarded_unretained_parents_resolve_unary_and_stream_faults() {
	let (root, client, server) = connect_root_with_limits(Limits {
		retained_answers: 1,
		..Limits::default()
	})
	.await;
	let retained = root.create();
	let _retained_view: Cap<SessionClient> = retained.clone();
	let concrete = retained.await.expect("retained parent");
	assert_eq!(concrete.bump(0).await.expect("concrete bump"), 5);

	let parent = root.create();
	let view: Cap<SessionClient> = parent.clone();
	let concrete = parent.await.expect("unretained parent");
	assert_eq!(concrete.bump(0).await.expect("concrete call"), 5);
	let local = Cap::<LocalSessionEchoClient>::local(Arc::new(
		Object::new().implements_local_session_echo(LocalSessionEchoService),
	));

	let error = timeout(Duration::from_secs(1), local.echo(view.clone()).bump(1))
		.await
		.expect("forwarded unary timed out")
		.expect_err("forwarded unary must fail");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");
	let error = timeout(Duration::from_secs(1), local.echo(view).watch(2))
		.await
		.expect("forwarded stream timed out")
		.expect_err("forwarded stream must fail");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	drop(local);
	drop(_retained_view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait DelayedParentRoot {
	async fn open(&self) -> Result<Cap<SessionClient>, ParentError>;
}

struct DelayedParentService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
}

impl DelayedParentRoot for DelayedParentService {
	async fn open(&self) -> Result<Cap<SessionClient>, ParentError> {
		self.started.notify_one();
		self.gate.notified().await;
		Err(ParentError::ParentOnly(7))
	}
}

#[tokio::test]
async fn forwarded_delayed_application_failure_resolves_to_a_dependency() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let application = <DelayedParentService as DelayedParentRoot>::interface_id();
	let object = Arc::new(Object::new().implements_delayed_parent_root(DelayedParentService {
		started: started.clone(),
		gate: gate.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = DelayedParentRootClient::from(client.proxy().clone());
	let local = Cap::<LocalSessionEchoClient>::local(Arc::new(
		Object::new().implements_local_session_echo(LocalSessionEchoService),
	));

	let parent = root.open();
	let view: Cap<SessionClient> = parent.clone();
	let parent = Box::pin(parent);
	let mut child = Box::pin(local.echo(view).bump(1));
	assert!(futures_util::poll!(child.as_mut()).is_pending());
	timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
	sleep(Duration::from_millis(20)).await;
	gate.notify_one();
	let error = timeout(Duration::from_secs(1), child)
		.await
		.expect("forwarded child timed out")
		.expect_err("forwarded child must fail");
	assert_eq!(error.kind, FaultKind::Dependency, "{error:?}");
	let cause = error.dependency_cause().expect("original parent fault");
	assert_eq!(cause.kind, FaultKind::Application, "{cause:?}");
	let parent_error = timeout(Duration::from_secs(1), parent)
		.await
		.expect("parent timed out")
		.expect_err("parent must fail");
	assert!(matches!(parent_error, ParentError::ParentOnly(7)), "{parent_error:?}");

	drop(local);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_descendant_of_a_forwarded_unretained_parent_gets_the_resolved_fault() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <ChainRootService as ChainRoot>::interface_id();
	let object = Arc::new(Object::new().implements_chain_root(ChainRootService));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ChainRootClient::from(client.proxy().clone());
	let retained = root.open_chain();
	let _retained_view: Cap<ChainNodeClient> = retained.clone();
	let concrete = retained.await.expect("retained chain");
	assert_eq!(concrete.value().await.expect("concrete value"), 1);

	let parent = root.open_chain();
	let view: Cap<ChainNodeClient> = parent.clone();
	let concrete = parent.await.expect("unretained chain");
	assert_eq!(concrete.value().await.expect("concrete value"), 1);
	let local = Cap::<LocalChainEchoClient>::local(Arc::new(
		Object::new().implements_local_chain_echo(LocalChainEchoService),
	));

	let error = timeout(Duration::from_secs(1), local.echo(view).next().value())
		.await
		.expect("descendant timed out")
		.expect_err("descendant must fail");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	drop(local);
	drop(_retained_view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn available_execution_slots_do_not_consume_pending_call_slots() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let object = Arc::new(Object::new().implements_root(RootService));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			in_flight: 8,
			pending_calls: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = RootClient::from(client.proxy().clone());

	let (first, second, third) = tokio::join!(root.scalar(), root.scalar(), root.scalar());
	assert_eq!((first.expect("first"), second.expect("second"), third.expect("third")), (11, 11, 11));

	let (first, second, third) =
		tokio::join!(root.create().bump(1), root.create().bump(2), root.create().bump(3));
	assert_eq!(
		(
			first.expect("first pipeline"),
			second.expect("second pipeline"),
			third.expect("third pipeline")
		),
		(6, 7, 8)
	);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn a_forwarded_stream_waits_for_its_parent_return_before_resolving() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex, split};

	async fn read_frame(reader: &mut tokio::io::ReadHalf<tokio::io::DuplexStream>) -> Vec<u8> {
		let mut length = [0u8; 4];
		reader.read_exact(&mut length).await.expect("frame length");
		let mut bytes = vec![0u8; 4 + u32::from_le_bytes(length) as usize];
		bytes[..4].copy_from_slice(&length);
		reader.read_exact(&mut bytes[4..]).await.expect("frame body");
		bytes
	}

	let (client_io, relay_client) = duplex(64 * 1024);
	let (relay_server, server_io) = duplex(64 * 1024);
	let (mut from_client, mut to_client) = split(relay_client);
	let (mut from_server, mut to_server) = split(relay_server);
	let parent_held = Arc::new(Notify::new());
	let release_parent = Arc::new(Notify::new());
	let child_returned = Arc::new(Notify::new());
	let held = parent_held.clone();
	let release = release_parent.clone();
	let returned = child_returned.clone();
	let upload = tokio::spawn(async move {
		let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
	});
	let download = tokio::spawn(async move {
		let mut prelude = [0u8; 12];
		from_server.read_exact(&mut prelude).await.expect("prelude");
		to_client.write_all(&prelude).await.expect("prelude");
		// Welcome, then the retained answer for the first root call.
		for _ in 0..2 {
			to_client.write_all(&read_frame(&mut from_server).await).await.expect("frame");
		}
		let parent = read_frame(&mut from_server).await;
		held.notify_one();
		to_client.write_all(&read_frame(&mut from_server).await).await.expect("child frame");
		returned.notify_one();
		release.notified().await;
		to_client.write_all(&parent).await.expect("parent frame");
		let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
	});

	let application = <ChainRootService as ChainRoot>::interface_id();
	let object = Arc::new(Object::new().implements_chain_root(ChainRootService));
	let server = tokio::spawn(serve_with(
		server_io,
		object,
		application,
		Limits {
			retained_answers: 1,
			..Limits::default()
		},
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ChainRootClient::from(client.proxy().clone());
	let kept = root.open_chain();
	let _kept_view: Cap<ChainNodeClient> = kept.clone();
	let _kept = kept.await.expect("kept chain");

	let parent = root.open_chain();
	let view: Cap<ChainNodeClient> = parent.clone();
	let mut parent = Box::pin(parent);
	assert!(futures_util::poll!(parent.as_mut()).is_pending());
	timeout(Duration::from_secs(1), parent_held.notified())
		.await
		.expect("the parent Return was not held");
	let local = Cap::<LocalChainEchoClient>::local(Arc::new(
		Object::new().implements_local_chain_echo(LocalChainEchoService),
	));
	let mut stream = Box::pin(local.echo(view).watch(2));
	assert!(
		timeout(Duration::from_millis(40), &mut stream).await.is_err(),
		"the stream must wait for the parent Return"
	);
	timeout(Duration::from_secs(1), child_returned.notified())
		.await
		.expect("the child Return was not observed");
	assert!(
		timeout(Duration::from_millis(40), &mut stream).await.is_err(),
		"the stream resolved before the parent outcome"
	);
	release_parent.notify_one();
	let error = timeout(Duration::from_secs(1), stream)
		.await
		.expect("stream timed out")
		.expect_err("the stream must fail");
	assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");

	drop(local);
	drop(_kept_view);
	drop(root);
	drop(client);
	upload.abort();
	download.abort();
	server.abort();
}

#[rpc]
trait LocalRuntimeStream {
	#[cotter(stream)]
	async fn watch(&self) -> Result<Stream<u32, Fault>, Fault>;
}

struct LocalRuntimeStreamService;

impl LocalRuntimeStream for LocalRuntimeStreamService {
	async fn watch(&self) -> Result<Stream<u32, Fault>, Fault> {
		let (tx, stream) = Stream::<u32, Fault>::channel(StreamMode::reliable(1));
		tx.send(7).await.expect("buffered item");
		tx.close();
		Ok(stream)
	}
}

#[test]
fn local_streams_do_not_hang_after_their_startup_runtime_stops() {
	let mut buffered = std::thread::spawn(|| {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let mut stream = runtime.block_on(async {
			let cap = Cap::<LocalRuntimeStreamClient>::local(Arc::new(
				Object::new().implements_local_runtime_stream(LocalRuntimeStreamService),
			));
			let stream = cap.watch().await.expect("local watch");
			tokio::time::sleep(Duration::from_millis(20)).await;
			stream
		});
		drop(runtime);
		// Keep the value alive past runtime shutdown without polling it.
		let _ = &mut stream;
		stream
	})
	.join()
	.expect("buffered startup thread");
	let mut unpolled = std::thread::spawn(|| {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let stream = runtime.block_on(async {
			let cap = Cap::<LocalRuntimeStreamClient>::local(Arc::new(
				Object::new().implements_local_runtime_stream(LocalRuntimeStreamService),
			));
			cap.watch().await.expect("local watch")
		});
		drop(runtime);
		stream
	})
	.join()
	.expect("unpolled startup thread");

	let runtime =
		tokio::runtime::Builder::new_current_thread().enable_all().build().expect("consumer runtime");
	runtime.block_on(async {
		let item = timeout(Duration::from_secs(1), buffered.next())
			.await
			.expect("buffered local stream hung")
			.expect("terminal item")
			.expect("buffered item");
		assert_eq!(item, 7);
		let terminal = timeout(Duration::from_secs(1), buffered.next())
			.await
			.expect("buffered local stream terminal hung")
			.expect("terminal item")
			.expect_err("terminal fault");
		assert_eq!(terminal.kind, FaultKind::Disconnected, "{terminal:?}");
		assert!(buffered.next().await.is_none());

		let terminal = timeout(Duration::from_secs(1), unpolled.next())
			.await
			.expect("unpolled local stream hung")
			.expect("terminal item")
			.expect_err("terminal fault");
		assert_eq!(terminal.kind, FaultKind::Disconnected, "{terminal:?}");
	});
}

#[rpc]
trait ForwardedDetachedLeaf {
	async fn ping(&self) -> Result<u32, Fault>;
}

struct ForwardedDetachedLeafService;

impl ForwardedDetachedLeaf for ForwardedDetachedLeafService {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(7)
	}
}

#[rpc]
trait ForwardedDetachedMiddle {
	#[cotter(detached)]
	async fn start(&self) -> Result<Cap<ForwardedDetachedLeafClient>, Fault>;
	async fn next(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
}

struct ForwardedDetachedMiddleService {
	ran: Arc<Notify>,
}

impl ForwardedDetachedMiddle for ForwardedDetachedMiddleService {
	async fn start(&self) -> Result<Cap<ForwardedDetachedLeafClient>, Fault> {
		self.ran.notify_one();
		Ok(Cap::local(Arc::new(
			Object::new().implements_forwarded_detached_leaf(ForwardedDetachedLeafService),
		)))
	}

	async fn next(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_forwarded_detached_middle(
			ForwardedDetachedMiddleService {
				ran: self.ran.clone(),
			},
		))))
	}
}

#[rpc]
trait ForwardedDetachedRoot {
	async fn hold(&self) -> Result<(), Fault>;
	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
}

struct ForwardedDetachedRootService {
	started: Arc<Notify>,
	gate: Arc<Notify>,
	ran: Arc<Notify>,
}

impl ForwardedDetachedRoot for ForwardedDetachedRootService {
	async fn hold(&self) -> Result<(), Fault> {
		self.started.notify_one();
		self.gate.notified().await;
		Ok(())
	}

	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_forwarded_detached_middle(
			ForwardedDetachedMiddleService {
				ran: self.ran.clone(),
			},
		))))
	}
}

#[rpc]
trait ForwardedDetachedWrap {
	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
	async fn echo(
		&self,
		middle: Cap<ForwardedDetachedMiddleClient>,
	) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
}

struct ForwardedDetachedWrapService {
	middle: Cap<ForwardedDetachedMiddleClient>,
}

impl ForwardedDetachedWrap for ForwardedDetachedWrapService {
	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		Ok(self.middle.clone())
	}

	async fn echo(
		&self,
		middle: Cap<ForwardedDetachedMiddleClient>,
	) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		Ok(middle)
	}
}

#[tokio::test]
async fn a_forwarded_detached_parent_dropped_before_its_child_is_polled_keeps_running() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let ran = Arc::new(Notify::new());
	let application = <ForwardedDetachedRootService as ForwardedDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_detached_root(ForwardedDetachedRootService {
			started: started.clone(),
			gate: gate.clone(),
			ran: ran.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = ForwardedDetachedRootClient::from(client.proxy().clone());
	let middle = root.open().await.expect("middle");
	let wrapper = Cap::<ForwardedDetachedWrapClient>::local(Arc::new(
		Object::new().implements_forwarded_detached_wrap(ForwardedDetachedWrapService {
			middle,
		}),
	));
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let parent = wrapper.open().start();
	let mut dependent = Box::pin(parent.ping());
	drop(parent);
	std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
	})
	.join()
	.expect("poll thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), ran.notified())
		.await
		.expect("the forwarded detached parent did not continue after its runtime stopped");

	drop(wrapper);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait LocalDetachedRuntimeRoot {
	#[cotter(detached)]
	async fn open(&self) -> Result<Cap<SessionClient>, Fault>;
}

struct LocalDetachedRuntimeService;

impl LocalDetachedRuntimeRoot for LocalDetachedRuntimeService {
	async fn open(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session(5))
	}
}

#[test]
fn a_cancelled_local_detached_task_wakes_its_dependents() {
	let capability = Cap::<LocalDetachedRuntimeRootClient>::local(Arc::new(
		Object::new().implements_local_detached_runtime_root(LocalDetachedRuntimeService),
	));
	let (parent, mut dependent) = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let parent = Box::pin(capability.open());
		let view: Cap<SessionClient> = parent.clone();
		let mut dependent = Box::pin(view.bump(1));
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
		(parent, dependent)
	})
	.join()
	.expect("startup thread");
	let runtime =
		tokio::runtime::Builder::new_current_thread().enable_all().build().expect("consumer runtime");
	runtime.block_on(async {
		let error = timeout(Duration::from_secs(1), dependent.as_mut())
			.await
			.expect("dependent hung after the detached local task was cancelled")
			.expect_err("dependent must fail");
		assert_eq!(error.kind, FaultKind::Disconnected, "{error:?}");
		let error = timeout(Duration::from_secs(1), parent)
			.await
			.expect("parent hung after the detached local task was cancelled")
			.expect_err("parent must fail");
		assert_eq!(error.kind, FaultKind::Disconnected, "{error:?}");
	});
}

#[tokio::test]
async fn nested_forwarding_propagates_the_remote_runtime_to_an_abandoned_detached_parent() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let ran = Arc::new(Notify::new());
	let application = <ForwardedDetachedRootService as ForwardedDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_detached_root(ForwardedDetachedRootService {
			started: started.clone(),
			gate: gate.clone(),
			ran: ran.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = ForwardedDetachedRootClient::from(client.proxy().clone());
	let middle = root.open().await.expect("middle");
	let wrapper = Cap::<ForwardedDetachedWrapClient>::local(Arc::new(
		Object::new().implements_forwarded_detached_wrap(ForwardedDetachedWrapService {
			middle,
		}),
	));
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");

	let inner = wrapper.open().next();
	let inner_view: Cap<ForwardedDetachedMiddleClient> = inner.clone();
	let parent = wrapper.echo(inner_view).start();
	let mut dependent = Box::pin(parent.ping());
	drop(parent);
	std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		drop(runtime);
	})
	.join()
	.expect("poll thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), ran.notified())
		.await
		.expect("the nested forwarded detached parent did not run");

	drop(inner);
	drop(wrapper);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait ShutdownStoreRoot {
	async fn store(&self, source: Cap<ChainNodeClient>) -> Result<(), Fault>;
}

struct ShutdownStoreService {
	_held: Mutex<Option<Cap<ChainNodeClient>>>,
}

impl ShutdownStoreRoot for ShutdownStoreService {
	async fn store(&self, source: Cap<ChainNodeClient>) -> Result<(), Fault> {
		let parent = source.next();
		let view: Cap<ChainNodeClient> = parent.clone();
		let _ = parent.await?;
		*self._held.lock().unwrap() = Some(view);
		Ok(())
	}
}

#[tokio::test]
async fn graceful_shutdown_ignores_cleanup_frames_from_dropped_exports() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <ShutdownStoreService as ShutdownStoreRoot>::interface_id();
	let shutdown = CancellationToken::new();
	let object = Arc::new(Object::new().implements_shutdown_store_root(ShutdownStoreService {
		_held: Mutex::new(None),
	}));
	let server = tokio::spawn(serve_with_shutdown(
		server_io,
		object,
		application,
		Limits::default(),
		shutdown.clone(),
	));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ShutdownStoreRootClient::from(client.proxy().clone());
	let source = Cap::<ChainNodeClient>::local(Arc::new(Object::new().implements_chain_node(
		ChainNodeService {
			value: 4,
		},
	)));
	timeout(Duration::from_secs(1), root.store(source))
		.await
		.expect("store timed out")
		.expect("store");

	shutdown.cancel();
	let result = timeout(Duration::from_secs(1), server)
		.await
		.expect("graceful shutdown hung")
		.expect("server task");
	assert!(result.is_ok(), "cleanup from dropped exports changed the shutdown result: {result:?}");
	drop(root);
	drop(client);
}

#[rpc]
trait GatedForwardedWrap {
	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
}

struct GatedForwardedWrapService {
	middle: Cap<ForwardedDetachedMiddleClient>,
	entered: Arc<Notify>,
	gate: Arc<Notify>,
	returned: Arc<Notify>,
}

impl GatedForwardedWrap for GatedForwardedWrapService {
	async fn open(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		self.entered.notify_one();
		self.gate.notified().await;
		self.returned.notify_one();
		Ok(self.middle.clone())
	}
}

#[tokio::test]
async fn stopped_local_startup_driver_fails_its_pending_detached_chain() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let ran = Arc::new(Notify::new());
	let application = <ForwardedDetachedRootService as ForwardedDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_detached_root(ForwardedDetachedRootService {
			started: started.clone(),
			gate: gate.clone(),
			ran,
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = ForwardedDetachedRootClient::from(client.proxy().clone());
	let middle = root.open().await.expect("middle");
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");
	let entered = Arc::new(Notify::new());
	let local_gate = Arc::new(Notify::new());
	let returned = Arc::new(Notify::new());
	let wrapper = Cap::<GatedForwardedWrapClient>::local(Arc::new(
		Object::new().implements_gated_forwarded_wrap(GatedForwardedWrapService {
			middle,
			entered: entered.clone(),
			gate: local_gate,
			returned,
		}),
	));
	let parent = wrapper.open().start();
	let view: Cap<ForwardedDetachedLeafClient> = parent.clone();
	let mut dependent = Box::pin(parent.ping());
	drop(parent);
	let view = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(async {
			std::future::poll_fn(|cx| {
				assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
				std::task::Poll::Ready(())
			})
			.await;
			drop(dependent);
		});
		drop(runtime);
		view
	})
	.join()
	.expect("poll thread");
	let error = timeout(Duration::from_secs(1), view.ping())
		.await
		.expect("dependent hung after its startup runtime stopped")
		.expect_err("a startup whose runtime stopped must fail");
	assert_eq!(error.kind, FaultKind::Disconnected, "{error:?}");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	drop(wrapper);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_live_runtime_keeps_abandoned_startup_alive_when_driver_runtime_stops() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let ran = Arc::new(Notify::new());
	let application = <ForwardedDetachedRootService as ForwardedDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_detached_root(ForwardedDetachedRootService {
			started: started.clone(),
			gate: gate.clone(),
			ran: ran.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = ForwardedDetachedRootClient::from(client.proxy().clone());
	let middle = root.open().await.expect("middle");
	let entered = Arc::new(Notify::new());
	let local_gate = Arc::new(Notify::new());
	let returned = Arc::new(Notify::new());
	let wrapper = Cap::<GatedForwardedWrapClient>::local(Arc::new(
		Object::new().implements_gated_forwarded_wrap(GatedForwardedWrapService {
			middle,
			entered: entered.clone(),
			gate: local_gate.clone(),
			returned,
		}),
	));
	let parent = wrapper.open().start();
	let mut dependent = Box::pin(parent.ping());
	drop(parent);
	let (dependent_tx, dependent_rx) = std::sync::mpsc::channel();
	let (stop_tx, stop_rx) = std::sync::mpsc::channel();
	let driver = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(std::future::poll_fn(|cx| {
			assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
			std::task::Poll::Ready(())
		}));
		dependent_tx.send(dependent).expect("send dependent");
		stop_rx.recv().expect("stop signal");
		drop(runtime);
	});
	timeout(Duration::from_secs(1), entered.notified()).await.expect("local wrapper did not start");
	let mut dependent = tokio::task::spawn_blocking(move || {
		dependent_rx.recv().expect("dependent from driver runtime")
	})
	.await
	.expect("receive task");
	assert!(futures_util::poll!(dependent.as_mut()).is_pending());
	stop_tx.send(()).expect("stop driver runtime");
	tokio::task::spawn_blocking(move || driver.join().expect("driver thread"))
		.await
		.expect("join task");
	local_gate.notify_one();
	let value = timeout(Duration::from_secs(1), dependent)
		.await
		.expect("dependent hung after the other runtime stopped")
		.expect("another live runtime must keep the startup alive");
	assert_eq!(value, 7);
	timeout(Duration::from_secs(1), ran.notified()).await.expect("the detached handler did not run");
	drop(wrapper);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[tokio::test]
async fn local_result_runtime_hint_migrates_detached_startup_before_admission() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let started = Arc::new(Notify::new());
	let gate = Arc::new(Notify::new());
	let ran = Arc::new(Notify::new());
	let application = <ForwardedDetachedRootService as ForwardedDetachedRoot>::interface_id();
	let object =
		Arc::new(Object::new().implements_forwarded_detached_root(ForwardedDetachedRootService {
			started: started.clone(),
			gate: gate.clone(),
			ran: ran.clone(),
		}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = ForwardedDetachedRootClient::from(client.proxy().clone());
	let middle = root.open().await.expect("middle");
	let blocker = tokio::spawn(root.hold());
	timeout(Duration::from_secs(1), started.notified()).await.expect("blocker did not start");
	let entered = Arc::new(Notify::new());
	let local_gate = Arc::new(Notify::new());
	let returned = Arc::new(Notify::new());
	let wrapper = Cap::<GatedForwardedWrapClient>::local(Arc::new(
		Object::new().implements_gated_forwarded_wrap(GatedForwardedWrapService {
			middle,
			entered: entered.clone(),
			gate: local_gate.clone(),
			returned: returned.clone(),
		}),
	));
	let parent = wrapper.open().start();
	let mut dependent = Box::pin(parent.ping());
	drop(parent);
	let poll_thread = std::thread::spawn(move || {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		runtime.block_on(async {
			std::future::poll_fn(|cx| {
				assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
				std::task::Poll::Ready(())
			})
			.await;
			timeout(Duration::from_secs(1), returned.notified()).await.expect("wrapper did not return");
			sleep(Duration::from_millis(20)).await;
			std::future::poll_fn(|cx| {
				assert!(std::future::Future::poll(dependent.as_mut(), cx).is_pending());
				std::task::Poll::Ready(())
			})
			.await;
		});
		drop(runtime);
		dependent
	});
	timeout(Duration::from_secs(1), entered.notified()).await.expect("local wrapper did not start");
	local_gate.notify_one();
	let dependent = poll_thread.join().expect("poll thread");
	gate.notify_one();
	timeout(Duration::from_secs(1), blocker)
		.await
		.expect("blocker timed out")
		.expect("blocker task")
		.expect("hold");
	timeout(Duration::from_secs(1), ran.notified())
		.await
		.expect("detached startup did not migrate to the connection runtime");
	let value = timeout(Duration::from_secs(1), dependent)
		.await
		.expect("dependent timed out")
		.expect("migrated detached start must answer its dependent");
	assert_eq!(value, 7);
	drop(wrapper);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[derive(Codec)]
struct UnpinnedOpen {
	maybe: Option<u32>,
	leaf: Cap<SessionClient>,
}

#[rpc]
trait UnpinnedOpenRoot {
	async fn open_unpinned(&self) -> Result<UnpinnedOpen, Fault>;
}

struct UnpinnedOpenService;

impl UnpinnedOpenRoot for UnpinnedOpenService {
	async fn open_unpinned(&self) -> Result<UnpinnedOpen, Fault> {
		Ok(UnpinnedOpen {
			maybe: Some(3),
			leaf: session(10),
		})
	}
}

#[tokio::test]
async fn generated_pipeline_views_use_cumulative_wire_ordinals() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <UnpinnedOpenService as UnpinnedOpenRoot>::interface_id();
	let object = Arc::new(Object::new().implements_unpinned_open_root(UnpinnedOpenService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = UnpinnedOpenRootClient::from(client.proxy().clone());
	assert_eq!(root.open_unpinned().leaf.bump(2).await.expect("pipelined leaf"), 12);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}

#[rpc]
trait StartupFailureRoot {
	async fn open_failed(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault>;
}

struct StartupFailureService;

impl StartupFailureRoot for StartupFailureService {
	async fn open_failed(&self) -> Result<Cap<ForwardedDetachedMiddleClient>, Fault> {
		Err(Fault::application("parent failed", vec![1, 2]))
	}
}

#[tokio::test]
async fn completed_startup_failure_is_preserved_for_later_dependents() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <StartupFailureService as StartupFailureRoot>::interface_id();
	let object = Arc::new(Object::new().implements_startup_failure_root(StartupFailureService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect_with(
		client_io,
		application,
		Limits {
			in_flight: 1,
			..Limits::default()
		},
	)
	.await
	.expect("connect");
	let root = StartupFailureRootClient::from(client.proxy().clone());
	let parent = root.open_failed().start();
	let view: Cap<ForwardedDetachedLeafClient> = parent.clone();
	let first = parent.ping();
	drop(parent);
	let first = timeout(Duration::from_secs(1), first)
		.await
		.expect("first dependent timed out")
		.expect_err("the parent failed before the child was queued");
	assert_eq!(first.kind, FaultKind::Dependency, "{first:?}");
	assert_eq!(first.dependency_cause().expect("original parent fault").kind, FaultKind::Application);

	let second = timeout(Duration::from_secs(1), view.ping())
		.await
		.expect("second dependent timed out")
		.expect_err("the cached parent failure must reach later dependents");
	assert_eq!(second.kind, FaultKind::Dependency, "{second:?}");
	assert_eq!(
		second.dependency_cause().expect("original parent fault").kind,
		FaultKind::Application
	);
	drop(view);
	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}
