//! Wire connections: prelude, handshake, requests, and capability tables.
//!
//! Both ends of a connection are the same [`Endpoint`]: it writes Calls, Cancels, and Releases,
//! awaits its own Returns, and dispatches inbound Calls against its export table. `serve` and
//! `ClientConnection` differ only in the handshake, the root export, and the drain policy on a
//! clean close. A frame that is not `Call`, `Return`, `Cancel`, `Release`, or `Reject` after the
//! handshake is a protocol error: the connection sends `Reject` and closes.

use std::{
	any::{Any, TypeId},
	cell::{Cell, RefCell},
	collections::HashMap,
	fmt,
	ops::Deref,
	panic::AssertUnwindSafe,
	sync::{
		Arc, Mutex, OnceLock, Weak,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	time::Duration,
};

use futures_util::FutureExt;

use cotter_codec::{Error as CodecError, Handles, Result as CodecResult, from_bytes, to_bytes};

use tokio::{
	io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split},
	sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
	task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::{
	BoxFuture, CallError, CallReply, CallStatus, Caller, Encoder, Fault, Limits, Object, PeerEof,
	PromisedReply, Proxy, RawStream, Reply, SentCall, StreamDecoder,
	call::ResponseFuture,
	cap::{CapInner, ImportCleanup, ReleaseOnDrop, RemoteCap},
	error::restart_hint,
	peer_eof::CURRENT_PEER_EOF,
	stream::{RemoteQueue, StreamReply, StreamStep},
	wire::{
		self, Call, CallTarget, Envelope, Frame, Hello, Outcome, PromisedAnswer, PromisedOp, Reject,
		Return, StreamCredit, StreamEnd, StreamItem, StreamStart, Welcome, WireError,
	},
};

enum RequestKind {
	Unary,
	StreamStart,
}

struct SentRequest {
	status: Option<Arc<CallStatus>>,
	grants: Vec<u64>,
	ack: OwnedSemaphorePermit,
	permit: Option<OwnedSemaphorePermit>,
	waiter: Option<oneshot::Sender<Result<CallReply, CallError>>>,
	kind: RequestKind,
}

type SentRequests = Arc<Mutex<HashMap<u64, SentRequest>>>;
type Requests = Arc<Mutex<HashMap<u64, CancellationToken>>>;
type OutboundStreams = Arc<Mutex<HashMap<u64, OutboundStream>>>;
type InboundStreams = Arc<Mutex<HashMap<u64, Arc<InboundStream>>>>;
type Questions = Arc<Mutex<QuestionTable>>;

struct QuestionTable {
	entries: HashMap<u64, Question>,
	retained: usize,
}

enum Question {
	Pending {
		waiters: Vec<PromisedWaiter>,
		finished: bool,
	},
	Done {
		reply: Result<Arc<PromisedReply>, RequestFailure>,
	},
}

/// Why a promised target failed to resolve, and how its own caller must decode the failure.
#[derive(Clone)]
enum RequestFailure {
	Direct(Fault),
	/// The original application fault of a parent call. The wire carries it once in
	/// `Outcome::Dependency`; the receiving client wraps it locally.
	Dependency(Fault),
}

impl RequestFailure {
	/// Converts a parent failure into the form delivered to a promised dependent.
	fn for_dependent(&self) -> Self {
		match self {
			Self::Direct(fault) if fault.kind == crate::FaultKind::Application => {
				Self::Dependency(fault.clone())
			}
			Self::Direct(fault) => Self::Direct(fault.clone()),
			Self::Dependency(fault) => Self::Dependency(fault.clone()),
		}
	}

	fn into_outcome(self) -> Outcome {
		match self {
			Self::Direct(fault) => Outcome::Err(fault),
			Self::Dependency(fault) => Outcome::Dependency(fault),
		}
	}
}

impl From<Fault> for RequestFailure {
	fn from(fault: Fault) -> Self {
		if fault.kind == crate::FaultKind::Dependency {
			if let Some(cause) = fault.dependency_cause() {
				return Self::Dependency(cause);
			}
		}
		Self::Direct(fault)
	}
}

struct PromisedWaiter {
	request: u64,
	path: Vec<PromisedOp>,
	tx: oneshot::Sender<Result<Arc<Object>, RequestFailure>>,
}

struct OutboundStream {
	queue: Arc<RemoteQueue>,
	decoder: StreamDecoder,
	start: Option<oneshot::Sender<Result<u32, Fault>>>,
}

struct InboundStream {
	window: u32,
	credits: Mutex<u32>,
	credit_notify: Notify,
}

/// The handle the served object is exported under.
const ROOT_HANDLE: u64 = 1;

/// Whether a clean close drains in-flight handlers or fails pending calls.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
	Client,
	Server,
}

/// One queued encoded frame and the count/byte slots it holds until it is on the wire.
struct Outgoing {
	bytes: Vec<u8>,
	_slot: Option<OwnedSemaphorePermit>,
	_bytes: Option<OwnedSemaphorePermit>,
	_control: Option<OwnedSemaphorePermit>,
}

/// One object exported to the peer under a handle, plus the peer's references to it.
struct Export {
	object: Arc<Object>,
	refs: u32,
}

thread_local! {
	/// Handles granted by the encode running on this thread, one frame per nested encode.
	///
	/// Encodes are synchronous and never nested across connections, so a per-thread stack is
	/// enough to roll back a failed encode.
	static GRANTED: RefCell<Vec<Vec<u64>>> = const { RefCell::new(Vec::new()) };

	/// Whether each nested encode running on this thread refused a value it cannot represent.
	static REFUSALS: RefCell<Vec<bool>> = const { RefCell::new(Vec::new()) };

	/// The refusal of the encode that just rolled back, read by the caller's error mapping.
	static LAST_REFUSAL: Cell<bool> = const { Cell::new(false) };

}

/// Capability context scoped to one encoded or decoded message.
///
/// It tracks the exports granted by this message and the imports it consumed so abandoned or
/// partially decoded messages can withdraw or release exactly the remaining references.
#[derive(Clone, Copy)]
enum ResultCleanup {
	BestEffort,
	Control,
}

struct MessageHandles {
	endpoint: Arc<Endpoint>,
	pending: Mutex<Vec<Vec<u64>>>,
	committed: Mutex<Vec<u64>>,
	/// Declared grant references not yet imported by this message's decoder.
	remaining_grants: Mutex<HashMap<u64, usize>>,
	/// Call parameters return unclaimed grants in `Return::unused_grants`; results and stream
	/// items release whatever the decoder did not import.
	return_unused: bool,
	refused: AtomicBool,
	cleanup: ResultCleanup,
	import_cleanup: Option<Arc<ImportCleanup>>,
}

impl MessageHandles {
	fn new(endpoint: Arc<Endpoint>) -> Self {
		Self {
			endpoint,
			pending: Mutex::new(Vec::new()),
			committed: Mutex::new(Vec::new()),
			remaining_grants: Mutex::new(HashMap::new()),
			return_unused: false,
			refused: AtomicBool::new(false),
			cleanup: ResultCleanup::BestEffort,
			import_cleanup: None,
		}
	}

	fn for_call_grants(endpoint: Arc<Endpoint>, grants: Vec<u64>) -> Self {
		let mut handles = Self::new(endpoint);
		handles.return_unused = true;
		handles.import_cleanup = Some(ImportCleanup::new());
		handles.fill_grants(grants);
		handles
	}

	fn fill_grants(&self, grants: Vec<u64>) {
		let mut remaining = self.remaining_grants.lock().unwrap();
		for handle in grants {
			*remaining.entry(handle).or_insert(0) += 1;
		}
	}

	#[cfg(test)]
	fn for_result(endpoint: Arc<Endpoint>, grants: Vec<u64>) -> Self {
		Self::for_result_with(endpoint, grants, ResultCleanup::BestEffort)
	}

	fn for_cleanup_result(
		endpoint: Arc<Endpoint>,
		grants: Vec<u64>,
		import_cleanup: Arc<ImportCleanup>,
	) -> Self {
		let mut handles = Self::for_result_with(endpoint, grants, ResultCleanup::Control);
		handles.import_cleanup = Some(import_cleanup);
		handles
	}

	fn for_result_with(endpoint: Arc<Endpoint>, grants: Vec<u64>, cleanup: ResultCleanup) -> Self {
		let mut handles = Self::new(endpoint);
		handles.cleanup = cleanup;
		handles.fill_grants(grants);
		handles
	}

	fn take_grants(&self) -> Vec<u64> {
		std::mem::take(&mut *self.committed.lock().unwrap())
	}

	fn unused_grants(&self, grants: &[u64]) -> Vec<u64> {
		let mut remaining = self.remaining_grants.lock().unwrap();
		let mut unused = Vec::new();
		for grant in grants {
			if let Some(count) = remaining.get_mut(grant) {
				if *count > 0 {
					*count -= 1;
					unused.push(*grant);
				}
			}
		}
		unused
	}
}

impl Drop for MessageHandles {
	fn drop(&mut self) {
		let pending = std::mem::take(&mut *self.pending.lock().unwrap());
		for frame in pending {
			for handle in frame {
				self.endpoint.release(handle);
			}
		}
		for handle in std::mem::take(&mut *self.committed.lock().unwrap()) {
			self.endpoint.release(handle);
		}
		if !self.return_unused {
			let remaining = std::mem::take(&mut *self.remaining_grants.lock().unwrap());
			for (handle, count) in remaining {
				for _ in 0..count {
					match self.cleanup {
						ResultCleanup::BestEffort => self.endpoint.try_write(Envelope {
							frame: Frame::Release(handle),
						}),
						ResultCleanup::Control => self.endpoint.try_write_control(Envelope {
							frame: Frame::Release(handle),
						}),
					}
				}
			}
		}
	}
}

impl Handles for MessageHandles {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> CodecResult<u64> {
		let Some(capability) = value.downcast_ref::<CapInner>() else {
			return Err(CodecError::failed("expected a capability".to_owned()));
		};
		let handle = match capability {
			CapInner::Local(object) => self.endpoint.export(object),
			CapInner::Remote(_) => {
				self.refused.store(true, Ordering::Relaxed);
				return Err(CodecError::failed(
					"a capability received from the peer cannot be sent back".to_owned(),
				));
			}
			CapInner::Promised(_) => {
				self.refused.store(true, Ordering::Relaxed);
				return Err(CodecError::failed(
					"a promised capability cannot be sent before it resolves".to_owned(),
				));
			}
		};
		let mut pending = self.pending.lock().unwrap();
		if let Some(frame) = pending.last_mut() {
			frame.push(handle);
		} else {
			self.committed.lock().unwrap().push(handle);
		}
		Ok(handle)
	}

	fn take(&self, handle: u64, expect: TypeId) -> CodecResult<Box<dyn Any + Send + Sync>> {
		if expect != TypeId::of::<CapInner>() {
			return Err(CodecError::failed("capability handle has the wrong type".to_owned()));
		}
		{
			let mut remaining = self.remaining_grants.lock().unwrap();
			let Some(count) = remaining.get_mut(&handle) else {
				return Err(CodecError::failed(format!(
					"capability handle {handle} was not granted by this message"
				)));
			};
			if *count <= 1 {
				remaining.remove(&handle);
			} else {
				*count -= 1;
			}
		}
		let value = self.endpoint.import(handle, self.import_cleanup.clone());
		Ok(Box::new(value))
	}

	fn begin_encode(&self) {
		self.pending.lock().unwrap().push(Vec::new());
	}

	fn commit_encode(&self) {
		let frame = self.pending.lock().unwrap().pop().unwrap_or_default();
		self.committed.lock().unwrap().extend(frame);
	}

	fn rollback_encode(&self) {
		let frame = self.pending.lock().unwrap().pop().unwrap_or_default();
		for handle in frame {
			self.endpoint.release(handle);
		}
	}

	fn refuse(&self) {
		self.refused.store(true, Ordering::Relaxed);
	}

	fn take_refusal(&self) -> bool {
		self.refused.swap(false, Ordering::Relaxed)
	}

	fn handoff_imports(&self) {
		if let Some(cleanup) = &self.import_cleanup {
			cleanup.handoff();
		}
	}
}

/// One end of a connection: both halves of the protocol, for either role.
pub(crate) struct Endpoint {
	role: Role,
	/// Set when the connection stops, waking slot waiters and pending calls.
	state: watch::Sender<Option<Fault>>,
	peer_eof: PeerEof,
	/// Cancelled only for an explicit graceful shutdown, ending active stream pumps with a
	/// terminal shutdown fault instead of waiting for the drain deadline.
	stream_shutdown: CancellationToken,
	/// The writer's own failure, which outranks the reader's stop reason.
	fault: Mutex<Option<Fault>>,
	/// Set when a fatal local failure means an in-progress writer must be aborted, not awaited.
	abort_writer: AtomicBool,
	/// Taken out to let the writer drain and exit.
	writer: Mutex<Option<mpsc::UnboundedSender<Outgoing>>>,
	queue: Arc<Semaphore>,
	queue_bytes: Arc<Semaphore>,
	inbound_permits: Arc<Semaphore>,
	outbound_permits: Arc<Semaphore>,
	sent_requests: SentRequests,
	acknowledgements: Arc<Semaphore>,
	requests: Requests,
	/// Streams this endpoint initiated and is consuming.
	outbound_streams: OutboundStreams,
	/// Streams this endpoint is serving to the peer.
	inbound_streams: InboundStreams,
	exports: Mutex<HashMap<u64, Export>>,
	questions: Questions,
	/// Bounds promised calls that are waiting for an earlier answer before dispatch.
	promised: Arc<Semaphore>,
	/// Bounds accepted inbound calls that are waiting for an execution slot.
	pending_calls: Arc<Semaphore>,
	/// Bounds control frames that must not be dropped under data backpressure.
	control: Arc<Semaphore>,
	control_bytes: Arc<Semaphore>,
	next_handle: AtomicU64,
	next_request: Arc<AtomicU64>,
	/// Wakes the idle timer when a frame is queued, for either direction.
	activity: tokio::sync::Notify,
	/// The runtime driving this connection, used to schedule background drains off-runtime.
	runtime: Option<tokio::runtime::Handle>,
	limits: Limits,
	me: OnceLock<Weak<Endpoint>>,
}

impl Endpoint {
	fn new(role: Role, writer: mpsc::UnboundedSender<Outgoing>, limits: Limits) -> Arc<Self> {
		Self::new_with_counter(role, writer, limits, Arc::new(AtomicU64::new(0)))
	}

	fn new_with_counter(
		role: Role,
		writer: mpsc::UnboundedSender<Outgoing>,
		limits: Limits,
		next_request: Arc<AtomicU64>,
	) -> Arc<Self> {
		let (state, _) = watch::channel(None);
		let endpoint = Arc::new(Self {
			role,
			state,
			peer_eof: PeerEof::new(),
			stream_shutdown: CancellationToken::new(),
			fault: Mutex::new(None),
			abort_writer: AtomicBool::new(false),
			writer: Mutex::new(Some(writer)),
			queue: Arc::new(Semaphore::new(limits.queued)),
			queue_bytes: Arc::new(Semaphore::new(limits.queued_bytes)),
			inbound_permits: Arc::new(Semaphore::new(limits.in_flight)),
			outbound_permits: Arc::new(Semaphore::new(limits.in_flight)),
			sent_requests: Arc::new(Mutex::new(HashMap::new())),
			acknowledgements: Arc::new(Semaphore::new(limits.unacknowledged_calls)),
			requests: Arc::new(Mutex::new(HashMap::new())),
			outbound_streams: Arc::new(Mutex::new(HashMap::new())),
			inbound_streams: Arc::new(Mutex::new(HashMap::new())),
			exports: Mutex::new(HashMap::new()),
			questions: Arc::new(Mutex::new(QuestionTable {
				entries: HashMap::new(),
				retained: 0,
			})),
			promised: Arc::new(Semaphore::new(limits.pending_questions)),
			pending_calls: Arc::new(Semaphore::new(limits.pending_calls)),
			control: Arc::new(Semaphore::new(limits.queued.saturating_add(limits.retained_answers))),
			control_bytes: Arc::new(Semaphore::new(limits.queued_control_bytes)),
			next_handle: AtomicU64::new(ROOT_HANDLE + 1),
			next_request,
			activity: tokio::sync::Notify::new(),
			runtime: tokio::runtime::Handle::try_current().ok(),
			limits,
			me: OnceLock::new(),
		});
		let _ = endpoint.me.set(Arc::downgrade(&endpoint));
		endpoint
	}

	fn is_closed(&self) -> bool {
		self.state.borrow().is_some()
	}

	/// Whether either direction still has a call awaiting its Return.
	fn has_active_calls(&self) -> bool {
		!self.sent_requests.lock().unwrap().is_empty()
			|| !self.requests.lock().unwrap().is_empty()
			|| !self.outbound_streams.lock().unwrap().is_empty()
	}

	fn closed_fault(&self) -> Fault {
		self.state.borrow().clone().unwrap_or_else(|| Fault::disconnected("the connection closed"))
	}

	fn record_fault(&self, fault: Fault) {
		*self.fault.lock().unwrap() = Some(fault.clone());
		self.state.send_replace(Some(fault));
	}

	fn recorded_fault(&self) -> Option<Fault> {
		self.fault.lock().unwrap().clone()
	}

	fn fail(&self, fault: Fault) {
		// A terminal connection may still drop exports whose cleanup sends `Finish` or
		// `Release`. Those late frames cannot be delivered and must not replace an existing
		// shutdown result or recorded cause.
		if self.is_closed() {
			return;
		}
		self.abort_writer.store(true, Ordering::SeqCst);
		self.record_fault(fault.clone());
		self.stop();
	}

	fn abort_writer_requested(&self) -> bool {
		self.abort_writer.load(Ordering::SeqCst)
	}

	fn encode(&self, envelope: &Envelope) -> Result<Vec<u8>, Fault> {
		match wire::encode_frame(envelope, self.limits.frame) {
			Ok(bytes) => {
				if bytes.len() > self.limits.queued_bytes {
					let fault = Fault::internal(format!(
						"outgoing frame is {} bytes, queue budget is {}",
						bytes.len(),
						self.limits.queued_bytes
					));
					self.fail(fault.clone());
					Err(fault)
				} else {
					Ok(bytes)
				}
			}
			Err(error) => {
				let fault = error.into_fault();
				self.fail(fault.clone());
				Err(fault)
			}
		}
	}

	fn byte_permits(bytes: usize) -> Result<u32, Fault> {
		u32::try_from(bytes)
			.map_err(|_| Fault::internal("outgoing frame exceeds the queue byte budget"))
	}

	async fn acquire_bytes(
		&self,
		state: &mut watch::Receiver<Option<Fault>>,
		bytes: usize,
	) -> Result<OwnedSemaphorePermit, Fault> {
		let permits = Self::byte_permits(bytes)?;
		tokio::select! {
			biased;
			_ = state.changed() => Err(Fault::disconnected("the connection closed")),
			permit = self.queue_bytes.clone().acquire_many_owned(permits) => match permit {
				Ok(permit) => Ok(permit),
				Err(_) => Err(Fault::disconnected("the connection closed")),
			},
		}
	}

	/// Queues one envelope once its count and byte slots are free.
	pub(crate) async fn write(&self, envelope: Envelope) -> Result<(), Fault> {
		let bytes = self.encode(&envelope)?;
		let outgoing = self.prepare_write(bytes).await?;
		self.send(outgoing)
	}

	async fn prepare_write(&self, bytes: Vec<u8>) -> Result<Outgoing, Fault> {
		let mut state = self.state.subscribe();
		if state.borrow().is_some() {
			return Err(Fault::disconnected("the connection closed"));
		}
		let slot = tokio::select! {
			biased;
			_ = state.changed() => {
				return Err(Fault::disconnected("the connection closed"));
			}
			slot = self.queue.clone().acquire_owned() => match slot {
				Ok(slot) => slot,
				Err(_) => return Err(Fault::disconnected("the connection closed")),
			},
		};
		if state.borrow().is_some() {
			return Err(Fault::disconnected("the connection closed"));
		}
		let byte_slot = self.acquire_bytes(&mut state, bytes.len()).await?;
		if state.borrow().is_some() {
			return Err(Fault::disconnected("the connection closed"));
		}
		Ok(Outgoing {
			bytes,
			_slot: Some(slot),
			_bytes: Some(byte_slot),
			_control: None,
		})
	}

	/// Queues an envelope and, when requested, retires its request reservation atomically with
	/// queuing. Admission uses the same `requests` lock, so a peer cannot reuse an ID after reading
	/// the queued frame but before the handler removes its reservation.
	async fn write_and_retire(&self, envelope: Envelope, retire: Option<u64>) -> Result<(), Fault> {
		let bytes = self.encode(&envelope)?;
		let outgoing = self.prepare_write(bytes).await?;
		if let Some(request) = retire {
			// Keep lock order `requests` -> `inbound_streams`. Removing both under the admission
			// lock ensures a peer reusing the ID after the terminal frame cannot observe or lose
			// the previous stream registration.
			let mut requests = self.requests.lock().unwrap();
			let result = self.send(outgoing);
			if result.is_ok() {
				requests.remove(&request);
				self.inbound_streams.lock().unwrap().remove(&request);
			}
			result
		} else {
			self.send(outgoing)
		}
	}

	/// Queues one envelope only if a write slot and byte budget are free; used from `Drop`.
	fn try_write(&self, envelope: Envelope) {
		let bytes = match wire::encode_frame(&envelope, self.limits.frame) {
			Ok(bytes) => bytes,
			Err(error) => {
				self.fail(error.into_fault());
				return;
			}
		};
		if bytes.len() > self.limits.queued_bytes {
			return;
		}
		let Ok(permits) = Self::byte_permits(bytes.len()) else {
			return;
		};
		if let Ok(slot) = self.queue.clone().try_acquire_owned() {
			if let Ok(byte_slot) = self.queue_bytes.clone().try_acquire_many_owned(permits) {
				let _ = self.send(Outgoing {
					bytes,
					_slot: Some(slot),
					_bytes: Some(byte_slot),
					_control: None,
				});
			}
		}
	}

	fn try_write_control(&self, envelope: Envelope) {
		let _ = self.try_write_control_and_retire(envelope, None);
	}

	/// Queues a required control frame without waiting for writer capacity. A control-budget
	/// overflow or encode failure closes the connection, matching other required control frames.
	fn try_write_control_and_retire(
		&self,
		envelope: Envelope,
		retire: Option<u64>,
	) -> Result<(), Fault> {
		if self.is_closed() {
			return Err(self.closed_fault());
		}
		let bytes = match wire::encode_frame(&envelope, self.limits.frame) {
			Ok(bytes) => bytes,
			Err(error) => {
				let fault = error.into_fault();
				self.fail(fault.clone());
				return Err(fault);
			}
		};
		if bytes.len() > self.limits.queued_control_bytes {
			let fault = Fault::resource_limit("control frame exceeds the control byte budget");
			self.fail(fault.clone());
			return Err(fault);
		}
		let Ok(control) = self.control.clone().try_acquire_owned() else {
			let fault = Fault::resource_limit("control frame backlog exceeded");
			self.fail(fault.clone());
			return Err(fault);
		};
		let permits = match Self::byte_permits(bytes.len()) {
			Ok(permits) => permits,
			Err(fault) => {
				self.fail(fault.clone());
				return Err(fault);
			}
		};
		let Ok(byte_slot) = self.control_bytes.clone().try_acquire_many_owned(permits) else {
			let fault = Fault::resource_limit("control frame byte budget exceeded");
			self.fail(fault.clone());
			return Err(fault);
		};
		if self.is_closed() {
			return Err(self.closed_fault());
		}
		let outgoing = Outgoing {
			bytes,
			_slot: None,
			_bytes: Some(byte_slot),
			_control: Some(control),
		};
		if let Some(request) = retire {
			// Keep lock order `requests` -> `inbound_streams`, matching write_and_retire.
			let result = {
				let mut requests = self.requests.lock().unwrap();
				let result = self.send(outgoing);
				if result.is_ok() {
					requests.remove(&request);
					self.inbound_streams.lock().unwrap().remove(&request);
				}
				result
			};
			if let Err(fault) = &result {
				if !self.is_closed() {
					self.fail(fault.clone());
				}
			}
			result
		} else {
			let result = self.send(outgoing);
			if let Err(fault) = &result {
				if !self.is_closed() {
					self.fail(fault.clone());
				}
			}
			result
		}
	}

	fn send(&self, outgoing: Outgoing) -> Result<(), Fault> {
		let writer = self.writer.lock().unwrap().clone();
		match writer {
			Some(writer) if writer.send(outgoing).is_ok() => {
				self.activity.notify_one();
				Ok(())
			}
			_ => Err(Fault::disconnected("the connection closed")),
		}
	}

	fn close_writer(&self) {
		let _ = self.writer.lock().unwrap().take();
	}

	/// Stops the connection: fails pending calls, wakes waiters, and closes the writer.
	fn stop(&self) {
		let fault = self.closed_fault();
		self.fail_sent_requests(fault.clone());
		self.fail_outbound_streams(fault.clone());
		self.state.send_replace(Some(fault));
		self.close_writer();
		self.clear_exports();
		self.requests.lock().unwrap().clear();
		self.clear_questions();
	}

	fn clear_questions(&self) {
		let entries = {
			let mut questions = self.questions.lock().unwrap();
			questions.retained = 0;
			std::mem::take(&mut questions.entries)
		};
		drop(entries);
	}

	fn clear_exports(&self) {
		let exports = std::mem::take(&mut *self.exports.lock().unwrap());
		drop(exports);
	}

	fn fail_sent_requests(&self, fault: Fault) {
		let entries: Vec<SentRequest> = {
			let mut sent = self.sent_requests.lock().unwrap();
			sent.drain().map(|(_, entry)| entry).collect()
		};
		for mut entry in entries {
			if let Some(status) = &entry.status {
				status.failure(fault.clone(), false);
			}
			if let Some(waiter) = entry.waiter.take() {
				let _ = waiter.send(Err(CallError {
					fault: fault.clone(),
					retained: false,
				}));
			}
			drop(entry.permit.take());
			for handle in entry.grants.drain(..) {
				self.release(handle);
			}
		}
	}

	// ---- exports ----

	fn export_root(&self, object: Arc<Object>) {
		self.exports.lock().unwrap().insert(
			ROOT_HANDLE,
			Export {
				object,
				refs: 1,
			},
		);
	}

	/// Exports `object`, reusing its handle when it is already exported, and grants one reference.
	fn export(&self, object: &Arc<Object>) -> u64 {
		let mut exports = self.exports.lock().unwrap();
		if let Some((handle, export)) =
			exports.iter_mut().find(|(_, export)| Arc::ptr_eq(&export.object, object))
		{
			export.refs += 1;
			return *handle;
		}
		let handle = self.next_handle.fetch_add(1, Ordering::Relaxed);
		exports.insert(
			handle,
			Export {
				object: object.clone(),
				refs: 1,
			},
		);
		handle
	}

	fn object(&self, handle: u64) -> Option<Arc<Object>> {
		self.exports.lock().unwrap().get(&handle).map(|export| export.object.clone())
	}

	/// Drops one reference; the last one detaches the object outside the table lock.
	fn release(&self, handle: u64) {
		let removed = {
			let mut exports = self.exports.lock().unwrap();
			let Some(export) = exports.get_mut(&handle) else {
				return;
			};
			if export.refs <= 1 {
				exports.remove(&handle)
			} else {
				export.refs -= 1;
				None
			}
		};
		drop(removed);
	}

	fn import(self: &Arc<Self>, handle: u64, cleanup: Option<Arc<ImportCleanup>>) -> CapInner {
		let release = ImportRelease {
			endpoint: self.clone(),
			handle,
			cleanup,
		};
		let proxy = Proxy::new(self.clone(), handle);
		CapInner::Remote(Arc::new(RemoteCap::new(proxy, Some(Arc::new(release)))))
	}

	fn release_unused(&self, grants: &[u64], unused: &[u64]) {
		let mut remaining: HashMap<u64, usize> = HashMap::new();
		for handle in grants {
			*remaining.entry(*handle).or_insert(0) += 1;
		}
		for handle in unused {
			if let Some(count) = remaining.get_mut(handle) {
				if *count > 0 {
					*count -= 1;
					self.release(*handle);
				}
			}
		}
	}

	/// Releases capability grants whose producer is a stream frame that no longer has a consumer.
	///
	/// Unlike ordinary best-effort releases, these use the bounded control budget so backpressure
	/// cannot silently leak an export; exhausting the budget closes the connection.
	fn release_control_grants(&self, grants: impl IntoIterator<Item = u64>) {
		for handle in grants {
			self.try_write_control(Envelope {
				frame: Frame::Release(handle),
			});
		}
	}

	fn fail_outbound_streams(&self, fault: Fault) {
		let entries: Vec<OutboundStream> = {
			let mut streams = self.outbound_streams.lock().unwrap();
			streams.drain().map(|(_, entry)| entry).collect()
		};
		for mut entry in entries {
			if let Some(start) = entry.start.take() {
				let _ = start.send(Err(fault.clone()));
			}
			entry.queue.finish(Some(fault.clone()));
		}
	}

	pub(crate) fn cancel_outbound_stream(&self, request: u64) {
		let removed = self.outbound_streams.lock().unwrap().remove(&request).is_some();
		if removed {
			self.try_write(Envelope {
				frame: Frame::Cancel(request),
			});
		}
	}

	fn end_outbound_stream(&self, request: u64, fault: Option<Fault>, cancel_peer: bool) {
		let entry = self.outbound_streams.lock().unwrap().remove(&request);
		if let Some(mut entry) = entry {
			if let Some(start) = entry.start.take() {
				let start_fault =
					fault.clone().unwrap_or_else(|| Fault::protocol("the stream ended before it started"));
				let _ = start.send(Err(start_fault));
			}
			entry.queue.finish(fault);
		}
		if cancel_peer {
			self.try_write(Envelope {
				frame: Frame::Cancel(request),
			});
		}
	}

	fn accept_stream_start(&self, request: u64, outcome: Outcome, result_grants: Vec<u64>) {
		self.release_control_grants(result_grants);
		let start = {
			let mut streams = self.outbound_streams.lock().unwrap();
			let Some(entry) = streams.get_mut(&request) else {
				return;
			};
			entry.start.take()
		};
		let Some(start) = start else {
			self.outbound_streams.lock().unwrap().remove(&request);
			return;
		};
		match outcome {
			Outcome::Ok(bytes) => {
				let descriptor = match from_bytes::<StreamStart>(&bytes) {
					Ok(descriptor) => descriptor,
					Err(error) => {
						let fault = Fault::decode_error(error.to_string());
						self.end_outbound_stream(request, Some(fault.clone()), true);
						let _ = start.send(Err(fault));
						return;
					}
				};
				if descriptor.window == 0 || descriptor.window > self.limits.stream_window {
					let fault = Fault::protocol(format!("invalid stream window {}", descriptor.window));
					self.end_outbound_stream(request, Some(fault.clone()), true);
					let _ = start.send(Err(fault));
					return;
				}
				let queue =
					self.outbound_streams.lock().unwrap().get(&request).map(|entry| entry.queue.clone());
				let Some(queue) = queue else {
					let _ = start.send(Err(Fault::disconnected("the connection closed")));
					return;
				};
				queue.start(descriptor.window);
				if start.send(Ok(descriptor.window)).is_err() {
					self.end_outbound_stream(
						request,
						Some(Fault::disconnected("the caller dropped the stream")),
						true,
					);
				}
			}
			Outcome::Err(fault) => {
				self.outbound_streams.lock().unwrap().remove(&request);
				let _ = start.send(Err(fault));
			}
			Outcome::Dependency(fault) => {
				self.outbound_streams.lock().unwrap().remove(&request);
				let _ = start.send(Err(Fault::dependency(fault)));
			}
		}
	}

	fn accept_stream_item(
		self: &Arc<Self>,
		request: u64,
		bytes: Vec<u8>,
		grants: Vec<u64>,
	) -> Option<Fault> {
		let target = {
			let streams = self.outbound_streams.lock().unwrap();
			streams.get(&request).map(|entry| (entry.queue.clone(), entry.decoder.clone()))
		};
		let Some((queue, decoder)) = target else {
			self.release_control_grants(grants);
			return None;
		};
		let cleanup = ImportCleanup::new();
		let handles =
			Arc::new(MessageHandles::for_cleanup_result(self.clone(), grants, cleanup.clone()));
		let result = decoder(&bytes, handles.as_ref());
		drop(handles);
		match result {
			Ok(value) => {
				let handoff: Box<dyn FnOnce() + Send> = Box::new(move || cleanup.handoff());
				queue.push_with_handoff(value, handoff).err()
			}
			Err(fault) => {
				self.end_outbound_stream(request, Some(fault), true);
				None
			}
		}
	}

	async fn pump_stream(
		self: &Arc<Self>,
		request: u64,
		mut stream: StreamReply,
		state: Arc<InboundStream>,
		token: CancellationToken,
	) {
		let terminal: Option<Fault> = 'pump: loop {
			loop {
				if token.is_cancelled() {
					return;
				}
				if self.stream_shutdown.is_cancelled() {
					break 'pump Some(Fault::shutdown());
				}
				let has_credit = {
					let mut credits = state.credits.lock().unwrap();
					if *credits > 0 {
						*credits -= 1;
						true
					} else {
						false
					}
				};
				if has_credit {
					break;
				}
				tokio::select! {
					biased;
					_ = token.cancelled() => return,
					_ = self.stream_shutdown.cancelled() => break 'pump Some(Fault::shutdown()),
					_ = state.credit_notify.notified() => {}
				}
			}

			let handles = Arc::new(MessageHandles::new(self.clone()));
			let step = tokio::select! {
				biased;
				_ = token.cancelled() => return,
				_ = self.stream_shutdown.cancelled() => break 'pump Some(Fault::shutdown()),
				step = AssertUnwindSafe(stream.next(handles.as_ref())).catch_unwind() => step,
			};
			let step = match step {
				Ok(step) => step,
				Err(_) => StreamStep::End(Some(Fault::internal("stream item encode panicked"))),
			};
			match step {
				StreamStep::Item {
					bytes,
				} => {
					let grants = handles.take_grants();
					drop(handles);
					let envelope = Envelope {
						frame: Frame::StreamItem(StreamItem {
							request,
							item: bytes,
							grants,
						}),
					};
					if self.write(envelope).await.is_err() {
						return;
					}
				}
				StreamStep::End(fault) => {
					drop(handles);
					break 'pump fault;
				}
			}
		};
		let (fault, dependency) = match terminal.map(RequestFailure::from) {
			Some(RequestFailure::Direct(fault)) => (Some(fault), false),
			Some(RequestFailure::Dependency(fault)) => (Some(fault), true),
			None => (None, false),
		};
		let envelope = Envelope {
			frame: Frame::StreamEnd(StreamEnd {
				request,
				fault,
				dependency,
			}),
		};
		let _ = self.write_and_retire(envelope, Some(request)).await;
	}

	// ---- reading ----

	async fn run<IO>(
		self: Arc<Self>,
		mut reader: ReadHalf<IO>,
		shutdown: Option<CancellationToken>,
	) -> Result<(), Fault>
	where
		IO: AsyncRead + Unpin,
	{
		let mut tasks: JoinSet<()> = JoinSet::new();
		let mut state = self.state.subscribe();
		let mut shutting_down = false;
		let outcome = if state.borrow().is_some() {
			// The connection stopped before this reader subscribed; `changed` would never fire.
			Err(self.closed_fault())
		} else {
			loop {
				let frame = {
					let read = wire::read_frame_with(&mut reader, self.limits.frame);
					tokio::pin!(read);
					loop {
						let idle = self.limits.idle;
						let shutdown_future = async {
							match &shutdown {
								Some(token) => token.cancelled().await,
								None => std::future::pending::<()>().await,
							}
						};
						tokio::pin!(shutdown_future);
						let idle_sleep = async {
							match idle {
								Some(duration) => tokio::time::sleep(duration).await,
								None => std::future::pending::<()>().await,
							}
						};
						tokio::pin!(idle_sleep);
						tokio::select! {
							biased;
							_ = state.changed() => break Err(self.closed_fault()),
							_ = &mut shutdown_future => {
								shutting_down = true;
								break Ok(None);
							}
							_ = self.activity.notified(), if idle.is_some() => {
								// Traffic in either direction restarts the idle clock; keep the same
								// in-progress read rather than canceling it.
								continue;
							}
							_ = &mut idle_sleep, if idle.is_some() => {
								if self.has_active_calls() {
									continue;
								}
								break Ok(None);
							}
							result = &mut read => {
								if matches!(&result, Ok(None)) {
									self.peer_eof.observe();
								}
								break result.map_err(WireError::into_fault);
							}
						}
					}
				};
				let envelope = match frame {
					Ok(Some(envelope)) => envelope,
					Ok(None) if self.role == Role::Server => break Ok(()),
					Ok(None) => break Err(Fault::disconnected("the connection closed")),
					Err(fault) => break Err(fault),
				};
				if let Some(fault) = self.handle_frame(envelope, &mut tasks).await {
					break Err(fault);
				}
			}
		};

		if shutting_down {
			self.stream_shutdown.cancel();
		}
		let stream_fault = outcome
			.as_ref()
			.err()
			.cloned()
			.unwrap_or_else(|| Fault::disconnected("the connection closed"));
		self.fail_outbound_streams(stream_fault);

		// A server drains in-flight handlers after a clean half-close so the peer still gets its
		// responses, bounded by the drain deadline; any failure aborts them. A client stops at once.
		if outcome.is_err() {
			tasks.abort_all();
		} else {
			let drained = tokio::time::timeout(self.limits.drain, async {
				while tasks.join_next().await.is_some() {}
			})
			.await;
			if drained.is_err() {
				tasks.abort_all();
			}
		}
		while tasks.join_next().await.is_some() {}

		let end = outcome
			.as_ref()
			.err()
			.cloned()
			.unwrap_or_else(|| Fault::disconnected("the connection closed"));
		self.clear_questions();
		self.requests.lock().unwrap().clear();
		self.fail_sent_requests(end.clone());
		self.state.send_replace(Some(end));
		self.close_writer();
		self.clear_exports();
		outcome
	}

	async fn handle_frame(
		self: &Arc<Self>,
		envelope: Envelope,
		tasks: &mut JoinSet<()>,
	) -> Option<Fault> {
		match envelope.frame {
			Frame::Call(call) => self.accept_call(call, tasks).await,
			Frame::Return(Return {
				request,
				outcome,
				result_grants,
				unused_grants,
				retained,
			}) => {
				let outcome = match outcome {
					Outcome::Dependency(fault) => Outcome::Err(Fault::dependency(fault)),
					other => other,
				};
				let entry = self.sent_requests.lock().unwrap().remove(&request);
				let Some(entry) = entry else {
					self.accept_stream_start(request, outcome, result_grants);
					return None;
				};
				let SentRequest {
					status,
					grants,
					ack,
					permit,
					waiter,
					kind,
				} = entry;
				// Reconcile the sent call's grants and acknowledgement slot before publishing the
				// parent outcome or releasing the execution permit. Otherwise a waiting call could
				// acquire the execution permit while this completed call still holds the last
				// acknowledgement slot and spuriously fail the healthy connection.
				self.release_unused(&grants, &unused_grants);
				drop(ack);
				match &outcome {
					Outcome::Ok(_) => {
						if let Some(status) = &status {
							status.success(retained);
						}
					}
					Outcome::Err(fault) => {
						if let Some(status) = &status {
							status.failure(fault.clone(), retained);
						}
					}
					Outcome::Dependency(_) => unreachable!("dependency outcomes were normalized above"),
				}
				match kind {
					RequestKind::Unary => {
						drop(permit);
						let waiter = waiter;
						match (outcome, waiter) {
							(Outcome::Ok(bytes), Some(waiter)) => {
								let cleanup = ImportCleanup::new();
								let handles = Arc::new(MessageHandles::for_cleanup_result(
									self.clone(),
									result_grants,
									cleanup.clone(),
								));
								let reply = CallReply::with_status_and_cleanup(bytes, handles, retained, cleanup);
								let _ = waiter.send(Ok(reply));
							}
							(Outcome::Ok(_), None) => {
								self.release_control_grants(result_grants);
							}
							(Outcome::Err(fault), Some(waiter)) => {
								self.release_control_grants(result_grants);
								let _ = waiter.send(Err(CallError {
									fault,
									retained,
								}));
							}
							(Outcome::Err(_), None) => {
								self.release_control_grants(result_grants);
							}
							(Outcome::Dependency(_), _) => {
								unreachable!("dependency outcomes were normalized above")
							}
						}
					}
					RequestKind::StreamStart => {
						// Free a failed stream's registration before the execution permit can wake
						// another start that would otherwise observe a transient stream limit.
						self.accept_stream_start(request, outcome, result_grants);
						drop(permit);
					}
				}
				None
			}
			Frame::Cancel(request) => {
				if let Some(token) = self.requests.lock().unwrap().get(&request) {
					token.cancel();
				}
				None
			}
			Frame::Finish(request) => {
				let removed = {
					let mut questions = self.questions.lock().unwrap();
					match questions.entries.get_mut(&request) {
						Some(Question::Pending {
							finished,
							..
						}) => {
							*finished = true;
							None
						}
						Some(Question::Done {
							..
						}) => {
							questions.retained = questions.retained.saturating_sub(1);
							questions.entries.remove(&request)
						}
						None => None,
					}
				};
				// Dropping a retained reply can drop a capability that re-enters the endpoint.
				drop(removed);
				None
			}
			Frame::Release(handle) => {
				self.release(handle);
				None
			}
			Frame::StreamItem(StreamItem {
				request,
				item,
				grants,
			}) => self.accept_stream_item(request, item, grants),
			Frame::StreamEnd(StreamEnd {
				request,
				fault,
				dependency,
			}) => {
				let fault = match (fault, dependency) {
					(Some(cause), true) => Some(Fault::dependency(cause)),
					(fault, _) => fault,
				};
				self.end_outbound_stream(request, fault, false);
				None
			}
			Frame::StreamCredit(StreamCredit {
				request,
				credits,
			}) => {
				let stream = self.inbound_streams.lock().unwrap().get(&request).cloned();
				if let Some(stream) = stream {
					if credits > 0 {
						let mut held = stream.credits.lock().unwrap();
						*held = held.saturating_add(credits).min(stream.window);
						drop(held);
						stream.credit_notify.notify_one();
					}
				}
				None
			}
			Frame::Reject(Reject {
				reason,
				running,
			}) => Some(Fault::protocol(format!(
				"the peer rejected the connection: {reason} (running: {running})"
			))),
			other => {
				// Anything else after the handshake is a protocol error: name it, then close.
				let reason = format!("unexpected {other:?} after the handshake");
				let rejection = Envelope {
					frame: Frame::Reject(Reject {
						reason: reason.clone(),
						running: true,
					}),
				};
				let _ = self.write(rejection).await;
				Some(Fault::protocol(reason))
			}
		}
	}

	fn reserve_request(&self, request: u64) -> Result<CancellationToken, Fault> {
		// Lock order is always requests -> questions. Both tables are checked before inserting so
		// a request id cannot overwrite a retained answer or race with question completion.
		let mut requests = self.requests.lock().unwrap();
		let mut questions = self.questions.lock().unwrap();
		if requests.contains_key(&request) || questions.entries.contains_key(&request) {
			return Err(Fault::protocol(format!("duplicate request id {request}")));
		}
		let token = CancellationToken::new();
		requests.insert(request, token.clone());
		questions.entries.insert(
			request,
			Question::Pending {
				waiters: Vec::new(),
				finished: false,
			},
		);
		Ok(token)
	}

	/// Reserves either an immediate execution permit or a bounded pending slot. The pending slot
	/// is consumed only when the call actually has to wait for execution.
	fn reserve_execution_admission(
		&self,
	) -> Result<(Option<OwnedSemaphorePermit>, Option<OwnedSemaphorePermit>), Fault> {
		if let Ok(permit) = self.inbound_permits.clone().try_acquire_owned() {
			return Ok((Some(permit), None));
		}
		if let Ok(admission) = self.pending_calls.clone().try_acquire_owned() {
			return Ok((None, Some(admission)));
		}
		// A handler may have released its permit between the two attempts.
		if let Ok(permit) = self.inbound_permits.clone().try_acquire_owned() {
			return Ok((Some(permit), None));
		}
		Err(Fault::resource_limit("pending inbound call limit reached"))
	}

	/// Waits for an inbound execution slot without blocking the connection reader.
	#[allow(clippy::too_many_arguments)]
	async fn admit_execution(
		self: &Arc<Self>,
		request: u64,
		token: &CancellationToken,
		detached: bool,
		grants: Vec<u64>,
		retain: bool,
		immediate: Option<OwnedSemaphorePermit>,
		admission: Option<OwnedSemaphorePermit>,
	) -> Option<OwnedSemaphorePermit> {
		enum Admission {
			Execute(OwnedSemaphorePermit),
			Fail(Fault),
		}
		let mut state = self.state.subscribe();
		let initial = state.borrow().clone();
		if let Some(fault) = initial {
			self.fail_request(request, fault, grants, retain).await;
			return None;
		}
		let outcome = if let Some(permit) = immediate {
			if token.is_cancelled() && !detached {
				Admission::Fail(Fault::cancelled())
			} else {
				Admission::Execute(permit)
			}
		} else {
			tokio::select! {
				biased;
				_ = state.changed() => Admission::Fail(self.closed_fault()),
				_ = token.cancelled(), if !detached => Admission::Fail(Fault::cancelled()),
				permit = self.inbound_permits.clone().acquire_owned() => match permit {
					Ok(permit) => Admission::Execute(permit),
					Err(_) => Admission::Fail(Fault::disconnected("the connection closed")),
				},
			}
		};
		let permit = match outcome {
			Admission::Execute(permit) => permit,
			Admission::Fail(fault) => {
				self.fail_request(request, fault, grants, retain).await;
				return None;
			}
		};
		let after = self.state.borrow().clone();
		if let Some(fault) = after {
			self.fail_request(request, fault, grants, retain).await;
			return None;
		}
		drop(admission);
		Some(permit)
	}

	async fn accept_call(self: &Arc<Self>, call: Call, tasks: &mut JoinSet<()>) -> Option<Fault> {
		let token = match self.reserve_request(call.request) {
			Ok(token) => token,
			Err(fault) => {
				let reason = fault.message.clone();
				let rejection = Envelope {
					frame: Frame::Reject(Reject {
						reason: reason.clone(),
						running: true,
					}),
				};
				if let Err(fatal) = self.try_write_control_and_retire(rejection, None) {
					return Some(fatal);
				}
				return Some(fault);
			}
		};

		let request = call.request;
		let interface = call.interface;
		let method = call.method;
		let params = call.params;
		let grants = call.grants;
		let retain = !call.stream;
		let caller_detached = call.detached;
		match call.target {
			CallTarget::Handle(handle) => {
				let Some(target) = self.object(handle) else {
					let fault = Fault::protocol(format!("unknown target handle {handle}"));
					if let Err(fatal) = self.fail_request_control(request, fault, grants, retain) {
						return Some(fatal);
					}
					return None;
				};
				let detached = target.detached(interface, method);
				let (immediate, admission) = match self.reserve_execution_admission() {
					Ok(admission) => admission,
					Err(fault) => {
						if let Err(fatal) = self.fail_request_control(request, fault, grants, retain) {
							return Some(fatal);
						}
						return None;
					}
				};
				let execute_grants = grants.clone();
				let endpoint = self.clone();
				tasks.spawn(async move {
					let Some(permit) = endpoint
						.admit_execution(request, &token, detached, grants, retain, immediate, admission)
						.await
					else {
						return;
					};
					endpoint
						.execute_call(
							request,
							target,
							interface,
							method,
							params,
							execute_grants,
							token,
							detached,
							permit,
							retain,
						)
						.await;
				});
			}
			CallTarget::Promised(promised) => {
				let admission = match self.promised.clone().try_acquire_owned() {
					Ok(admission) => admission,
					Err(_) => {
						let fault = Fault::resource_limit("pending promised call limit reached");
						if let Err(fatal) = self.fail_request_control(request, fault, grants, retain) {
							return Some(fatal);
						}
						return None;
					}
				};
				let (tx, rx) = oneshot::channel();
				if let Err(fault) = self.register_promised_waiter(&promised, request, tx) {
					let result = self.fail_request_control(request, fault, grants, retain);
					drop(admission);
					return result.err();
				}
				let endpoint = self.clone();
				tasks.spawn(async move {
					let registration = WaiterGuard::new(endpoint.clone(), promised.request, request);
					let resolved = if caller_detached {
						// The caller declared this method detached, so cancellation may be ignored if the
						// resolved target agrees. Wait for the target so its actual policy can decide.
						let result = match rx.await {
							Ok(result) => result,
							Err(_) => Err(RequestFailure::Direct(Fault::disconnected(
								"the promised target wait was cancelled",
							))),
						};
						registration.disarm();
						result
					} else {
						tokio::select! {
							biased;
							_ = token.cancelled() => {
								drop(registration);
								endpoint.fail_request(request, Fault::cancelled(), grants, retain).await;
								return;
							}
							result = rx => {
								registration.disarm();
								match result {
									Ok(result) => result,
									Err(_) => Err(RequestFailure::Direct(Fault::disconnected(
										"the promised target wait was cancelled",
									))),
								}
							},
						}
					};
					let target = match resolved {
						Ok(target) => target,
						Err(failure) => {
							endpoint.fail_request(request, failure, grants, retain).await;
							return;
						}
					};
					let detached = target.detached(interface, method);
					if token.is_cancelled() && !detached {
						endpoint.fail_request(request, Fault::cancelled(), grants, retain).await;
						return;
					}
					// The parent answer is resolved. Reserve execution or a waiting slot before releasing
					// the question slot; a failure to reserve keeps the question slot until its Return is
					// queued.
					let (immediate, pending) = match endpoint.reserve_execution_admission() {
						Ok(admission) => admission,
						Err(fault) => {
							endpoint.fail_request(request, fault, grants, retain).await;
							return;
						}
					};
					drop(admission);
					let execute_grants = grants.clone();
					let Some(permit) = endpoint
						.admit_execution(request, &token, detached, grants, retain, immediate, pending)
						.await
					else {
						return;
					};
					endpoint
						.execute_call(
							request,
							target,
							interface,
							method,
							params,
							execute_grants,
							token,
							detached,
							permit,
							retain,
						)
						.await;
				});
			}
		}
		None
	}

	fn register_promised_waiter(
		&self,
		promised: &PromisedAnswer,
		request: u64,
		tx: oneshot::Sender<Result<Arc<Object>, RequestFailure>>,
	) -> Result<(), Fault> {
		let mut table = self.questions.lock().unwrap();
		match table.entries.get_mut(&promised.request) {
			Some(Question::Pending {
				waiters,
				finished,
			}) => {
				if *finished {
					return Err(Fault::protocol(format!(
						"promised request {} was already finished",
						promised.request
					)));
				}
				waiters.push(PromisedWaiter {
					request,
					path: promised.path.clone(),
					tx,
				});
				Ok(())
			}
			Some(Question::Done {
				reply,
			}) => {
				let result = match reply {
					Ok(reply) => reply.resolve(&promised.path).map_err(RequestFailure::Direct),
					Err(failure) => Err(failure.for_dependent()),
				};
				let _ = tx.send(result);
				Ok(())
			}
			None => Err(Fault::promise_unavailable(format!(
				"promised request {} is no longer available",
				promised.request
			))),
		}
	}

	fn remove_waiter(&self, parent: u64, request: u64) {
		let mut table = self.questions.lock().unwrap();
		if let Some(Question::Pending {
			waiters,
			..
		}) = table.entries.get_mut(&parent)
		{
			waiters.retain(|waiter| waiter.request != request);
		}
	}

	fn complete_question(
		&self,
		request: u64,
		reply: Result<Arc<PromisedReply>, RequestFailure>,
		retain: bool,
	) -> bool {
		let waiters = {
			let mut table = self.questions.lock().unwrap();
			let Some(Question::Pending {
				waiters,
				finished,
			}) = table.entries.remove(&request)
			else {
				return false;
			};
			let keep = retain && !finished && table.retained < self.limits.retained_answers;
			if keep {
				table.entries.insert(
					request,
					Question::Done {
						reply: reply.clone(),
					},
				);
				table.retained += 1;
			}
			(waiters, keep)
		};
		for waiter in waiters.0 {
			let resolved = match &reply {
				Ok(reply) => reply.resolve(&waiter.path).map_err(RequestFailure::Direct),
				Err(failure) => Err(failure.for_dependent()),
			};
			let _ = waiter.tx.send(resolved);
		}
		waiters.1
	}

	async fn send_return(
		&self,
		request: u64,
		outcome: Outcome,
		result_grants: Vec<u64>,
		unused_grants: Vec<u64>,
		retained: bool,
		retire: bool,
	) {
		let _ = self
			.write_and_retire(
				Envelope {
					frame: Frame::Return(Return {
						request,
						outcome,
						result_grants,
						unused_grants,
						retained,
					}),
				},
				retire.then_some(request),
			)
			.await;
	}

	async fn fail_request(
		self: &Arc<Self>,
		request: u64,
		failure: impl Into<RequestFailure>,
		unused_grants: Vec<u64>,
		retain: bool,
	) {
		let failure: RequestFailure = failure.into();
		let retained = self.complete_question(request, Err(failure.clone()), retain);
		self
			.send_return(request, failure.into_outcome(), Vec::new(), unused_grants, retained, true)
			.await;
	}

	fn fail_request_control(
		self: &Arc<Self>,
		request: u64,
		failure: impl Into<RequestFailure>,
		unused_grants: Vec<u64>,
		retain: bool,
	) -> Result<(), Fault> {
		let failure: RequestFailure = failure.into();
		let retained = self.complete_question(request, Err(failure.clone()), retain);
		self.try_write_control_and_retire(
			Envelope {
				frame: Frame::Return(Return {
					request,
					outcome: failure.into_outcome(),
					result_grants: Vec::new(),
					unused_grants,
					retained,
				}),
			},
			Some(request),
		)
	}

	#[allow(clippy::too_many_arguments)]
	async fn execute_call(
		self: Arc<Self>,
		request: u64,
		target: Arc<Object>,
		interface: u64,
		method: u16,
		params: Vec<u8>,
		call_grants: Vec<u64>,
		token: CancellationToken,
		detached: bool,
		permit: OwnedSemaphorePermit,
		retain: bool,
	) {
		let handles = Arc::new(MessageHandles::for_call_grants(self.clone(), call_grants.clone()));
		let dispatch = CURRENT_PEER_EOF.scope(
			self.peer_eof.clone(),
			AssertUnwindSafe(target.dispatch(interface, method, &params, handles.as_ref()))
				.catch_unwind(),
		);
		let result = if detached {
			dispatch.await
		} else {
			tokio::select! {
				biased;
				result = dispatch => result,
				_ = token.cancelled() => Ok(Err(Fault::cancelled())),
			}
		};
		if matches!(&result, Ok(Ok(_))) {
			// Generated dispatch hands off right after decoding parameters; this also covers
			// custom parts that successfully complete their dispatch.
			handles.handoff_imports();
		}
		match result {
			Ok(Ok(Reply::Value(bytes))) => {
				let result_grants = handles.take_grants();
				let unused_grants = handles.unused_grants(&call_grants);
				drop(handles);
				let retained = self.complete_question(
					request,
					Err(RequestFailure::Direct(Fault::protocol("call result has no promised answers"))),
					false,
				);
				self
					.send_return(request, Outcome::Ok(bytes), result_grants, unused_grants, retained, true)
					.await;
			}
			Ok(Ok(Reply::Promised(reply))) => {
				let result_grants = handles.take_grants();
				let unused_grants = handles.unused_grants(&call_grants);
				drop(handles);
				let reply = Arc::new(reply);
				let retain_answer = retain && !result_grants.is_empty();
				let retained = self.complete_question(request, Ok(reply.clone()), retain_answer);
				self
					.send_return(
						request,
						Outcome::Ok(reply.bytes().to_vec()),
						result_grants,
						unused_grants,
						retained,
						true,
					)
					.await;
			}
			Ok(Ok(Reply::Stream(stream))) => {
				let unused_grants = handles.unused_grants(&call_grants);
				drop(handles);
				let mut guard = InboundStreamGuard::new(self.clone(), request, token.clone());
				self.complete_question(
					request,
					Err(RequestFailure::Direct(Fault::protocol(
						"a streaming result has no promised answers",
					))),
					false,
				);
				if token.is_cancelled() {
					self
						.send_return(
							request,
							Outcome::Err(Fault::cancelled()),
							Vec::new(),
							unused_grants,
							false,
							true,
						)
						.await;
					return;
				}
				if self.stream_shutdown.is_cancelled() {
					self
						.send_return(
							request,
							Outcome::Err(Fault::shutdown()),
							Vec::new(),
							unused_grants,
							false,
							true,
						)
						.await;
					return;
				}
				let window = stream.window();
				if window == 0 || window > self.limits.stream_window {
					let fault = Fault::internal(format!(
						"stream window {window} is outside 1..={}",
						self.limits.stream_window
					));
					self
						.send_return(request, Outcome::Err(fault), Vec::new(), unused_grants, false, true)
						.await;
					return;
				}
				let stream_state = Arc::new(InboundStream {
					window,
					credits: Mutex::new(window),
					credit_notify: Notify::new(),
				});
				let inserted = {
					let mut streams = self.inbound_streams.lock().unwrap();
					if streams.len() >= self.limits.streams {
						false
					} else {
						streams.insert(request, stream_state.clone());
						true
					}
				};
				if !inserted {
					let fault = Fault::internal("stream limit reached");
					self
						.send_return(request, Outcome::Err(fault), Vec::new(), unused_grants, false, true)
						.await;
					return;
				}
				guard.track_stream(stream_state.clone());
				let descriptor = match to_bytes(&StreamStart {
					window,
				}) {
					Ok(bytes) => bytes,
					Err(error) => {
						let fault = Fault::internal(format!("could not encode stream descriptor: {error}"));
						self
							.send_return(request, Outcome::Err(fault), Vec::new(), unused_grants, false, true)
							.await;
						return;
					}
				};
				self
					.send_return(request, Outcome::Ok(descriptor), Vec::new(), unused_grants, false, false)
					.await;
				drop(permit);
				let _ = self.pump_stream(request, stream, stream_state, token).await;
			}
			Ok(Err(fault)) => {
				let unused_grants = handles.unused_grants(&call_grants);
				drop(handles);
				let failure: RequestFailure = fault.into();
				let retained = self.complete_question(request, Err(failure.clone()), retain);
				self
					.send_return(request, failure.into_outcome(), Vec::new(), unused_grants, retained, true)
					.await;
			}
			Err(_) => {
				let failure = RequestFailure::Direct(Fault::internal("handler panicked"));
				let unused_grants = handles.unused_grants(&call_grants);
				drop(handles);
				let retained = self.complete_question(request, Err(failure.clone()), retain);
				self
					.send_return(request, failure.into_outcome(), Vec::new(), unused_grants, retained, true)
					.await;
			}
		}
	}
}

/// Removes a still-registered promised waiter if its task is cancelled or aborted.
struct WaiterGuard {
	endpoint: Arc<Endpoint>,
	parent: u64,
	request: u64,
	armed: bool,
}

impl WaiterGuard {
	fn new(endpoint: Arc<Endpoint>, parent: u64, request: u64) -> Self {
		Self {
			endpoint,
			parent,
			request,
			armed: true,
		}
	}

	fn disarm(mut self) {
		self.armed = false;
	}
}

impl Drop for WaiterGuard {
	fn drop(&mut self) {
		if self.armed {
			self.endpoint.remove_waiter(self.parent, self.request);
		}
	}
}

impl Handles for Endpoint {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> CodecResult<u64> {
		let Some(capability) = value.downcast_ref::<CapInner>() else {
			return Err(CodecError::failed("expected a capability".to_owned()));
		};
		let handle = match capability {
			CapInner::Local(object) => self.export(object),
			CapInner::Remote(_) => {
				self.refuse();
				return Err(CodecError::failed(
					"a capability received from the peer cannot be sent back".to_owned(),
				));
			}
			CapInner::Promised(_) => {
				self.refuse();
				return Err(CodecError::failed(
					"a promised capability cannot be sent before it resolves".to_owned(),
				));
			}
		};
		GRANTED.with(|frames| {
			if let Some(frame) = frames.borrow_mut().last_mut() {
				frame.push(handle);
			}
		});
		Ok(handle)
	}

	fn take(&self, handle: u64, expect: TypeId) -> CodecResult<Box<dyn Any + Send + Sync>> {
		if expect != TypeId::of::<CapInner>() {
			return Err(CodecError::failed("capability handle has the wrong type".to_owned()));
		}
		let Some(me) = self.me.get().and_then(Weak::upgrade) else {
			return Err(CodecError::failed("the connection closed".to_owned()));
		};
		Ok(Box::new(me.import(handle, None)))
	}

	fn begin_encode(&self) {
		LAST_REFUSAL.with(|refused| refused.set(false));
		REFUSALS.with(|frames| frames.borrow_mut().push(false));
		GRANTED.with(|frames| frames.borrow_mut().push(Vec::new()));
	}

	fn commit_encode(&self) {
		let _ = GRANTED.with(|frames| frames.borrow_mut().pop()).unwrap_or_default();
		REFUSALS.with(|frames| {
			frames.borrow_mut().pop();
		});
	}

	fn rollback_encode(&self) {
		let granted = GRANTED.with(|frames| frames.borrow_mut().pop()).unwrap_or_default();
		for handle in granted {
			self.release(handle);
		}
		let refused = REFUSALS.with(|frames| frames.borrow_mut().pop()).unwrap_or(false);
		if refused {
			LAST_REFUSAL.with(|last| last.set(true));
		}
	}

	fn refuse(&self) {
		REFUSALS.with(|frames| {
			if let Some(frame) = frames.borrow_mut().last_mut() {
				*frame = true;
			}
		});
	}

	fn take_refusal(&self) -> bool {
		LAST_REFUSAL.with(|last| last.replace(false))
	}
}

impl Caller for Endpoint {
	fn allocate_request(&self) -> u64 {
		self.next_request.fetch_add(1, Ordering::Relaxed)
	}

	fn finish_request(&self, request: u64) {
		self.try_write_control(Envelope {
			frame: Frame::Finish(request),
		});
	}

	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self.runtime.clone()
	}

	fn release_execution(&self, request: u64) {
		let permit =
			self.sent_requests.lock().unwrap().get_mut(&request).and_then(|entry| entry.permit.take());
		drop(permit);
	}

	fn handles(&self) -> &dyn Handles {
		self
	}

	fn send_call(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		status: Arc<CallStatus>,
		detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		if self.is_closed() {
			return Box::pin(async { Err(Fault::disconnected("the connection closed")) });
		}
		Box::pin(async move {
			let mut state = self.state.subscribe();
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let permit = tokio::select! {
				biased;
				_ = state.changed() => return Err(Fault::disconnected("the connection closed")),
				permit = self.outbound_permits.clone().acquire_owned() => match permit {
					Ok(permit) => permit,
					Err(_) => return Err(Fault::disconnected("the connection closed")),
				},
			};
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let slot = tokio::select! {
				biased;
				_ = state.changed() => return Err(Fault::disconnected("the connection closed")),
				slot = self.queue.clone().acquire_owned() => match slot {
					Ok(slot) => slot,
					Err(_) => return Err(Fault::disconnected("the connection closed")),
				},
			};
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let acknowledgement = match self.acknowledgements.clone().try_acquire_owned() {
				Ok(slot) => slot,
				Err(_) => {
					let fault = Fault::resource_limit("unacknowledged call limit reached");
					self.fail(fault.clone());
					return Err(fault);
				}
			};
			// Encode after backpressure and immediately before the send, so an abandoned call never
			// grants capability references that nobody will release.
			let handles = Arc::new(MessageHandles::new(self.clone()));
			let encoded = params(handles.as_ref());
			let bytes = match encoded {
				Ok(bytes) => bytes,
				Err(error) => return Err(crate::encode_fault(handles.as_ref(), error)),
			};
			let grants = handles.take_grants();
			drop(handles);
			let mut grant_guard = GrantGuard::new(self.clone(), grants.clone());
			let envelope = Envelope {
				frame: Frame::Call(Call {
					request,
					target,
					interface,
					method,
					params: bytes,
					grants,
					stream: false,
					detached,
				}),
			};
			let frame = self.encode(&envelope)?;
			let byte_slot = self.acquire_bytes(&mut state, frame.len()).await?;
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let grants = grant_guard.take();
			let (tx, rx) = oneshot::channel();
			self.sent_requests.lock().unwrap().insert(
				request,
				SentRequest {
					status: Some(status),
					grants,
					ack: acknowledgement,
					permit: Some(permit),
					waiter: Some(tx),
					kind: RequestKind::Unary,
				},
			);
			let mut guard = ResponseGuard {
				endpoint: self.clone(),
				request,
				sent: false,
				detached,
			};
			if let Err(fault) = self.send(Outgoing {
				bytes: frame,
				_slot: Some(slot),
				_bytes: Some(byte_slot),
				_control: None,
			}) {
				drop(guard);
				return Err(fault);
			}
			guard.sent = true;
			let endpoint = self.clone();
			let response = Box::pin(async move {
				let guard = guard;
				let result = tokio::select! {
					biased;
					result = rx => match result {
						Ok(result) => result,
						Err(_) => Err(CallError {
							fault: Fault::disconnected("the connection closed"),
							retained: false,
						}),
					},
					_ = state.changed() => Err(CallError {
						fault: endpoint.closed_fault(),
						retained: false,
					}),
				};
				drop(guard);
				result
			});
			Ok(SentCall {
				response: response as ResponseFuture,
				caller: self,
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
		decoder: StreamDecoder,
		parent_status: Option<Arc<CallStatus>>,
	) -> BoxFuture<'static, Result<RawStream, Fault>> {
		if self.is_closed() {
			return Box::pin(async { Err(Fault::disconnected("the connection closed")) });
		}
		Box::pin(async move {
			let resolution = parent_status.clone();
			let prepare = async {
				let mut state = self.state.subscribe();
				if state.borrow().is_some() {
					return Err(Fault::disconnected("the connection closed"));
				}
				let permit = tokio::select! {
					biased;
					_ = state.changed() => return Err(Fault::disconnected("the connection closed")),
					permit = self.outbound_permits.clone().acquire_owned() => match permit {
						Ok(permit) => permit,
						Err(_) => return Err(Fault::disconnected("the connection closed")),
					},
				};
				if state.borrow().is_some() {
					return Err(Fault::disconnected("the connection closed"));
				}
				let slot = tokio::select! {
					biased;
					_ = state.changed() => return Err(Fault::disconnected("the connection closed")),
					slot = self.queue.clone().acquire_owned() => match slot {
						Ok(slot) => slot,
						Err(_) => return Err(Fault::disconnected("the connection closed")),
					},
				};
				if state.borrow().is_some() {
					return Err(Fault::disconnected("the connection closed"));
				}
				let acknowledgement = match self.acknowledgements.clone().try_acquire_owned() {
					Ok(slot) => slot,
					Err(_) => {
						let fault = Fault::resource_limit("unacknowledged call limit reached");
						self.fail(fault.clone());
						return Err(fault);
					}
				};
				let handles = Arc::new(MessageHandles::new(self.clone()));
				let encoded = params(handles.as_ref());
				let bytes = match encoded {
					Ok(bytes) => bytes,
					Err(error) => return Err(crate::encode_fault(handles.as_ref(), error)),
				};
				let grants = handles.take_grants();
				drop(handles);
				let mut grant_guard = GrantGuard::new(self.clone(), grants.clone());
				let envelope = Envelope {
					frame: Frame::Call(Call {
						request,
						target,
						interface,
						method,
						params: bytes,
						grants,
						stream: true,
						detached: false,
					}),
				};
				let frame = self.encode(&envelope)?;
				let byte_slot = self.acquire_bytes(&mut state, frame.len()).await?;
				if state.borrow().is_some() {
					return Err(Fault::disconnected("the connection closed"));
				}
				let queue = Arc::new(RemoteQueue::new());
				let (start_tx, start_rx) = oneshot::channel();
				let grants = grant_guard.take();
				{
					let mut streams = self.outbound_streams.lock().unwrap();
					if streams.len() >= self.limits.streams {
						for handle in grants {
							self.release(handle);
						}
						return Err(Fault::internal("stream limit reached"));
					}
					streams.insert(
						request,
						OutboundStream {
							queue: queue.clone(),
							decoder,
							start: Some(start_tx),
						},
					);
				}
				self.sent_requests.lock().unwrap().insert(
					request,
					SentRequest {
						status: None,
						grants,
						ack: acknowledgement,
						permit: Some(permit),
						waiter: None,
						kind: RequestKind::StreamStart,
					},
				);
				let mut guard = OutboundStreamStartGuard {
					endpoint: self.clone(),
					request,
					sent: false,
					completed: false,
				};
				if let Err(fault) = self.send(Outgoing {
					bytes: frame,
					_slot: Some(slot),
					_bytes: Some(byte_slot),
					_control: None,
				}) {
					let entry = self.sent_requests.lock().unwrap().remove(&request);
					if let Some(mut entry) = entry {
						for handle in entry.grants.drain(..) {
							self.release(handle);
						}
					}
					drop(guard);
					return Err(fault);
				}
				guard.sent = true;
				Ok((queue, guard, start_rx, state))
			};
			// A promised stream may wait for resources before its call frame is queued. Monitor the
			// parent only during that preparation window; once the frame is queued the stream is
			// allowed to finish even if the parent completes later.
			let prepared = if let Some(parent_status) = parent_status {
				tokio::select! {
					biased;
					outcome = parent_status.wait_bad() => Err(
						outcome.bad_fault().expect("bad parent outcome has a fault"),
					),
					prepared = prepare => prepared,
				}
			} else {
				prepare.await
			};
			let (queue, mut guard, start_rx, mut state) = match prepared {
				Ok(prepared) => prepared,
				Err(fault) => {
					return Err(crate::call::resolve_stream_fault(fault, resolution.as_ref()).await);
				}
			};
			let result = tokio::select! {
				biased;
				result = start_rx => result.map_err(|_| Fault::disconnected("the connection closed")),
				_ = state.changed() => Err(Fault::disconnected("the connection closed")),
			};
			match result {
				Ok(Ok(window)) => {
					let _ = window;
					guard.completed = true;
					Ok(RawStream::new(request, self, queue))
				}
				Ok(Err(fault)) => {
					guard.completed = true;
					Err(crate::call::resolve_stream_fault(fault, resolution.as_ref()).await)
				}
				Err(fault) => Err(crate::call::resolve_stream_fault(fault, resolution.as_ref()).await),
			}
		})
	}
}

/// Removes a served stream's request and stream entries when its pump exits or is aborted.
struct InboundStreamGuard {
	endpoint: Arc<Endpoint>,
	request: u64,
	token: CancellationToken,
	stream: Option<Arc<InboundStream>>,
}

impl InboundStreamGuard {
	fn new(endpoint: Arc<Endpoint>, request: u64, token: CancellationToken) -> Self {
		Self {
			endpoint,
			request,
			token,
			stream: None,
		}
	}

	fn track_stream(&mut self, stream: Arc<InboundStream>) {
		self.stream = Some(stream);
	}
}

impl Drop for InboundStreamGuard {
	fn drop(&mut self) {
		// Remove only the entries owned by this call. A peer may reuse the request ID after a
		// terminal frame was queued, so a stale guard must not delete the replacement stream.
		let mut requests = self.endpoint.requests.lock().unwrap();
		if requests.get(&self.request).is_some_and(|current| *current == self.token) {
			requests.remove(&self.request);
		}
		let mut streams = self.endpoint.inbound_streams.lock().unwrap();
		if let Some(stream) = &self.stream {
			if streams.get(&self.request).is_some_and(|current| Arc::ptr_eq(current, stream)) {
				streams.remove(&self.request);
			}
		}
	}
}

/// Removes a stream registration if its start future is dropped before the stream is returned.
struct OutboundStreamStartGuard {
	endpoint: Arc<Endpoint>,
	request: u64,
	sent: bool,
	completed: bool,
}

impl Drop for OutboundStreamStartGuard {
	fn drop(&mut self) {
		if self.completed {
			return;
		}
		self.endpoint.outbound_streams.lock().unwrap().remove(&self.request);
		if self.sent {
			let permit = self
				.endpoint
				.sent_requests
				.lock()
				.unwrap()
				.get_mut(&self.request)
				.and_then(|entry| entry.permit.take());
			drop(permit);
			self.endpoint.try_write(Envelope {
				frame: Frame::Cancel(self.request),
			});
		}
	}
}

/// Releases exports granted while encoding parameters if the call is abandoned before queueing.
struct GrantGuard {
	endpoint: Arc<Endpoint>,
	grants: Option<Vec<u64>>,
}

impl GrantGuard {
	fn new(endpoint: Arc<Endpoint>, grants: Vec<u64>) -> Self {
		Self {
			endpoint,
			grants: Some(grants),
		}
	}

	fn take(&mut self) -> Vec<u64> {
		self.grants.take().unwrap_or_default()
	}
}

impl Drop for GrantGuard {
	fn drop(&mut self) {
		if let Some(grants) = self.grants.take() {
			for handle in grants {
				self.endpoint.release(handle);
			}
		}
	}
}

/// Keeps a sent call's grants until its Return, while allowing the response future to cancel.
struct ResponseGuard {
	endpoint: Arc<Endpoint>,
	request: u64,
	sent: bool,
	detached: bool,
}

impl Drop for ResponseGuard {
	fn drop(&mut self) {
		let (removed_entry, permit, cancel) = {
			let mut sent = self.endpoint.sent_requests.lock().unwrap();
			if self.sent {
				if let Some(entry) = sent.get_mut(&self.request) {
					let canceled = entry.waiter.take().is_some();
					(None, entry.permit.take(), canceled)
				} else {
					(None, None, false)
				}
			} else {
				(sent.remove(&self.request), None, false)
			}
		};
		if let Some(mut entry) = removed_entry {
			for handle in entry.grants.drain(..) {
				self.endpoint.release(handle);
			}
		}
		drop(permit);
		if cancel && !self.detached {
			self.endpoint.try_write(Envelope {
				frame: Frame::Cancel(self.request),
			});
		}
	}
}

/// Sends a `Release` for an imported handle when the last value referring to it drops.
struct ImportRelease {
	endpoint: Arc<Endpoint>,
	handle: u64,
	cleanup: Option<Arc<ImportCleanup>>,
}

impl ReleaseOnDrop for ImportRelease {
	fn release(&self) {
		let envelope = Envelope {
			frame: Frame::Release(self.handle),
		};
		if self.cleanup.as_ref().is_some_and(|cleanup| cleanup.is_bounded()) {
			self.endpoint.try_write_control(envelope);
		} else {
			self.endpoint.try_write(envelope);
		}
	}
}

/// The client half of one connection.
///
/// Objects it exports as capability parameters answer inbound Calls on this connection, and the
/// calls it makes travel the same way. The handshake and each frame write are bounded by the
/// configured deadlines (30s each by default; see [`Limits`]). At most 64 calls can be
/// outstanding at once; a later call waits for an earlier one to finish before its frame is
/// written, so a peer that stops responding blocks new calls until they are dropped. Dropping a
/// call frees its place and sends a best-effort `Cancel` once its frame was queued for the writer.
/// A `Reject` from the peer fails outstanding calls with a fault carrying its reason and stops
/// the reader.
pub struct ClientConnection {
	proxy: Proxy,
	endpoint: Arc<Endpoint>,
	tasks: Vec<JoinHandle<()>>,
}

impl ClientConnection {
	/// Connects, negotiates the prelude and handshake, and returns a client for the root object.
	pub async fn connect<IO>(io: IO, application: u64) -> Result<Self, Fault>
	where
		IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	{
		Self::connect_with(io, application, Limits::default()).await
	}

	/// Connects with explicit per-connection limits.
	pub async fn connect_with<IO>(io: IO, application: u64, limits: Limits) -> Result<Self, Fault>
	where
		IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	{
		Self::connect_with_counter(io, application, limits, Arc::new(AtomicU64::new(0))).await
	}

	/// Connects using a request-id counter shared with a lazy root link.
	#[doc(hidden)]
	pub async fn connect_with_counter<IO>(
		io: IO,
		application: u64,
		limits: Limits,
		next_request: Arc<AtomicU64>,
	) -> Result<Self, Fault>
	where
		IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	{
		limits.validate()?;
		let (mut reader, mut writer) = split(io);
		let root = match limits.handshake {
			Some(deadline) => tokio::time::timeout(
				deadline,
				handshake(&mut reader, &mut writer, application, limits.frame),
			)
			.await
			.map_err(|_| Fault::disconnected("handshake timed out"))?,
			None => handshake(&mut reader, &mut writer, application, limits.frame).await,
		}?;

		let (writer_tx, writer_rx) = mpsc::unbounded_channel();
		let endpoint = Endpoint::new_with_counter(Role::Client, writer_tx, limits, next_request);
		let writer_task = tokio::spawn(writer_loop(
			writer,
			writer_rx,
			Arc::downgrade(&endpoint),
			limits.frame,
			limits.write,
		));
		let reader_endpoint = endpoint.clone();
		let reader_task = tokio::spawn(async move {
			let _ = reader_endpoint.run(reader, None).await;
		});
		Ok(Self {
			proxy: Proxy::new(endpoint.clone(), root),
			endpoint,
			tasks: vec![reader_task, writer_task],
		})
	}

	/// The root proxy.
	pub fn proxy(&self) -> &Proxy {
		&self.proxy
	}

	/// A proxy for one exported handle without an import lease. Test support only.
	#[doc(hidden)]
	pub fn proxy_for(&self, handle: u64) -> Proxy {
		Proxy::new(self.endpoint.clone(), handle)
	}

	/// Whether the connection has closed and later calls will fail with `Disconnected`.
	pub fn is_closed(&self) -> bool {
		self.endpoint.is_closed()
	}

	/// The capability context used to encode parameters and decode results on this connection.
	pub fn handles(&self) -> &dyn Handles {
		self.endpoint.as_ref()
	}
}

impl fmt::Debug for ClientConnection {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("ClientConnection").field("proxy", &self.proxy).finish_non_exhaustive()
	}
}

impl Deref for ClientConnection {
	type Target = Proxy;

	fn deref(&self) -> &Self::Target {
		&self.proxy
	}
}

impl Drop for ClientConnection {
	fn drop(&mut self) {
		self.endpoint.stop();
		for task in &self.tasks {
			task.abort();
		}
	}
}

/// Serves one connection until the peer closes.
///
/// A reader or writer failure aborts in-flight dispatch tasks. A handler may be cancelled after
/// side effects. A `Cancel` for a Call waiting for an execution slot is read immediately and
/// prevents a non-detached handler from starting. `#[cotter(detached)]` handlers ignore
/// cancellation entirely. A Call that reuses an in-flight request id is a
/// protocol error: the server sends `Reject` and closes without answering it, aborting in-flight
/// calls. A clean half-close drains in-flight handlers so the peer can still receive responses.
///
/// The served object is exported at handle `1`. A result that carries a `Cap` exports its object
/// when the frame is encoded; the peer's `Release` drops one reference and the last one detaches
/// the object. A `Release` for an unknown handle is ignored, and a `Call` to an unknown handle
/// returns a `Protocol` fault. A peer `Reject` is fatal.
///
/// Calls a handler makes to a capability received from the peer go out over this connection, and
/// the peer answers them. Capabilities this connection exports are dispatched here the same way
/// as the served object. Returning a capability received from the peer is refused with
/// `ReExportUnsupported`.
///
/// The handshake is bounded by the configured handshake deadline, each frame write by the write
/// deadline, and a clean half-close drains in-flight handlers up to the drain deadline before
/// aborting them; see [`Limits`] and [`serve_with`]. Any frame other than `Call`, `Return`,
/// `Cancel`, `Release`, or `Reject` after the handshake sends `Reject` and closes with a
/// `Protocol` fault.
pub async fn serve<IO>(io: IO, object: Arc<Object>, application: u64) -> Result<(), Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	serve_with(io, object, application, Limits::default()).await
}

/// One accepted server connection whose handshake has completed.
///
/// The runtime uses [`accept_with`] when it wants to run work between the handshake and the call
/// loop (for example a `connected` lifecycle callback, or counting a successfully served
/// connection). [`serve`] and [`serve_with`] are the convenience wrappers.
pub struct ServerConnection<IO>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	reader: ReadHalf<IO>,
	endpoint: Arc<Endpoint>,
	writer_task: JoinHandle<()>,
}

/// Stops a server connection when its `run` future is cancelled before normal cleanup.
struct ServerRunGuard {
	endpoint: Arc<Endpoint>,
	writer_task: Option<JoinHandle<()>>,
	cleanup_endpoint: bool,
}

impl Drop for ServerRunGuard {
	fn drop(&mut self) {
		if self.cleanup_endpoint {
			self.endpoint.stop();
		}
		if let Some(task) = self.writer_task.take() {
			task.abort();
		}
	}
}

impl<IO> ServerConnection<IO>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	/// Whether the connection has already closed.
	pub fn is_closed(&self) -> bool {
		self.endpoint.is_closed()
	}

	/// The capability context for encoders that need this connection's tables.
	pub fn handles(&self) -> &dyn Handles {
		self.endpoint.as_ref()
	}

	/// Runs the connection until the peer closes, the connection fails, an idle deadline fires,
	/// or `shutdown` is cancelled. A clean close or cancellation drains in-flight handlers up to
	/// the configured drain deadline before closing.
	pub async fn run(self, shutdown: Option<CancellationToken>) -> Result<(), Fault> {
		let Self {
			reader,
			endpoint,
			writer_task,
		} = self;
		let mut guard = ServerRunGuard {
			endpoint: endpoint.clone(),
			writer_task: Some(writer_task),
			cleanup_endpoint: true,
		};
		let result = endpoint.clone().run(reader, shutdown).await;
		guard.cleanup_endpoint = false;
		if endpoint.abort_writer_requested() {
			if let Some(task) = guard.writer_task.take() {
				task.abort();
			}
		} else {
			if let Some(task) = &mut guard.writer_task {
				let _ = task.await;
			}
			guard.writer_task.take();
		}
		match endpoint.recorded_fault() {
			Some(fault) => Err(fault),
			None => result,
		}
	}
}

/// The response a server chooses after reading the client's `Hello`.
pub enum HandshakeResponse<T> {
	/// Accept the connection, exporting `object` at handle `1` under `application`.
	Accept {
		application: u64,
		object: Arc<Object>,
		tag: T,
	},
	/// Tell the client this daemon is retiring and close the connection.
	ShuttingDown,
	/// Send an incompatible-daemon rejection.
	Reject {
		reason: String,
		running: bool,
	},
}

/// A server connection accepted by [`accept_with_policy`], together with the caller's tag.
pub struct AcceptedConnection<IO, T>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	pub tag: T,
	pub connection: ServerConnection<IO>,
}

/// Accepts one server connection and decides how to answer from the peer's application fingerprint.
///
/// Returns `Ok(None)` when the policy chose [`HandshakeResponse::ShuttingDown`] or
/// [`HandshakeResponse::Reject`]; the response was written and the connection closed. Transport
/// and malformed-handshake failures return `Err`.
pub async fn accept_with_policy<IO, T, F>(
	io: IO,
	limits: Limits,
	decide: F,
) -> Result<Option<AcceptedConnection<IO, T>>, Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
	F: FnOnce(u64) -> HandshakeResponse<T>,
{
	limits.validate()?;
	let (mut reader, mut writer) = split(io);
	let completion = match limits.handshake {
		Some(deadline) => tokio::time::timeout(
			deadline,
			accept_handshake_policy(&mut reader, &mut writer, limits.frame, decide),
		)
		.await
		.map_err(|_| Fault::disconnected("handshake timed out"))?,
		None => accept_handshake_policy(&mut reader, &mut writer, limits.frame, decide).await,
	}?;
	let HandshakeCompletion::Accept {
		object,
		tag,
	} = completion
	else {
		return Ok(None);
	};

	let (writer_tx, writer_rx) = mpsc::unbounded_channel();
	let endpoint = Endpoint::new(Role::Server, writer_tx, limits);
	endpoint.export_root(object);
	let writer_task = tokio::spawn(writer_loop(
		writer,
		writer_rx,
		Arc::downgrade(&endpoint),
		limits.frame,
		limits.write,
	));
	Ok(Some(AcceptedConnection {
		tag,
		connection: ServerConnection {
			reader,
			endpoint,
			writer_task,
		},
	}))
}

/// Accepts one server connection, runs the handshake, and returns the live connection.
///
/// The served object is exported at handle `1`. Closing the returned value or dropping it drops the
/// connection's tasks and export table.
pub async fn accept_with<IO>(
	io: IO,
	object: Arc<Object>,
	application: u64,
	limits: Limits,
) -> Result<ServerConnection<IO>, Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let accepted = accept_with_policy(io, limits, |peer| {
		if peer == application {
			HandshakeResponse::Accept {
				application,
				object: object.clone(),
				tag: (),
			}
		} else {
			HandshakeResponse::Reject {
				reason: format!(
					"handshake mismatch: expected application {application:#018x}, got {peer:#018x}"
				),
				running: true,
			}
		}
	})
	.await?;
	match accepted {
		Some(accepted) => Ok(accepted.connection),
		None => Err(Fault::protocol("handshake mismatch")),
	}
}

/// Serves one connection with explicit per-connection limits.
pub async fn serve_with<IO>(
	io: IO,
	object: Arc<Object>,
	application: u64,
	limits: Limits,
) -> Result<(), Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let connection = accept_with(io, object, application, limits).await?;
	connection.run(None).await
}

/// Serves one connection until the peer closes or `shutdown` is cancelled.
pub async fn serve_with_shutdown<IO>(
	io: IO,
	object: Arc<Object>,
	application: u64,
	limits: Limits,
	shutdown: CancellationToken,
) -> Result<(), Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let connection = accept_with(io, object, application, limits).await?;
	connection.run(Some(shutdown)).await
}

/// Writes queued envelopes until the queue closes, failing the connection on a write error.
///
/// The writer holds only a weak endpoint: when the owning role is dropped, the write half goes
/// with the writer and the peer sees EOF.
async fn writer_loop<W: AsyncWrite + Unpin>(
	mut writer: W,
	mut outgoing: mpsc::UnboundedReceiver<Outgoing>,
	endpoint: Weak<Endpoint>,
	_frame: usize,
	write: Option<Duration>,
) {
	while let Some(item) = outgoing.recv().await {
		let written = match write {
			Some(write) => {
				tokio::time::timeout(write, wire::write_encoded_frame(&mut writer, &item.bytes))
					.await
					.unwrap_or(Err(WireError::TimedOut))
			}
			None => wire::write_encoded_frame(&mut writer, &item.bytes).await,
		};
		if let Err(error) = written {
			let fault = error.into_fault();
			if let Some(endpoint) = endpoint.upgrade() {
				endpoint.record_fault(fault.clone());
				endpoint.fail_sent_requests(fault);
			}
			break;
		}
	}
}

async fn handshake<IO>(
	reader: &mut ReadHalf<IO>,
	writer: &mut WriteHalf<IO>,
	application: u64,
	frame: usize,
) -> Result<u64, Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin,
{
	wire::write_prelude(writer).await.map_err(WireError::into_fault)?;
	wire::read_prelude(reader).await.map_err(WireError::into_fault)?;
	let hello = Envelope {
		frame: Frame::Hello(Hello {
			envelope_version: wire::ENVELOPE_VERSION,
			application,
		}),
	};
	wire::write_frame_with(writer, &hello, frame).await.map_err(WireError::into_fault)?;
	let envelope = match wire::read_frame_with(reader, frame).await.map_err(WireError::into_fault)? {
		Some(envelope) => envelope,
		None => return Err(Fault::disconnected("peer closed during handshake")),
	};
	match envelope.frame {
		Frame::Welcome(Welcome {
			application: peer,
			root,
		}) => {
			if peer != application {
				let reason =
					format!("handshake fingerprint mismatch: expected {application:#018x}, got {peer:#018x}");
				return Err(Fault::incompatible_daemon(reason, true, restart_hint()));
			}
			Ok(root)
		}
		Frame::Reject(Reject {
			reason,
			running,
		}) => Err(Fault::incompatible_daemon(reason, running, restart_hint())),
		Frame::ShuttingDown => Err(Fault::shutdown()),
		other => Err(Fault::protocol(format!("expected Welcome, got {other:?}"))),
	}
}

enum HandshakeCompletion<T> {
	Accept {
		object: Arc<Object>,
		tag: T,
	},
	Closed,
}

/// Server-side handshake with a caller-supplied decision after the client's `Hello`.
async fn accept_handshake_policy<IO, T, F>(
	reader: &mut ReadHalf<IO>,
	writer: &mut WriteHalf<IO>,
	frame: usize,
	decide: F,
) -> Result<HandshakeCompletion<T>, Fault>
where
	IO: AsyncRead + AsyncWrite + Unpin,
	F: FnOnce(u64) -> HandshakeResponse<T>,
{
	wire::write_prelude(writer).await.map_err(WireError::into_fault)?;
	wire::read_prelude(reader).await.map_err(WireError::into_fault)?;
	let envelope = match wire::read_frame_with(reader, frame).await.map_err(WireError::into_fault)? {
		Some(envelope) => envelope,
		None => return Err(Fault::disconnected("peer closed during handshake")),
	};
	let Hello {
		envelope_version,
		application: peer,
	} = match envelope.frame {
		Frame::Hello(hello) => hello,
		other => {
			write_handshake_reject(writer, frame, format!("expected Hello, got {other:?}"), true).await?;
			return Err(Fault::protocol("expected Hello"));
		}
	};
	if envelope_version != wire::ENVELOPE_VERSION {
		let reason = format!(
			"handshake mismatch: unsupported envelope version {envelope_version}, expected {}",
			wire::ENVELOPE_VERSION
		);
		write_handshake_reject(writer, frame, reason.clone(), true).await?;
		return Err(Fault::protocol(format!("handshake mismatch: {reason}")));
	}

	match decide(peer) {
		HandshakeResponse::Accept {
			application,
			object,
			tag,
		} => {
			let welcome = Envelope {
				frame: Frame::Welcome(Welcome {
					application,
					root: ROOT_HANDLE,
				}),
			};
			wire::write_frame_with(writer, &welcome, frame).await.map_err(WireError::into_fault)?;
			Ok(HandshakeCompletion::Accept {
				object,
				tag,
			})
		}
		HandshakeResponse::ShuttingDown => {
			let envelope = Envelope {
				frame: Frame::ShuttingDown,
			};
			wire::write_frame_with(writer, &envelope, frame).await.map_err(WireError::into_fault)?;
			Ok(HandshakeCompletion::Closed)
		}
		HandshakeResponse::Reject {
			reason,
			running,
		} => {
			write_handshake_reject(writer, frame, reason, running).await?;
			Ok(HandshakeCompletion::Closed)
		}
	}
}

async fn write_handshake_reject<W>(
	writer: &mut WriteHalf<W>,
	frame: usize,
	reason: String,
	running: bool,
) -> Result<(), Fault>
where
	W: AsyncRead + AsyncWrite + Unpin,
{
	let reject = Envelope {
		frame: Frame::Reject(Reject {
			reason,
			running,
		}),
	};
	wire::write_frame_with(writer, &reject, frame).await.map_err(WireError::into_fault)
}

#[cfg(test)]
mod tests {
	mod peer_eof_part;

	use std::{
		io,
		pin::Pin,
		sync::Arc,
		task::{Context, Poll},
		time::Duration,
	};

	use tokio::{
		io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex, split},
		sync::{Notify, mpsc},
		task::JoinSet,
		time::timeout,
	};

	use super::{
		ClientConnection, Endpoint, Limits, Outgoing, Question, RequestKind, Role, SentRequest, serve,
		serve_with,
	};
	use crate::{
		BoxFuture, CallReply, CallStatus, CallTarget, Caller, Cap, CapClient, CapInterface, Fault,
		FaultKind, Handles, Object, Part, PromisedReply, Proxy, Reply,
		cap::{CapInner, ImportCleanup},
		wire::{
			Call, ENVELOPE_VERSION, Envelope, Frame, Hello, Outcome, PromisedAnswer, Reject, Return,
			StreamItem, Welcome,
		},
	};

	struct TestPart {
		started: Arc<Notify>,
		release: Arc<Notify>,
	}

	impl Part for TestPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let started = self.started.clone();
			let release = self.release.clone();
			Box::pin(async move {
				started.notify_one();
				release.notified().await;
				Ok(Reply::Value(Vec::new()))
			})
		}
	}

	struct NoopPart;

	impl Part for NoopPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			Box::pin(async { Ok(Reply::Value(Vec::new())) })
		}
	}

	struct HangingPart {
		started: Arc<Notify>,
		dropped: Arc<Notify>,
	}

	impl Part for HangingPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let started = self.started.clone();
			let dropped = self.dropped.clone();
			Box::pin(async move {
				let _guard = DropNotify(dropped);
				started.notify_one();
				std::future::pending::<()>().await;
				Ok(Reply::Value(Vec::new()))
			})
		}
	}

	/// Signals when the future it guards is dropped.
	struct DropNotify(Arc<Notify>);

	impl Drop for DropNotify {
		fn drop(&mut self) {
			self.0.notify_one();
		}
	}

	/// Signals when the wrapped transport returns EOF.
	struct EofWatcher {
		inner: DuplexStream,
		eof: Arc<Notify>,
	}

	impl EofWatcher {
		fn new(inner: DuplexStream, eof: Arc<Notify>) -> Self {
			Self {
				inner,
				eof,
			}
		}
	}

	impl AsyncRead for EofWatcher {
		fn poll_read(
			mut self: Pin<&mut Self>,
			context: &mut Context<'_>,
			buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			let before = buffer.filled().len();
			let result = Pin::new(&mut self.inner).poll_read(context, buffer);
			if matches!(result, Poll::Ready(Ok(()))) && buffer.filled().len() == before {
				self.eof.notify_one();
			}
			result
		}
	}

	impl AsyncWrite for EofWatcher {
		fn poll_write(
			mut self: Pin<&mut Self>,
			context: &mut Context<'_>,
			buffer: &[u8],
		) -> Poll<io::Result<usize>> {
			Pin::new(&mut self.inner).poll_write(context, buffer)
		}

		fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.inner).poll_flush(context)
		}

		fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.inner).poll_shutdown(context)
		}
	}

	async fn handshake(
		reader: &mut tokio::io::ReadHalf<DuplexStream>,
		writer: &mut tokio::io::WriteHalf<DuplexStream>,
	) -> u64 {
		super::wire::write_prelude(writer).await.expect("prelude");
		super::wire::read_prelude(reader).await.expect("prelude");
		let hello = Envelope {
			frame: Frame::Hello(Hello {
				envelope_version: ENVELOPE_VERSION,
				application: 0x1234,
			}),
		};
		super::wire::write_frame(writer, &hello).await.expect("hello");
		let welcome = super::wire::read_frame(reader).await.expect("welcome").expect("frame");
		let Frame::Welcome(Welcome {
			root,
			..
		}) = welcome.frame
		else {
			panic!("expected Welcome");
		};
		root
	}

	#[tokio::test]
	async fn a_clean_eof_drains_in_flight_calls() {
		let (client_io, server_io) = duplex(64 * 1024);
		let started = Arc::new(Notify::new());
		let release = Arc::new(Notify::new());
		let eof = Arc::new(Notify::new());
		let object = Arc::new(Object::new().with(Arc::new(TestPart {
			started: started.clone(),
			release: release.clone(),
		})));
		let server = tokio::spawn(serve(EofWatcher::new(server_io, eof.clone()), object, 0x1234));

		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;
		let call = Envelope {
			frame: Frame::Call(Call {
				request: 1,
				target: CallTarget::Handle(root),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		super::wire::write_frame(&mut writer, &call).await.expect("call");
		writer.shutdown().await.expect("shutdown writes");

		timeout(Duration::from_secs(1), async {
			tokio::join!(started.notified(), eof.notified());
		})
		.await
		.expect("handler did not start or the server did not observe EOF");

		release.notify_one();
		let response = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
			.await
			.expect("response timed out")
			.expect("read")
			.expect("frame");
		let Frame::Return(Return {
			request,
			outcome,
			..
		}) = response.frame
		else {
			panic!("expected Return");
		};
		assert_eq!(request, 1);
		assert!(matches!(outcome, Outcome::Ok(_)));

		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn connect_maps_a_closed_prelude_to_disconnected() {
		let (client_io, server_io) = duplex(64);
		drop(server_io);

		let error = ClientConnection::connect(client_io, 0x1234)
			.await
			.expect_err("a closed peer must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	#[tokio::test]
	async fn serve_maps_a_closed_prelude_to_disconnected() {
		let (client_io, server_io) = duplex(64);
		drop(client_io);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));

		let error =
			serve(server_io, object, 0x1234).await.expect_err("a closed peer must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	/// Accepts writes and immediately reports EOF on reads, forcing the prelude read path.
	struct ReadEof;

	impl AsyncRead for ReadEof {
		fn poll_read(
			self: Pin<&mut Self>,
			_context: &mut Context<'_>,
			_buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	impl AsyncWrite for ReadEof {
		fn poll_write(
			self: Pin<&mut Self>,
			_context: &mut Context<'_>,
			buffer: &[u8],
		) -> Poll<io::Result<usize>> {
			Poll::Ready(Ok(buffer.len()))
		}

		fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}

		fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	#[tokio::test]
	async fn connect_maps_a_prelude_eof_to_disconnected() {
		let error = ClientConnection::connect(ReadEof, 0x1234)
			.await
			.expect_err("EOF during the prelude must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	#[tokio::test]
	async fn serve_maps_a_prelude_eof_to_disconnected() {
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let error = serve(ReadEof, object, 0x1234)
			.await
			.expect_err("EOF during the prelude must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
	}

	#[tokio::test]
	async fn a_dropped_call_enqueues_cancel_after_its_call() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				in_flight: 1,
				queued: 2,
				..Limits::default()
			},
		);

		let mut future = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(future.as_mut()).is_pending());
		drop(future);

		match outgoing_frame(writer_rx.try_recv().expect("call")).frame {
			Frame::Call(call) => assert_eq!(call.request, 0),
			other => panic!("expected Call, got {other:?}"),
		}
		match outgoing_frame(writer_rx.try_recv().expect("cancel")).frame {
			Frame::Cancel(0) => {}
			other => panic!("expected Cancel, got {other:?}"),
		}
		let sent = endpoint.sent_requests.lock().unwrap();
		let entry = sent.get(&0).expect("a cancelled sent call keeps its grant ledger");
		assert!(entry.waiter.is_none());
		assert!(entry.permit.is_none());
	}

	#[tokio::test]
	async fn a_dropped_detached_call_drains_its_reply_without_sending_cancel() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, Limits::default());
		let proxy = Proxy::new(endpoint.clone(), 1);
		let (decoded, finished) = tokio::sync::oneshot::channel();
		let mut call = Box::pin(proxy.call_future::<(), Fault>(
			0x1234,
			0,
			true,
			empty_encoder(),
			Box::new(move |_| {
				decoded.send(()).expect("the test still waits for the reply");
				Ok(())
			}),
		));
		let sent = timeout(Duration::from_secs(1), async {
			tokio::select! {
				item = writer_rx.recv() => item.expect("outgoing call"),
				result = &mut call => panic!("call completed before its reply: {result:?}"),
			}
		})
		.await
		.expect("the detached call was queued");
		let Frame::Call(sent) = outgoing_frame(sent).frame else {
			panic!("expected a call");
		};
		assert!(sent.detached);
		drop(call);

		let reply = Envelope {
			frame: Frame::Return(Return {
				request: sent.request,
				outcome: Outcome::Ok(Vec::new()),
				result_grants: Vec::new(),
				unused_grants: Vec::new(),
				retained: false,
			}),
		};
		assert!(endpoint.handle_frame(reply, &mut JoinSet::new()).await.is_none());
		timeout(Duration::from_secs(1), finished).await.expect("reply drained").expect("reply decoded");
		while let Ok(item) = writer_rx.try_recv() {
			assert!(!matches!(outgoing_frame(item).frame, Frame::Cancel(id) if id == sent.request));
		}
	}

	#[tokio::test]
	async fn a_saturated_writer_queue_drops_cancels_instead_of_growing() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				in_flight: 8,
				queued: 1,
				..Limits::default()
			},
		);

		// The only queue slot is held by an unwritten frame, so a dropped call cannot queue a
		// Cancel; the channel stays at one envelope instead of growing.
		let mut first = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		drop(first);
		let frame = writer_rx.try_recv().expect("frame");
		assert!(writer_rx.try_recv().is_err(), "a Cancel must not be queued without a slot");

		// The in-flight bound is separate: a second call may start, but it waits for a write slot.
		let mut second = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		drop(second);
		assert!(writer_rx.try_recv().is_err(), "the queue stays bounded");

		// Finishing the write frees the slot; the next written call can then queue its Cancel.
		drop(frame);
		let mut third = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(third.as_mut()).is_pending());
		let frame = writer_rx.try_recv().expect("frame");
		drop(frame);
		drop(third);
		match outgoing_frame(writer_rx.try_recv().expect("cancel")).frame {
			Frame::Cancel(2) => {}
			other => panic!("expected Cancel, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn finish_uses_the_control_budget_and_overflow_closes_the_connection() {
		let limits = Limits {
			in_flight: 8,
			queued: 1,
			retained_answers: 1,
			..Limits::default()
		};
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, limits);

		// The only data queue slot is held by this unsent frame.
		let mut call = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(call.as_mut()).is_pending());
		let data_frame = writer_rx.try_recv().expect("call frame");
		let frame: Envelope = cotter_codec::from_bytes(&data_frame.bytes).expect("call");
		assert!(matches!(frame.frame, Frame::Call(_)));

		Caller::finish_request(endpoint.as_ref(), 7);
		let finish7 = writer_rx.try_recv().expect("finish frame");
		let frame: Envelope = cotter_codec::from_bytes(&finish7.bytes).expect("finish");
		assert!(matches!(frame.frame, Frame::Finish(7)));

		Caller::finish_request(endpoint.as_ref(), 8);
		let finish8 = writer_rx.try_recv().expect("second finish frame");
		let frame: Envelope = cotter_codec::from_bytes(&finish8.bytes).expect("finish");
		assert!(matches!(frame.frame, Frame::Finish(8)));

		Caller::finish_request(endpoint.as_ref(), 9);
		assert!(endpoint.is_closed(), "control backlog overflow must close the connection");
		assert!(writer_rx.try_recv().is_err(), "the overflowed finish must not be queued");
		drop(call);
	}

	#[tokio::test]
	async fn pending_call_overflow_does_not_wait_for_writer_capacity() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Server,
			writer_tx,
			Limits {
				in_flight: 1,
				pending_calls: 1,
				queued: 1,
				..Limits::default()
			},
		);
		endpoint.export_root(Arc::new(Object::new()));
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		let execution = endpoint.inbound_permits.clone().try_acquire_owned().expect("execution permit");
		let call = |request: u64| Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Handle(1),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		let mut tasks = JoinSet::new();
		assert!(endpoint.handle_frame(call(1), &mut tasks).await.is_none());
		assert!(
			timeout(Duration::from_secs(1), endpoint.handle_frame(call(2), &mut tasks))
				.await
				.expect("overflow blocked the connection reader")
				.is_none()
		);
		let item = writer_rx.try_recv().expect("overflow Return");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		match frame.frame {
			Frame::Return(Return {
				request: 2,
				outcome: Outcome::Err(fault),
				..
			}) => assert_eq!(fault.kind, FaultKind::ResourceLimit, "{fault:?}"),
			other => panic!("expected ResourceLimit Return, got {other:?}"),
		}
		drop(execution);
		drop(_data_slot);
		while tasks.join_next().await.is_some() {}
	}

	#[tokio::test]
	async fn control_backlog_overflow_closes_instead_of_blocking_the_reader() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Server,
			writer_tx,
			Limits {
				pending_calls: 1,
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		let _control_one = endpoint.control.clone().try_acquire_owned().expect("control one");
		let _control_two = endpoint.control.clone().try_acquire_owned().expect("control two");
		let mut tasks = JoinSet::new();
		let fatal = timeout(
			Duration::from_secs(1),
			endpoint.handle_frame(
				Envelope {
					frame: Frame::Call(Call {
						request: 1,
						target: CallTarget::Handle(999),
						interface: 0x1234,
						method: 0,
						params: Vec::new(),
						grants: Vec::new(),
						stream: false,
						detached: false,
					}),
				},
				&mut tasks,
			),
		)
		.await
		.expect("control overflow blocked the reader")
		.expect("control overflow must close the connection");
		assert_eq!(fatal.kind, FaultKind::ResourceLimit, "{fatal:?}");
		assert!(endpoint.is_closed());
		assert!(endpoint.abort_writer_requested());
	}

	#[tokio::test]
	async fn control_byte_budget_bounds_buffered_control_frames() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Server,
			writer_tx,
			Limits {
				frame: 1024,
				queued_bytes: 1024,
				queued_control_bytes: 1024,
				..Limits::default()
			},
		);
		let call = |request: u64| Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Handle(999),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: vec![42; 70],
				stream: false,
				detached: false,
			}),
		};
		let mut tasks = JoinSet::new();
		assert!(endpoint.handle_frame(call(1), &mut tasks).await.is_none());
		assert!(
			timeout(Duration::from_secs(1), endpoint.handle_frame(call(2), &mut tasks))
				.await
				.expect("control byte overflow blocked the reader")
				.is_some(),
			"the second oversized control reply must close the connection"
		);
		assert!(endpoint.is_closed());
		assert!(endpoint.abort_writer_requested());
		let frame = writer_rx.try_recv().expect("first bounded control reply");
		assert!(frame.bytes.len() <= 1024, "buffered control bytes exceeded the budget");
		assert!(writer_rx.try_recv().is_err(), "overflowing control reply must not be queued");
	}

	#[test]
	fn control_bytes_remain_available_when_data_bytes_are_saturated() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				frame: 1024,
				queued_bytes: 1024,
				queued_control_bytes: 1024,
				..Limits::default()
			},
		);
		let _data_bytes =
			endpoint.queue_bytes.clone().try_acquire_many_owned(1024).expect("all data byte permits");
		endpoint.try_write_control(Envelope {
			frame: Frame::Finish(9),
		});
		let item = writer_rx.try_recv().expect("control frame under data byte saturation");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		assert!(matches!(frame.frame, Frame::Finish(9)));
	}

	#[test]
	fn late_cleanup_does_not_replace_a_terminal_fault() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		let original = Fault::protocol("original connection failure");
		endpoint.fail(original.clone());
		endpoint.try_write_control(Envelope {
			frame: Frame::Finish(1),
		});
		endpoint.release_control_grants([7]);
		assert_eq!(endpoint.recorded_fault(), Some(original));
		assert!(endpoint.is_closed());
	}

	#[tokio::test]
	async fn fatal_failure_aborts_a_stalled_server_writer() {
		let (io, _peer) = duplex(64 * 1024);
		let (reader, _unused_writer) = split(io);
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Server,
			writer_tx,
			Limits {
				write: None,
				..Limits::default()
			},
		);
		let fault = Fault::resource_limit("control frame backlog exceeded");
		endpoint.fail(fault.clone());
		let connection = super::ServerConnection {
			reader,
			endpoint: endpoint.clone(),
			writer_task: tokio::spawn(std::future::pending()),
		};
		let error = timeout(Duration::from_secs(1), connection.run(None))
			.await
			.expect("server run hung on a stalled fatal writer")
			.expect_err("fatal failure must return an error");
		assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");
		assert_eq!(error.message, fault.message);
	}

	struct TakesCapPart;

	impl Part for TakesCapPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let result = handles.take(77, std::any::TypeId::of::<CapInner>());
			Box::pin(async move {
				match result {
					Ok(_) => Ok(Reply::Value(Vec::new())),
					Err(error) => Err(Fault::decode_error(error.to_string())),
				}
			})
		}
	}

	#[tokio::test]
	async fn call_parameters_import_only_declared_capability_grants() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		endpoint.export_root(Arc::new(Object::new().with(Arc::new(TakesCapPart))));
		let mut tasks = JoinSet::new();

		let call = |request: u64, grants: Vec<u64>| Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Handle(1),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants,
				stream: false,
				detached: false,
			}),
		};
		assert!(endpoint.handle_frame(call(1, Vec::new()), &mut tasks).await.is_none());
		while tasks.join_next().await.is_some() {}
		let frame: Envelope =
			cotter_codec::from_bytes(&writer_rx.try_recv().expect("missing-grant Return").bytes)
				.expect("frame");
		match frame.frame {
			Frame::Return(Return {
				request: 1,
				outcome: Outcome::Err(fault),
				..
			}) => assert_eq!(fault.kind, FaultKind::Decode, "{fault:?}"),
			other => panic!("expected a decode failure, got {other:?}"),
		}
		assert!(writer_rx.try_recv().is_err(), "no undeclared capability may be imported or released");

		assert!(endpoint.handle_frame(call(2, vec![77]), &mut tasks).await.is_none());
		while tasks.join_next().await.is_some() {}
		let mut saw_return = false;
		let mut saw_release = false;
		while let Ok(item) = writer_rx.try_recv() {
			let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
			match frame.frame {
				Frame::Return(Return {
					request: 2,
					outcome: Outcome::Ok(_),
					..
				}) => saw_return = true,
				Frame::Release(77) => saw_release = true,
				other => panic!("unexpected frame {other:?}"),
			}
		}
		assert!(saw_return, "the granted call must succeed");
		assert!(saw_release, "dropping the imported capability sends its best-effort Release");
	}

	#[test]
	fn repeated_grant_handles_are_reconciled_as_a_multiset() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, Limits::default());
		let handles = super::MessageHandles::for_call_grants(endpoint.clone(), vec![7, 7, 8, 8]);
		let imported = Handles::take(&handles, 7, std::any::TypeId::of::<CapInner>()).expect("import");
		assert_eq!(handles.unused_grants(&[7, 7, 8, 8]), vec![7, 8, 8]);
		assert!(
			Handles::take(&handles, 99, std::any::TypeId::of::<CapInner>()).is_err(),
			"an ungranted handle must not be imported"
		);
		drop(imported);

		let result = super::MessageHandles::for_result(endpoint.clone(), vec![9, 9, 10]);
		let first =
			Handles::take(&result, 9, std::any::TypeId::of::<CapInner>()).expect("result import");
		let second =
			Handles::take(&result, 9, std::any::TypeId::of::<CapInner>()).expect("second import");
		assert!(
			Handles::take(&result, 9, std::any::TypeId::of::<CapInner>()).is_err(),
			"repeated grant entries bound repeated imports"
		);
		drop(first);
		drop(second);
		drop(result);
		let mut releases = Vec::new();
		while let Ok(item) = writer_rx.try_recv() {
			let envelope: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
			if let Frame::Release(handle) = envelope.frame {
				releases.push(handle);
			}
		}
		releases.sort_unstable();
		assert_eq!(releases, vec![7, 9, 9, 10]);
	}

	#[tokio::test]
	async fn cancelled_calls_hold_acknowledgement_slots_until_return() {
		let limits = Limits {
			unacknowledged_calls: 1,
			..Limits::default()
		};
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, limits);
		let mut first = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let first_frame = writer_rx.try_recv().expect("first call");
		drop(first);
		assert!(endpoint.sent_requests.lock().unwrap().contains_key(&0));
		drop(first_frame);

		let error = call_future(&endpoint, 1, 0x1234, 0, empty_encoder())
			.await
			.expect_err("the acknowledgement limit must reject a new call");
		assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");
		assert!(endpoint.is_closed(), "acknowledgement overflow must close the connection");
	}

	#[tokio::test]
	async fn a_blocked_failure_response_keeps_the_pending_admission_permit() {
		let limits = Limits {
			pending_questions: 1,
			queued: 1,
			..Limits::default()
		};
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Server, writer_tx, limits);
		endpoint.try_write(Envelope {
			frame: Frame::Finish(999),
		});
		let held = writer_rx.try_recv().expect("held write slot");
		endpoint.questions.lock().unwrap().entries.insert(
			0,
			Question::Pending {
				waiters: Vec::new(),
				finished: false,
			},
		);

		let mut tasks = JoinSet::new();
		let child = Envelope {
			frame: Frame::Call(Call {
				request: 1,
				target: CallTarget::Promised(PromisedAnswer {
					request: 0,
					path: Vec::new(),
				}),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		assert!(endpoint.handle_frame(child, &mut tasks).await.is_none());
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::Cancel(1)
					},
					&mut tasks
				)
				.await
				.is_none()
		);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		assert_eq!(
			endpoint.promised.available_permits(),
			0,
			"the admission permit must stay held until the failure Return is queued"
		);
		assert!(writer_rx.try_recv().is_err(), "the Return is still blocked on the writer queue");

		drop(held);
		tokio::time::timeout(std::time::Duration::from_secs(1), async {
			loop {
				if endpoint.promised.available_permits() == 1 {
					break;
				}
				tokio::time::sleep(std::time::Duration::from_millis(1)).await;
			}
		})
		.await
		.expect("the admission permit was not released after queueing the Return");
		let frame = writer_rx.try_recv().expect("failure Return");
		let envelope: Envelope = cotter_codec::from_bytes(&frame.bytes).expect("frame");
		assert!(matches!(
			envelope.frame,
			Frame::Return(Return {
				request: 1,
				outcome: Outcome::Err(_),
				..
			})
		));
		while tasks.join_next().await.is_some() {}
	}

	#[derive(Clone)]
	struct DummySession(Proxy);

	impl CapInterface for DummySession {
		fn cap_interface_id() -> u64 {
			0x55
		}
	}

	impl CapClient for DummySession {
		fn from_proxy(proxy: Proxy) -> Self {
			Self(proxy)
		}

		fn proxy(&self) -> &Proxy {
			&self.0
		}
	}

	struct PartialDecodePart;

	impl Part for PartialDecodePart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let first = handles.take(77, std::any::TypeId::of::<CapInner>());
			let second = handles.take(78, std::any::TypeId::of::<CapInner>());
			Box::pin(async move {
				let _first = first.map_err(|error| Fault::decode_error(error.to_string()))?;
				let _second = second.map_err(|error| Fault::decode_error(error.to_string()))?;
				Err(Fault::decode_error("rejected after importing capabilities"))
			})
		}
	}

	#[tokio::test]
	async fn partially_decoded_call_parameters_release_imports_through_control_cleanup() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Server,
			writer_tx,
			Limits {
				queued: 1,
				..Limits::default()
			},
		);
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		endpoint.export_root(Arc::new(Object::new().with(Arc::new(PartialDecodePart))));
		let mut tasks = JoinSet::new();
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::Call(Call {
							request: 1,
							target: CallTarget::Handle(1),
							interface: 0x1234,
							method: 0,
							params: Vec::new(),
							grants: vec![77, 78],
							stream: false,
							detached: false,
						}),
					},
					&mut tasks,
				)
				.await
				.is_none()
		);
		let mut releases = Vec::new();
		for _ in 0..2 {
			let item = timeout(Duration::from_secs(1), writer_rx.recv())
				.await
				.expect("control release timed out")
				.expect("release frame");
			let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
			match frame.frame {
				Frame::Release(handle) => releases.push(handle),
				other => panic!("expected a control Release, got {other:?}"),
			}
		}
		releases.sort_unstable();
		assert_eq!(releases, vec![77, 78]);
		drop(_data_slot);
		while tasks.join_next().await.is_some() {}
		let item = timeout(Duration::from_secs(1), writer_rx.recv())
			.await
			.expect("Return timed out")
			.expect("Return frame");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		match frame.frame {
			Frame::Return(Return {
				request: 1,
				outcome: Outcome::Err(fault),
				unused_grants,
				..
			}) => {
				assert_eq!(fault.kind, FaultKind::Decode, "{fault:?}");
				assert!(unused_grants.is_empty(), "imported grants were consumed");
			}
			other => panic!("expected a decode failure, got {other:?}"),
		}
	}

	#[test]
	fn call_parameter_handoff_restores_best_effort_release() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				..Limits::default()
			},
		);
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		let handles = super::MessageHandles::for_call_grants(endpoint.clone(), vec![43]);
		let value = Handles::take(&handles, 43, std::any::TypeId::of::<CapInner>()).expect("import");
		handles.handoff_imports();
		drop(value);
		drop(handles);
		assert!(writer_rx.try_recv().is_err(), "handoff must restore best-effort release");
		assert!(!endpoint.is_closed());
		drop(_data_slot);
	}

	#[test]
	fn result_decoding_rejects_capability_handles_outside_the_grant_manifest() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, Limits::default());
		let handles =
			super::MessageHandles::for_cleanup_result(endpoint.clone(), vec![41], ImportCleanup::new());
		assert!(
			Handles::take(&handles, 42, std::any::TypeId::of::<CapInner>()).is_err(),
			"a result cannot import a handle that was not granted"
		);
		assert!(Handles::take(&handles, 41, std::any::TypeId::of::<CapInner>()).is_ok());
		assert!(
			Handles::take(&handles, 41, std::any::TypeId::of::<CapInner>()).is_err(),
			"a granted handle can be consumed only once per manifest entry"
		);
		drop(handles);
	}

	#[tokio::test]
	async fn both_pipelined_calls_are_observed_on_the_wire_before_the_parent_reply() {
		let (client_io, server_io) = duplex(64 * 1024);
		let application = 0x1234;
		let frame_limit = Limits::default().frame;
		let (mut reader, mut writer) = split(server_io);
		let server = tokio::spawn(async move {
			let completion =
				super::accept_handshake_policy(&mut reader, &mut writer, frame_limit, |peer| {
					assert_eq!(peer, application);
					super::HandshakeResponse::Accept {
						application,
						object: Arc::new(Object::new().with(Arc::new(NoopPart))),
						tag: (),
					}
				})
				.await
				.expect("server handshake");
			assert!(matches!(completion, super::HandshakeCompletion::Accept { .. }));
			let parent = super::wire::read_frame_with(&mut reader, frame_limit)
				.await
				.expect("read")
				.expect("parent frame");
			match parent.frame {
				Frame::Call(call) => {
					assert_eq!(call.request, 0);
					assert_eq!(call.target, CallTarget::Handle(1));
				}
				other => panic!("expected parent Call, got {other:?}"),
			}
			let child = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				super::wire::read_frame_with(&mut reader, frame_limit),
			)
			.await
			.expect("child Call did not arrive before the parent reply")
			.expect("read")
			.expect("child frame");
			match child.frame {
				Frame::Call(call) => {
					assert_eq!(call.request, 1);
					assert!(matches!(
						call.target,
						CallTarget::Promised(PromisedAnswer {
							request: 0,
							..
						})
					));
				}
				other => panic!("expected child Call, got {other:?}"),
			}
		});
		let connection = ClientConnection::connect(client_io, application).await.expect("connect");
		let proxy = connection.proxy().clone();
		let parent = proxy.call_future::<Cap<DummySession>, Fault>(
			0x1234,
			0,
			false,
			empty_encoder(),
			Box::new(|_| Err(Fault::internal("unused decode"))),
		);
		let child = parent.proxy().call_future::<u64, Fault>(
			0x1234,
			1,
			false,
			empty_encoder(),
			Box::new(|_| Ok(0)),
		);
		let mut child = Box::pin(child);
		assert!(futures_util::poll!(child.as_mut()).is_pending());
		tokio::time::timeout(std::time::Duration::from_secs(1), server)
			.await
			.expect("server timed out")
			.expect("server task");
		drop(child);
		drop(parent);
		drop(connection);
	}

	#[tokio::test]
	async fn an_unavailable_promise_waits_for_the_unread_parent_retention_status() {
		let (client_io, server_io) = duplex(64 * 1024);
		let application = 0x1234;
		let frame_limit = Limits::default().frame;
		let (mut reader, mut writer) = split(server_io);
		let server = tokio::spawn(async move {
			let completion =
				super::accept_handshake_policy(&mut reader, &mut writer, frame_limit, |_| {
					super::HandshakeResponse::Accept {
						application,
						object: Arc::new(Object::new().with(Arc::new(NoopPart))),
						tag: (),
					}
				})
				.await
				.expect("server handshake");
			assert!(matches!(completion, super::HandshakeCompletion::Accept { .. }));
			for _ in 0..2 {
				let envelope = super::wire::read_frame_with(&mut reader, frame_limit)
					.await
					.expect("read")
					.expect("frame");
				assert!(matches!(envelope.frame, Frame::Call(_)));
			}
			// Reject the child before the parent's unretained reply is read.
			super::wire::write_frame_with(
				&mut writer,
				&Envelope {
					frame: Frame::Return(Return {
						request: 1,
						outcome: Outcome::Err(Fault::promise_unavailable("gone")),
						result_grants: Vec::new(),
						unused_grants: Vec::new(),
						retained: false,
					}),
				},
				frame_limit,
			)
			.await
			.expect("write child return");
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			super::wire::write_frame_with(
				&mut writer,
				&Envelope {
					frame: Frame::Return(Return {
						request: 0,
						outcome: Outcome::Ok(Vec::new()),
						result_grants: Vec::new(),
						unused_grants: Vec::new(),
						retained: false,
					}),
				},
				frame_limit,
			)
			.await
			.expect("write parent return");
		});
		let connection = ClientConnection::connect(client_io, application).await.expect("connect");
		let proxy = connection.proxy().clone();
		let parent = proxy.call_future::<Cap<DummySession>, Fault>(
			0x1234,
			0,
			false,
			empty_encoder(),
			Box::new(|_| Err(Fault::internal("unused decode"))),
		);
		let child = parent.proxy().call_future::<u64, Fault>(
			0x1234,
			1,
			false,
			empty_encoder(),
			Box::new(|_| Ok(0)),
		);
		let child = tokio::spawn(child);
		let error = tokio::time::timeout(std::time::Duration::from_secs(1), child)
			.await
			.expect("timed out")
			.expect("child task")
			.expect_err("the child must fail");
		assert_eq!(error.kind, FaultKind::ResourceLimit, "{error:?}");
		tokio::time::timeout(std::time::Duration::from_secs(1), server)
			.await
			.expect("server timed out")
			.expect("server task");
		drop(parent);
		drop(connection);
	}

	fn outgoing_frame(item: Outgoing) -> Envelope {
		cotter_codec::from_bytes(&item.bytes).expect("encoded envelope")
	}

	fn empty_call_frame_size() -> usize {
		let envelope = Envelope {
			frame: Frame::Call(Call {
				request: 0,
				target: CallTarget::Handle(1),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		super::wire::encode_frame(&envelope, usize::MAX).expect("encode").len()
	}

	fn one_grant_call_frame_size() -> usize {
		let envelope = Envelope {
			frame: Frame::Call(Call {
				request: 0,
				target: CallTarget::Handle(1),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: vec![2],
				stream: false,
				detached: false,
			}),
		};
		super::wire::encode_frame(&envelope, usize::MAX).expect("encode").len()
	}

	#[tokio::test]
	async fn a_full_byte_budget_blocks_calls_until_bytes_release() {
		let frame_size = empty_call_frame_size();
		let limits = Limits {
			in_flight: 8,
			queued: 8,
			frame: frame_size,
			queued_bytes: frame_size,
			..Limits::default()
		};
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, limits);

		let mut first = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let first_item = writer_rx.try_recv().expect("first frame");

		let mut second = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		tokio::task::yield_now().await;
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		assert!(writer_rx.try_recv().is_err(), "the byte budget is full");

		drop(first_item);
		let second_item = loop {
			if let Ok(item) = writer_rx.try_recv() {
				break item;
			}
			assert!(futures_util::poll!(second.as_mut()).is_pending());
			tokio::task::yield_now().await;
		};
		match outgoing_frame(second_item).frame {
			Frame::Call(call) => assert_eq!(call.request, 1),
			other => panic!("expected Call, got {other:?}"),
		}
		drop(second);
		drop(first);
	}

	#[tokio::test]
	async fn a_call_dropped_while_waiting_for_byte_budget_withdraws_its_exports() {
		let frame_size = one_grant_call_frame_size();
		let limits = Limits {
			in_flight: 8,
			queued: 8,
			frame: frame_size,
			queued_bytes: frame_size,
			..Limits::default()
		};
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Client, writer_tx, limits);
		let mut first = call_future(&endpoint, 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let first_item = writer_rx.try_recv().expect("first frame");

		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let mut second = call_future(
			&endpoint,
			1,
			0x1234,
			0,
			Box::new(move |handles: &dyn crate::Handles| {
				handles.begin_encode();
				let result = handles.put(&CapInner::Local(object.clone())).map(|_| Vec::new());
				if result.is_ok() {
					handles.commit_encode();
				} else {
					handles.rollback_encode();
				}
				result
			}),
		);
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		assert!(endpoint.object(2).is_some(), "the grant is held while waiting for budget");
		drop(second);
		assert!(endpoint.object(2).is_none(), "abandoning the call must withdraw the grant");
		drop(first_item);
		drop(first);
	}

	fn call_future(
		endpoint: &Arc<Endpoint>,
		target: u64,
		interface: u64,
		method: u16,
		params: crate::Encoder,
	) -> crate::BoxFuture<'static, Result<CallReply, Fault>> {
		let request = Caller::allocate_request(endpoint.as_ref());
		let endpoint = endpoint.clone();
		Box::pin(async move {
			let sent = Caller::send_call(
				endpoint,
				request,
				CallTarget::Handle(target),
				interface,
				method,
				params,
				CallStatus::new(),
				false,
			)
			.await?;
			sent.response.await.map_err(|error| error.fault)
		})
	}

	fn empty_encoder() -> crate::Encoder {
		Box::new(|_handles: &dyn crate::Handles| Ok(Vec::new()))
	}

	fn call_envelope(root: u64, request: u64) -> Envelope {
		Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Handle(root),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		}
	}

	async fn read_return(reader: &mut tokio::io::ReadHalf<DuplexStream>) -> (u64, Outcome) {
		let envelope = super::wire::read_frame(reader).await.expect("read").expect("frame");
		let Frame::Return(Return {
			request,
			outcome,
			..
		}) = envelope.frame
		else {
			panic!("expected Return");
		};
		(request, outcome)
	}

	#[tokio::test]
	async fn unknown_and_duplicate_cancels_are_ignored() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(HangingPart {
			started: Arc::new(Notify::new()),
			dropped: Arc::new(Notify::new()),
		})));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(999),
			},
		)
		.await
		.expect("unknown cancel");
		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(1),
			},
		)
		.await
		.expect("cancel");
		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(1),
			},
		)
		.await
		.expect("duplicate cancel");

		let (request, outcome) = read_return(&mut reader).await;
		assert_eq!(request, 1);
		match outcome {
			Outcome::Err(fault) => assert_eq!(fault.kind, FaultKind::Cancelled),
			_ => panic!("expected a cancelled outcome"),
		}

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn a_duplicate_request_id_is_rejected_and_closes_the_connection() {
		let (client_io, server_io) = duplex(64 * 1024);
		let dropped = Arc::new(Notify::new());
		let started = Arc::new(Notify::new());
		let object = Arc::new(Object::new().with(Arc::new(HangingPart {
			started: started.clone(),
			dropped: dropped.clone(),
		})));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		timeout(Duration::from_secs(1), started.notified()).await.expect("the handler did not start");
		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("duplicate call");

		// The id already belongs to a live call, so the server names the violation and closes.
		let envelope = super::wire::read_frame(&mut reader).await.expect("read").expect("reject frame");
		match envelope.frame {
			Frame::Reject(Reject {
				reason,
				running,
			}) => {
				assert!(reason.contains("duplicate request id"), "{reason}");
				assert!(running, "a connection-level rejection leaves the server running");
			}
			other => panic!("expected Reject, got {other:?}"),
		}
		let end = super::wire::read_frame(&mut reader).await.expect("read");
		assert!(end.is_none(), "expected the connection to close");
		timeout(Duration::from_secs(1), dropped.notified())
			.await
			.expect("the original call was not aborted");

		let error = timeout(Duration::from_secs(1), server)
			.await
			.expect("serve timed out")
			.expect("server task")
			.expect_err("a duplicate request id must fail the connection");
		assert_eq!(error.kind, FaultKind::Protocol);
		assert!(error.message.contains("duplicate request id"), "{error:?}");
	}

	#[tokio::test]
	async fn a_reject_handshake_frame_preserves_its_running_flag() {
		let (client_io, server_io) = duplex(64 * 1024);
		let (mut server_reader, mut server_writer) = split(server_io);
		let server = tokio::spawn(async move {
			super::wire::write_prelude(&mut server_writer).await.expect("prelude");
			super::wire::read_prelude(&mut server_reader).await.expect("prelude");
			let envelope =
				super::wire::read_frame(&mut server_reader).await.expect("read").expect("frame");
			assert!(matches!(envelope.frame, Frame::Hello(_)));
			super::wire::write_frame(
				&mut server_writer,
				&Envelope {
					frame: Frame::Reject(Reject {
						reason: "old protocol".to_owned(),
						running: false,
					}),
				},
			)
			.await
			.expect("reject");
		});

		let error = ClientConnection::connect(client_io, 0x1234)
			.await
			.expect_err("a reject frame must fail the handshake");
		assert_eq!(error.kind, FaultKind::IncompatibleDaemon);
		let incompatible = error.incompatible().expect("structured incompatible-daemon fault");
		assert_eq!(incompatible.reason, "old protocol");
		assert!(!incompatible.running, "the peer's running flag is carried through");
		assert!(!incompatible.hint.is_empty());
		server.await.expect("server task");
	}

	#[tokio::test]
	async fn a_mid_stream_reject_fails_pending_calls() {
		let (client_io, server_io) = duplex(64 * 1024);
		let (mut server_reader, mut server_writer) = split(server_io);
		let server = tokio::spawn(async move {
			super::wire::write_prelude(&mut server_writer).await.expect("prelude");
			super::wire::read_prelude(&mut server_reader).await.expect("prelude");
			let envelope =
				super::wire::read_frame(&mut server_reader).await.expect("read").expect("frame");
			assert!(matches!(envelope.frame, Frame::Hello(_)));
			super::wire::write_frame(
				&mut server_writer,
				&Envelope {
					frame: Frame::Welcome(Welcome {
						application: 0x1234,
						root: 1,
					}),
				},
			)
			.await
			.expect("welcome");
			let envelope =
				super::wire::read_frame(&mut server_reader).await.expect("read").expect("frame");
			assert!(matches!(envelope.frame, Frame::Call(_)));
			super::wire::write_frame(
				&mut server_writer,
				&Envelope {
					frame: Frame::Reject(Reject {
						reason: "duplicate request id 1".to_owned(),
						running: true,
					}),
				},
			)
			.await
			.expect("reject");
		});

		let client = ClientConnection::connect(client_io, 0x1234).await.expect("connect");
		let error = client
			.proxy()
			.call(0x1234, 0, empty_encoder())
			.await
			.expect_err("a Reject must fail the call");
		assert_eq!(error.kind, FaultKind::Protocol);
		assert!(error.message.contains("duplicate request id"), "{error:?}");
		server.await.expect("server task");
		drop(client);
	}

	#[tokio::test]
	async fn a_mid_stream_reject_fails_the_served_connection() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let _root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Reject(Reject {
					reason: "protocol violation".to_owned(),
					running: false,
				}),
			},
		)
		.await
		.expect("reject");

		let error = timeout(Duration::from_secs(1), server)
			.await
			.expect("serve timed out")
			.expect("server task")
			.expect_err("a Reject must fail serve");
		assert_eq!(error.kind, FaultKind::Protocol);
		assert!(error.message.contains("protocol violation"), "{error:?}");
	}

	#[tokio::test]
	async fn the_client_answers_an_inbound_call() {
		let (client_io, server_io) = duplex(64 * 1024);
		let (mut server_reader, mut server_writer) = split(server_io);
		let server = tokio::spawn(async move {
			super::wire::write_prelude(&mut server_writer).await.expect("prelude");
			super::wire::read_prelude(&mut server_reader).await.expect("prelude");
			let envelope =
				super::wire::read_frame(&mut server_reader).await.expect("read").expect("frame");
			assert!(matches!(envelope.frame, Frame::Hello(_)));
			super::wire::write_frame(
				&mut server_writer,
				&Envelope {
					frame: Frame::Welcome(Welcome {
						application: 0x1234,
						root: 1,
					}),
				},
			)
			.await
			.expect("welcome");

			// The client exports nothing yet, so the target is unknown but still answered.
			super::wire::write_frame(&mut server_writer, &call_envelope(1, 7)).await.expect("call");
			let (request, outcome) = read_return(&mut server_reader).await;
			assert_eq!(request, 7);
			match outcome {
				Outcome::Err(fault) => assert_eq!(fault.kind, FaultKind::Protocol),
				_ => panic!("expected a protocol fault"),
			}
		});

		let client = ClientConnection::connect(client_io, 0x1234).await.expect("connect");
		server.await.expect("server task");
		drop(client);
	}

	#[tokio::test]
	async fn a_silent_peer_times_out_the_handshake() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let limits = Limits {
			handshake: Some(Duration::from_millis(50)),
			..Limits::default()
		};
		let server = tokio::spawn(serve_with(server_io, object, 0x1234, limits));

		let error = timeout(Duration::from_secs(1), server)
			.await
			.expect("serve timed out")
			.expect("server task")
			.expect_err("a silent peer must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
		assert!(error.message.contains("handshake timed out"), "{error:?}");
		drop(client_io);
	}

	#[tokio::test]
	async fn a_silent_server_times_out_the_client_handshake() {
		let (client_io, server_io) = duplex(64 * 1024);
		let limits = Limits {
			handshake: Some(Duration::from_millis(50)),
			..Limits::default()
		};

		let error = ClientConnection::connect_with(client_io, 0x1234, limits)
			.await
			.expect_err("a silent server must fail the handshake");
		assert_eq!(error.kind, FaultKind::Disconnected);
		assert!(error.message.contains("handshake timed out"), "{error:?}");
		drop(server_io);
	}

	#[tokio::test]
	async fn a_post_handshake_frame_is_a_protocol_error() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		let mut tasks = JoinSet::new();
		let envelope = Envelope {
			frame: Frame::Hello(Hello {
				envelope_version: ENVELOPE_VERSION,
				application: 0x1234,
			}),
		};
		let fault = endpoint
			.handle_frame(envelope, &mut tasks)
			.await
			.expect("a post-handshake frame must be a protocol error");
		assert_eq!(fault.kind, FaultKind::Protocol);
		assert!(fault.message.contains("unexpected"), "{fault:?}");
		match outgoing_frame(writer_rx.try_recv().expect("reject")).frame {
			Frame::Reject(Reject {
				reason,
				running,
			}) => {
				assert!(reason.contains("unexpected"), "{reason}");
				assert!(running, "a protocol rejection closes the connection, not the process");
			}
			other => panic!("expected Reject, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn a_hanging_handler_is_aborted_at_the_drain_deadline() {
		let (client_io, server_io) = duplex(64 * 1024);
		let started = Arc::new(Notify::new());
		let dropped = Arc::new(Notify::new());
		let object = Arc::new(Object::new().with(Arc::new(HangingPart {
			started: started.clone(),
			dropped: dropped.clone(),
		})));
		let limits = Limits {
			drain: Duration::from_millis(50),
			..Limits::default()
		};
		let server = tokio::spawn(serve_with(server_io, object, 0x1234, limits));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		timeout(Duration::from_secs(1), started.notified()).await.expect("the handler did not start");
		// Half-close: the server sees EOF, drains, and hits the deadline.
		writer.shutdown().await.expect("shutdown writes");
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
		timeout(Duration::from_secs(1), dropped.notified())
			.await
			.expect("the handler was not aborted at the drain deadline");
		drop(reader);
	}

	#[test]
	fn a_failed_encode_rolls_back_server_exports() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		Handles::begin_encode(endpoint.as_ref());
		let handle = Handles::put(endpoint.as_ref(), &CapInner::Local(object)).expect("export");
		assert!(endpoint.object(handle).is_some());
		Handles::rollback_encode(endpoint.as_ref());
		assert!(endpoint.object(handle).is_none(), "the grant was not withdrawn");
	}

	#[test]
	fn a_committed_encode_keeps_server_exports() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		Handles::begin_encode(endpoint.as_ref());
		let handle = Handles::put(endpoint.as_ref(), &CapInner::Local(object)).expect("export");
		Handles::commit_encode(endpoint.as_ref());
		assert!(endpoint.object(handle).is_some());
		endpoint.release(handle);
		assert!(endpoint.object(handle).is_none());
	}

	#[tokio::test]
	async fn an_unknown_release_is_ignored() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Release(999),
			},
		)
		.await
		.expect("unknown release");
		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		let (request, outcome) = read_return(&mut reader).await;
		assert_eq!(request, 1);
		assert!(matches!(outcome, Outcome::Ok(_)), "{outcome:?}");

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn an_unknown_interface_is_a_per_call_fault() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		let envelope = Envelope {
			frame: Frame::Call(Call {
				request: 1,
				target: CallTarget::Handle(root),
				interface: 0xdead_beef,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		super::wire::write_frame(&mut writer, &envelope).await.expect("call");
		let (request, outcome) = read_return(&mut reader).await;
		assert_eq!(request, 1);
		match outcome {
			Outcome::Err(fault) => assert_eq!(fault.kind, FaultKind::UnknownInterface),
			_ => panic!("expected an unknown interface fault"),
		}

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn a_wrong_target_handle_is_a_protocol_fault() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let _root = handshake(&mut reader, &mut writer).await;

		// Handle 1 is the root; targeting any other handle is a protocol violation.
		super::wire::write_frame(&mut writer, &call_envelope(2, 1)).await.expect("call");
		let (request, outcome) = read_return(&mut reader).await;
		assert_eq!(request, 1);
		match outcome {
			Outcome::Err(fault) => assert_eq!(fault.kind, FaultKind::Protocol),
			_ => panic!("expected a protocol fault"),
		}

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn a_cancel_racing_a_return_keeps_the_connection_working() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(1),
			},
		)
		.await
		.expect("cancel");
		let (_, outcome) = read_return(&mut reader).await;
		assert!(matches!(
			outcome,
			Outcome::Ok(_)
				| Outcome::Err(Fault {
					kind: FaultKind::Cancelled,
					..
				})
		));

		super::wire::write_frame(&mut writer, &call_envelope(root, 2)).await.expect("second call");
		let (request, outcome) = read_return(&mut reader).await;
		assert_eq!(request, 2);
		assert!(matches!(outcome, Outcome::Ok(_)));

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	struct HalfCloseStreamPart;

	impl Part for HalfCloseStreamPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			Box::pin(async {
				let stream =
					crate::Stream::<u32, Fault>::spawn(crate::StreamMode::reliable(2), |tx| async move {
						for value in 0..1 {
							tx.send(value).await.map_err(|_| Fault::internal("closed"))?;
						}
						Ok(())
					});
				Ok(Reply::Stream(stream.into_reply().expect("local stream reply")))
			})
		}
	}

	#[tokio::test]
	async fn a_clean_half_close_still_delivers_a_stream() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(HalfCloseStreamPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		super::wire::write_frame(&mut writer, &call_envelope(root, 1)).await.expect("call");
		writer.shutdown().await.expect("shutdown writes");

		let mut saw_return = false;
		let mut items = 0;
		let mut saw_end = false;
		while !(saw_return && saw_end) {
			let frame = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
				.await
				.expect("half-closed stream timed out")
				.expect("read")
				.expect("frame");
			match frame.frame {
				Frame::Return(Return {
					request: 1,
					outcome: Outcome::Ok(_),
					..
				}) => saw_return = true,
				Frame::StreamItem(item) => {
					assert_eq!(item.request, 1);
					items += 1;
				}
				Frame::StreamEnd(end) => {
					assert_eq!(end.request, 1);
					assert!(end.fault.is_none(), "{:?}", end.fault);
					saw_end = true;
				}
				other => panic!("unexpected frame {other:?}"),
			}
		}
		assert_eq!(items, 1);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}
	#[tokio::test]
	async fn healthy_return_releases_acknowledgement_and_execution_permits() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				in_flight: 1,
				unacknowledged_calls: 1,
				queued: 2,
				..Limits::default()
			},
		);
		let permit = endpoint.outbound_permits.clone().try_acquire_owned().expect("execution permit");
		let ack = endpoint.acknowledgements.clone().try_acquire_owned().expect("ack permit");
		let status = CallStatus::new();
		endpoint.sent_requests.lock().unwrap().insert(
			9,
			SentRequest {
				status: Some(status.clone()),
				grants: Vec::new(),
				ack,
				permit: Some(permit),
				waiter: None,
				kind: RequestKind::Unary,
			},
		);
		let mut tasks = JoinSet::new();
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::Return(Return {
							request: 9,
							outcome: Outcome::Ok(Vec::new()),
							result_grants: Vec::new(),
							unused_grants: Vec::new(),
							retained: false,
						}),
					},
					&mut tasks,
				)
				.await
				.is_none()
		);
		assert_eq!(endpoint.acknowledgements.available_permits(), 1);
		assert_eq!(endpoint.outbound_permits.available_permits(), 1);
		assert!(matches!(
			status.outcome(),
			crate::call::NodeOutcome::Success {
				retained: false
			}
		));
	}

	#[tokio::test]
	async fn orphaned_stream_grants_use_control_budget_under_data_backpressure() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		// Hold the only ordinary queue slot so a lossy try_write would drop the release.
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		let mut tasks = JoinSet::new();
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::StreamItem(StreamItem {
							request: 77,
							item: Vec::new(),
							grants: vec![42],
						}),
					},
					&mut tasks,
				)
				.await
				.is_none()
		);
		let item = writer_rx.try_recv().expect("control release");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		assert!(matches!(frame.frame, Frame::Release(42)));

		// Unconsumed grants from an existing stream decoder also use the bounded path.
		let cleanup = ImportCleanup::new();
		let handles = super::MessageHandles::for_cleanup_result(endpoint.clone(), vec![43], cleanup);
		drop(handles);
		let item = writer_rx.try_recv().expect("second control release");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		assert!(matches!(frame.frame, Frame::Release(43)));
		drop(_data_slot);
	}

	#[tokio::test]
	async fn control_overflow_for_orphaned_stream_grants_closes_and_drops_exports() {
		let (writer_tx, _writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		// Drain the entire control budget (queued + retained_answers).
		let _control1 = endpoint.control.clone().try_acquire_owned().expect("control 1");
		let _control2 = endpoint.control.clone().try_acquire_owned().expect("control 2");
		let object = Arc::new(Object::new());
		let _exported = endpoint.export(&object);
		let mut tasks = JoinSet::new();
		let _ = endpoint
			.handle_frame(
				Envelope {
					frame: Frame::StreamItem(StreamItem {
						request: 88,
						item: Vec::new(),
						grants: vec![44],
					}),
				},
				&mut tasks,
			)
			.await;
		assert!(endpoint.is_closed(), "control cleanup overflow must close the connection");
		assert!(
			endpoint.exports.lock().unwrap().is_empty(),
			"closing the connection must drop exported objects"
		);
	}

	#[tokio::test]
	async fn retained_question_ids_reject_reuse_until_finish() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(Role::Server, writer_tx, Limits::default());
		let reply = PromisedReply::new(Vec::new(), ());
		{
			let mut questions = endpoint.questions.lock().unwrap();
			questions.entries.insert(
				7,
				Question::Done {
					reply: Ok(Arc::new(reply)),
				},
			);
			questions.retained = 1;
		}
		let error = endpoint.reserve_request(7).expect_err("retained id must be rejected");
		assert_eq!(error.kind, FaultKind::Protocol, "{error:?}");
		{
			let questions = endpoint.questions.lock().unwrap();
			assert!(matches!(questions.entries.get(&7), Some(Question::Done { .. })));
			assert_eq!(questions.retained, 1);
		}
		let mut tasks = JoinSet::new();
		let rejected = endpoint
			.handle_frame(
				Envelope {
					frame: Frame::Call(Call {
						request: 7,
						target: CallTarget::Handle(1),
						interface: 0x1234,
						method: 0,
						params: Vec::new(),
						grants: Vec::new(),
						stream: false,
						detached: false,
					}),
				},
				&mut tasks,
			)
			.await
			.expect("reusing a retained id must fail the frame");
		assert_eq!(rejected.kind, FaultKind::Protocol, "{rejected:?}");
		let rejection = writer_rx.try_recv().expect("duplicate rejection");
		let envelope: Envelope = cotter_codec::from_bytes(&rejection.bytes).expect("frame");
		assert!(matches!(envelope.frame, Frame::Reject(_)));
		{
			let questions = endpoint.questions.lock().unwrap();
			assert!(matches!(questions.entries.get(&7), Some(Question::Done { .. })));
			assert_eq!(questions.retained, 1);
		}

		// A live call and a finished pending question are also reserved.
		assert!(endpoint.reserve_request(8).is_ok());
		assert!(endpoint.reserve_request(8).is_err(), "live id must be rejected");
		endpoint.requests.lock().unwrap().remove(&8);
		endpoint.questions.lock().unwrap().entries.remove(&8);
		endpoint.questions.lock().unwrap().entries.insert(
			9,
			Question::Pending {
				waiters: Vec::new(),
				finished: true,
			},
		);
		assert!(endpoint.reserve_request(9).is_err(), "finished pending id must be rejected");
		endpoint.questions.lock().unwrap().entries.remove(&9);

		let mut tasks = JoinSet::new();
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::Finish(7),
					},
					&mut tasks,
				)
				.await
				.is_none()
		);
		{
			let questions = endpoint.questions.lock().unwrap();
			assert_eq!(questions.retained, 0);
			assert!(!questions.entries.contains_key(&7));
		}
		assert!(endpoint.reserve_request(7).is_ok(), "Finish should release the request id");
	}
	#[tokio::test]
	async fn queued_stream_capability_imports_use_bounded_cleanup_until_handoff() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");

		let cleanup = ImportCleanup::new();
		let handles =
			super::MessageHandles::for_cleanup_result(endpoint.clone(), vec![42], cleanup.clone());
		let value = Handles::take(&handles, 42, std::any::TypeId::of::<CapInner>()).expect("import");
		let inner = *value.downcast::<CapInner>().expect("capability inner");
		let capability = Cap::<DummySession>::from_inner(inner);
		drop(handles);

		let queue = Arc::new(crate::stream::RemoteQueue::new());
		queue.start(1);
		let handoff = Box::new(move || cleanup.handoff());
		queue.push_with_handoff(Box::new(capability), handoff).expect("queue stream capability item");
		// Dropping the stream's queue before handoff drops the buffered import while bounded.
		drop(queue);
		let item = writer_rx.try_recv().expect("bounded control release");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		assert!(matches!(frame.frame, Frame::Release(42)));

		let cleanup = ImportCleanup::new();
		let handles =
			super::MessageHandles::for_cleanup_result(endpoint.clone(), vec![43], cleanup.clone());
		let value = Handles::take(&handles, 43, std::any::TypeId::of::<CapInner>()).expect("import");
		let inner = *value.downcast::<CapInner>().expect("capability inner");
		let capability = Cap::<DummySession>::from_inner(inner);
		drop(handles);
		// After handoff the ordinary lossy path is used, so a saturated data queue drops the
		// release instead of consuming control budget or closing the connection.
		cleanup.handoff();
		drop(capability);
		assert!(writer_rx.try_recv().is_err(), "handoff must restore best-effort releases");
		assert!(!endpoint.is_closed());
		drop(_data_slot);
	}

	#[tokio::test]
	async fn immediate_request_id_reuse_after_return_is_accepted() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let server = tokio::spawn(serve(server_io, object, 0x1234));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;

		for index in 0..128u64 {
			let request = index + 1;
			super::wire::write_frame(&mut writer, &call_envelope(root, request))
				.await
				.expect("first call");
			let (returned, outcome) = read_return(&mut reader).await;
			assert_eq!(returned, request);
			assert!(matches!(outcome, Outcome::Ok(_)));

			// The peer can reuse the ID immediately after reading the queued Return. The handler's
			// reservation must already be retired so admission does not race it.
			super::wire::write_frame(&mut writer, &call_envelope(root, request))
				.await
				.expect("reused call");
			let (returned, outcome) = read_return(&mut reader).await;
			assert_eq!(returned, request, "immediate reuse was rejected or delayed");
			assert!(matches!(outcome, Outcome::Ok(_)));
		}

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	#[tokio::test]
	async fn an_unpolled_middle_publishes_resolved_status_to_a_grandchild() {
		let (client_io, server_io) = duplex(64 * 1024);
		let application = 0x1234;
		let frame_limit = Limits::default().frame;
		let (mut reader, mut writer) = split(server_io);
		let server = tokio::spawn(async move {
			let completion =
				super::accept_handshake_policy(&mut reader, &mut writer, frame_limit, |_| {
					super::HandshakeResponse::Accept {
						application,
						object: Arc::new(Object::new().with(Arc::new(NoopPart))),
						tag: (),
					}
				})
				.await
				.expect("server handshake");
			assert!(matches!(completion, super::HandshakeCompletion::Accept { .. }));
			for _ in 0..2 {
				let envelope = super::wire::read_frame_with(&mut reader, frame_limit)
					.await
					.expect("read")
					.expect("frame");
				assert!(matches!(envelope.frame, Frame::Call(_)));
			}
			super::wire::write_frame_with(
				&mut writer,
				&Envelope {
					frame: Frame::Return(Return {
						request: 1,
						outcome: Outcome::Err(Fault::promise_unavailable("gone")),
						result_grants: Vec::new(),
						unused_grants: Vec::new(),
						retained: false,
					}),
				},
				frame_limit,
			)
			.await
			.expect("write child return");
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			super::wire::write_frame_with(
				&mut writer,
				&Envelope {
					frame: Frame::Return(Return {
						request: 0,
						outcome: Outcome::Ok(Vec::new()),
						result_grants: Vec::new(),
						unused_grants: Vec::new(),
						retained: false,
					}),
				},
				frame_limit,
			)
			.await
			.expect("write parent return");
		});
		let connection = ClientConnection::connect(client_io, application).await.expect("connect");
		let proxy = connection.proxy().clone();
		let parent = proxy.call_future::<Cap<DummySession>, Fault>(
			0x1234,
			0,
			false,
			empty_encoder(),
			Box::new(|_| Err(Fault::internal("unused decode"))),
		);
		let child = parent.proxy().call_future::<Cap<DummySession>, Fault>(
			0x1234,
			1,
			false,
			empty_encoder(),
			Box::new(|_| Err(Fault::internal("unused decode"))),
		);
		let child_view: Cap<DummySession> = child.clone();
		let mut child = Box::pin(child);
		assert!(futures_util::poll!(child.as_mut()).is_pending());
		// Dropping the middle future leaves its startup and status alive through the view, but
		// nobody awaits its response directly.
		drop(child);
		tokio::time::timeout(std::time::Duration::from_secs(1), server)
			.await
			.expect("server timed out")
			.expect("server task");
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;

		let grandchild = CapClient::proxy(&*child_view).call_future::<u64, Fault>(
			0x1234,
			2,
			false,
			empty_encoder(),
			Box::new(|_| Ok(0)),
		);
		let mut grandchild = Box::pin(grandchild);
		match futures_util::poll!(grandchild.as_mut()) {
			std::task::Poll::Ready(Err(fault)) => {
				assert_eq!(fault.kind, FaultKind::ResourceLimit, "{fault:?}");
			}
			other => panic!("grandchild should fail from resolved middle status, got {other:?}"),
		}
		drop(child_view);
		drop(parent);
		drop(connection);
	}
	#[tokio::test]
	async fn no_waiter_unary_result_grants_use_control_budget() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		let permit = endpoint.outbound_permits.clone().try_acquire_owned().expect("execution permit");
		let ack = endpoint.acknowledgements.clone().try_acquire_owned().expect("ack permit");
		endpoint.sent_requests.lock().unwrap().insert(
			9,
			SentRequest {
				status: Some(CallStatus::new()),
				grants: Vec::new(),
				ack,
				permit: Some(permit),
				waiter: None,
				kind: RequestKind::Unary,
			},
		);
		let mut tasks = JoinSet::new();
		assert!(
			endpoint
				.handle_frame(
					Envelope {
						frame: Frame::Return(Return {
							request: 9,
							outcome: Outcome::Ok(Vec::new()),
							result_grants: vec![42],
							unused_grants: Vec::new(),
							retained: false,
						}),
					},
					&mut tasks,
				)
				.await
				.is_none()
		);
		let item = writer_rx.try_recv().expect("control release");
		let frame: Envelope = cotter_codec::from_bytes(&item.bytes).expect("frame");
		assert!(matches!(frame.frame, Frame::Release(42)));
		drop(_data_slot);
	}

	#[tokio::test]
	async fn successful_reply_handoff_restores_best_effort_import_release() {
		let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<Outgoing>();
		let endpoint = Endpoint::new(
			Role::Client,
			writer_tx,
			Limits {
				queued: 1,
				retained_answers: 1,
				..Limits::default()
			},
		);
		let _data_slot = endpoint.queue.clone().try_acquire_owned().expect("data slot");
		let cleanup = ImportCleanup::new();
		let handles = Arc::new(super::MessageHandles::for_cleanup_result(
			endpoint.clone(),
			vec![43],
			cleanup.clone(),
		));
		let value = Handles::take(&*handles, 43, std::any::TypeId::of::<CapInner>()).expect("import");
		let inner = *value.downcast::<CapInner>().expect("capability inner");
		let capability = Cap::<DummySession>::from_inner(inner);
		let reply = crate::CallReply::with_status_and_cleanup(
			Vec::new(),
			handles.clone(),
			false,
			cleanup.clone(),
		);
		reply.handoff_imports();
		drop(reply);
		drop(handles);
		drop(capability);
		assert!(writer_rx.try_recv().is_err(), "handoff must restore best-effort release");
		assert!(!endpoint.is_closed());
		drop(_data_slot);
	}

	#[tokio::test]
	async fn immediate_stream_request_reuse_after_end_is_accepted() {
		let (client_io, server_io) = duplex(64 * 1024);
		let object = Arc::new(Object::new().with(Arc::new(HalfCloseStreamPart)));
		let server = tokio::spawn(serve_with(
			server_io,
			object,
			0x1234,
			Limits {
				streams: 1,
				..Limits::default()
			},
		));
		let (mut reader, mut writer) = split(client_io);
		let root = handshake(&mut reader, &mut writer).await;
		let stream_call = |request| Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Handle(root),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: true,
				detached: false,
			}),
		};
		for _ in 0..2 {
			super::wire::write_frame(&mut writer, &stream_call(1)).await.expect("stream call");
			let mut saw_return = false;
			let mut saw_end = false;
			let mut items = 0;
			while !(saw_return && saw_end) {
				let frame = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
					.await
					.expect("stream frame timed out")
					.expect("read")
					.expect("frame");
				match frame.frame {
					Frame::Return(Return {
						request: 1,
						outcome: Outcome::Ok(_),
						retained: false,
						..
					}) => saw_return = true,
					Frame::StreamItem(item) => {
						assert_eq!(item.request, 1);
						items += 1;
					}
					Frame::StreamEnd(end) => {
						assert_eq!(end.request, 1);
						assert!(end.fault.is_none(), "{:?}", end.fault);
						saw_end = true;
					}
					other => panic!("unexpected stream frame {other:?}"),
				}
			}
			assert_eq!(items, 1);
		}
		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}

	struct PromisedTargetPart {
		recorded: Arc<Notify>,
		started: Arc<Notify>,
	}

	impl Part for PromisedTargetPart {
		fn interface(&self) -> u64 {
			0x2345
		}

		fn detached(&self, method: u16) -> bool {
			method == 0
		}

		fn dispatch<'a>(
			&'a self,
			method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let recorded = self.recorded.clone();
			let started = self.started.clone();
			Box::pin(async move {
				if method == 0 {
					recorded.notify_one();
				} else {
					started.notify_one();
				}
				Ok(Reply::Value(Vec::new()))
			})
		}
	}

	struct PromisedRootPart {
		started: Arc<Notify>,
		gate: Arc<Notify>,
		child: Cap<DummySession>,
	}

	impl Part for PromisedRootPart {
		fn interface(&self) -> u64 {
			0x1234
		}

		fn dispatch<'a>(
			&'a self,
			method: u16,
			_params: &'a [u8],
			_handles: &'a dyn crate::Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let started = self.started.clone();
			let gate = self.gate.clone();
			let child = self.child.clone();
			Box::pin(async move {
				match method {
					0 => {
						started.notify_one();
						gate.notified().await;
						Ok(Reply::Promised(PromisedReply::new(Vec::new(), child)))
					}
					_ => Ok(Reply::Value(Vec::new())),
				}
			})
		}
	}

	fn promised_call(request: u64, method: u16, detached: bool) -> Envelope {
		Envelope {
			frame: Frame::Call(Call {
				request,
				target: CallTarget::Promised(PromisedAnswer {
					request: 0,
					path: Vec::new(),
				}),
				interface: 0x2345,
				method,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached,
			}),
		}
	}

	#[tokio::test]
	async fn declared_detached_promised_calls_use_the_resolved_policy_after_cancel() {
		let (client_io, server_io) = duplex(64 * 1024);
		let started = Arc::new(Notify::new());
		let gate = Arc::new(Notify::new());
		let recorded = Arc::new(Notify::new());
		let non_detached_started = Arc::new(Notify::new());
		let target = Arc::new(PromisedTargetPart {
			recorded: recorded.clone(),
			started: non_detached_started.clone(),
		});
		let child = Cap::<DummySession>::local(Arc::new(Object::new().with(target)));
		let root = Arc::new(Object::new().with(Arc::new(PromisedRootPart {
			started: started.clone(),
			gate: gate.clone(),
			child,
		})));
		let server = tokio::spawn(serve(server_io, root, 0x1234));

		let (mut reader, mut writer) = split(client_io);
		let root_handle = handshake(&mut reader, &mut writer).await;
		let parent = Envelope {
			frame: Frame::Call(Call {
				request: 0,
				target: CallTarget::Handle(root_handle),
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		super::wire::write_frame(&mut writer, &parent).await.expect("parent call");
		timeout(Duration::from_secs(1), started.notified()).await.expect("parent did not start");
		super::wire::write_frame(&mut writer, &promised_call(1, 0, true))
			.await
			.expect("detached child");
		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(1),
			},
		)
		.await
		.expect("cancel detached");
		super::wire::write_frame(&mut writer, &promised_call(2, 1, true))
			.await
			.expect("non-detached child");
		super::wire::write_frame(
			&mut writer,
			&Envelope {
				frame: Frame::Cancel(2),
			},
		)
		.await
		.expect("cancel non-detached");
		let barrier = Envelope {
			frame: Frame::Call(Call {
				request: 3,
				target: CallTarget::Handle(root_handle),
				interface: 0x1234,
				method: 1,
				params: Vec::new(),
				grants: Vec::new(),
				stream: false,
				detached: false,
			}),
		};
		super::wire::write_frame(&mut writer, &barrier).await.expect("barrier");
		let mut outcomes = std::collections::HashMap::new();
		while !outcomes.contains_key(&3) {
			let envelope = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
				.await
				.expect("barrier return timed out")
				.expect("read")
				.expect("frame");
			if let Frame::Return(Return {
				request,
				outcome,
				..
			}) = envelope.frame
			{
				outcomes.insert(request, outcome);
			}
		}
		gate.notify_one();
		while !(outcomes.contains_key(&1) && outcomes.contains_key(&2)) {
			let envelope = timeout(Duration::from_secs(1), super::wire::read_frame(&mut reader))
				.await
				.expect("child return timed out")
				.expect("read")
				.expect("frame");
			if let Frame::Return(Return {
				request,
				outcome,
				..
			}) = envelope.frame
			{
				outcomes.insert(request, outcome);
			}
		}
		timeout(Duration::from_secs(1), recorded.notified())
			.await
			.expect("the resolved detached target did not run");
		assert!(matches!(outcomes.get(&1), Some(Outcome::Ok(_))), "{outcomes:?}");
		match outcomes.get(&2) {
			Some(Outcome::Err(Fault {
				kind: FaultKind::Cancelled,
				..
			})) => {}
			other => panic!("expected the non-detached target to be cancelled, got {other:?}"),
		}
		assert!(timeout(Duration::from_millis(20), non_detached_started.notified()).await.is_err());

		drop(writer);
		drop(reader);
		let result =
			timeout(Duration::from_secs(1), server).await.expect("serve timed out").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	}
}
