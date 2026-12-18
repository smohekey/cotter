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
	collections::{HashMap, hash_map::Entry},
	fmt,
	ops::Deref,
	panic::AssertUnwindSafe,
	sync::{
		Arc, Mutex, OnceLock, Weak,
		atomic::{AtomicU64, Ordering},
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
	BoxFuture, CallReply, Caller, Encoder, Fault, Limits, Object, Proxy, RawStream, Reply,
	StreamDecoder,
	cap::{CapInner, ReleaseOnDrop, RemoteCap},
	error::restart_hint,
	stream::{RemoteQueue, StreamReply, StreamStep},
	wire::{
		self, Call, Envelope, Frame, Hello, Outcome, Reject, Return, StreamCredit, StreamEnd,
		StreamItem, StreamStart, Welcome, WireError,
	},
};

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Vec<u8>, Fault>>>>>;
type Requests = Arc<Mutex<HashMap<u64, CancellationToken>>>;
type OutboundStreams = Arc<Mutex<HashMap<u64, OutboundStream>>>;
type InboundStreams = Arc<Mutex<HashMap<u64, Arc<InboundStream>>>>;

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
	_slot: OwnedSemaphorePermit,
	_bytes: OwnedSemaphorePermit,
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

	/// Grants captured for an encode whose frame has not been queued yet.
	///
	/// A call encodes its parameters before it can size the frame and wait for queue budget. The
	/// grants stay here until the frame is sent or the call future is dropped; on drop they are
	/// released so an abandoned call never leaves stray exports behind.
	static DEFERRED_GRANTS: RefCell<Option<Vec<u64>>> = const { RefCell::new(None) };
}

/// One end of a connection: both halves of the protocol, for either role.
pub(crate) struct Endpoint {
	role: Role,
	/// Set when the connection stops, waking slot waiters and pending calls.
	state: watch::Sender<Option<Fault>>,
	/// Cancelled only for an explicit graceful shutdown, ending active stream pumps with a
	/// terminal shutdown fault instead of waiting for the drain deadline.
	stream_shutdown: CancellationToken,
	/// The writer's own failure, which outranks the reader's stop reason.
	fault: Mutex<Option<Fault>>,
	/// Taken out to let the writer drain and exit.
	writer: Mutex<Option<mpsc::UnboundedSender<Outgoing>>>,
	queue: Arc<Semaphore>,
	queue_bytes: Arc<Semaphore>,
	permits: Arc<Semaphore>,
	pending: Pending,
	requests: Requests,
	/// Streams this endpoint initiated and is consuming.
	outbound_streams: OutboundStreams,
	/// Streams this endpoint is serving to the peer.
	inbound_streams: InboundStreams,
	exports: Mutex<HashMap<u64, Export>>,
	next_handle: AtomicU64,
	next_request: AtomicU64,
	cancellations: AtomicU64,
	/// Wakes the idle timer when a frame is queued, for either direction.
	activity: tokio::sync::Notify,
	limits: Limits,
	me: OnceLock<Weak<Endpoint>>,
}

impl Endpoint {
	fn new(role: Role, writer: mpsc::UnboundedSender<Outgoing>, limits: Limits) -> Arc<Self> {
		let (state, _) = watch::channel(None);
		let endpoint = Arc::new(Self {
			role,
			state,
			stream_shutdown: CancellationToken::new(),
			fault: Mutex::new(None),
			writer: Mutex::new(Some(writer)),
			queue: Arc::new(Semaphore::new(limits.queued)),
			queue_bytes: Arc::new(Semaphore::new(limits.queued_bytes)),
			permits: Arc::new(Semaphore::new(limits.in_flight)),
			pending: Arc::new(Mutex::new(HashMap::new())),
			requests: Arc::new(Mutex::new(HashMap::new())),
			outbound_streams: Arc::new(Mutex::new(HashMap::new())),
			inbound_streams: Arc::new(Mutex::new(HashMap::new())),
			exports: Mutex::new(HashMap::new()),
			next_handle: AtomicU64::new(ROOT_HANDLE + 1),
			next_request: AtomicU64::new(0),
			cancellations: AtomicU64::new(0),
			activity: tokio::sync::Notify::new(),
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
		!self.pending.lock().unwrap().is_empty()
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
		self.record_fault(fault.clone());
		self.stop();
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
		self.send(Outgoing {
			bytes,
			_slot: slot,
			_bytes: byte_slot,
		})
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
					_slot: slot,
					_bytes: byte_slot,
				});
			}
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
		fail_pending(&self.pending, fault.clone());
		self.state.send_replace(Some(fault));
		self.close_writer();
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

	fn accept_stream_start(&self, request: u64, outcome: Outcome) {
		let start = {
			let mut streams = self.outbound_streams.lock().unwrap();
			let Some(entry) = streams.get_mut(&request) else {
				return;
			};
			entry.start.take()
		};
		let Some(start) = start else {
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
		}
	}

	fn accept_stream_item(self: &Arc<Self>, request: u64, bytes: Vec<u8>) -> Option<Fault> {
		let target = {
			let streams = self.outbound_streams.lock().unwrap();
			streams.get(&request).map(|entry| (entry.queue.clone(), entry.decoder.clone()))
		};
		let (queue, decoder) = target?;
		let handles: &dyn Handles = self.as_ref();
		match decoder(&bytes, handles) {
			Ok(value) => queue.push(value).err(),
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

			let handles: &dyn Handles = self.as_ref();
			let step = tokio::select! {
				biased;
				_ = token.cancelled() => return,
				_ = self.stream_shutdown.cancelled() => break 'pump Some(Fault::shutdown()),
				step = AssertUnwindSafe(stream.next(handles)).catch_unwind() => step,
			};
			let step = match step {
				Ok(step) => step,
				Err(_) => {
					let grants = take_deferred_grants();
					for handle in grants {
						self.release(handle);
					}
					StreamStep::End(Some(Fault::internal("stream item encode panicked")))
				}
			};
			match step {
				StreamStep::Item {
					bytes,
					grants,
				} => {
					let mut grant_guard = GrantGuard {
						endpoint: self,
						handles: grants,
						committed: false,
					};
					let envelope = Envelope {
						frame: Frame::StreamItem(StreamItem {
							request,
							item: bytes,
						}),
					};
					if self.write(envelope).await.is_err() {
						return;
					}
					grant_guard.commit();
				}
				StreamStep::End(fault) => break 'pump fault,
			}
		};
		let envelope = Envelope {
			frame: Frame::StreamEnd(StreamEnd {
				request,
				fault: terminal,
			}),
		};
		let _ = self.write(envelope).await;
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
							result = &mut read => break result.map_err(WireError::into_fault),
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
		fail_pending(&self.pending, end.clone());
		self.state.send_replace(Some(end));
		self.close_writer();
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
			}) => {
				if let Some(sender) = self.pending.lock().unwrap().remove(&request) {
					let result = match outcome {
						Outcome::Ok(bytes) => Ok(bytes),
						Outcome::Err(fault) => Err(fault),
					};
					let _ = sender.send(result);
				} else {
					self.accept_stream_start(request, outcome);
				}
				None
			}
			Frame::Cancel(request) => {
				if let Some(token) = self.requests.lock().unwrap().get(&request) {
					token.cancel();
					self.cancellations.fetch_add(1, Ordering::Relaxed);
				}
				None
			}
			Frame::Release(handle) => {
				self.release(handle);
				None
			}
			Frame::StreamItem(StreamItem {
				request,
				item,
			}) => self.accept_stream_item(request, item),
			Frame::StreamEnd(StreamEnd {
				request,
				fault,
			}) => {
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

	async fn accept_call(self: &Arc<Self>, call: Call, tasks: &mut JoinSet<()>) -> Option<Fault> {
		let Some(target) = self.object(call.target) else {
			let response = Envelope {
				frame: Frame::Return(Return {
					request: call.request,
					outcome: Outcome::Err(Fault::protocol(format!("unknown target handle {}", call.target))),
				}),
			};
			let _ = self.write(response).await;
			return None;
		};

		let token = CancellationToken::new();
		let accepted = {
			let mut table = self.requests.lock().unwrap();
			match table.entry(call.request) {
				Entry::Occupied(_) => false,
				Entry::Vacant(entry) => {
					entry.insert(token.clone());
					true
				}
			}
		};
		if !accepted {
			// The id already belongs to a live call, so answering this frame would be ambiguous.
			// Tell the peer why, then tear the connection down.
			let reason = format!("duplicate request id {}", call.request);
			let rejection = Envelope {
				frame: Frame::Reject(Reject {
					reason: reason.clone(),
					running: true,
				}),
			};
			let _ = self.write(rejection).await;
			return Some(Fault::protocol(reason));
		}

		let detached = target.detached(call.interface, call.method);
		let mut state = self.state.subscribe();
		if let Some(fault) = state.borrow().clone() {
			return Some(fault);
		}
		let permit = tokio::select! {
			biased;
			_ = state.changed() => return Some(self.closed_fault()),
			permit = self.permits.clone().acquire_owned() => match permit {
				Ok(permit) => permit,
				Err(_) => return Some(Fault::disconnected("the connection closed")),
			},
		};
		if let Some(fault) = self.state.borrow().clone() {
			return Some(fault);
		}

		let endpoint = self.clone();
		tasks.spawn(async move {
			let permit = permit;
			let dispatch = AssertUnwindSafe(target.dispatch(
				call.interface,
				call.method,
				&call.params,
				endpoint.as_ref(),
			))
			.catch_unwind();
			let result = if detached {
				dispatch.await
			} else {
				// Prefer a finished handler: cancellation only wins while the call is pending.
				tokio::select! {
					biased;
					result = dispatch => result,
					_ = token.cancelled() => Ok(Err(Fault::cancelled())),
				}
			};
			match result {
				Ok(Ok(Reply::Value(bytes))) => {
					endpoint.requests.lock().unwrap().remove(&call.request);
					let response = Envelope {
						frame: Frame::Return(Return {
							request: call.request,
							outcome: Outcome::Ok(bytes),
						}),
					};
					let _ = endpoint.write(response).await;
				}
				Ok(Ok(Reply::Stream(stream))) => {
					let _guard = InboundStreamGuard {
						endpoint: endpoint.clone(),
						request: call.request,
					};
					if token.is_cancelled() {
						let response = Envelope {
							frame: Frame::Return(Return {
								request: call.request,
								outcome: Outcome::Err(Fault::cancelled()),
							}),
						};
						let _ = endpoint.write(response).await;
						return;
					}
					if endpoint.stream_shutdown.is_cancelled() {
						let response = Envelope {
							frame: Frame::Return(Return {
								request: call.request,
								outcome: Outcome::Err(Fault::shutdown()),
							}),
						};
						let _ = endpoint.write(response).await;
						return;
					}
					let window = stream.window();
					if window == 0 || window > endpoint.limits.stream_window {
						let fault = Fault::internal(format!(
							"stream window {window} is outside 1..={}",
							endpoint.limits.stream_window
						));
						let response = Envelope {
							frame: Frame::Return(Return {
								request: call.request,
								outcome: Outcome::Err(fault),
							}),
						};
						let _ = endpoint.write(response).await;
						return;
					}
					let stream_state = Arc::new(InboundStream {
						window,
						credits: Mutex::new(window),
						credit_notify: Notify::new(),
					});
					let inserted = {
						let mut streams = endpoint.inbound_streams.lock().unwrap();
						if streams.len() >= endpoint.limits.streams {
							false
						} else {
							streams.insert(call.request, stream_state.clone());
							true
						}
					};
					if !inserted {
						let fault = Fault::internal("stream limit reached");
						let response = Envelope {
							frame: Frame::Return(Return {
								request: call.request,
								outcome: Outcome::Err(fault),
							}),
						};
						let _ = endpoint.write(response).await;
						return;
					}
					let descriptor = match to_bytes(&StreamStart {
						window,
					}) {
						Ok(bytes) => bytes,
						Err(error) => {
							let response = Envelope {
								frame: Frame::Return(Return {
									request: call.request,
									outcome: Outcome::Err(Fault::internal(format!(
										"could not encode stream descriptor: {error}"
									))),
								}),
							};
							let _ = endpoint.write(response).await;
							return;
						}
					};
					let response = Envelope {
						frame: Frame::Return(Return {
							request: call.request,
							outcome: Outcome::Ok(descriptor),
						}),
					};
					if endpoint.write(response).await.is_err() {
						return;
					}
					drop(permit);
					endpoint.pump_stream(call.request, stream, stream_state, token).await;
				}
				Ok(Err(fault)) => {
					endpoint.requests.lock().unwrap().remove(&call.request);
					let response = Envelope {
						frame: Frame::Return(Return {
							request: call.request,
							outcome: Outcome::Err(fault),
						}),
					};
					let _ = endpoint.write(response).await;
				}
				Err(_) => {
					endpoint.requests.lock().unwrap().remove(&call.request);
					let response = Envelope {
						frame: Frame::Return(Return {
							request: call.request,
							outcome: Outcome::Err(Fault::internal("handler panicked")),
						}),
					};
					let _ = endpoint.write(response).await;
				}
			}
		});
		None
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
		let release = ImportRelease {
			endpoint: me.clone(),
			handle,
		};
		let proxy = Proxy::new(me, handle);
		Ok(Box::new(CapInner::Remote(Arc::new(RemoteCap::new(proxy, Some(Arc::new(release)))))))
	}

	fn begin_encode(&self) {
		LAST_REFUSAL.with(|refused| refused.set(false));
		REFUSALS.with(|frames| frames.borrow_mut().push(false));
		GRANTED.with(|frames| frames.borrow_mut().push(Vec::new()));
	}

	fn commit_encode(&self) {
		let granted = GRANTED.with(|frames| frames.borrow_mut().pop()).unwrap_or_default();
		REFUSALS.with(|frames| {
			frames.borrow_mut().pop();
		});
		DEFERRED_GRANTS.with(|slot| {
			if let Some(deferred) = slot.borrow_mut().as_mut() {
				deferred.extend(granted);
			}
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
	fn handles(&self) -> &dyn Handles {
		self
	}

	fn call<'a>(
		&'a self,
		target: u64,
		interface: u64,
		method: u16,
		params: Encoder<'a>,
	) -> BoxFuture<'a, Result<CallReply, Fault>> {
		if self.is_closed() {
			return Box::pin(async { Err(Fault::disconnected("the connection closed")) });
		}
		let Some(handles) = self.me.get().and_then(Weak::upgrade) else {
			return Box::pin(async { Err(Fault::internal("the connection has no owner")) });
		};
		let handles: Arc<dyn Handles> = handles;
		let request = self.next_request.fetch_add(1, Ordering::Relaxed);
		Box::pin(async move {
			let mut state = self.state.subscribe();
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let permit = tokio::select! {
				biased;
				_ = state.changed() => {
					return Err(Fault::disconnected("the connection closed"));
				}
				permit = self.permits.clone().acquire_owned() => match permit {
					Ok(permit) => permit,
					Err(_) => return Err(Fault::disconnected("the connection closed")),
				},
			};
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
			// Encode after backpressure and immediately before the send, so an abandoned call never
			// grants capability references that nobody will release.
			DEFERRED_GRANTS.with(|slot| *slot.borrow_mut() = Some(Vec::new()));
			let encoded = params(self);
			let granted = DEFERRED_GRANTS.with(|slot| slot.borrow_mut().take()).unwrap_or_default();
			let bytes = match encoded {
				Ok(bytes) => bytes,
				Err(error) => return Err(crate::encode_fault(self, error)),
			};
			let mut grants = GrantGuard {
				endpoint: self,
				handles: granted,
				committed: false,
			};
			let envelope = Envelope {
				frame: Frame::Call(Call {
					request,
					target,
					interface,
					method,
					params: bytes,
				}),
			};
			let frame = self.encode(&envelope)?;
			let byte_slot = self.acquire_bytes(&mut state, frame.len()).await?;
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let (tx, rx) = oneshot::channel();
			self.pending.lock().unwrap().insert(request, tx);
			let mut guard = PendingGuard {
				endpoint: self,
				request,
				sent: false,
			};
			self.send(Outgoing {
				bytes: frame,
				_slot: slot,
				_bytes: byte_slot,
			})?;
			grants.commit();
			guard.sent = true;
			// A teardown can land after the last state check but before the frame is sent; the
			// watch wakes this await so the call fails instead of waiting on an entry that
			// `fail_pending` already drained.
			let result = tokio::select! {
				biased;
				result = rx => result.map_err(|_| Fault::disconnected("the connection closed")),
				_ = state.changed() => Err(Fault::disconnected("the connection closed")),
			};
			guard.sent = false;
			drop(permit);
			Ok(CallReply::new(result??, handles))
		})
	}

	fn stream<'a>(
		&'a self,
		target: u64,
		interface: u64,
		method: u16,
		params: Encoder<'a>,
		decoder: StreamDecoder,
	) -> BoxFuture<'a, Result<RawStream, Fault>> {
		if self.is_closed() {
			return Box::pin(async { Err(Fault::disconnected("the connection closed")) });
		}
		let Some(endpoint) = self.me.get().and_then(Weak::upgrade) else {
			return Box::pin(async { Err(Fault::internal("the connection has no owner")) });
		};
		let request = self.next_request.fetch_add(1, Ordering::Relaxed);
		Box::pin(async move {
			let mut state = self.state.subscribe();
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let permit = tokio::select! {
				biased;
				_ = state.changed() => {
					return Err(Fault::disconnected("the connection closed"));
				}
				permit = self.permits.clone().acquire_owned() => match permit {
					Ok(permit) => permit,
					Err(_) => return Err(Fault::disconnected("the connection closed")),
				},
			};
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
			DEFERRED_GRANTS.with(|slot| *slot.borrow_mut() = Some(Vec::new()));
			let encoded = params(self);
			let granted = DEFERRED_GRANTS.with(|slot| slot.borrow_mut().take()).unwrap_or_default();
			let bytes = match encoded {
				Ok(bytes) => bytes,
				Err(error) => return Err(crate::encode_fault(self, error)),
			};
			let mut grants = GrantGuard {
				endpoint: self,
				handles: granted,
				committed: false,
			};
			let envelope = Envelope {
				frame: Frame::Call(Call {
					request,
					target,
					interface,
					method,
					params: bytes,
				}),
			};
			let frame = self.encode(&envelope)?;
			let byte_slot = self.acquire_bytes(&mut state, frame.len()).await?;
			if state.borrow().is_some() {
				return Err(Fault::disconnected("the connection closed"));
			}
			let queue = Arc::new(RemoteQueue::new());
			let (start_tx, start_rx) = oneshot::channel();
			{
				let mut streams = self.outbound_streams.lock().unwrap();
				if streams.len() >= self.limits.streams {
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
			let mut guard = OutboundStreamStartGuard {
				endpoint: self,
				request,
				sent: false,
				completed: false,
			};
			self.send(Outgoing {
				bytes: frame,
				_slot: slot,
				_bytes: byte_slot,
			})?;
			grants.commit();
			guard.sent = true;
			let result = tokio::select! {
				biased;
				result = start_rx => result.map_err(|_| Fault::disconnected("the connection closed")),
				_ = state.changed() => Err(Fault::disconnected("the connection closed")),
			};
			match result {
				Ok(Ok(window)) => {
					let _ = window;
					guard.completed = true;
					drop(permit);
					Ok(RawStream::new(request, endpoint, queue))
				}
				Ok(Err(fault)) => Err(fault),
				Err(fault) => Err(fault),
			}
		})
	}
}

/// Releases capability exports granted while encoding a call if the frame is never sent.
struct GrantGuard<'a> {
	endpoint: &'a Endpoint,
	handles: Vec<u64>,
	committed: bool,
}

impl GrantGuard<'_> {
	fn commit(&mut self) {
		self.committed = true;
	}
}

impl Drop for GrantGuard<'_> {
	fn drop(&mut self) {
		if !self.committed {
			for handle in self.handles.drain(..) {
				self.endpoint.release(handle);
			}
		}
	}
}

/// Removes a served stream's request and stream entries when its pump exits or is aborted.
struct InboundStreamGuard {
	endpoint: Arc<Endpoint>,
	request: u64,
}

impl Drop for InboundStreamGuard {
	fn drop(&mut self) {
		self.endpoint.inbound_streams.lock().unwrap().remove(&self.request);
		self.endpoint.requests.lock().unwrap().remove(&self.request);
	}
}

/// Starts one synchronous stream-item encode scope.
pub(crate) fn begin_deferred_grants() {
	DEFERRED_GRANTS.with(|slot| *slot.borrow_mut() = Some(Vec::new()));
}

/// Ends the synchronous stream-item encode scope and returns the handles it granted.
pub(crate) fn take_deferred_grants() -> Vec<u64> {
	DEFERRED_GRANTS.with(|slot| slot.borrow_mut().take()).unwrap_or_default()
}

/// Removes a stream registration if starting it fails before a `RawStream` owns it.
struct OutboundStreamStartGuard<'a> {
	endpoint: &'a Endpoint,
	request: u64,
	sent: bool,
	completed: bool,
}

impl Drop for OutboundStreamStartGuard<'_> {
	fn drop(&mut self) {
		if self.completed {
			return;
		}
		self.endpoint.outbound_streams.lock().unwrap().remove(&self.request);
		if self.sent {
			self.endpoint.try_write(Envelope {
				frame: Frame::Cancel(self.request),
			});
		}
	}
}

/// Sends a best-effort `Cancel` and forgets the pending entry when a call is dropped.
struct PendingGuard<'a> {
	endpoint: &'a Endpoint,
	request: u64,
	sent: bool,
}

impl Drop for PendingGuard<'_> {
	fn drop(&mut self) {
		if self.sent {
			self.endpoint.try_write(Envelope {
				frame: Frame::Cancel(self.request),
			});
		}
		self.endpoint.pending.lock().unwrap().remove(&self.request);
	}
}

/// Sends a `Release` for an imported handle when the last value referring to it drops.
struct ImportRelease {
	endpoint: Arc<Endpoint>,
	handle: u64,
}

impl ReleaseOnDrop for ImportRelease {
	fn release(&self) {
		self.endpoint.try_write(Envelope {
			frame: Frame::Release(self.handle),
		});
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
		let endpoint = Endpoint::new(Role::Client, writer_tx, limits);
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

	/// Whether the connection has closed and later calls will fail with `Disconnected`.
	pub fn is_closed(&self) -> bool {
		self.endpoint.is_closed()
	}

	/// The capability context used to encode parameters and decode results on this connection.
	pub fn handles(&self) -> &dyn Handles {
		self.endpoint.as_ref()
	}

	/// How many inbound `Cancel` frames this connection has applied.
	///
	/// Test support for pinning cancellation ordering; not a stable API.
	#[doc(hidden)]
	pub fn inbound_cancellations(&self) -> u64 {
		self.endpoint.cancellations.load(Ordering::Relaxed)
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
/// side effects. A `Cancel` for a Call queued behind the in-flight semaphore is read only after a
/// permit frees, so the handler may start briefly before cancellation is observed. `#[cotter(detached)]`
/// handlers ignore cancellation entirely. A Call that reuses an in-flight request id is a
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
		let result = self.endpoint.clone().run(self.reader, shutdown).await;
		let _ = self.writer_task.await;
		match self.endpoint.recorded_fault() {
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
				fail_pending(&endpoint.pending, fault);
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

fn fail_pending(pending: &Pending, fault: Fault) {
	let pending: Vec<_> = pending.lock().unwrap().drain().collect();
	for (_, sender) in pending {
		let _ = sender.send(Err(fault.clone()));
	}
}
#[cfg(test)]
mod tests {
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

	use super::{ClientConnection, Endpoint, Limits, Outgoing, Role, serve, serve_with};
	use crate::{
		BoxFuture, Caller, Fault, FaultKind, Handles, Object, Part, Reply,
		cap::CapInner,
		wire::{Call, ENVELOPE_VERSION, Envelope, Frame, Hello, Outcome, Reject, Return, Welcome},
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
				target: root,
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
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

		let mut future = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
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
		assert!(endpoint.pending.lock().unwrap().is_empty());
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
		let mut first = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		drop(first);
		let frame = writer_rx.try_recv().expect("frame");
		assert!(writer_rx.try_recv().is_err(), "a Cancel must not be queued without a slot");

		// The in-flight bound is separate: a second call may start, but it waits for a write slot.
		let mut second = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		drop(second);
		assert!(writer_rx.try_recv().is_err(), "the queue stays bounded");

		// Finishing the write frees the slot; the next written call can then queue its Cancel.
		drop(frame);
		let mut third = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(third.as_mut()).is_pending());
		let frame = writer_rx.try_recv().expect("frame");
		drop(frame);
		drop(third);
		match outgoing_frame(writer_rx.try_recv().expect("cancel")).frame {
			Frame::Cancel(2) => {}
			other => panic!("expected Cancel, got {other:?}"),
		}
	}

	fn outgoing_frame(item: Outgoing) -> Envelope {
		cotter_codec::from_bytes(&item.bytes).expect("encoded envelope")
	}

	fn empty_call_frame_size() -> usize {
		let envelope = Envelope {
			frame: Frame::Call(Call {
				request: 0,
				target: 1,
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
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

		let mut first = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let first_item = writer_rx.try_recv().expect("first frame");

		let mut second = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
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
		let mut first = Caller::call(endpoint.as_ref(), 1, 0x1234, 0, empty_encoder());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let first_item = writer_rx.try_recv().expect("first frame");

		let object = Arc::new(Object::new().with(Arc::new(NoopPart)));
		let mut second = Caller::call(
			endpoint.as_ref(),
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

	fn empty_encoder() -> crate::Encoder<'static> {
		Box::new(|_handles: &dyn crate::Handles| Ok(Vec::new()))
	}

	fn call_envelope(root: u64, request: u64) -> Envelope {
		Envelope {
			frame: Frame::Call(Call {
				request,
				target: root,
				interface: 0x1234,
				method: 0,
				params: Vec::new(),
			}),
		}
	}

	async fn read_return(reader: &mut tokio::io::ReadHalf<DuplexStream>) -> (u64, Outcome) {
		let envelope = super::wire::read_frame(reader).await.expect("read").expect("frame");
		let Frame::Return(Return {
			request,
			outcome,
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
				target: root,
				interface: 0xdead_beef,
				method: 0,
				params: Vec::new(),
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
				Ok(Reply::Stream(stream.into_reply()))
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
}
