//! Request streams: typed local producers and remote consumers.
//!
//! A method marked `#[cotter(stream)]` returns `Result<Stream<T, E>, E>`. The service builds a local
//! stream from a [`StreamMode`] and either returns a [`StreamSender`]/[`Stream`] pair or uses
//! [`Stream::spawn`] to own the producer task. The proxy receives a remote [`Stream`] that yields
//! `Ok(T)` items, at most one terminal `Err(E)`, and then `None`.
//!
//! The producer chooses the buffering policy: [`StreamMode::reliable`] applies credit-window
//! backpressure, [`StreamMode::drop_oldest`] and [`StreamMode::drop_newest`] drop on a full
//! buffer, and [`StreamMode::coalescing`] merges into the buffered tail with a caller-supplied
//! closure. Dropping a client stream cancels the remote producer; explicit connection shutdown
//! ends it with [`Fault::shutdown`], while connection loss ends it with `Disconnected` and never
//! replays items. Capability fields in items use the same export/import and release machinery as
//! ordinary call results.

use std::{
	any::Any,
	collections::VecDeque,
	fmt,
	future::Future,
	panic::AssertUnwindSafe,
	pin::Pin,
	sync::{Arc, Mutex, MutexGuard, PoisonError},
	task::{Context, Poll, Waker},
};

use cotter_codec::{
	__private::capnp,
	DecodeStruct, EncodeStruct, Field, Handles,
	union_layout::{field_placement, struct_size},
};
use futures_util::{FutureExt, Stream as FuturesStream, future::poll_fn};
use tokio::{sync::mpsc, task::JoinHandle};

use crate::{
	BoxFuture, Error, Fault,
	connection::Endpoint,
	decode_error, encode_error, encode_fault,
	wire::{Envelope, Frame, StreamCredit},
};

/// An error returned by [`StreamSender::send`] when the stream has closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamClosed;

impl fmt::Display for StreamClosed {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str("the stream is closed")
	}
}

impl std::error::Error for StreamClosed {}

/// How a local stream buffers items between the producer and the connection.
///
/// The mode is chosen by the producer when constructing the stream. Its window is carried to the
/// peer as the stream descriptor and must fit within [`crate::Limits::stream_window`].
pub struct StreamMode<T> {
	policy: Policy<T>,
	window: u32,
}

enum Policy<T> {
	Reliable,
	DropOldest,
	DropNewest,
	Coalesce(Arc<dyn Fn(T, T) -> T + Send + Sync>),
}

impl<T> StreamMode<T> {
	/// Reliable delivery with a bounded credit window. `send` waits when the buffer is full.
	pub fn reliable(window: u32) -> Self {
		assert!(window > 0, "a stream window must be at least 1");
		Self {
			policy: Policy::Reliable,
			window,
		}
	}

	/// Drop the oldest buffered item when the bounded buffer is full.
	pub fn drop_oldest(capacity: u32) -> Self {
		assert!(capacity > 0, "a stream capacity must be at least 1");
		Self {
			policy: Policy::DropOldest,
			window: capacity,
		}
	}

	/// Drop the newest incoming item when the bounded buffer is full.
	pub fn drop_newest(capacity: u32) -> Self {
		assert!(capacity > 0, "a stream capacity must be at least 1");
		Self {
			policy: Policy::DropNewest,
			window: capacity,
		}
	}

	/// Coalesce incoming items into the newest buffered item when the buffer is full.
	///
	/// `merge(old, new)` receives the buffered tail followed by the incoming item.
	pub fn coalescing(capacity: u32, merge: impl Fn(T, T) -> T + Send + Sync + 'static) -> Self {
		assert!(capacity > 0, "a stream capacity must be at least 1");
		Self {
			policy: Policy::Coalesce(Arc::new(merge)),
			window: capacity,
		}
	}
}

struct LocalQueue<T, E> {
	items: VecDeque<T>,
	closed: bool,
	error: Option<E>,
	senders: usize,
	receiver_waker: Option<Waker>,
	sender_wakers: Vec<Waker>,
}

struct LocalState<T, E> {
	policy: Policy<T>,
	capacity: usize,
	window: u32,
	queue: Mutex<LocalQueue<T, E>>,
}

impl<T, E> LocalState<T, E> {
	fn lock_queue(&self) -> MutexGuard<'_, LocalQueue<T, E>> {
		self.queue.lock().unwrap_or_else(PoisonError::into_inner)
	}

	fn new(mode: StreamMode<T>) -> Self {
		let capacity = usize::try_from(mode.window).expect("stream window fits in usize");
		Self {
			policy: mode.policy,
			capacity,
			window: mode.window,
			queue: Mutex::new(LocalQueue {
				items: VecDeque::with_capacity(capacity.min(64)),
				closed: false,
				error: None,
				senders: 1,
				receiver_waker: None,
				sender_wakers: Vec::new(),
			}),
		}
	}

	fn close_from_receiver(&self) {
		let mut queue = self.lock_queue();
		queue.closed = true;
		queue.items.clear();
		queue.error = None;
		let wakers: Vec<Waker> = std::mem::take(&mut queue.sender_wakers);
		drop(queue);
		for waker in wakers {
			waker.wake();
		}
	}

	fn poll_send(
		&self,
		cx: &mut Context<'_>,
		item: &mut Option<T>,
	) -> Poll<Result<(), StreamClosed>> {
		let mut queue = self.lock_queue();
		if queue.closed {
			*item = None;
			return Poll::Ready(Err(StreamClosed));
		}
		let mut receiver_wake = None;
		let result = match &self.policy {
			Policy::Reliable => {
				if queue.items.len() < self.capacity {
					queue.items.push_back(item.take().expect("one send value"));
					receiver_wake = queue.receiver_waker.take();
					Poll::Ready(Ok(()))
				} else {
					queue.sender_wakers.push(cx.waker().clone());
					Poll::Pending
				}
			}
			Policy::DropOldest => {
				if queue.items.len() >= self.capacity {
					queue.items.pop_front();
				}
				queue.items.push_back(item.take().expect("one send value"));
				receiver_wake = queue.receiver_waker.take();
				Poll::Ready(Ok(()))
			}
			Policy::DropNewest => {
				if queue.items.len() < self.capacity {
					queue.items.push_back(item.take().expect("one send value"));
					receiver_wake = queue.receiver_waker.take();
				} else {
					*item = None;
				}
				Poll::Ready(Ok(()))
			}
			Policy::Coalesce(merge) => {
				if queue.items.len() < self.capacity {
					queue.items.push_back(item.take().expect("one send value"));
				} else {
					let old = queue.items.pop_back().expect("a full queue has a tail");
					let new = item.take().expect("one send value");
					queue.items.push_back(merge(old, new));
				}
				receiver_wake = queue.receiver_waker.take();
				Poll::Ready(Ok(()))
			}
		};
		drop(queue);
		if let Some(waker) = receiver_wake {
			waker.wake();
		}
		result
	}

	fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Option<Result<T, E>>> {
		let mut queue = self.lock_queue();
		if let Some(item) = queue.items.pop_front() {
			let wakers: Vec<Waker> = std::mem::take(&mut queue.sender_wakers);
			drop(queue);
			for waker in wakers {
				waker.wake();
			}
			return Poll::Ready(Some(Ok(item)));
		}
		if queue.closed {
			if let Some(error) = queue.error.take() {
				return Poll::Ready(Some(Err(error)));
			}
			return Poll::Ready(None);
		}
		queue.receiver_waker = Some(cx.waker().clone());
		Poll::Pending
	}

	fn finish(&self, error: Option<E>) {
		let mut queue = self.lock_queue();
		if queue.closed {
			return;
		}
		queue.closed = true;
		queue.error = error;
		let receiver = queue.receiver_waker.take();
		let wakers: Vec<Waker> = std::mem::take(&mut queue.sender_wakers);
		drop(queue);
		if let Some(waker) = receiver {
			waker.wake();
		}
		for waker in wakers {
			waker.wake();
		}
	}
}

/// The producing half of a local stream.
pub struct StreamSender<T, E> {
	state: Arc<LocalState<T, E>>,
}

impl<T, E> Clone for StreamSender<T, E> {
	fn clone(&self) -> Self {
		self.state.lock_queue().senders += 1;
		Self {
			state: self.state.clone(),
		}
	}
}

impl<T, E> Drop for StreamSender<T, E> {
	fn drop(&mut self) {
		let clear = {
			let mut queue = self.state.lock_queue();
			queue.senders = queue.senders.saturating_sub(1);
			if queue.senders == 0 && !queue.closed {
				queue.closed = true;
				let receiver = queue.receiver_waker.take();
				let wakers: Vec<Waker> = std::mem::take(&mut queue.sender_wakers);
				Some((receiver, wakers))
			} else {
				None
			}
		};
		if let Some((receiver, wakers)) = clear {
			if let Some(waker) = receiver {
				waker.wake();
			}
			for waker in wakers {
				waker.wake();
			}
		}
	}
}

impl<T, E> StreamSender<T, E> {
	/// Sends one item. Reliable streams wait for buffer space; lossy/coalescing streams never wait
	/// on the consumer and apply their policy when full.
	pub async fn send(&self, item: T) -> Result<(), StreamClosed> {
		let mut item = Some(item);
		poll_fn(|cx| self.state.poll_send(cx, &mut item)).await
	}

	/// Ends the stream with a terminal application error after any buffered items are delivered.
	pub fn fail(&self, error: E) {
		self.state.finish(Some(error));
	}

	/// Ends the stream cleanly after any buffered items are delivered.
	pub fn close(&self) {
		self.state.finish(None);
	}
}

struct LocalRole<T, E> {
	state: Arc<LocalState<T, E>>,
	window: u32,
	spawn: Option<JoinHandle<()>>,
}

impl<T, E> Drop for LocalRole<T, E> {
	fn drop(&mut self) {
		if let Some(handle) = self.spawn.take() {
			handle.abort();
		}
		self.state.close_from_receiver();
	}
}

/// One stream item as seen by a client stream.
enum RemoteTerminal {
	Clean,
	Fault(Fault),
}

struct QueuedItem {
	value: Box<dyn Any + Send>,
	handoff: Option<Box<dyn FnOnce() + Send>>,
}

struct RemoteQueueState {
	items: VecDeque<QueuedItem>,
	window: Option<u32>,
	terminal: Option<RemoteTerminal>,
	finished: bool,
	waker: Option<Waker>,
}

pub(crate) struct RemoteQueue {
	state: Mutex<RemoteQueueState>,
}

impl RemoteQueue {
	fn lock_state(&self) -> MutexGuard<'_, RemoteQueueState> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	pub(crate) fn new() -> Self {
		Self {
			state: Mutex::new(RemoteQueueState {
				items: VecDeque::new(),
				window: None,
				terminal: None,
				finished: false,
				waker: None,
			}),
		}
	}

	pub(crate) fn start(&self, window: u32) {
		let mut state = self.lock_state();
		state.window = Some(window);
		if !state.items.is_empty() || state.terminal.is_some() {
			if let Some(waker) = state.waker.take() {
				waker.wake();
			}
		}
	}

	pub(crate) fn push(&self, value: Box<dyn Any + Send>) -> Result<(), Fault> {
		self.push_item(QueuedItem {
			value,
			handoff: None,
		})
	}

	pub(crate) fn push_with_handoff(
		&self,
		value: Box<dyn Any + Send>,
		handoff: Box<dyn FnOnce() + Send>,
	) -> Result<(), Fault> {
		self.push_item(QueuedItem {
			value,
			handoff: Some(handoff),
		})
	}

	fn push_item(&self, item: QueuedItem) -> Result<(), Fault> {
		let mut state = self.lock_state();
		if state.terminal.is_some() || state.finished {
			return Err(Fault::protocol("stream item arrived after the stream ended"));
		}
		let Some(window) = state.window else {
			return Err(Fault::protocol("stream item arrived before the stream started"));
		};
		if state.items.len() >= window as usize {
			return Err(Fault::protocol("stream exceeded its receive window"));
		}
		state.items.push_back(item);
		let waker = state.waker.take();
		drop(state);
		if let Some(waker) = waker {
			waker.wake();
		}
		Ok(())
	}

	pub(crate) fn finish(&self, fault: Option<Fault>) {
		let mut state = self.lock_state();
		if state.terminal.is_some() || state.finished {
			return;
		}
		state.terminal = Some(match fault {
			Some(fault) => RemoteTerminal::Fault(fault),
			None => RemoteTerminal::Clean,
		});
		let waker = state.waker.take();
		drop(state);
		if let Some(waker) = waker {
			waker.wake();
		}
	}

	fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Option<Result<Box<dyn Any + Send>, Fault>>> {
		let mut state = self.lock_state();
		if let Some(item) = state.items.pop_front() {
			drop(state);
			let mut item = item;
			if let Some(handoff) = item.handoff.take() {
				handoff();
			}
			return Poll::Ready(Some(Ok(item.value)));
		}
		if let Some(terminal) = state.terminal.take() {
			state.finished = true;
			return Poll::Ready(match terminal {
				RemoteTerminal::Clean => None,
				RemoteTerminal::Fault(fault) => Some(Err(fault)),
			});
		}
		if state.finished {
			return Poll::Ready(None);
		}
		state.waker = Some(cx.waker().clone());
		Poll::Pending
	}
}

/// Decodes one item from wire bytes into a type-erased value.
///
/// The endpoint's reader decodes items eagerly so capability imports in events are released when
/// an unread event or dropped stream goes away.
pub type StreamDecoder =
	Arc<dyn Fn(&[u8], &dyn Handles) -> Result<Box<dyn Any + Send>, Fault> + Send + Sync>;

pub(crate) fn stream_decoder<T>() -> StreamDecoder
where
	T: Field + Send + 'static,
{
	Arc::new(|bytes, handles| {
		decode_item::<T>(bytes, handles)
			.map(|value| Box::new(value) as Box<dyn Any + Send>)
			.map_err(|error| Fault::decode_error(error.to_string()))
	})
}

/// Marks a local stream queue terminal if its pump task is cancelled or dropped before finishing.
struct LocalPumpGuard {
	queue: Arc<RemoteQueue>,
}

impl Drop for LocalPumpGuard {
	fn drop(&mut self) {
		self.queue.finish(Some(Fault::disconnected("the local stream producer stopped")));
	}
}

/// The consuming half of a stream on the initiating side.
#[doc(hidden)]
pub struct RawStream {
	request: u64,
	endpoint: Option<Arc<Endpoint>>,
	queue: Arc<RemoteQueue>,
	credits: Option<mpsc::UnboundedSender<u32>>,
	credit_task: Option<JoinHandle<()>>,
}

impl RawStream {
	pub(crate) fn new(request: u64, endpoint: Arc<Endpoint>, queue: Arc<RemoteQueue>) -> Self {
		let (credits, mut credit_rx) = mpsc::unbounded_channel();
		let credit_endpoint = endpoint.clone();
		let credit_task = tokio::spawn(async move {
			while let Some(credits) = credit_rx.recv().await {
				let envelope = Envelope {
					frame: Frame::StreamCredit(StreamCredit {
						request,
						credits,
					}),
				};
				if credit_endpoint.write(envelope).await.is_err() {
					break;
				}
			}
		});
		Self {
			request,
			endpoint: Some(endpoint),
			queue,
			credits: Some(credits),
			credit_task: Some(credit_task),
		}
	}

	pub(crate) fn local(mut stream: StreamReply, decoder: StreamDecoder) -> Result<Self, Fault> {
		enum LocalPumpStep {
			Decoded(Result<Box<dyn Any + Send>, Fault>),
			End(Option<Fault>),
		}
		let window = stream.window();
		if window == 0 {
			return Err(Fault::internal("a stream reply has an invalid zero window"));
		}
		let queue = Arc::new(RemoteQueue::new());
		queue.start(window);
		let (credits, mut credit_rx) = mpsc::unbounded_channel();
		let task_queue = queue.clone();
		let pump_guard = LocalPumpGuard {
			queue: queue.clone(),
		};
		let credit_task = tokio::spawn(async move {
			let _pump_guard = pump_guard;
			let mut available = window;
			loop {
				if available == 0 {
					match credit_rx.recv().await {
						Some(credits) => available = credits,
						None => {
							task_queue.finish(Some(Fault::internal("local stream consumer dropped")));
							return;
						}
					}
				}
				let step = AssertUnwindSafe(async {
					let handles = crate::cap::LocalHandles::new();
					match stream.next(&handles).await {
						StreamStep::Item {
							bytes,
						} => LocalPumpStep::Decoded(decoder(&bytes, &handles)),
						StreamStep::End(fault) => LocalPumpStep::End(fault),
					}
				})
				.catch_unwind()
				.await;
				let step = match step {
					Ok(step) => step,
					Err(_) => {
						task_queue.finish(Some(Fault::internal("local stream item panicked")));
						return;
					}
				};
				match step {
					LocalPumpStep::Decoded(Ok(item)) => {
						if task_queue.push(item).is_err() {
							task_queue.finish(Some(Fault::internal("local stream overflowed")));
							return;
						}
						available = available.saturating_sub(1);
					}
					LocalPumpStep::Decoded(Err(fault)) => {
						task_queue.finish(Some(fault));
						return;
					}
					LocalPumpStep::End(fault) => {
						task_queue.finish(fault);
						return;
					}
				}
			}
		});
		Ok(Self {
			request: 0,
			endpoint: None,
			queue,
			credits: Some(credits),
			credit_task: Some(credit_task),
		})
	}

	fn poll_erased(
		&mut self,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Box<dyn Any + Send>, Fault>>> {
		match self.queue.poll_next(cx) {
			Poll::Ready(Some(Ok(item))) => {
				if let Some(credits) = &self.credits {
					let _ = credits.send(1);
				}
				Poll::Ready(Some(Ok(item)))
			}
			other => other,
		}
	}
}

impl fmt::Debug for RawStream {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("RawStream").field("request", &self.request).finish_non_exhaustive()
	}
}

impl Drop for RawStream {
	fn drop(&mut self) {
		if let Some(handle) = self.credit_task.take() {
			handle.abort();
		}
		self.credits = None;
		if let Some(endpoint) = &self.endpoint {
			endpoint.cancel_outbound_stream(self.request);
		}
	}
}

enum StreamRole<T, E> {
	Local(LocalRole<T, E>),
	Remote(RawStream),
}

/// A typed stream returned by a `#[cotter(stream)]` RPC method.
///
/// A service returns a local stream built by [`Stream::channel`] or [`Stream::spawn`]. A proxy
/// returns a remote stream with the same type; it yields `Ok(T)` items, then at most one terminal
/// `Err(E)`, then `None`. The stream implements [`futures_util::Stream`] as well as an inherent
/// `next()` helper.
///
/// Dropping a remote stream sends a best-effort cancellation to the producer. Reliable streams
/// apply credit-window backpressure; lossy modes may drop or coalesce items at the producer.
///
/// # Example
///
/// ```
/// use cotter_rpc::{Fault, Stream};
///
/// # #[tokio::main]
/// # async fn main() {
/// let (tx, mut stream) = Stream::<u32, Fault>::reliable(2);
/// tx.send(7).await.expect("send");
/// tx.close();
/// assert_eq!(stream.next().await, Some(Ok(7)));
/// assert_eq!(stream.next().await, None);
/// # }
/// ```
pub struct Stream<T, E> {
	role: StreamRole<T, E>,
}

impl<T, E> Unpin for Stream<T, E> {}

impl<T, E> fmt::Debug for Stream<T, E> {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		let role = match &self.role {
			StreamRole::Local(_) => "local",
			StreamRole::Remote(_) => "remote",
		};
		formatter.debug_struct("Stream").field("role", &role).finish()
	}
}

impl<T, E> Stream<T, E>
where
	T: Send + 'static,
{
	/// Creates a sender/stream pair with the selected buffering policy.
	pub fn channel(mode: StreamMode<T>) -> (StreamSender<T, E>, Self) {
		let state = Arc::new(LocalState::new(mode));
		let sender = StreamSender {
			state: state.clone(),
		};
		let stream = Self {
			role: StreamRole::Local(LocalRole {
				window: state.window,
				state,
				spawn: None,
			}),
		};
		(sender, stream)
	}

	/// Creates a reliable stream pair with the given window.
	pub fn reliable(window: u32) -> (StreamSender<T, E>, Self) {
		Self::channel(StreamMode::reliable(window))
	}

	/// Creates a drop-oldest stream pair with the given buffer capacity.
	pub fn drop_oldest(capacity: u32) -> (StreamSender<T, E>, Self) {
		Self::channel(StreamMode::drop_oldest(capacity))
	}

	/// Creates a drop-newest stream pair with the given buffer capacity.
	pub fn drop_newest(capacity: u32) -> (StreamSender<T, E>, Self) {
		Self::channel(StreamMode::drop_newest(capacity))
	}

	/// Creates a coalescing stream pair with the given buffer capacity and merge closure.
	pub fn coalescing(
		capacity: u32,
		merge: impl Fn(T, T) -> T + Send + Sync + 'static,
	) -> (StreamSender<T, E>, Self) {
		Self::channel(StreamMode::coalescing(capacity, merge))
	}

	/// Creates a stream whose producer task is owned and cancelled with the stream.
	///
	/// A producer panic becomes a terminal `Fault::Internal` error wrapped by `E::from_protocol`.
	pub fn spawn<F, Fut>(mode: StreamMode<T>, producer: F) -> Self
	where
		F: FnOnce(StreamSender<T, E>) -> Fut + Send + 'static,
		Fut: Future<Output = Result<(), E>> + Send + 'static,
		E: Error,
	{
		let (sender, mut stream) = Self::channel(mode);
		let task_sender = sender.clone();
		let handle = tokio::spawn(async move {
			match AssertUnwindSafe(producer(task_sender)).catch_unwind().await {
				Ok(Ok(())) => sender.close(),
				Ok(Err(error)) => sender.fail(error),
				Err(_) => sender.fail(E::from_protocol(Fault::internal("stream producer panicked"))),
			}
		});
		if let StreamRole::Local(role) = &mut stream.role {
			role.spawn = Some(handle);
		}
		stream
	}
}

impl<T, E> Stream<T, E>
where
	T: Field + Send + 'static,
	E: Error,
{
	#[doc(hidden)]
	pub fn from_raw(raw: RawStream) -> Self {
		Self {
			role: StreamRole::Remote(raw),
		}
	}

	#[doc(hidden)]
	pub fn into_reply(self) -> Result<StreamReply, Fault> {
		// A remote stream is not a valid return value from a local handler.
		let role = match self.role {
			StreamRole::Local(role) => role,
			StreamRole::Remote(_) => {
				return Err(Fault::internal("a remote stream cannot be returned from a local handler"));
			}
		};
		let window = role.window;
		Ok(StreamReply {
			window,
			producer: Box::new(LocalProducer {
				role,
				_marker: std::marker::PhantomData,
			}),
		})
	}

	/// Waits for the next item or terminal outcome.
	pub async fn next(&mut self) -> Option<Result<T, E>> {
		poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
	}
}

impl<T, E> Stream<T, E> {
	fn poll_next_impl(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, E>>>
	where
		T: Field + Send + 'static,
		E: Error,
	{
		match &mut self.role {
			StreamRole::Local(role) => role.state.poll_next(cx),
			StreamRole::Remote(raw) => match raw.poll_erased(cx) {
				Poll::Ready(Some(Ok(item))) => match item.downcast::<T>() {
					Ok(value) => Poll::Ready(Some(Ok(*value))),
					Err(_) => {
						Poll::Ready(Some(Err(decode_error::<E>(Fault::internal("stream item type mismatch")))))
					}
				},
				Poll::Ready(Some(Err(fault))) => Poll::Ready(Some(Err(decode_error::<E>(fault)))),
				Poll::Ready(None) => Poll::Ready(None),
				Poll::Pending => Poll::Pending,
			},
		}
	}
}

impl<T, E> FuturesStream for Stream<T, E>
where
	T: Field + Send + 'static,
	E: Error,
{
	type Item = Result<T, E>;

	fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		self.poll_next_impl(cx)
	}
}

/// One step from a local server stream.
pub(crate) enum StreamStep {
	Item {
		bytes: Vec<u8>,
	},
	End(Option<Fault>),
}

pub(crate) trait StreamProducer: Send {
	fn next<'a>(&'a mut self, handles: &'a dyn Handles) -> BoxFuture<'a, StreamStep>;
}

/// The type-erased stream returned from a streaming part's dispatch.
pub struct StreamReply {
	window: u32,
	producer: Box<dyn StreamProducer>,
}

impl fmt::Debug for StreamReply {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("StreamReply").field("window", &self.window).finish_non_exhaustive()
	}
}

impl StreamReply {
	pub fn window(&self) -> u32 {
		self.window
	}

	pub(crate) async fn next(&mut self, handles: &dyn Handles) -> StreamStep {
		self.producer.next(handles).await
	}
}

struct LocalProducer<T, E> {
	role: LocalRole<T, E>,
	_marker: std::marker::PhantomData<fn() -> E>,
}

impl<T, E> StreamProducer for LocalProducer<T, E>
where
	T: Field + Send + 'static,
	E: Error,
{
	fn next<'a>(&'a mut self, handles: &'a dyn Handles) -> BoxFuture<'a, StreamStep> {
		Box::pin(async move {
			match poll_fn(|cx| self.role.state.poll_next(cx)).await {
				None => StreamStep::End(None),
				Some(Err(error)) => StreamStep::End(Some(encode_error(error))),
				Some(Ok(value)) => match encode_item(&value, handles) {
					Ok(bytes) => StreamStep::Item {
						bytes,
					},
					Err(error) => StreamStep::End(Some(encode_fault(handles, error))),
				},
			}
		})
	}
}

struct EncodeScope<'a> {
	handles: &'a dyn Handles,
	active: bool,
}

impl EncodeScope<'_> {
	fn commit(mut self) {
		self.handles.commit_encode();
		self.active = false;
	}
}

impl Drop for EncodeScope<'_> {
	fn drop(&mut self) {
		if self.active {
			self.handles.rollback_encode();
		}
	}
}

struct FieldRoot<'a, T> {
	builder: capnp::private::layout::PointerBuilder<'a>,
	_marker: std::marker::PhantomData<fn() -> T>,
}

impl<'a, T: Field> capnp::traits::FromPointerBuilder<'a> for FieldRoot<'a, T> {
	fn init_pointer(builder: capnp::private::layout::PointerBuilder<'a>, _size: u32) -> Self {
		Self {
			builder,
			_marker: std::marker::PhantomData,
		}
	}

	fn get_from_pointer(
		builder: capnp::private::layout::PointerBuilder<'a>,
		_default: Option<&'a [capnp::Word]>,
	) -> cotter_codec::Result<Self> {
		Ok(Self {
			builder,
			_marker: std::marker::PhantomData,
		})
	}
}

struct FieldRootReader<'a>(capnp::private::layout::PointerReader<'a>);

impl<'a> capnp::traits::FromPointerReader<'a> for FieldRootReader<'a> {
	fn get_from_pointer(
		reader: &capnp::private::layout::PointerReader<'a>,
		_default: Option<&'a [capnp::Word]>,
	) -> cotter_codec::Result<Self> {
		Ok(Self(*reader))
	}
}

fn encode_item_inner<T: Field>(value: &T, handles: &dyn Handles) -> cotter_codec::Result<Vec<u8>> {
	let specs = [<T as Field>::SPEC];
	let size = struct_size(&specs);
	let placement = field_placement(&specs, 0);
	let mut message = capnp::message::Builder::new_default();
	{
		let root: FieldRoot<'_, T> = message.init_root();
		let inner = root.builder.init_struct(size);
		let mut encoder = EncodeStruct::new(inner, handles);
		T::encode(value, &mut encoder, &placement)?;
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message)?;
	Ok(bytes)
}

fn encode_item<T: Field>(value: &T, handles: &dyn Handles) -> cotter_codec::Result<Vec<u8>> {
	handles.begin_encode();
	let scope = EncodeScope {
		handles,
		active: true,
	};
	match encode_item_inner(value, handles) {
		Ok(bytes) => {
			scope.commit();
			Ok(bytes)
		}
		Err(error) => Err(error),
	}
}

pub(crate) fn decode_item<T: Field>(
	bytes: &[u8],
	handles: &dyn Handles,
) -> cotter_codec::Result<T> {
	let mut slice = bytes;
	let reader = capnp::serialize::read_message(&mut slice, Default::default())?;
	let root: FieldRootReader<'_> = reader.get_root()?;
	let specs = [<T as Field>::SPEC];
	let placement = field_placement(&specs, 0);
	let inner = root.0.get_struct(None)?;
	let decoder = DecodeStruct::new(inner, handles);
	T::decode(&decoder, &placement)
}

#[cfg(test)]
mod tests {
	use std::sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	};

	use super::RemoteQueue;
	use crate::Fault;

	#[tokio::test]
	async fn a_consumed_clean_terminal_cannot_be_reopened() {
		let queue = Arc::new(RemoteQueue::new());
		queue.start(1);
		queue.finish(None);
		assert!(futures_util::future::poll_fn(|cx| queue.poll_next(cx)).await.is_none());
		queue.finish(Some(Fault::disconnected("late producer stop")));
		assert!(
			futures_util::future::poll_fn(|cx| queue.poll_next(cx)).await.is_none(),
			"a consumed terminal must stay final"
		);
		assert!(queue.push(Box::new(7u32)).is_err(), "an item cannot be queued after clean completion");
	}

	#[tokio::test]
	async fn queued_item_handoff_runs_before_delivery() {
		let queue = RemoteQueue::new();
		queue.start(1);
		let handed_off = Arc::new(AtomicBool::new(false));
		let flag = handed_off.clone();
		queue
			.push_with_handoff(
				Box::new(7u32),
				Box::new(move || {
					flag.store(true, Ordering::Release);
				}),
			)
			.expect("queue item");
		let item =
			futures_util::future::poll_fn(|cx| queue.poll_next(cx)).await.expect("item").expect("value");
		assert!(handed_off.load(Ordering::Acquire), "handoff must run before returning the item");
		assert_eq!(*item.downcast::<u32>().expect("u32 item"), 7);
	}
}
