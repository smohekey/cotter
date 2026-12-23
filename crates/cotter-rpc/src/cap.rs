//! Capability values carried in ordinary message fields.

use std::{
	any::{Any, TypeId},
	collections::HashMap,
	fmt,
	ops::Deref,
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use futures_util::FutureExt;
use tokio::sync::oneshot;

use cotter_codec::{
	__private::{
		capnp,
		pipeline::{Pipeline, PipelineContext, PromisePath, PromisePathError, PromisedOp},
	},
	DecodeStruct, EncodeStruct, Field, Handles, VecElement,
	fingerprint::{Fingerprinter, TAG_INTERFACE},
	union_layout::{FieldPlacement, Spec},
};

use crate::{
	BoxFuture, CallError, CallReply, CallStatus, Caller, Encoder, Fault, Object, Proxy, RawStream,
	SentCall, StreamDecoder,
	call::{CallNode, ClientTarget},
	wire::{CallTarget, PromisedAnswer},
};

/// The interface a capability value stands for.
///
/// The `#[rpc]` derive implements this for every generated client type. A capability field mixes
/// this interface's identity and method count rather than its structural id, so a self-referential
/// interface (one whose method returns `Cap<SelfClient>`) does not recurse into its own fingerprint
/// and deadlock. The per-call interface id still guards the capability's shape when it is called.
pub trait CapInterface {
	/// The fingerprint of the wire identity and method count.
	#[doc(hidden)]
	fn cap_interface_id() -> u64;
}

/// The typed client half of a capability.
#[doc(hidden)]
pub trait CapClient: CapInterface + Clone + Send + Sync + 'static {
	fn from_proxy(proxy: Proxy) -> Self;
	fn proxy(&self) -> &Proxy;
}

/// A capability value inside a message.
///
/// A local value exports its object when the message is encoded, granting the peer one reference.
/// An imported value can be called and passed around locally, but encoding it back to the peer is
/// refused with [`FaultKind::ReExportUnsupported`](crate::FaultKind::ReExportUnsupported) in this
/// version.
///
/// The value owns the reference. Cloning the value clones its client handle, which does not keep
/// the capability alive by itself; dropping the last value sends `Release` best effort. When the
/// write queue is saturated the release is skipped and the peer keeps the object until the
/// connection closes.
pub struct Cap<T> {
	inner: CapInner,
	client: T,
}

/// The non-generic part of a capability value, which is what the connection tables see.
#[derive(Clone)]
pub(crate) enum CapInner {
	Local(Arc<Object>),
	Remote(Arc<RemoteCap>),
	Promised(Proxy),
}

impl fmt::Debug for CapInner {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Local(object) => formatter.debug_tuple("Local").field(&Arc::as_ptr(object)).finish(),
			Self::Remote(remote) => formatter.debug_tuple("Remote").field(remote).finish(),
			Self::Promised(proxy) => formatter.debug_tuple("Promised").field(proxy).finish(),
		}
	}
}

/// An imported capability: a client for the peer's object plus the reference it holds on it.
pub(crate) struct RemoteCap {
	proxy: Proxy,
	release: Option<Arc<dyn ReleaseOnDrop>>,
}

impl RemoteCap {
	pub(crate) fn new(proxy: Proxy, release: Option<Arc<dyn ReleaseOnDrop>>) -> Self {
		Self {
			proxy,
			release,
		}
	}

	pub(crate) fn proxy(&self) -> &Proxy {
		&self.proxy
	}
}

impl fmt::Debug for RemoteCap {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_tuple("RemoteCap").field(&self.proxy).finish()
	}
}

impl Drop for RemoteCap {
	fn drop(&mut self) {
		if let Some(release) = self.release.take() {
			release.release();
		}
	}
}

/// Releases the peer's reference when the last value referring to an imported capability drops.
pub(crate) trait ReleaseOnDrop: Send + Sync {
	fn release(&self);
}

/// Cleanup policy shared by capabilities imported while decoding one reply or stream item.
///
/// It starts bounded so discarded, undecoded, or failed values cannot lose `Release` frames under
/// writer backpressure. Once a successful result or item is handed to the application it
/// downgrades to the ordinary best-effort release policy.
pub(crate) struct ImportCleanup {
	bounded: AtomicBool,
}

impl ImportCleanup {
	pub(crate) fn new() -> Arc<Self> {
		Arc::new(Self {
			bounded: AtomicBool::new(true),
		})
	}

	pub(crate) fn is_bounded(&self) -> bool {
		self.bounded.load(Ordering::Acquire)
	}

	pub(crate) fn handoff(&self) {
		self.bounded.store(false, Ordering::Release);
	}
}

impl<T: CapClient> Cap<T> {
	/// Wraps a local object; encoding exports it.
	pub fn local(object: Arc<Object>) -> Self {
		let proxy = local_proxy(object.clone());
		let client = T::from_proxy(proxy);
		Self {
			inner: CapInner::Local(object),
			client,
		}
	}

	pub(crate) fn from_inner(inner: CapInner) -> Self {
		let proxy = match &inner {
			CapInner::Local(object) => local_proxy(object.clone()),
			CapInner::Remote(remote) => {
				let lease: Arc<dyn Any + Send + Sync> = remote.clone();
				remote.proxy().clone().with_lease(lease)
			}
			CapInner::Promised(proxy) => proxy.clone(),
		};
		let client = T::from_proxy(proxy);
		Self {
			inner,
			client,
		}
	}
}

/// Whether a capability refers to a remote or promised object rather than a local one.
#[doc(hidden)]
pub fn capability_is_remote<T: CapClient>(capability: &Cap<T>) -> bool {
	!matches!(capability.inner, CapInner::Local(_))
}

impl<T: CapClient> Clone for Cap<T> {
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
			client: self.client.clone(),
		}
	}
}

impl<T: CapClient> fmt::Debug for Cap<T> {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match &self.inner {
			CapInner::Local(_) => formatter.write_str("Cap::local"),
			CapInner::Remote(remote) => formatter.debug_tuple("Cap::remote").field(remote).finish(),
			CapInner::Promised(proxy) => formatter.debug_tuple("Cap::promised").field(proxy).finish(),
		}
	}
}

impl<T: CapClient> Deref for Cap<T> {
	type Target = T;

	fn deref(&self) -> &Self::Target {
		&self.client
	}
}

impl<T: CapClient> Field for Cap<T> {
	const SPEC: Spec = Spec::Data(6);

	fn encode(
		&self,
		builder: &mut EncodeStruct<'_>,
		placement: &FieldPlacement,
	) -> cotter_codec::Result<()> {
		let handle = builder.handles().put(&self.inner)?;
		builder.set_data_field::<u64>(placement.as_offset()? as usize, handle);
		Ok(())
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> cotter_codec::Result<Self> {
		let raw = reader.get_data_field::<u64>(placement.as_offset()? as usize);
		let value = reader.handles().take(raw, TypeId::of::<CapInner>())?;
		let inner = value.downcast::<CapInner>().map_err(|_| {
			cotter_codec::Error::failed("capability handle has the wrong type".to_owned())
		})?;
		Ok(Self::from_inner(*inner))
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_INTERFACE);
		state.mix(T::cap_interface_id());
	}
}

impl<T: CapClient> VecElement for Cap<T> {
	fn encode_vec(
		values: &[Self],
		pointer: capnp::private::layout::PointerBuilder<'_>,
		handles: &dyn Handles,
	) -> cotter_codec::Result<()> {
		let mut list: capnp::primitive_list::Builder<'_, u64> =
			capnp::traits::FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			list.set(index as u32, handles.put(&value.inner)?);
		}
		Ok(())
	}

	fn decode_vec(
		pointer: &capnp::private::layout::PointerReader<'_>,
		handles: &dyn Handles,
	) -> cotter_codec::Result<Vec<Self>> {
		let list: capnp::primitive_list::Reader<'_, u64> =
			capnp::traits::FromPointerReader::get_from_pointer(pointer, None)?;
		let mut values = Vec::with_capacity(list.len() as usize);
		for index in 0..list.len() {
			let raw = list.get(index);
			let value = handles.take(raw, TypeId::of::<CapInner>())?;
			let inner = value.downcast::<CapInner>().map_err(|_| {
				cotter_codec::Error::failed("capability handle has the wrong type".to_owned())
			})?;
			values.push(Self::from_inner(*inner));
		}
		Ok(values)
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_INTERFACE);
		state.mix(T::cap_interface_id());
	}
}

impl<C: CapClient> Pipeline for Cap<C> {
	type View = Cap<C>;

	fn pipeline(context: &PipelineContext) -> Self::View {
		let node = context.downcast::<Arc<CallNode>>().expect("promise pipeline context").clone();
		let proxy = Proxy::promised(node.caller().clone(), node, context.path().to_vec());
		let client = C::from_proxy(proxy.clone());
		Self {
			inner: CapInner::Promised(proxy),
			client,
		}
	}
}

impl<C: CapClient> PromisePath for Cap<C> {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		if path.is_empty() {
			Ok(Some(Box::new(self.inner.clone())))
		} else {
			Err(PromisePathError::InvalidPath)
		}
	}
}

fn local_proxy(object: Arc<Object>) -> Proxy {
	Proxy::new(
		Arc::new(LocalCaller {
			object,
			next_request: AtomicU64::new(0),
			questions: Mutex::new(HashMap::new()),
		}),
		0,
	)
}

struct LocalWaiter {
	request: u64,
	tx: oneshot::Sender<Result<Arc<crate::PromisedReply>, Fault>>,
}

enum LocalQuestion {
	Pending {
		waiters: Vec<LocalWaiter>,
		finished: bool,
	},
	Done {
		reply: Result<Arc<crate::PromisedReply>, Fault>,
	},
}

struct LocalCaller {
	object: Arc<Object>,
	next_request: AtomicU64,
	questions: Mutex<HashMap<u64, LocalQuestion>>,
}

enum ResolvedTarget {
	Local(Arc<Object>),
	Remote(Proxy),
	Promised(Proxy),
}

fn publish_forwarded_runtime(
	proxy: &Proxy,
	parent: Option<&Arc<CallNode>>,
	status: Option<&Arc<CallStatus>>,
) {
	if let Some(status) = status {
		if let Some(handle) =
			parent.and_then(|parent| parent.owner_runtime_handle()).or_else(|| proxy.runtime_handle())
		{
			status.set_runtime_handle(handle);
		}
	}
}

async fn resolve_forwarded_target(
	proxy: Proxy,
	status: Option<&Arc<CallStatus>>,
) -> Result<(Arc<dyn Caller>, CallTarget, Option<Arc<CallStatus>>), Fault> {
	match &proxy.target {
		ClientTarget::Handle(handle) => {
			publish_forwarded_runtime(&proxy, None, status);
			Ok((proxy.caller(), CallTarget::Handle(*handle), None))
		}
		ClientTarget::Promised {
			parent,
			path,
		} => {
			// Publish the owning connection before anything can await: a detached caller may drop
			// its future while parent startup is still waiting for admission. Observing the parent
			// status propagates runtimes discovered by nested forwarding layers while startup waits.
			publish_forwarded_runtime(&proxy, Some(parent), status);
			if let Some(status) = status {
				parent.status().observe_runtime(status);
			}
			parent.ensure_started().await?;
			parent.check_dependent()?;
			publish_forwarded_runtime(&proxy, Some(parent), status);
			let caller = parent
				.bound_caller()
				.ok_or_else(|| Fault::internal("the promised parent has no bound caller"))?;
			Ok((
				caller,
				CallTarget::Promised(PromisedAnswer {
					request: parent.request(),
					path: path.clone(),
				}),
				Some(parent.status()),
			))
		}
	}
}

/// Forwards calls dispatched through a capability imported into a local promise result.
struct ForwardingCaller {
	remote: Arc<dyn Caller>,
	local_request: u64,
	remote_request: u64,
}

impl ForwardingCaller {
	fn translate_target(&self, target: CallTarget) -> Result<CallTarget, Fault> {
		match target {
			CallTarget::Handle(handle) => Ok(CallTarget::Handle(handle)),
			CallTarget::Promised(promised) => {
				if promised.request != self.local_request {
					return Err(Fault::internal("forwarded promised target has an unknown parent"));
				}
				Ok(CallTarget::Promised(PromisedAnswer {
					request: self.remote_request,
					path: promised.path,
				}))
			}
		}
	}
}

impl Caller for ForwardingCaller {
	fn allocate_request(&self) -> u64 {
		self.remote.allocate_request()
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
		Box::pin(async move {
			let remote_target = self.translate_target(target)?;
			if let Some(handle) = self.remote.runtime_handle() {
				status.set_runtime_handle(handle);
			}
			let remote_request = self.remote.allocate_request();
			let sent = self
				.remote
				.clone()
				.send_call(remote_request, remote_target, interface, method, params, status, detached)
				.await?;
			let caller = Arc::new(ForwardingCaller {
				remote: sent.caller,
				local_request: request,
				remote_request,
			});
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
		decoder: StreamDecoder,
		parent_status: Option<Arc<CallStatus>>,
	) -> BoxFuture<'static, Result<RawStream, Fault>> {
		Box::pin(async move {
			let remote_target = self.translate_target(target)?;
			self
				.remote
				.clone()
				.send_stream(request, remote_target, interface, method, params, decoder, parent_status)
				.await
		})
	}

	fn finish_request(&self, request: u64) {
		if request == self.local_request {
			self.remote.finish_request(self.remote_request);
		}
	}

	fn release_execution(&self, request: u64) {
		if request == self.local_request {
			self.remote.release_execution(self.remote_request);
		}
	}

	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self.remote.runtime_handle()
	}

	fn handles(&self) -> &dyn Handles {
		self.remote.handles()
	}
}

impl LocalCaller {
	fn resolve_reply(
		reply: Result<Arc<crate::PromisedReply>, Fault>,
		path: &[PromisedOp],
	) -> Result<ResolvedTarget, Fault> {
		match reply {
			Ok(reply) => match reply.resolve_capability(path)? {
				Some(CapInner::Local(object)) => Ok(ResolvedTarget::Local(object)),
				Some(CapInner::Remote(remote)) => Ok(ResolvedTarget::Remote(remote.proxy().clone())),
				Some(CapInner::Promised(proxy)) => Ok(ResolvedTarget::Promised(proxy)),
				None => Err(Fault::protocol("promised-answer path does not name a capability")),
			},
			Err(fault) => Err(fault.for_dependent()),
		}
	}

	async fn resolve_target(
		self: &Arc<Self>,
		target: &CallTarget,
		request: u64,
	) -> Result<ResolvedTarget, Fault> {
		enum Step {
			Ready(Result<ResolvedTarget, Fault>),
			Wait(oneshot::Receiver<Result<Arc<crate::PromisedReply>, Fault>>),
		}
		match target {
			CallTarget::Handle(_) => Ok(ResolvedTarget::Local(self.object.clone())),
			CallTarget::Promised(promised) => {
				let step = {
					let mut questions = self.questions.lock().unwrap();
					match questions.get_mut(&promised.request) {
						Some(LocalQuestion::Done {
							reply,
						}) => Step::Ready(Self::resolve_reply(reply.clone(), &promised.path)),
						Some(LocalQuestion::Pending {
							waiters,
							finished,
						}) => {
							if *finished {
								Step::Ready(Err(Fault::resource_limit(
									"the promised local answer is no longer available",
								)))
							} else {
								let (tx, rx) = oneshot::channel();
								waiters.push(LocalWaiter {
									request,
									tx,
								});
								Step::Wait(rx)
							}
						}
						None => Step::Ready(Err(Fault::protocol(format!(
							"unknown local promised request {}",
							promised.request
						)))),
					}
				};
				let reply = match step {
					Step::Ready(result) => return result,
					Step::Wait(rx) => {
						let _guard = LocalWaiterGuard {
							caller: self.clone(),
							parent: promised.request,
							request,
						};
						rx.await
							.map_err(|_| Fault::disconnected("the promised local target wait was cancelled"))?
					}
				};
				Self::resolve_reply(reply, &promised.path)
			}
		}
	}

	fn complete_question(&self, request: u64, reply: Result<Arc<crate::PromisedReply>, Fault>) {
		let waiters = {
			let mut questions = self.questions.lock().unwrap();
			if !matches!(questions.get(&request), Some(LocalQuestion::Pending { .. })) {
				return;
			}
			let Some(LocalQuestion::Pending {
				waiters,
				finished,
			}) = questions.remove(&request)
			else {
				return;
			};
			if !finished {
				questions.insert(
					request,
					LocalQuestion::Done {
						reply: reply.clone(),
					},
				);
			}
			waiters
		};
		for waiter in waiters {
			let _ = waiter.tx.send(reply.clone());
		}
	}

	fn finalize_question(
		&self,
		request: u64,
		outcome: Result<crate::Reply, Fault>,
		status: Option<&CallStatus>,
	) -> Result<Vec<u8>, CallError> {
		match outcome {
			Ok(crate::Reply::Promised(reply)) => {
				let reply = Arc::new(reply);
				let bytes = reply.bytes().to_vec();
				if let Some(status) = status {
					status.success(true);
				}
				self.complete_question(request, Ok(reply));
				Ok(bytes)
			}
			Ok(crate::Reply::Value(bytes)) => {
				if let Some(status) = status {
					status.success(true);
				}
				self
					.complete_question(request, Err(Fault::protocol("call result has no promised answers")));
				Ok(bytes)
			}
			Ok(crate::Reply::Stream(_)) => {
				let fault = Fault::internal("a streaming reply cannot be used by a unary call");
				if let Some(status) = status {
					status.failure(fault.clone(), true);
				}
				self.complete_question(request, Err(fault.clone()));
				Err(CallError {
					fault,
					retained: true,
				})
			}
			Err(fault) => {
				if let Some(status) = status {
					status.failure(fault.clone(), true);
				}
				self.complete_question(request, Err(fault.clone()));
				Err(CallError {
					fault,
					retained: true,
				})
			}
		}
	}
}

struct LocalWaiterGuard {
	caller: Arc<LocalCaller>,
	parent: u64,
	request: u64,
}

impl Drop for LocalWaiterGuard {
	fn drop(&mut self) {
		let mut questions = self.caller.questions.lock().unwrap();
		if let Some(LocalQuestion::Pending {
			waiters,
			..
		}) = questions.get_mut(&self.parent)
		{
			waiters.retain(|waiter| waiter.request != self.request);
		}
	}
}

struct LocalPendingGuard {
	caller: Arc<LocalCaller>,
	request: u64,
	armed: bool,
}

impl Drop for LocalPendingGuard {
	fn drop(&mut self) {
		if self.armed {
			self.caller.questions.lock().unwrap().remove(&self.request);
		}
	}
}

struct LocalDetachedGuard {
	caller: Arc<LocalCaller>,
	request: u64,
	status: Arc<CallStatus>,
	armed: bool,
}

impl Drop for LocalDetachedGuard {
	fn drop(&mut self) {
		if self.armed {
			let fault = Fault::disconnected("detached local handler task was cancelled");
			self.status.failure(fault.clone(), true);
			self.caller.complete_question(self.request, Err(fault));
		}
	}
}

impl Caller for LocalCaller {
	fn allocate_request(&self) -> u64 {
		self.next_request.fetch_add(1, Ordering::Relaxed)
	}

	fn finish_request(&self, request: u64) {
		let removed = {
			let mut questions = self.questions.lock().unwrap();
			match questions.get_mut(&request) {
				Some(LocalQuestion::Pending {
					finished,
					..
				}) => {
					*finished = true;
					None
				}
				Some(LocalQuestion::Done {
					..
				}) => questions.remove(&request),
				None => None,
			}
		};
		// Drop retained replies outside the question lock: releasing a value or capability in the
		// reply can re-enter `finish_request` for another promise on this local caller.
		drop(removed);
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
		Box::pin(async move {
			let object = match self.resolve_target(&target, request).await? {
				ResolvedTarget::Local(object) => object,
				ResolvedTarget::Remote(proxy) | ResolvedTarget::Promised(proxy) => {
					let (remote, remote_target, forward_parent_status) =
						resolve_forwarded_target(proxy, Some(&status)).await?;
					if let Some(parent) = &forward_parent_status {
						status.set_execution_dependency(parent.clone());
					}
					if let Some(handle) = remote.runtime_handle() {
						status.set_runtime_handle(handle);
					}
					let remote_request = remote.allocate_request();
					let send = remote.clone().send_call(
						remote_request,
						remote_target,
						interface,
						method,
						params,
						status,
						detached,
					);
					tokio::pin!(send);
					let sent = if let Some(parent_status) = forward_parent_status {
						tokio::select! {
							biased;
							outcome = parent_status.wait_bad() => {
								Err(outcome.bad_fault().expect("bad parent outcome has a fault"))
							}
							result = send.as_mut() => result,
						}?
					} else {
						send.await?
					};
					let caller = Arc::new(ForwardingCaller {
						remote: sent.caller,
						local_request: request,
						remote_request,
					});
					return Ok(SentCall {
						response: sent.response,
						caller,
					});
				}
			};
			let handles = Arc::new(LocalHandles::new());
			let encoded =
				params(handles.as_ref()).map_err(|error| crate::encode_fault(handles.as_ref(), error))?;
			self.questions.lock().unwrap().insert(
				request,
				LocalQuestion::Pending {
					waiters: Vec::new(),
					finished: false,
				},
			);
			if object.detached(interface, method) {
				handles.clear_runtime_hint();
				let caller = self.clone();
				let task_handles = handles.clone();
				let task_status = status.clone();
				let task_guard = LocalDetachedGuard {
					caller: self.clone(),
					request,
					status: status.clone(),
					armed: true,
				};
				let join = tokio::spawn(async move {
					let mut task_guard = task_guard;
					let outcome =
						dispatch_local(&object, interface, method, &encoded, task_handles.as_ref()).await;
					if let Some(handle) = task_handles.runtime_handle() {
						task_status.set_runtime_handle(handle);
					}
					task_guard.armed = false;
					caller.finalize_question(request, outcome, Some(task_status.as_ref()))
				});
				let response: crate::call::ResponseFuture = Box::pin(async move {
					let result = match join.await {
						Ok(result) => result,
						Err(error) if error.is_cancelled() => Err(CallError {
							fault: Fault::disconnected("detached local handler task was cancelled"),
							retained: true,
						}),
						Err(_) => Err(CallError {
							fault: Fault::internal("detached local handler task panicked"),
							retained: true,
						}),
					};
					result.map(|bytes| CallReply::new(bytes, handles))
				});
				return Ok(SentCall {
					response,
					caller: self,
				});
			}
			handles.clear_runtime_hint();
			let mut guard = LocalPendingGuard {
				caller: self.clone(),
				request,
				armed: true,
			};
			let outcome = dispatch_local(&object, interface, method, &encoded, handles.as_ref()).await;
			guard.armed = false;
			drop(guard);
			if let Some(handle) = handles.runtime_handle() {
				status.set_runtime_handle(handle);
			}
			let result = self.finalize_question(request, outcome, Some(status.as_ref()));
			let response: crate::call::ResponseFuture =
				Box::pin(async move { result.map(|bytes| CallReply::new(bytes, handles)) });
			Ok(SentCall {
				response,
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
		Box::pin(async move {
			let object = match self.resolve_target(&target, request).await? {
				ResolvedTarget::Local(object) => object,
				ResolvedTarget::Remote(proxy) | ResolvedTarget::Promised(proxy) => {
					let (remote, remote_target, forward_parent_status) =
						resolve_forwarded_target(proxy, None).await?;
					let _ = parent_status;
					let remote_request = remote.allocate_request();
					return remote
						.clone()
						.send_stream(
							remote_request,
							remote_target,
							interface,
							method,
							params,
							decoder,
							forward_parent_status,
						)
						.await;
				}
			};
			let handles = Arc::new(LocalHandles::new());
			let encoded =
				params(handles.as_ref()).map_err(|error| crate::encode_fault(handles.as_ref(), error))?;
			let reply = dispatch_local(&object, interface, method, &encoded, handles.as_ref()).await?;
			drop(handles);
			match reply {
				crate::Reply::Stream(stream) => crate::RawStream::local(stream, decoder),
				crate::Reply::Value(_) | crate::Reply::Promised(_) => {
					Err(Fault::internal("expected a stream reply"))
				}
			}
		})
	}
	fn handles(&self) -> &dyn Handles {
		&NoLocalHandles
	}
}

struct NoLocalHandles;

impl Handles for NoLocalHandles {
	fn put(&self, _value: &(dyn Any + Send + Sync)) -> cotter_codec::Result<u64> {
		Err(cotter_codec::Error::failed("no local message is being encoded".to_owned()))
	}

	fn take(
		&self,
		_handle: u64,
		_expect: TypeId,
	) -> cotter_codec::Result<Box<dyn Any + Send + Sync>> {
		Err(cotter_codec::Error::failed("no local message is being decoded".to_owned()))
	}
}

async fn dispatch_local(
	object: &Arc<Object>,
	interface: u64,
	method: u16,
	encoded: &[u8],
	handles: &LocalHandles,
) -> Result<crate::Reply, Fault> {
	let dispatch = std::panic::AssertUnwindSafe(async {
		object.dispatch(interface, method, encoded, handles).await
	})
	.catch_unwind();
	match dispatch.await {
		Ok(outcome) => outcome,
		Err(_) => Err(Fault::internal("handler panicked")),
	}
}

pub(crate) struct LocalHandles {
	values: Mutex<HashMap<u64, CapInner>>,
	next: AtomicU64,
	runtime_hint: Mutex<Option<tokio::runtime::Handle>>,
}

impl LocalHandles {
	pub(crate) fn new() -> Self {
		Self {
			values: Mutex::new(HashMap::new()),
			next: AtomicU64::new(1),
			runtime_hint: Mutex::new(None),
		}
	}

	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self.runtime_hint.lock().unwrap().clone()
	}

	fn clear_runtime_hint(&self) {
		*self.runtime_hint.lock().unwrap() = None;
	}
}

impl Handles for LocalHandles {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> cotter_codec::Result<u64> {
		let Some(capability) = value.downcast_ref::<CapInner>() else {
			return Err(cotter_codec::Error::failed("expected a capability".to_owned()));
		};
		let runtime = match capability {
			CapInner::Remote(remote) => remote.proxy().runtime_handle(),
			CapInner::Promised(proxy) => proxy.runtime_handle(),
			CapInner::Local(_) => None,
		};
		if let Some(runtime) = runtime {
			let mut hint = self.runtime_hint.lock().unwrap();
			if hint.is_none() {
				*hint = Some(runtime);
			}
		}
		let handle = self.next.fetch_add(1, Ordering::Relaxed);
		self.values.lock().unwrap().insert(handle, capability.clone());
		Ok(handle)
	}

	fn take(&self, handle: u64, expect: TypeId) -> cotter_codec::Result<Box<dyn Any + Send + Sync>> {
		if expect != TypeId::of::<CapInner>() {
			return Err(cotter_codec::Error::failed("capability handle has the wrong type".to_owned()));
		}
		let value = self
			.values
			.lock()
			.unwrap()
			.get(&handle)
			.cloned()
			.ok_or_else(|| cotter_codec::Error::failed("unknown local capability handle".to_owned()))?;
		Ok(Box::new(value))
	}
}

#[cfg(test)]
mod tests {
	use std::sync::{Arc, Mutex, atomic::AtomicU64};

	use super::{LocalCaller, LocalQuestion};
	use crate::{Fault, Object, wire::CallTarget};

	#[tokio::test]
	async fn cancelled_local_promise_waiters_are_removed() {
		let caller = Arc::new(LocalCaller {
			object: Arc::new(Object::new()),
			next_request: AtomicU64::new(1),
			questions: Mutex::new(std::collections::HashMap::new()),
		});
		caller.questions.lock().unwrap().insert(
			0,
			LocalQuestion::Pending {
				waiters: Vec::new(),
				finished: false,
			},
		);
		let target = CallTarget::Promised(crate::wire::PromisedAnswer {
			request: 0,
			path: Vec::new(),
		});
		for request in 1..=64 {
			let mut future = Box::pin(caller.resolve_target(&target, request));
			assert!(futures_util::poll!(future.as_mut()).is_pending());
			drop(future);
		}
		match caller.questions.lock().unwrap().get(&0) {
			Some(LocalQuestion::Pending {
				waiters,
				..
			}) => assert!(waiters.is_empty(), "cancelled local waiters must be removed"),
			_ => panic!("parent question was removed unexpectedly"),
		}

		let mut remaining = Box::pin(caller.resolve_target(&target, 1000));
		assert!(futures_util::poll!(remaining.as_mut()).is_pending());
		match caller.questions.lock().unwrap().get(&0) {
			Some(LocalQuestion::Pending {
				waiters,
				..
			}) => assert_eq!(waiters.len(), 1),
			_ => panic!("parent question was removed unexpectedly"),
		}
		caller.complete_question(0, Err(Fault::protocol("done")));
		match remaining.await {
			Err(error) => assert_eq!(error.kind, crate::FaultKind::Protocol),
			Ok(_) => panic!("completed question should fail"),
		}
	}
	#[test]
	fn dropping_a_retained_local_reply_does_not_reenter_the_question_lock() {
		use super::{LocalCaller, LocalQuestion};
		use crate::{Caller, PromisedReply};
		use cotter_codec::__private::pipeline::{PromisePath, PromisePathError, PromisedOp};
		use std::sync::mpsc;

		struct Reenter {
			caller: Arc<LocalCaller>,
		}

		impl PromisePath for Reenter {
			fn resolve_promise(
				&self,
				_path: &[PromisedOp],
			) -> Result<Option<Box<dyn std::any::Any + Send + Sync>>, PromisePathError> {
				Ok(None)
			}
		}

		impl Drop for Reenter {
			fn drop(&mut self) {
				self.caller.finish_request(0);
			}
		}

		let (tx, rx) = mpsc::channel();
		std::thread::spawn(move || {
			let caller = Arc::new(LocalCaller {
				object: Arc::new(Object::new()),
				next_request: AtomicU64::new(1),
				questions: Mutex::new(std::collections::HashMap::new()),
			});
			caller.questions.lock().unwrap().insert(
				0,
				LocalQuestion::Pending {
					waiters: Vec::new(),
					finished: false,
				},
			);
			let reply = PromisedReply::new(
				Vec::new(),
				Reenter {
					caller: caller.clone(),
				},
			);
			caller.questions.lock().unwrap().insert(
				1,
				LocalQuestion::Done {
					reply: Ok(Arc::new(reply)),
				},
			);
			caller.finish_request(1);
			let _ = tx.send(());
		});
		rx.recv_timeout(std::time::Duration::from_secs(1))
			.expect("finish_request deadlocked while dropping a retained reply");
	}
}
