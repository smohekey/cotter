//! The client side of an RPC interface.

use std::{any::Any, fmt, future::Future, pin::Pin, sync::Arc};

use cotter_codec::Result as CodecResult;
use cotter_codec::{__private::pipeline::Pipeline, Field, Handles, NoHandles};

use crate::{
	Error, Fault, RawStream, Stream, StreamDecoder,
	call::{CallNode, CallStatus, ClientTarget, RemoteFuture, ResponseFuture},
	cap::ImportCleanup,
	decode_error,
	wire::CallTarget,
};

/// A boxed, `Send` future. Generated proxies and dispatchers hand these across the boundary.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Encodes a call's parameters once the connection has reserved room to send them.
///
/// The connection invokes it after the in-flight permit and write slot are acquired, so a call
/// abandoned before it is sent never grants capability references.
pub type Encoder = Box<dyn FnOnce(&dyn Handles) -> CodecResult<Vec<u8>> + Send + 'static>;

/// The raw reply bytes plus the capability context that produced them.
///
/// Carrying the context with the reply keeps result decoding tied to the exact connection or
/// object the call ran on, even if a lazy link reconnects while the caller is between the await
/// and decoding a returned capability.
pub struct CallReply {
	bytes: Vec<u8>,
	handles: Arc<dyn Handles>,
	retained: bool,
	cleanup: Option<Arc<ImportCleanup>>,
}

impl fmt::Debug for CallReply {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("CallReply").field("bytes", &self.bytes.len()).finish_non_exhaustive()
	}
}

impl CallReply {
	pub fn new(bytes: Vec<u8>, handles: Arc<dyn Handles>) -> Self {
		Self::with_status(bytes, handles, true)
	}

	pub(crate) fn with_status(bytes: Vec<u8>, handles: Arc<dyn Handles>, retained: bool) -> Self {
		Self {
			bytes,
			handles,
			retained,
			cleanup: None,
		}
	}

	pub(crate) fn with_status_and_cleanup(
		bytes: Vec<u8>,
		handles: Arc<dyn Handles>,
		retained: bool,
		cleanup: Arc<ImportCleanup>,
	) -> Self {
		Self {
			bytes,
			handles,
			retained,
			cleanup: Some(cleanup),
		}
	}

	pub(crate) fn import_cleanup(&self) -> Option<Arc<ImportCleanup>> {
		self.cleanup.clone()
	}

	/// Marks capabilities in this reply as handed to the application.
	#[doc(hidden)]
	pub fn handoff_imports(&self) {
		if let Some(cleanup) = &self.cleanup {
			cleanup.handoff();
		}
	}

	pub fn retained(&self) -> bool {
		self.retained
	}

	pub fn bytes(&self) -> &[u8] {
		&self.bytes
	}

	pub fn handles(&self) -> &dyn Handles {
		self.handles.as_ref()
	}
}

/// A call whose frame was queued on a concrete caller.
pub struct SentCall {
	pub response: ResponseFuture,
	pub caller: Arc<dyn Caller>,
}

/// The connection a generated client calls through.
///
/// The wire core implements this; tests can implement it in-process.
pub trait Caller: Send + Sync + 'static {
	/// Allocates a request id synchronously. The call may be sent later.
	fn allocate_request(&self) -> u64;

	/// Sends one method call after its parent chain has been started.
	///
	/// The returned future completes once the frame is queued and yields the future that
	/// awaits the reply. `params` is invoked exactly once, after the connection has reserved
	/// room to send the call, with the connection's capability context.
	#[allow(clippy::too_many_arguments)]
	fn send_call(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		status: Arc<CallStatus>,
		detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>>;

	/// Starts one streaming method call and awaits its initial stream descriptor.
	///
	/// `parent_status` is present when the stream targets a promised answer. The caller may monitor
	/// it while waiting for resources before queueing the stream call.
	#[allow(clippy::too_many_arguments)]
	fn send_stream(
		self: Arc<Self>,
		request: u64,
		target: CallTarget,
		_interface: u64,
		_method: u16,
		_params: Encoder,
		_decoder: StreamDecoder,
		_parent_status: Option<Arc<CallStatus>>,
	) -> BoxFuture<'static, Result<RawStream, Fault>> {
		let _ = request;
		let _ = self;
		let _ = target;
		Box::pin(async { Err(Fault::internal("this caller does not support streams")) })
	}

	/// Releases any server-side promised-answer state retained for `request`.
	fn finish_request(&self, _request: u64) {}

	/// Releases the execution permit held by a sent call while keeping its grant ledger and
	/// acknowledgement slot until `Return`. Used when a detached caller drops its reply.
	fn release_execution(&self, _request: u64) {}

	/// The runtime driving this caller, when it is bound to one.
	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		None
	}

	/// The capability context used to encode parameters and decode results.
	///
	/// In-process callers have no tables, so the default rejects capabilities.
	fn handles(&self) -> &dyn Handles {
		&NoHandles
	}
}

/// The client proxy generated for every `#[rpc]` trait.
///
/// One proxy serves every interface: the generated impls use their own interface fingerprint, so a
/// proxy can implement a trait and all of its RPC supertraits at once.
#[derive(Clone)]
pub struct Proxy {
	caller: Arc<dyn Caller>,
	pub(crate) target: ClientTarget,
	lease: Option<Arc<dyn Any + Send + Sync>>,
}

impl Proxy {
	pub fn new(caller: Arc<dyn Caller>, target: u64) -> Self {
		Self {
			caller,
			target: ClientTarget::Handle(target),
			lease: None,
		}
	}

	pub(crate) fn with_lease(mut self, lease: Arc<dyn Any + Send + Sync>) -> Self {
		self.lease = Some(lease);
		self
	}

	pub(crate) fn promised(
		caller: Arc<dyn Caller>,
		parent: Arc<CallNode>,
		path: Vec<cotter_codec::__private::pipeline::PromisedOp>,
	) -> Self {
		Self {
			caller,
			target: ClientTarget::Promised {
				parent,
				path,
			},
			lease: None,
		}
	}

	pub fn target(&self) -> u64 {
		match &self.target {
			ClientTarget::Handle(handle) => *handle,
			ClientTarget::Promised {
				parent,
				..
			} => parent.request(),
		}
	}

	pub(crate) fn call_node(
		&self,
		interface: u64,
		method: u16,
		detached: bool,
		params: Encoder,
	) -> Arc<CallNode> {
		let target = match &self.target {
			ClientTarget::Handle(handle) => ClientTarget::Handle(*handle),
			ClientTarget::Promised {
				parent,
				path,
			} => ClientTarget::Promised {
				parent: parent.clone(),
				path: path.clone(),
			},
		};
		CallNode::new(
			self.caller.clone(),
			target,
			interface,
			method,
			detached,
			params,
			self.lease.clone(),
		)
	}

	/// Starts a promise-capable call. Generated client methods use this.
	#[doc(hidden)]
	pub fn call_future<T, E>(
		&self,
		interface: u64,
		method: u16,
		detached: bool,
		params: Encoder,
		decode: Box<dyn FnOnce(CallReply) -> Result<T, E> + Send>,
	) -> RemoteFuture<T, E>
	where
		T: Pipeline + 'static,
		E: Error + 'static,
	{
		let node = self.call_node(interface, method, detached, params);
		RemoteFuture::new(node, decode)
	}

	/// Calls one method on this proxy's target.
	pub async fn call(
		&self,
		interface: u64,
		method: u16,
		params: Encoder,
	) -> Result<CallReply, Fault> {
		let node = self.call_node(interface, method, false, params);
		node.await_response().await.map_err(|error| error.fault)
	}

	/// Starts one streaming method call and returns its client stream.
	pub async fn stream<T, E>(
		&self,
		interface: u64,
		method: u16,
		params: Encoder,
	) -> Result<Stream<T, E>, E>
	where
		T: Field + Send + 'static,
		E: Error,
	{
		let decoder = crate::stream::stream_decoder::<T>();
		let raw =
			self.stream_raw(interface, method, params, decoder).await.map_err(decode_error::<E>)?;
		Ok(Stream::from_raw(raw))
	}

	/// Starts one streaming call with a caller-prepared item decoder.
	#[doc(hidden)]
	pub async fn stream_raw(
		&self,
		interface: u64,
		method: u16,
		params: Encoder,
		decoder: StreamDecoder,
	) -> Result<RawStream, Fault> {
		let (target, parent, caller) = match &self.target {
			ClientTarget::Handle(handle) => (CallTarget::Handle(*handle), None, self.caller.clone()),
			ClientTarget::Promised {
				parent,
				path,
			} => (
				CallTarget::Promised(crate::wire::PromisedAnswer {
					request: parent.request(),
					path: path.clone(),
				}),
				Some(parent.clone()),
				self.caller.clone(),
			),
		};
		let (caller, parent_status) = if let Some(parent) = &parent {
			parent.ensure_started().await?;
			parent.check_dependent()?;
			(parent.bound_caller().unwrap_or(caller), Some(parent.status()))
		} else {
			(caller, None)
		};
		let request = caller.allocate_request();
		match caller
			.send_stream(request, target, interface, method, params, decoder, parent_status)
			.await
		{
			Ok(stream) => Ok(stream),
			Err(fault) => {
				let status = parent.as_ref().map(|parent| parent.status());
				Err(crate::call::resolve_stream_fault(fault, status.as_ref()).await)
			}
		}
	}

	/// Sends a call with an explicit request id (used by a lazy root link).
	#[doc(hidden)]
	#[allow(clippy::too_many_arguments)]
	pub fn send_call_at(
		&self,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		status: Arc<CallStatus>,
		detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		self.caller.clone().send_call(request, target, interface, method, params, status, detached)
	}

	/// Sends a stream call with an explicit request id (used by a lazy root link).
	#[doc(hidden)]
	#[allow(clippy::too_many_arguments)]
	pub fn send_stream_at(
		&self,
		request: u64,
		target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		decoder: StreamDecoder,
		parent_status: Option<Arc<CallStatus>>,
	) -> BoxFuture<'static, Result<RawStream, Fault>> {
		self.caller.clone().send_stream(
			request,
			target,
			interface,
			method,
			params,
			decoder,
			parent_status,
		)
	}

	#[doc(hidden)]
	pub fn finish_request_at(&self, request: u64) {
		self.caller.finish_request(request);
	}

	/// The runtime driving this proxy's target or caller, when one is known.
	#[doc(hidden)]
	pub fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		match &self.target {
			ClientTarget::Promised {
				parent,
				..
			} => parent.owner_runtime_handle(),
			ClientTarget::Handle(_) => None,
		}
		.or_else(|| self.caller.runtime_handle())
	}

	pub(crate) fn caller(&self) -> Arc<dyn Caller> {
		self.caller.clone()
	}

	/// The capability context used to encode parameters and decode results.
	pub fn capability_handles(&self) -> &dyn Handles {
		self.caller.handles()
	}
}

impl fmt::Debug for Proxy {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_struct("Proxy").field("target", &self.target()).finish_non_exhaustive()
	}
}
