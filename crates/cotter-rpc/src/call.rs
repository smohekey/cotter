//! Client-side promise call state and concrete remote futures.

use std::{
	any::Any,
	cell::RefCell,
	future::Future,
	ops::Deref,
	pin::Pin,
	sync::{
		Arc, Mutex, OnceLock, Weak,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	task::{Context, Poll},
};

use cotter_codec::__private::pipeline::{Pipeline, PipelineContext, PromisedOp};
use futures_util::FutureExt;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{
	CallReply, Caller, Encoder, Error, Fault, decode_error,
	wire::{CallTarget, PromisedAnswer},
};

pub type ResponseFuture = Pin<Box<dyn Future<Output = Result<CallReply, CallError>> + Send>>;

/// A failed call reply together with whether the caller retained the answer.
#[derive(Clone, Debug)]
pub struct CallError {
	pub fault: Fault,
	pub retained: bool,
}

type DecodeFn<T, E> = Box<dyn FnOnce(CallReply) -> Result<T, E> + Send>;
type DiscardFn = Box<dyn FnOnce(CallReply) + Send>;
type SharedStart =
	futures_util::future::Shared<Pin<Box<dyn Future<Output = Result<(), Fault>> + Send>>>;

thread_local! {
	/// Top-level startup leases whose polling context is currently active on this thread.
	static STARTUP_CONTEXT: RefCell<Vec<Arc<StartupLeaseInner>>> = const { RefCell::new(Vec::new()) };
}

fn current_startup_lease() -> Option<Arc<StartupLeaseInner>> {
	STARTUP_CONTEXT.with(|stack| stack.borrow().last().cloned())
}

struct StartupContextGuard;

impl StartupContextGuard {
	fn enter(lease: Arc<StartupLeaseInner>) -> Self {
		STARTUP_CONTEXT.with(|stack| stack.borrow_mut().push(lease));
		Self
	}
}

impl Drop for StartupContextGuard {
	fn drop(&mut self) {
		STARTUP_CONTEXT.with(|stack| {
			stack.borrow_mut().pop();
		});
	}
}

struct StartupPollers {
	active: usize,
	lost: bool,
}

/// A set of calls whose startup is being driven by one top-level poller or driver task.
struct StartupLeaseInner {
	nodes: Mutex<Vec<Arc<CallNode>>>,
}

struct StartupLease(Arc<StartupLeaseInner>);

impl StartupLease {
	fn new() -> Self {
		Self(Arc::new(StartupLeaseInner {
			nodes: Mutex::new(Vec::new()),
		}))
	}

	fn add_chain(&self, node: &Arc<CallNode>) -> bool {
		self.0.add_chain(node)
	}
}

impl StartupLeaseInner {
	fn add_chain(&self, node: &Arc<CallNode>) -> bool {
		let mut current = Some(node);
		while let Some(call) = current {
			if !self.add_node(call) {
				return false;
			}
			current = match &call.target {
				ClientTarget::Promised {
					parent,
					..
				} => Some(parent),
				ClientTarget::Handle(_) => None,
			};
		}
		true
	}

	fn add_node(&self, node: &Arc<CallNode>) -> bool {
		let mut nodes = self.nodes.lock().unwrap();
		if nodes.iter().any(|existing| Arc::ptr_eq(existing, node)) {
			return true;
		}
		if !node.register_startup_poller() {
			return false;
		}
		nodes.push(node.clone());
		true
	}
}

impl Drop for StartupLeaseInner {
	fn drop(&mut self) {
		let nodes = std::mem::take(&mut *self.nodes.lock().unwrap());
		let mut lost = Vec::new();
		for node in nodes {
			if node.unregister_startup_poller() {
				lost.push(node);
			}
		}
		for node in lost {
			node.publish_startup_lost();
		}
	}
}

/// A spawned startup task that carries a poller lease for the lifetime of its future.
struct StartupTask<F> {
	future: Pin<Box<F>>,
	lease: Option<StartupLease>,
}

impl<F> Unpin for StartupTask<F> {}

impl<F: Future> Future for StartupTask<F> {
	type Output = F::Output;

	fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
		let this = self.get_mut();
		let _guard = this.lease.as_ref().map(|lease| StartupContextGuard::enter(lease.0.clone()));
		this.future.as_mut().poll(context)
	}
}

/// A top-level startup future that owns its poller lease and exposes it while polling.
struct LeasedFuture<F> {
	future: Pin<Box<F>>,
	_lease: StartupLease,
}

impl<F> Unpin for LeasedFuture<F> {}

impl<F: Future> Future for LeasedFuture<F> {
	type Output = F::Output;

	fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
		let this = self.get_mut();
		let _guard = StartupContextGuard::enter(this._lease.0.clone());
		this.future.as_mut().poll(context)
	}
}

#[cfg(test)]
thread_local! {
	static DRIVER_REPLACEMENT_HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
fn run_driver_replacement_hook() {
	DRIVER_REPLACEMENT_HOOK.with(|slot| {
		if let Some(hook) = slot.borrow_mut().take() {
			hook();
		}
	});
}

/// Client-side target of a proxy: a live handle or a pending call result path.
#[derive(Clone)]
pub(crate) enum ClientTarget {
	Handle(u64),
	Promised {
		parent: Arc<CallNode>,
		path: Vec<PromisedOp>,
	},
}

#[derive(Clone, Debug)]
pub(crate) enum NodeOutcome {
	Unknown,
	Success {
		retained: bool,
	},
	Failure {
		fault: Fault,
		retained: bool,
	},
}

impl NodeOutcome {
	fn dependent_error(&self) -> Result<(), Fault> {
		match self {
			Self::Failure {
				fault,
				..
			} => Err(fault.for_dependent()),
			Self::Success {
				retained: false,
			} => Err(Fault::resource_limit("the promised parent answer was not retained")),
			Self::Unknown
			| Self::Success {
				retained: true,
			} => Ok(()),
		}
	}

	pub(crate) fn bad_fault(&self) -> Option<Fault> {
		self.dependent_error().err()
	}
}

#[derive(Clone)]
enum StatusValue {
	Outcome(NodeOutcome),
	/// The call failed with `PromiseUnavailable`, but the parent outcome is not published yet.
	AwaitParent {
		fault: Fault,
		parent: Arc<CallStatus>,
		retained: bool,
	},
}

/// The outcome of a sent call, shared with the connection reader so retention status is visible
/// before the response is polled.
#[doc(hidden)]
pub struct CallStatus {
	state: watch::Sender<StatusValue>,
	/// The call whose outcome decides a `PromiseUnavailable` failure. For a direct promised call
	/// this starts as its target parent; local forwarding can replace it with the actual remote
	/// parent before the request is sent.
	dependency: Mutex<Option<Arc<CallStatus>>>,
	observer: OnceLock<Weak<CallNode>>,
	runtime_state: Mutex<RuntimeState>,
}

struct RuntimeState {
	handle: Option<tokio::runtime::Handle>,
	observers: Vec<Weak<CallStatus>>,
}

impl CallStatus {
	pub(crate) fn new() -> Arc<Self> {
		Self::with_parent(None)
	}

	pub(crate) fn promised(parent: Arc<CallStatus>) -> Arc<Self> {
		let status = Self::with_parent(Some(parent.clone()));
		parent.observe_runtime(&status);
		status
	}

	fn with_parent(parent: Option<Arc<CallStatus>>) -> Arc<Self> {
		let (state, _) = watch::channel(StatusValue::Outcome(NodeOutcome::Unknown));
		Arc::new(Self {
			state,
			dependency: Mutex::new(parent),
			observer: OnceLock::new(),
			runtime_state: Mutex::new(RuntimeState {
				handle: None,
				observers: Vec::new(),
			}),
		})
	}

	fn bind_node(&self, node: &Arc<CallNode>) {
		let _ = self.observer.set(Arc::downgrade(node));
	}

	pub(crate) fn set_runtime_handle(&self, handle: tokio::runtime::Handle) {
		let observers = {
			let mut state = self.runtime_state.lock().unwrap();
			if state.handle.is_some() {
				return;
			}
			state.handle = Some(handle.clone());
			std::mem::take(&mut state.observers)
		};
		if let Some(node) = self.observer.get().and_then(Weak::upgrade) {
			node.on_owner_runtime_available();
		}
		for observer in observers {
			if let Some(observer) = observer.upgrade() {
				observer.set_runtime_handle(handle.clone());
			}
		}
	}

	pub(crate) fn observe_runtime(self: &Arc<Self>, observer: &Arc<CallStatus>) {
		let immediate = {
			let mut state = self.runtime_state.lock().unwrap();
			if let Some(handle) = &state.handle {
				Some(handle.clone())
			} else {
				state.observers.retain(|candidate| candidate.strong_count() > 0);
				state.observers.push(Arc::downgrade(observer));
				None
			}
		};
		if let Some(handle) = immediate {
			observer.set_runtime_handle(handle);
		}
	}

	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self.runtime_state.lock().unwrap().handle.clone()
	}

	pub(crate) fn outcome(&self) -> NodeOutcome {
		let state = self.state.borrow().clone();
		match state {
			StatusValue::Outcome(outcome) => outcome,
			StatusValue::AwaitParent {
				fault,
				parent,
				retained,
			} => match parent.outcome() {
				NodeOutcome::Unknown => NodeOutcome::Unknown,
				outcome => resolve_promise_fault(fault, &outcome, retained),
			},
		}
	}

	pub(crate) fn success(&self, retained: bool) {
		self.state.send_replace(StatusValue::Outcome(NodeOutcome::Success {
			retained,
		}));
	}

	/// Replaces the dependency used to resolve `PromiseUnavailable`. This is called before the
	/// forwarded request is sent, so no failure for this status can have been published yet.
	pub(crate) fn set_execution_dependency(&self, parent: Arc<CallStatus>) {
		*self.dependency.lock().unwrap() = Some(parent);
	}

	/// Records a failure only while the call has no outcome yet. Startup cancellation uses this
	/// so it cannot overwrite an outcome already published by the connection.
	pub(crate) fn fail_if_unknown(&self, fault: Fault, retained: bool) {
		self.state.send_if_modified(|state| {
			if matches!(state, StatusValue::Outcome(NodeOutcome::Unknown)) {
				*state = StatusValue::Outcome(NodeOutcome::Failure {
					fault: fault.clone(),
					retained,
				});
				true
			} else {
				false
			}
		});
	}

	pub(crate) fn failure(&self, fault: Fault, retained: bool) {
		if fault.kind == crate::FaultKind::PromiseUnavailable {
			let dependency = self.dependency.lock().unwrap().clone();
			if let Some(parent) = dependency {
				let parent_outcome = parent.outcome();
				let value = if matches!(parent_outcome, NodeOutcome::Unknown) {
					StatusValue::AwaitParent {
						fault: fault.clone(),
						parent: parent.clone(),
						retained,
					}
				} else {
					StatusValue::Outcome(resolve_promise_fault(fault, &parent_outcome, retained))
				};
				self.state.send_replace(value);
				return;
			}
		}
		self.state.send_replace(StatusValue::Outcome(NodeOutcome::Failure {
			fault,
			retained,
		}));
	}

	/// Resolves a `PromiseUnavailable` error against this call's dependency, waiting for the
	/// parent outcome when it is not known yet.
	pub(crate) fn resolve_error(
		self: &Arc<Self>,
		mut error: CallError,
	) -> crate::BoxFuture<'static, CallError> {
		let status = self.clone();
		Box::pin(async move {
			if error.fault.kind != crate::FaultKind::PromiseUnavailable {
				return error;
			}
			let state = status.state.borrow().clone();
			let outcome = match state {
				StatusValue::AwaitParent {
					parent,
					..
				} => parent.wait_terminal().await,
				StatusValue::Outcome(outcome) if !matches!(outcome, NodeOutcome::Unknown) => outcome,
				StatusValue::Outcome(_) => {
					let dependency = status.dependency.lock().unwrap().clone();
					match dependency {
						Some(parent) => parent.wait_terminal().await,
						None => return error,
					}
				}
			};
			apply_parent_error(&mut error, &outcome);
			error
		})
	}

	/// Waits until the call outcome is known to be unusable by dependents, or never resolves for a
	/// retained success. Each waiter owns its own watch subscription, so dropping it cannot leak a
	/// waker.
	pub(crate) fn wait_bad(&self) -> crate::BoxFuture<'static, NodeOutcome> {
		let mut receiver = self.state.subscribe();
		Box::pin(async move {
			loop {
				let state = receiver.borrow_and_update().clone();
				match state {
					StatusValue::Outcome(outcome) => match outcome {
						NodeOutcome::Unknown
						| NodeOutcome::Success {
							retained: true,
						} => {
							if receiver.changed().await.is_err() {
								return NodeOutcome::Unknown;
							}
						}
						outcome => return outcome,
					},
					StatusValue::AwaitParent {
						fault,
						parent,
						retained,
					} => {
						let parent_outcome = parent.wait_terminal().await;
						return resolve_promise_fault(fault, &parent_outcome, retained);
					}
				}
			}
		})
	}

	/// Waits until the call has reached any terminal outcome.
	pub(crate) fn wait_terminal(&self) -> crate::BoxFuture<'static, NodeOutcome> {
		let mut receiver = self.state.subscribe();
		Box::pin(async move {
			loop {
				let state = receiver.borrow_and_update().clone();
				match state {
					StatusValue::Outcome(outcome) => match outcome {
						NodeOutcome::Unknown => {
							if receiver.changed().await.is_err() {
								return NodeOutcome::Unknown;
							}
						}
						outcome => return outcome,
					},
					StatusValue::AwaitParent {
						fault,
						parent,
						retained,
					} => {
						let parent_outcome = parent.wait_terminal().await;
						return resolve_promise_fault(fault, &parent_outcome, retained);
					}
				}
			}
		})
	}

	#[cfg(test)]
	pub(crate) fn receiver_count(&self) -> usize {
		self.state.receiver_count()
	}
}

fn resolve_promise_fault(mut fault: Fault, outcome: &NodeOutcome, retained: bool) -> NodeOutcome {
	apply_parent_fault(&mut fault, outcome);
	NodeOutcome::Failure {
		fault,
		retained,
	}
}

pub(crate) fn apply_parent_fault(fault: &mut Fault, outcome: &NodeOutcome) {
	if fault.kind == crate::FaultKind::PromiseUnavailable {
		*fault = match outcome {
			NodeOutcome::Failure {
				fault,
				..
			} => fault.for_dependent(),
			NodeOutcome::Success {
				retained: false,
			} => Fault::resource_limit("the promised parent answer was not retained"),
			_ => fault.clone(),
		};
	}
}

fn apply_parent_error(error: &mut CallError, outcome: &NodeOutcome) {
	if error.fault.kind == crate::FaultKind::PromiseUnavailable {
		apply_parent_fault(&mut error.fault, outcome);
	}
}

/// Resolves a stream-start `PromiseUnavailable` against the promised parent's terminal outcome.
pub(crate) async fn resolve_stream_fault(fault: Fault, parent: Option<&Arc<CallStatus>>) -> Fault {
	if fault.kind != crate::FaultKind::PromiseUnavailable {
		return fault;
	}
	let Some(parent) = parent else {
		return fault;
	};
	let outcome = parent.wait_terminal().await;
	let mut fault = fault;
	apply_parent_fault(&mut fault, &outcome);
	fault
}

struct ResponseState {
	response: Option<ResponseFuture>,
	discard: Option<DiscardFn>,
}

/// One outgoing call. It is sent lazily when the future awaiting it, or any future
/// derived from its result, is first polled.
pub struct CallNode {
	caller: Arc<dyn Caller>,
	bound_caller: OnceLock<Arc<dyn Caller>>,
	request: u64,
	target: ClientTarget,
	interface: u64,
	method: u16,
	detached: bool,
	params: Mutex<Option<Encoder>>,
	start: OnceLock<SharedStart>,
	response: Mutex<ResponseState>,
	started: AtomicBool,
	startup_completed: AtomicBool,
	abandoned: AtomicBool,
	drive_generation: AtomicU64,
	drive_runtime: Mutex<Option<tokio::runtime::Handle>>,
	startup_observed: AtomicBool,
	status: Arc<CallStatus>,
	drain_cancel: CancellationToken,
	startup_pollers: Mutex<StartupPollers>,
	startup_lost: watch::Sender<bool>,
	runtime: OnceLock<tokio::runtime::Handle>,
	lease: Mutex<Option<Arc<dyn Any + Send + Sync>>>,
}

impl CallNode {
	pub(crate) fn new(
		caller: Arc<dyn Caller>,
		target: ClientTarget,
		interface: u64,
		method: u16,
		detached: bool,
		params: Encoder,
		lease: Option<Arc<dyn Any + Send + Sync>>,
	) -> Arc<Self> {
		let request = caller.allocate_request();
		let status = match &target {
			ClientTarget::Promised {
				parent,
				..
			} => CallStatus::promised(parent.status.clone()),
			ClientTarget::Handle(_) => CallStatus::new(),
		};
		let node = Arc::new(Self {
			caller,
			bound_caller: OnceLock::new(),
			request,
			target,
			interface,
			method,
			detached,
			params: Mutex::new(Some(params)),
			start: OnceLock::new(),
			response: Mutex::new(ResponseState {
				response: None,
				discard: None,
			}),
			started: AtomicBool::new(false),
			startup_completed: AtomicBool::new(false),
			abandoned: AtomicBool::new(false),
			drive_generation: AtomicU64::new(0),
			drive_runtime: Mutex::new(None),
			startup_observed: AtomicBool::new(false),
			status: status.clone(),
			drain_cancel: CancellationToken::new(),
			startup_pollers: Mutex::new(StartupPollers {
				active: 0,
				lost: false,
			}),
			startup_lost: watch::channel(false).0,
			runtime: OnceLock::new(),
			lease: Mutex::new(lease),
		});
		status.bind_node(&node);
		node
	}

	pub(crate) fn caller(&self) -> &Arc<dyn Caller> {
		&self.caller
	}

	pub(crate) fn request(&self) -> u64 {
		self.request
	}

	pub(crate) fn detached(&self) -> bool {
		self.detached
	}

	pub(crate) fn status(&self) -> Arc<CallStatus> {
		self.status.clone()
	}

	/// Checks whether a call derived from this one can still be sent.
	pub(crate) fn check_dependent(&self) -> Result<(), Fault> {
		self.status.outcome().dependent_error()
	}

	/// The concrete caller that sent this call, once known.
	pub(crate) fn bound_caller(&self) -> Option<Arc<dyn Caller>> {
		self.bound_caller.get().cloned()
	}

	/// An owning caller, resolved hint, or promised ancestor runtime. This never consults the
	/// ambient runtime or the runtime that happened to poll the call first.
	pub(crate) fn owner_runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self
			.bound_caller
			.get()
			.and_then(|caller| caller.runtime_handle())
			.or_else(|| self.status.runtime_handle())
			.or_else(|| self.caller.runtime_handle())
			.or_else(|| self.promised_ancestor_runtime())
	}

	/// The owning runtime, then the current runtime, then the one that first polled this call.
	fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
		self
			.owner_runtime_handle()
			.or_else(|| tokio::runtime::Handle::try_current().ok())
			.or_else(|| self.runtime.get().cloned())
	}

	fn promised_ancestor_runtime(&self) -> Option<tokio::runtime::Handle> {
		let mut current = match &self.target {
			ClientTarget::Promised {
				parent,
				..
			} => Some(parent.as_ref()),
			ClientTarget::Handle(_) => None,
		};
		while let Some(parent) = current {
			if let Some(handle) = parent
				.bound_caller
				.get()
				.and_then(|caller| caller.runtime_handle())
				.or_else(|| parent.status.runtime_handle())
				.or_else(|| parent.caller.runtime_handle())
			{
				return Some(handle);
			}
			current = match &parent.target {
				ClientTarget::Promised {
					parent,
					..
				} => Some(parent.as_ref()),
				ClientTarget::Handle(_) => None,
			};
		}
		None
	}

	fn install_response(self: &Arc<Self>, response: ResponseFuture) {
		self.started.store(true, Ordering::SeqCst);
		*self.lease.lock().unwrap() = None;
		if self.abandoned.load(Ordering::SeqCst) {
			self.release_execution();
		}
		let drain = {
			let mut state = self.response.lock().unwrap();
			if let Some(discard) = state.discard.take() {
				Some((response, discard))
			} else {
				state.response = Some(response);
				None
			}
		};
		if let Some((response, discard)) = drain {
			self.spawn_drain(response, discard);
		}
	}

	pub(crate) fn set_discard(self: &Arc<Self>, discard: DiscardFn) {
		let drain = {
			let mut state = self.response.lock().unwrap();
			if let Some(response) = state.response.take() {
				Some((response, discard))
			} else {
				state.discard = Some(discard);
				None
			}
		};
		if let Some((response, discard)) = drain {
			self.spawn_drain(response, discard);
		}
	}

	pub(crate) fn spawn_drain(self: &Arc<Self>, response: ResponseFuture, discard: DiscardFn) {
		let weak = Arc::downgrade(self);
		let cancel = self.drain_cancel.clone();
		if let Some(handle) = self.runtime_handle() {
			handle.spawn(async move {
				let result = tokio::select! {
					biased;
					_ = cancel.cancelled() => return,
					result = response => result,
				};
				match result {
					Ok(reply) => {
						let retained = reply.retained();
						if let Some(node) = weak.upgrade() {
							node.record_success(retained);
						}
						discard(reply);
					}
					Err(error) => {
						if let Some(node) = weak.upgrade() {
							node.record_failure(error.fault.clone(), error.retained);
						}
					}
				}
			});
		}
	}

	fn record_success(&self, retained: bool) {
		self.status.success(retained);
	}

	fn record_failure(&self, fault: Fault, retained: bool) {
		self.status.failure(fault, retained);
	}

	fn needs_finish(&self) -> bool {
		!matches!(
			self.status.outcome(),
			NodeOutcome::Success {
				retained: false,
			} | NodeOutcome::Failure {
				retained: false,
				..
			}
		)
	}

	/// Records that startup is being driven and starts an abandoned driver when needed.
	fn prepare_startup(self: &Arc<Self>) {
		if let Ok(handle) = tokio::runtime::Handle::try_current() {
			let _ = self.runtime.set(handle);
		}
		self.startup_observed.store(true, Ordering::SeqCst);
		if self.detached() && self.abandoned.load(Ordering::SeqCst) {
			self.spawn_abandoned_startup();
		}
	}

	fn register_startup_poller(&self) -> bool {
		let mut state = self.startup_pollers.lock().unwrap();
		if state.lost {
			return false;
		}
		state.active += 1;
		true
	}

	/// Returns whether this release was the transition that lost startup.
	fn unregister_startup_poller(&self) -> bool {
		let mut state = self.startup_pollers.lock().unwrap();
		state.active = state.active.saturating_sub(1);
		if state.active == 0
			&& !state.lost
			&& self.detached()
			&& self.abandoned.load(Ordering::SeqCst)
			&& self.startup_observed.load(Ordering::SeqCst)
			&& !self.started.load(Ordering::SeqCst)
			&& !self.startup_completed.load(Ordering::SeqCst)
		{
			state.lost = true;
			return true;
		}
		false
	}

	fn publish_startup_lost(&self) {
		self.startup_lost.send_replace(true);
		let fault = Fault::disconnected("detached call startup lost its runtime");
		self.status.fail_if_unknown(fault, false);
	}

	fn acquire_startup_lease(self: &Arc<Self>) -> Option<StartupLease> {
		let lease = StartupLease::new();
		if lease.add_chain(self) {
			Some(lease)
		} else {
			None
		}
	}

	/// Starts this call (and any promised parents first) if it has not been sent yet.
	///
	/// When called while another top-level startup is being polled, this joins that startup
	/// lease instead of creating an independent poller. Otherwise the returned future owns a
	/// lease tied to its own lifetime.
	pub(crate) fn ensure_started(self: &Arc<Self>) -> crate::BoxFuture<'static, Result<(), Fault>> {
		self.prepare_startup();
		if let Some(lease) = current_startup_lease() {
			if !lease.add_chain(self) {
				return Box::pin(async {
					Err(Fault::disconnected("detached call startup lost its runtime"))
				});
			}
			return self.startup_future();
		}
		let node = self.clone();
		let Some(lease) = self.acquire_startup_lease() else {
			return Box::pin(async {
				Err(Fault::disconnected("detached call startup lost its runtime"))
			});
		};
		Box::pin(LeasedFuture {
			future: Box::pin(async move { node.startup_future().await }),
			_lease: lease,
		})
	}

	fn startup_future(self: &Arc<Self>) -> crate::BoxFuture<'static, Result<(), Fault>> {
		let mut lost = self.startup_lost.subscribe();
		if *lost.borrow() {
			return Box::pin(async {
				Err(Fault::disconnected("detached call startup lost its runtime"))
			});
		}
		let node = self.clone();
		Box::pin(async move {
			if *lost.borrow() {
				return Err(Fault::disconnected("detached call startup lost its runtime"));
			}
			let start = node
				.start
				.get_or_init(|| {
					let params =
						node.params.lock().unwrap().take().expect("call parameters are present on first start");
					let caller = node.caller.clone();
					let request = node.request;
					let target = node.target.clone();
					let interface = node.interface;
					let method = node.method;
					let detached = node.detached;
					let own_status = node.status.clone();
					let weak = Arc::downgrade(&node);
					async move {
						// Ancestor startup and validation belong to this one-time startup future so
						// concurrent waiters cannot recheck an ancestor after this call was queued.
						let (caller, parent_status) = match &target {
							ClientTarget::Promised {
								parent,
								..
							} => {
								parent.ensure_started().await?;
								parent.check_dependent()?;
								(
									parent
										.bound_caller()
										.ok_or_else(|| Fault::internal("the promised parent has no bound caller"))?,
									Some(parent.status.clone()),
								)
							}
							ClientTarget::Handle(_) => (caller, None),
						};
						let wire_target = match &target {
							ClientTarget::Handle(handle) => CallTarget::Handle(*handle),
							ClientTarget::Promised {
								parent,
								path,
							} => CallTarget::Promised(PromisedAnswer {
								request: parent.request,
								path: path.clone(),
							}),
						};
						let send = caller.send_call(
							request,
							wire_target,
							interface,
							method,
							params,
							own_status,
							detached,
						);
						tokio::pin!(send);
						let sent = if let Some(parent_status) = parent_status {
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
						if let Some(node) = weak.upgrade() {
							let caller_runtime = sent.caller.runtime_handle();
							let _ = node.bound_caller.set(sent.caller);
							if let Some(handle) = caller_runtime {
								node.status.set_runtime_handle(handle);
							}
							node.install_response(sent.response);
						}
						Ok(())
					}
					.boxed()
					.shared()
				})
				.clone();
			let result = {
				let changed = lost.changed();
				tokio::pin!(changed);
				tokio::select! {
					biased;
					_ = &mut changed => {
						return Err(Fault::disconnected("detached call startup lost its runtime"));
					}
					result = start => result,
				}
			};
			node.startup_completed.store(true, Ordering::SeqCst);
			if let Err(fault) = &result {
				node.status.fail_if_unknown(fault.clone(), false);
			}
			result
		})
	}

	pub(crate) fn take_response(&self) -> Result<ResponseFuture, Fault> {
		self
			.response
			.lock()
			.unwrap()
			.response
			.take()
			.ok_or_else(|| Fault::internal("call response was already consumed"))
	}

	async fn resolve_error(&self, error: CallError) -> CallError {
		self.status.resolve_error(error).await
	}

	/// Releases the execution permit of a sent call without withdrawing its grant ledger, so a
	/// detached call whose caller gave up its reply cannot block later calls from being sent.
	fn release_execution(&self) {
		if let Some(caller) = self.bound_caller.get() {
			caller.release_execution(self.request);
		}
	}

	/// Records that the detached caller no longer wants the reply. A dependent may still start
	/// this call later, so install_response releases the permit once the call is queued.
	fn abandon_reply(&self) {
		self.abandoned.store(true, Ordering::SeqCst);
		if self.started.load(Ordering::SeqCst) {
			self.release_execution();
		}
	}

	/// Continues startup for a detached call that was abandoned before its own future was polled but
	/// was later started by a dependent. The registered discard drains the eventual reply.
	fn spawn_abandoned_startup(self: &Arc<Self>) {
		if *self.startup_lost.borrow()
			|| self.started.load(Ordering::SeqCst)
			|| self.startup_completed.load(Ordering::SeqCst)
		{
			return;
		}
		let Some(handle) = self.runtime_handle() else {
			return;
		};
		{
			let current = self.drive_runtime.lock().unwrap();
			if current.as_ref().is_some_and(|running| running.id() == handle.id()) {
				return;
			}
		}
		// Register the replacement while the old driver still holds its lease. Invalidating the
		// old generation first would let its release observe zero pollers and lose startup before
		// this driver becomes visible.
		let Some(lease) = self.acquire_startup_lease() else {
			return;
		};
		#[cfg(test)]
		run_driver_replacement_hook();
		let generation = {
			let mut current = self.drive_runtime.lock().unwrap();
			if current.as_ref().is_some_and(|running| running.id() == handle.id()) {
				// Another driver claimed this runtime while the replacement lease was acquired. Its
				// lease is already active, so releasing this redundant one cannot lose startup.
				return;
			}
			*current = Some(handle.clone());
			self.drive_generation.fetch_add(1, Ordering::SeqCst) + 1
		};
		let node = self.clone();
		let future = async move {
			if node.drive_generation.load(Ordering::SeqCst) != generation {
				return;
			}
			let result = node.ensure_started().await;
			if node.drive_generation.load(Ordering::SeqCst) != generation {
				return;
			}
			if let Err(fault) = result {
				node.record_failure(fault, false);
			}
		};
		handle.spawn(StartupTask {
			future: Box::pin(future),
			lease: Some(lease),
		});
	}

	fn on_owner_runtime_available(self: &Arc<Self>) {
		if self.detached()
			&& self.abandoned.load(Ordering::SeqCst)
			&& self.startup_observed.load(Ordering::SeqCst)
			&& !self.started.load(Ordering::SeqCst)
			&& !self.startup_completed.load(Ordering::SeqCst)
		{
			self.spawn_abandoned_startup();
		}
	}

	/// Keeps a detached call alive after its caller drops the future. The call was already
	/// polled, so startup continues in the background and the eventual reply is discarded.
	/// Only the weak node survives once the call is queued, so the drain does not retain the
	/// caller's lazy link or keep its connection open.
	fn spawn_detached_drive(self: &Arc<Self>, response: Option<ResponseFuture>, discard: DiscardFn) {
		let weak = Arc::downgrade(self);
		let startup_lease = if response.is_none() {
			self.prepare_startup();
			let Some(lease) = self.acquire_startup_lease() else {
				self.publish_startup_lost();
				return;
			};
			Some(lease)
		} else {
			None
		};
		let start_node = if response.is_none() {
			Some(self.clone())
		} else {
			None
		};
		let handle = self.runtime_handle();
		let drive = async move {
			let response = match response {
				Some(response) => Some(response),
				None => {
					let node = start_node.as_ref().expect("startup node for detached drive");
					let result = match node.ensure_started().await {
						Ok(()) => match node.take_response() {
							Ok(response) => Ok(Some(response)),
							Err(fault) => {
								node.record_failure(fault.clone(), false);
								Err(fault)
							}
						},
						Err(fault) => {
							node.record_failure(fault.clone(), false);
							Err(fault)
						}
					};
					result.ok().flatten()
				}
			};
			if let Some(node) = weak.upgrade() {
				node.release_execution();
			}
			// Drop the strong startup reference before awaiting the reply: the response future owns
			// only the endpoint, while the node (and any lazy link) can now follow caller lifetimes.
			drop(start_node);
			let Some(response) = response else {
				return;
			};
			match response.await {
				Ok(reply) => {
					if let Some(node) = weak.upgrade() {
						node.record_success(reply.retained());
					}
					discard(reply);
				}
				Err(error) => {
					if let Some(node) = weak.upgrade() {
						let error = node.resolve_error(error).await;
						node.record_failure(error.fault, error.retained);
					}
				}
			}
		};
		if let Some(handle) = handle {
			handle.spawn(StartupTask {
				future: Box::pin(drive),
				lease: startup_lease,
			});
		}
	}

	/// Ensures the call is sent and awaits its reply.
	pub(crate) async fn await_response(self: &Arc<Self>) -> Result<CallReply, CallError> {
		self.ensure_started().await.map_err(|fault| CallError {
			fault,
			retained: false,
		})?;
		let response = self.take_response().map_err(|fault| CallError {
			fault,
			retained: false,
		})?;
		match response.await {
			Ok(reply) => {
				self.record_success(reply.retained());
				Ok(reply)
			}
			Err(error) => {
				let error = self.resolve_error(error).await;
				self.record_failure(error.fault.clone(), error.retained);
				Err(error)
			}
		}
	}
}

impl Drop for CallNode {
	fn drop(&mut self) {
		self.drain_cancel.cancel();
		if self.started.load(Ordering::Acquire) && self.needs_finish() {
			let caller = self.bound_caller.get().cloned().unwrap_or_else(|| self.caller.clone());
			caller.finish_request(self.request);
		}
	}
}

/// A concrete future returned by generated client methods.
///
/// It implements `Future<Output = Result<T, E>>`, and dereferences to the pipeline view
/// of `T` so calls on capabilities in a pending result can be chained before completion.
pub struct RemoteFuture<T: Pipeline + 'static, E: 'static> {
	node: Arc<CallNode>,
	view: Option<T::View>,
	decode: Option<DecodeFn<T, E>>,
	phase: Phase,
	lease: Option<StartupLease>,
}

enum Phase {
	Init,
	Starting(crate::BoxFuture<'static, Result<(), Fault>>),
	Waiting(ResponseFuture),
	ResolvingParent {
		wait: crate::BoxFuture<'static, CallError>,
	},
	Done,
}

impl<T: Pipeline + 'static, E: 'static> Unpin for RemoteFuture<T, E> {}

impl<T: Pipeline + 'static, E: Error + 'static> RemoteFuture<T, E> {
	pub(crate) fn new(node: Arc<CallNode>, decode: DecodeFn<T, E>) -> Self {
		let context = PipelineContext::new(Arc::new(node.clone()) as Arc<dyn Any + Send + Sync>);
		let view = T::pipeline(&context);
		Self {
			node,
			view: Some(view),
			decode: Some(decode),
			phase: Phase::Init,
			lease: None,
		}
	}
}

impl<T: Pipeline + 'static, E: 'static> Deref for RemoteFuture<T, E> {
	type Target = T::View;

	fn deref(&self) -> &Self::Target {
		self.view.as_ref().expect("remote future view is present until drop")
	}
}

impl<T: Pipeline + 'static, E: Error + 'static> Future for RemoteFuture<T, E> {
	type Output = Result<T, E>;

	fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
		let this = self.get_mut();
		let mut _lease_guard =
			this.lease.as_ref().map(|lease| StartupContextGuard::enter(lease.0.clone()));
		loop {
			match std::mem::replace(&mut this.phase, Phase::Done) {
				Phase::Init => {
					let Some(lease) = this.node.acquire_startup_lease() else {
						this.decode.take();
						return Poll::Ready(Err(decode_error::<E>(Fault::disconnected(
							"detached call startup lost its runtime",
						))));
					};
					this.lease = Some(lease);
					_lease_guard =
						this.lease.as_ref().map(|lease| StartupContextGuard::enter(lease.0.clone()));
					this.phase = Phase::Starting(this.node.ensure_started());
				}
				Phase::Starting(mut start) => match start.as_mut().poll(context) {
					Poll::Pending => {
						this.phase = Phase::Starting(start);
						return Poll::Pending;
					}
					Poll::Ready(Err(fault)) => {
						_lease_guard = None;
						this.lease = None;
						this.decode.take();
						return Poll::Ready(Err(decode_error::<E>(fault)));
					}
					Poll::Ready(Ok(())) => {
						_lease_guard = None;
						this.lease = None;
						match this.node.take_response() {
							Ok(response) => this.phase = Phase::Waiting(response),
							Err(fault) => {
								this.decode.take();
								return Poll::Ready(Err(decode_error::<E>(fault)));
							}
						}
					}
				},
				Phase::Waiting(mut response) => match response.as_mut().poll(context) {
					Poll::Pending => {
						this.phase = Phase::Waiting(response);
						return Poll::Pending;
					}
					Poll::Ready(Err(error)) => {
						if error.fault.kind == crate::FaultKind::PromiseUnavailable {
							let mut wait = this.node.status().resolve_error(error);
							match wait.as_mut().poll(context) {
								Poll::Pending => {
									this.phase = Phase::ResolvingParent {
										wait,
									};
									return Poll::Pending;
								}
								Poll::Ready(error) => {
									this.node.record_failure(error.fault.clone(), error.retained);
									this.decode.take();
									return Poll::Ready(Err(decode_error::<E>(error.fault)));
								}
							}
						}
						this.node.record_failure(error.fault.clone(), error.retained);
						this.decode.take();
						return Poll::Ready(Err(decode_error::<E>(error.fault)));
					}
					Poll::Ready(Ok(reply)) => {
						this.node.record_success(reply.retained());
						let cleanup = reply.import_cleanup();
						let decode = this.decode.take().expect("decode closure");
						let result = decode(reply);
						if result.is_ok() {
							if let Some(cleanup) = cleanup {
								cleanup.handoff();
							}
						}
						return Poll::Ready(result);
					}
				},
				Phase::ResolvingParent {
					mut wait,
				} => match wait.as_mut().poll(context) {
					Poll::Pending => {
						this.phase = Phase::ResolvingParent {
							wait,
						};
						return Poll::Pending;
					}
					Poll::Ready(error) => {
						this.node.record_failure(error.fault.clone(), error.retained);
						this.decode.take();
						return Poll::Ready(Err(decode_error::<E>(error.fault)));
					}
				},
				Phase::Done => return Poll::Pending,
			}
		}
	}
}

impl<T: Pipeline + 'static, E: 'static> Drop for RemoteFuture<T, E> {
	fn drop(&mut self) {
		let Some(decoder) = self.decode.take() else {
			return;
		};
		let discard: DiscardFn = Box::new(move |reply| {
			let _ = decoder(reply);
		});
		// Drop the typed view first so only real dependents (child calls or held pipeline
		// capabilities) keep the parent alive.
		self.view = None;
		let has_dependents = Arc::strong_count(&self.node) > 1;
		let phase = std::mem::replace(&mut self.phase, Phase::Done);
		if self.node.detached() {
			// An unpolled detached call must still send nothing. Once polled, dropping the
			// caller keeps startup and the reply drain alive without sending Cancel.
			self.node.abandon_reply();
			match phase {
				Phase::Starting(start) => {
					self.node.set_discard(discard);
					self.node.spawn_abandoned_startup();
					drop(start);
				}
				Phase::Waiting(response) => self.node.spawn_detached_drive(Some(response), discard),
				Phase::ResolvingParent {
					wait,
				} => {
					let node = self.node.clone();
					let handle = self.node.runtime_handle();
					if let Some(handle) = handle {
						handle.spawn(async move {
							let error = wait.await;
							node.record_failure(error.fault, error.retained);
						});
					}
				}
				Phase::Init => {
					let startup_observed = self.node.startup_observed.load(Ordering::SeqCst);
					if has_dependents || startup_observed {
						self.node.set_discard(discard);
					}
					if startup_observed {
						self.node.spawn_abandoned_startup();
					}
				}
				Phase::Done => {}
			}
			// The replacement driver acquired its own lease before the old future's lease is
			// released, so the poller count cannot transiently reach zero.
			self.lease = None;
			return;
		}
		match phase {
			Phase::Init
			| Phase::Starting(_)
			| Phase::ResolvingParent {
				..
			} => {
				if has_dependents {
					self.node.set_discard(discard);
				}
			}
			Phase::Waiting(response) => {
				if has_dependents {
					self.node.spawn_drain(response, discard);
				} else {
					drop(response);
				}
			}
			Phase::Done => {}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::{
		Arc, Mutex,
		atomic::{AtomicU64, AtomicUsize, Ordering},
	};

	use super::{
		CallNode, CallStatus, ClientTarget, NodeOutcome, ResponseFuture, resolve_stream_fault,
	};
	use crate::{BoxFuture, CallTarget, Caller, Encoder, Fault, FaultKind, SentCall};

	struct GateCaller {
		next: AtomicU64,
		parent_gate: tokio::sync::Notify,
		parent_status: Mutex<Option<Arc<CallStatus>>>,
		sends: AtomicUsize,
	}

	impl GateCaller {
		fn new() -> Arc<Self> {
			Arc::new(Self {
				next: AtomicU64::new(0),
				parent_gate: tokio::sync::Notify::new(),
				parent_status: Mutex::new(None),
				sends: AtomicUsize::new(0),
			})
		}
	}

	impl Caller for GateCaller {
		fn allocate_request(&self) -> u64 {
			self.next.fetch_add(1, Ordering::Relaxed)
		}

		fn send_call(
			self: Arc<Self>,
			request: u64,
			_target: CallTarget,
			_interface: u64,
			_method: u16,
			_params: Encoder,
			status: Arc<CallStatus>,
			_detached: bool,
		) -> BoxFuture<'static, Result<SentCall, Fault>> {
			self.sends.fetch_add(1, Ordering::Relaxed);
			Box::pin(async move {
				if request == 0 {
					*self.parent_status.lock().unwrap() = Some(status);
					self.parent_gate.notified().await;
				}
				let response: ResponseFuture = Box::pin(std::future::pending());
				Ok(SentCall {
					response,
					caller: self,
				})
			})
		}
	}

	fn empty_encoder() -> Encoder {
		Box::new(|_| Ok(Vec::new()))
	}

	async fn poll_pending(future: &mut crate::BoxFuture<'static, NodeOutcome>) {
		assert!(futures_util::poll!(future.as_mut()).is_pending());
	}

	#[tokio::test]
	async fn stream_fault_waits_for_the_parent_terminal_outcome() {
		let parent = CallStatus::new();
		let mut wait =
			Box::pin(resolve_stream_fault(Fault::promise_unavailable("gone"), Some(&parent)));
		assert!(futures_util::poll!(wait.as_mut()).is_pending());
		parent.success(false);
		match futures_util::poll!(wait.as_mut()) {
			std::task::Poll::Ready(fault) => {
				assert_eq!(fault.kind, FaultKind::ResourceLimit, "{fault:?}");
			}
			other => panic!("unexpected stream fault {other:?}"),
		}

		let parent = CallStatus::new();
		let mut wait =
			Box::pin(resolve_stream_fault(Fault::promise_unavailable("gone"), Some(&parent)));
		assert!(futures_util::poll!(wait.as_mut()).is_pending());
		parent.failure(Fault::application("failed", vec![1, 2]), false);
		match futures_util::poll!(wait.as_mut()) {
			std::task::Poll::Ready(fault) => {
				assert_eq!(fault.kind, FaultKind::Dependency, "{fault:?}");
				assert_eq!(fault.dependency_cause().expect("cause").kind, FaultKind::Application);
			}
			other => panic!("unexpected stream fault {other:?}"),
		}
	}

	#[tokio::test]
	async fn status_wait_subscriptions_are_per_waiter_and_released_on_drop() {
		let status = CallStatus::new();
		assert_eq!(status.receiver_count(), 0);

		let mut wait = status.wait_bad();
		for _ in 0..64 {
			poll_pending(&mut wait).await;
		}
		assert_eq!(status.receiver_count(), 1, "repeated polling must not add waiters");

		let mut terminal = status.wait_terminal();
		poll_pending(&mut terminal).await;
		assert_eq!(status.receiver_count(), 2);
		drop(wait);
		assert_eq!(status.receiver_count(), 1);
		drop(terminal);
		assert_eq!(status.receiver_count(), 0);

		for _ in 0..64 {
			let mut wait = status.wait_bad();
			poll_pending(&mut wait).await;
			drop(wait);
		}
		assert_eq!(status.receiver_count(), 0);
	}

	#[tokio::test]
	async fn status_waiters_observe_bad_and_terminal_outcomes() {
		let status = CallStatus::new();
		let mut terminal = status.wait_terminal();
		poll_pending(&mut terminal).await;
		status.failure(Fault::protocol("parent failed"), false);
		match futures_util::poll!(terminal.as_mut()) {
			std::task::Poll::Ready(NodeOutcome::Failure {
				fault,
				..
			}) => assert!(fault.message.contains("parent failed")),
			other => panic!("unexpected outcome {other:?}"),
		}
		let mut bad = status.wait_bad();
		assert!(matches!(
			futures_util::poll!(bad.as_mut()),
			std::task::Poll::Ready(NodeOutcome::Failure { .. })
		));

		let retained = CallStatus::new();
		let mut bad = retained.wait_bad();
		poll_pending(&mut bad).await;
		retained.success(true);
		poll_pending(&mut bad).await;
		drop(bad);
		assert_eq!(retained.receiver_count(), 0);

		let unretained = CallStatus::new();
		let mut bad = unretained.wait_bad();
		poll_pending(&mut bad).await;
		unretained.success(false);
		assert!(matches!(
			futures_util::poll!(bad.as_mut()),
			std::task::Poll::Ready(NodeOutcome::Success {
				retained: false
			})
		));
	}
	#[tokio::test]
	async fn cached_child_startup_is_shared_across_concurrent_waiters() {
		let caller = GateCaller::new();
		let parent = CallNode::new(
			caller.clone(),
			ClientTarget::Handle(1),
			0x1234,
			0,
			false,
			empty_encoder(),
			None,
		);
		let child = CallNode::new(
			caller.clone(),
			ClientTarget::Promised {
				parent,
				path: Vec::new(),
			},
			0x1234,
			1,
			false,
			empty_encoder(),
			None,
		);
		let mut first = Box::pin(child.ensure_started());
		assert!(futures_util::poll!(first.as_mut()).is_pending());
		let mut second = Box::pin(child.ensure_started());
		assert!(futures_util::poll!(second.as_mut()).is_pending());
		assert_eq!(caller.sends.load(Ordering::Relaxed), 1, "only the parent is sent yet");

		caller.parent_gate.notify_one();
		assert!(matches!(futures_util::poll!(first.as_mut()), std::task::Poll::Ready(Ok(()))));
		let parent_status =
			caller.parent_status.lock().unwrap().clone().expect("parent status captured");
		parent_status.success(false);
		assert!(
			matches!(futures_util::poll!(second.as_mut()), std::task::Poll::Ready(Ok(()))),
			"the second waiter must reuse the cached child startup instead of rechecking the parent"
		);
		assert_eq!(caller.sends.load(Ordering::Relaxed), 2, "the child is sent only once");
	}

	#[tokio::test]
	async fn promised_status_defers_promise_unavailable_until_parent_terminal() {
		let parent = CallStatus::new();
		let child = CallStatus::promised(parent.clone());
		child.failure(Fault::promise_unavailable("gone"), false);
		assert!(matches!(child.outcome(), NodeOutcome::Unknown));
		let mut wait = child.wait_terminal();
		assert!(futures_util::poll!(wait.as_mut()).is_pending());
		parent.success(false);
		match child.outcome() {
			NodeOutcome::Failure {
				fault,
				..
			} => assert_eq!(fault.kind, FaultKind::ResourceLimit, "{fault:?}"),
			other => panic!("unexpected outcome {other:?}"),
		}
		match futures_util::poll!(wait.as_mut()) {
			std::task::Poll::Ready(NodeOutcome::Failure {
				fault,
				..
			}) => assert_eq!(fault.kind, FaultKind::ResourceLimit, "{fault:?}"),
			other => panic!("unexpected wait outcome {other:?}"),
		}
	}

	#[tokio::test]
	async fn promised_status_propagates_a_known_application_failure_as_dependency() {
		let parent = CallStatus::new();
		let child = CallStatus::promised(parent.clone());
		let original = Fault::application("failed", vec![1, 2, 3]);
		parent.failure(original.clone(), false);
		child.failure(Fault::promise_unavailable("gone"), false);
		match child.outcome() {
			NodeOutcome::Failure {
				fault,
				..
			} => {
				assert_eq!(fault.kind, FaultKind::Dependency, "{fault:?}");
				let cause = fault.dependency_cause().expect("original parent fault");
				assert_eq!(cause.kind, FaultKind::Application);
				assert_eq!(cause.app, original.app);
			}
			other => panic!("unexpected outcome {other:?}"),
		}

		let parent = CallStatus::new();
		let child = CallStatus::promised(parent.clone());
		child.failure(Fault::promise_unavailable("gone"), false);
		let mut wait = child.wait_terminal();
		assert!(futures_util::poll!(wait.as_mut()).is_pending());
		parent.failure(original, false);
		match futures_util::poll!(wait.as_mut()) {
			std::task::Poll::Ready(NodeOutcome::Failure {
				fault,
				..
			}) => assert_eq!(fault.kind, FaultKind::Dependency, "{fault:?}"),
			other => panic!("unexpected wait outcome {other:?}"),
		}
	}

	struct FinishCaller {
		finishes: AtomicUsize,
		response: Mutex<Option<ResponseFuture>>,
	}

	impl FinishCaller {
		fn new(response: ResponseFuture) -> Arc<Self> {
			Arc::new(Self {
				finishes: AtomicUsize::new(0),
				response: Mutex::new(Some(response)),
			})
		}

		fn finishes(&self) -> usize {
			self.finishes.load(Ordering::Relaxed)
		}
	}

	impl Caller for FinishCaller {
		fn allocate_request(&self) -> u64 {
			0
		}

		fn send_call(
			self: Arc<Self>,
			_request: u64,
			_target: CallTarget,
			_interface: u64,
			_method: u16,
			_params: Encoder,
			_status: Arc<CallStatus>,
			_detached: bool,
		) -> BoxFuture<'static, Result<SentCall, Fault>> {
			let response = self.response.lock().unwrap().take().expect("one response");
			Box::pin(async move {
				Ok(SentCall {
					response,
					caller: self,
				})
			})
		}

		fn finish_request(&self, _request: u64) {
			self.finishes.fetch_add(1, Ordering::Relaxed);
		}
	}

	fn future_with_response(
		response: ResponseFuture,
	) -> (Arc<FinishCaller>, crate::RemoteFuture<u32, Fault>) {
		let caller = FinishCaller::new(response);
		let node = CallNode::new(
			caller.clone(),
			ClientTarget::Handle(1),
			0x1234,
			0,
			false,
			empty_encoder(),
			None,
		);
		let future = crate::RemoteFuture::new(node, Box::new(|_| Ok(1)));
		(caller, future)
	}

	#[tokio::test]
	async fn unretained_replies_omit_finish_while_retained_or_unknown_keep_it() {
		let reply = crate::CallReply::with_status(Vec::new(), Arc::new(cotter_codec::NoHandles), false);
		let (caller, mut future) = future_with_response(Box::pin(async move { Ok(reply) }));
		assert_eq!((&mut future).await, Ok(1));
		drop(future);
		assert_eq!(caller.finishes(), 0, "a confirmed unretained success needs no Finish");

		let failure = Err(crate::CallError {
			fault: Fault::protocol("failed"),
			retained: false,
		});
		let (caller, mut future) = future_with_response(Box::pin(async move { failure }));
		assert!(matches!(
			(&mut future).await,
			Err(Fault {
				kind: FaultKind::Protocol,
				..
			})
		));
		drop(future);
		assert_eq!(caller.finishes(), 0, "a confirmed unretained failure needs no Finish");

		let reply = crate::CallReply::with_status(Vec::new(), Arc::new(cotter_codec::NoHandles), true);
		let (caller, mut future) = future_with_response(Box::pin(async move { Ok(reply) }));
		assert_eq!((&mut future).await, Ok(1));
		drop(future);
		assert_eq!(caller.finishes(), 1, "a retained success must release its answer");

		let (caller, mut future) = future_with_response(Box::pin(std::future::pending()));
		assert!(matches!(futures_util::poll!(&mut future), std::task::Poll::Pending));
		drop(future);
		assert_eq!(caller.finishes(), 1, "an unknown outcome must still send Finish");
	}
	#[tokio::test]
	async fn replacement_driver_registers_before_invalidating_the_old_generation() {
		use super::StartupLease;

		let caller = GateCaller::new();
		let node = CallNode::new(
			caller.clone(),
			ClientTarget::Handle(1),
			0x1234,
			0,
			true,
			empty_encoder(),
			None,
		);
		node.abandoned.store(true, Ordering::SeqCst);
		node.startup_observed.store(true, Ordering::SeqCst);
		let old_lease = StartupLease::new();
		assert!(old_lease.add_chain(&node));
		let old_handle = std::thread::spawn(|| {
			let runtime =
				tokio::runtime::Builder::new_current_thread().enable_all().build().expect("old runtime");
			let handle = runtime.handle().clone();
			drop(runtime);
			handle
		})
		.join()
		.expect("old runtime thread");
		*node.drive_runtime.lock().unwrap() = Some(old_handle);
		super::DRIVER_REPLACEMENT_HOOK.with(|slot| {
			*slot.borrow_mut() = Some(Box::new(move || drop(old_lease)));
		});

		// The hook drops the old driver's lease after the replacement has acquired its own but
		// before the new generation is published.
		node.spawn_abandoned_startup();
		assert!(
			!*node.startup_lost.borrow(),
			"the old driver's release must not lose startup while its replacement is registered"
		);
		tokio::task::yield_now().await;
		assert!(!*node.startup_lost.borrow());
		caller.parent_gate.notify_one();
		tokio::task::yield_now().await;
		assert!(node.drive_runtime.lock().unwrap().is_some());
	}
}
