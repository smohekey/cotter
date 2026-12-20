//! Client proxies, dispatch parts, and composed objects, without a socket.

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use cotter_rpc::{
	BoxFuture, CallReply, CallTarget, Caller, Encoder, Fault, FaultKind, Object, Proxy, Reply,
	ResponseFuture, SentCall, encode_fault, rpc,
};

#[rpc]
trait Counter {
	async fn bump(&self) -> Result<u64, Fault>;
	async fn add(&self, amount: u64) -> Result<u64, Fault>;
}

struct CounterService {
	value: std::sync::atomic::AtomicU64,
}

impl CounterService {
	fn new(value: u64) -> Self {
		Self {
			value: std::sync::atomic::AtomicU64::new(value),
		}
	}
}

impl Counter for CounterService {
	async fn bump(&self) -> Result<u64, Fault> {
		Ok(self.value.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1)
	}

	async fn add(&self, amount: u64) -> Result<u64, Fault> {
		Ok(self.value.fetch_add(amount, std::sync::atomic::Ordering::SeqCst) + amount)
	}
}

struct LocalCaller {
	object: Arc<Object>,
	next: AtomicU64,
}

impl Caller for LocalCaller {
	fn allocate_request(&self) -> u64 {
		self.next.fetch_add(1, Ordering::Relaxed)
	}

	fn send_call(
		self: Arc<Self>,
		_request: u64,
		_target: CallTarget,
		interface: u64,
		method: u16,
		params: Encoder,
		_status: Arc<cotter_rpc::CallStatus>,
		_detached: bool,
	) -> BoxFuture<'static, Result<SentCall, Fault>> {
		Box::pin(async move {
			let handles = &cotter_rpc::NoHandles;
			let bytes = params(handles).map_err(|error| encode_fault(handles, error))?;
			let reply = self.object.dispatch(interface, method, &bytes, handles).await?;
			let bytes = match reply {
				Reply::Value(bytes) => bytes,
				Reply::Promised(reply) => reply.bytes().to_vec(),
				Reply::Stream(_) => return Err(Fault::internal("expected a value reply")),
			};
			let response: ResponseFuture =
				Box::pin(async move { Ok(CallReply::new(bytes, Arc::new(cotter_rpc::NoHandles))) });
			Ok(SentCall {
				response,
				caller: self,
			})
		})
	}
}

fn local(object: Arc<Object>) -> Proxy {
	Proxy::new(
		Arc::new(LocalCaller {
			object,
			next: AtomicU64::new(0),
		}),
		1,
	)
}

#[tokio::test]
async fn calls_route_through_an_object() {
	let object = Arc::new(Object::new().implements_counter(CounterService::new(0)));
	let client = local(object);

	assert_eq!(client.bump().await.expect("bump"), 1);
	assert_eq!(client.add(41).await.expect("add"), 42);
	assert_eq!(client.bump().await.expect("bump"), 43);
}

#[tokio::test]
async fn unknown_interfaces_and_methods_are_faults() {
	let object = Object::new().implements_counter(CounterService::new(0));

	let error = object
		.dispatch(<CounterService as Counter>::interface_id(), 99, &[], &cotter_rpc::NoHandles)
		.await
		.expect_err("unknown method");
	assert_eq!(error.kind, FaultKind::UnknownMethod);

	let error = object
		.dispatch(0xdead_beef, 0, &[], &cotter_rpc::NoHandles)
		.await
		.expect_err("unknown interface");
	assert_eq!(error.kind, FaultKind::UnknownInterface);
}

#[rpc]
trait Base {
	async fn base(&self) -> Result<u32, Fault>;
}

#[rpc]
trait Child: Base {
	async fn child(&self) -> Result<u32, Fault>;
}

struct Both;

impl Base for Both {
	async fn base(&self) -> Result<u32, Fault> {
		Ok(10)
	}
}

impl Child for Both {
	async fn child(&self) -> Result<u32, Fault> {
		Ok(20)
	}
}

#[tokio::test]
async fn supertrait_parts_are_registered_automatically() {
	let object = Arc::new(Object::new().implements_child(Both));
	let interfaces: Vec<u64> = object.interfaces().collect();
	assert!(interfaces.contains(&<Both as Base>::interface_id()), "{interfaces:?}");
	assert!(interfaces.contains(&<Both as Child>::interface_id()), "{interfaces:?}");

	let client = local(object);
	assert_eq!(client.base().await.expect("base"), 10);
	assert_eq!(client.child().await.expect("child"), 20);
}

#[rpc]
trait Fingerprint {
	async fn take(&self, amount: u32) -> Result<u32, Fault>;
}

#[rpc]
trait WiderFingerprint {
	async fn take(&self, amount: u64) -> Result<u32, Fault>;
}

#[test]
fn interface_ids_are_deterministic_and_wire_sensitive() {
	let first = <Proxy as Fingerprint>::interface_id();
	assert_eq!(first, <Proxy as Fingerprint>::interface_id());
	assert_ne!(first, <Proxy as WiderFingerprint>::interface_id());
}

#[rpc]
trait Pinned {
	#[cotter(ordinal = 1)]
	async fn second(&self) -> Result<u32, Fault>;

	#[cotter(ordinal = 0)]
	async fn first(&self) -> Result<u32, Fault>;
}

#[test]
fn pinned_method_ordinals_are_preserved() {
	assert_eq!(<Proxy as Pinned>::__COTTER_METHOD_FIRST, 0);
	assert_eq!(<Proxy as Pinned>::__COTTER_METHOD_SECOND, 1);
}

#[rpc]
trait Detached {
	#[cotter(detached)]
	async fn wait(&self) -> Result<(), Fault>;
}

#[test]
fn detached_is_recorded_as_metadata() {
	let detached = <Proxy as Detached>::__COTTER_DETACHED_WAIT;
	assert!(detached);
	assert_eq!(<Proxy as Detached>::__COTTER_METHOD_WAIT, 0);
}

mod first_module {
	use super::{Fault, rpc};

	#[rpc]
	pub trait Same {
		async fn ping(&self) -> Result<(), Fault>;
	}
}

mod second_module {
	use super::{Fault, rpc};

	#[rpc]
	pub trait Same {
		async fn ping(&self) -> Result<(), Fault>;
	}
}

#[test]
fn same_named_interfaces_in_different_modules_differ() {
	assert_ne!(
		<Proxy as first_module::Same>::interface_id(),
		<Proxy as second_module::Same>::interface_id(),
	);
}

#[rpc]
trait Keywords {
	async fn r#type(&self) -> Result<(), Fault>;
}
