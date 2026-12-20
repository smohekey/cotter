//! A result that fails to encode withdraws the capability references it granted.

use std::sync::Arc;

use cotter_rpc::__private::cotter_codec::{
	__private::{
		DecodeStruct, EncodeStruct, Field, capnp,
		pipeline::{NoPipeline, Pipeline, PipelineContext, PromisePath, PromisePathError, PromisedOp},
	},
	Codec,
	fingerprint::Fingerprinter,
	union_layout::{FieldPlacement, Spec},
};
use cotter_rpc::{Cap, ClientConnection, Fault, FaultKind, Object, rpc, serve};
use tokio::sync::Notify;

/// A field whose encode always fails, standing in for a message the server cannot serialize.
#[derive(Debug)]
struct Fails;

impl Field for Fails {
	const SPEC: Spec = Spec::Data(6);

	fn encode(
		&self,
		_builder: &mut EncodeStruct<'_>,
		_placement: &FieldPlacement,
	) -> capnp::Result<()> {
		Err(capnp::Error::failed("deliberate encode failure".to_owned()))
	}

	fn decode(_reader: &DecodeStruct<'_>, _placement: &FieldPlacement) -> capnp::Result<Self> {
		Err(capnp::Error::failed("deliberate decode failure".to_owned()))
	}

	fn fingerprint(_state: &mut Fingerprinter) {}
}

impl Pipeline for Fails {
	type View = NoPipeline;

	fn pipeline(_context: &PipelineContext) -> Self::View {
		NoPipeline
	}
}

impl PromisePath for Fails {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn std::any::Any + Send + Sync>>, PromisePathError> {
		if path.is_empty() {
			Ok(None)
		} else {
			Err(PromisePathError::InvalidPath)
		}
	}
}

#[rpc]
trait Session {
	async fn value(&self) -> Result<u32, Fault>;
}

struct SessionService {
	value: u32,
	dropped: Arc<Notify>,
}

impl Session for SessionService {
	async fn value(&self) -> Result<u32, Fault> {
		Ok(self.value)
	}
}

impl Drop for SessionService {
	fn drop(&mut self) {
		self.dropped.notify_one();
	}
}

/// The returned value grants a capability and then fails to encode.
#[derive(Codec, Debug)]
struct BrokenReturn {
	capability: Cap<SessionClient>,
	fails: Fails,
}

#[rpc]
trait Root {
	async fn broken(&self) -> Result<BrokenReturn, Fault>;
	async fn alive(&self) -> Result<u32, Fault>;
}

struct RootService {
	dropped: Arc<Notify>,
}

impl Root for RootService {
	async fn broken(&self) -> Result<BrokenReturn, Fault> {
		let session = SessionService {
			value: 5,
			dropped: self.dropped.clone(),
		};
		let object = Arc::new(Object::new().implements_session(session));
		Ok(BrokenReturn {
			capability: Cap::local(object),
			fails: Fails,
		})
	}

	async fn alive(&self) -> Result<u32, Fault> {
		Ok(1)
	}
}

#[tokio::test]
async fn a_failed_result_encode_withdraws_the_granted_capability() {
	let (client_io, server_io) = tokio::io::duplex(64 * 1024);
	let application = <RootService as Root>::interface_id();
	let dropped = Arc::new(Notify::new());
	let object = Arc::new(Object::new().implements_root(RootService {
		dropped: dropped.clone(),
	}));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");

	let error = client.broken().await.expect_err("the result cannot be encoded");
	assert_eq!(error.kind, FaultKind::Internal);
	assert!(error.message.contains("deliberate encode failure"), "{error:?}");

	tokio::time::timeout(std::time::Duration::from_secs(1), dropped.notified())
		.await
		.expect("the granted capability was not withdrawn");

	// The failed encode rolls back without disturbing the connection.
	assert_eq!(client.alive().await.expect("alive"), 1);

	drop(client);
	let result = tokio::time::timeout(std::time::Duration::from_secs(1), server)
		.await
		.expect("serve timed out")
		.expect("server task");
	assert!(result.is_ok(), "{result:?}");
}
