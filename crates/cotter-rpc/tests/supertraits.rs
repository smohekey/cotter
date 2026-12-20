//! Typed supertrait client views keep inherited methods pipeline-capable.

use std::sync::Arc;

use cotter_rpc::{Cap, ClientConnection, Fault, Object, rpc, serve};
use tokio::{
	io::duplex,
	time::{Duration, timeout},
};

#[rpc]
trait Session {
	async fn bump(&self, by: u32) -> Result<u32, Fault>;
}

struct SessionService(u32);

impl Session for SessionService {
	async fn bump(&self, by: u32) -> Result<u32, Fault> {
		Ok(self.0 + by)
	}
}

fn session(value: u32) -> Cap<SessionClient> {
	Cap::local(Arc::new(Object::new().implements_session(SessionService(value))))
}

#[rpc]
trait RootApi {
	async fn root_open(&self) -> Result<Cap<SessionClient>, Fault>;
}

#[rpc]
trait BaseApi: RootApi {
	async fn base_open(&self) -> Result<Cap<SessionClient>, Fault>;
}

#[rpc]
trait DerivedApi: BaseApi {
	async fn ping(&self) -> Result<u32, Fault>;
}

struct Service;

impl RootApi for Service {
	async fn root_open(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session(10))
	}
}

impl BaseApi for Service {
	async fn base_open(&self) -> Result<Cap<SessionClient>, Fault> {
		Ok(session(20))
	}
}

impl DerivedApi for Service {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(9)
	}
}

#[tokio::test]
async fn typed_supertrait_views_support_pipelined_inherited_calls() {
	let (client_io, server_io) = duplex(64 * 1024);
	let application = <Service as DerivedApi>::interface_id();
	let object = Arc::new(Object::new().implements_derived_api(Service));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let derived = DerivedApiClient::from(client.proxy().clone());

	assert_eq!(derived.ping().await.expect("own method"), 9);

	let base: BaseApiClient = (&derived).into();
	assert_eq!(base.base_open().bump(2).await.expect("borrowed view pipeline"), 22);
	let base_owned: BaseApiClient = derived.clone().into();
	assert_eq!(base_owned.base_open().bump(3).await.expect("owned view pipeline"), 23);

	let root: RootApiClient = (&base).into();
	assert_eq!(root.root_open().bump(4).await.expect("transitive view pipeline"), 14);

	drop(root);
	drop(base_owned);
	drop(base);
	drop(derived);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}
