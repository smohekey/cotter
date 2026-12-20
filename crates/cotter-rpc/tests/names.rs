//! Generated client methods may use names that also exist on helpers or locals.

use std::sync::Arc;

use cotter_rpc::{Cap, CapClient, ClientConnection, Fault, Object, Stream, StreamMode, rpc, serve};
use tokio::{
	io::duplex,
	time::{Duration, timeout},
};

#[rpc]
trait Named {
	async fn proxy(&self) -> Result<u32, Fault>;
	async fn is_remote(&self) -> Result<u32, Fault>;
	async fn clone(&self) -> Result<u32, Fault>;
	#[cotter(stream)]
	async fn watch(&self, proxy: u32) -> Result<Stream<u32, Fault>, Fault>;
}

struct NamedService;

impl Named for NamedService {
	async fn proxy(&self) -> Result<u32, Fault> {
		Ok(7)
	}

	async fn is_remote(&self) -> Result<u32, Fault> {
		Ok(8)
	}

	async fn clone(&self) -> Result<u32, Fault> {
		Ok(9)
	}

	async fn watch(&self, proxy: u32) -> Result<Stream<u32, Fault>, Fault> {
		Ok(Stream::spawn(StreamMode::reliable(2), move |tx| async move {
			for value in 0..proxy {
				tx.send(value).await.map_err(|_| Fault::internal("closed"))?;
			}
			Ok(())
		}))
	}
}

#[rpc]
trait NamedRoot {
	async fn open(&self) -> Result<Cap<NamedClient>, Fault>;
}

struct NamedRootService;

impl NamedRoot for NamedRootService {
	async fn open(&self) -> Result<Cap<NamedClient>, Fault> {
		Ok(Cap::local(Arc::new(Object::new().implements_named(NamedService))))
	}
}

#[tokio::test]
async fn generated_methods_named_proxy_and_is_remote_are_callable_on_caps() {
	let (client_io, server_io) = duplex(64 * 1024);
	let application = <NamedRootService as NamedRoot>::interface_id();
	let object = Arc::new(Object::new().implements_named_root(NamedRootService));
	let server = tokio::spawn(serve(server_io, object, application));
	let client = ClientConnection::connect(client_io, application).await.expect("connect");
	let root = NamedRootClient::from(::core::clone::Clone::clone(client.proxy()));

	assert_eq!(root.open().proxy().await.expect("pipelined proxy"), 7);
	assert_eq!(root.open().is_remote().await.expect("pipelined is_remote"), 8);
	let capability = root.open().await.expect("open");
	assert_eq!(capability.proxy().await.expect("concrete proxy"), 7);
	assert_eq!(capability.is_remote().await.expect("concrete is_remote"), 8);
	let named = NamedClient::from(::core::clone::Clone::clone(CapClient::proxy(&*capability)));
	assert_eq!(named.clone().await.expect("concrete clone method"), 9);

	// Generated stream futures own their proxy; storing one after the temporary call expression
	// must not keep it borrowing the parent future.
	let promised = root.open().watch(2);
	let mut stream =
		timeout(Duration::from_secs(1), promised).await.expect("timed out").expect("promised watch");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);

	let concrete = capability.watch(2);
	drop(capability);
	let mut stream = concrete.await.expect("concrete watch after cap drop");
	let mut values = Vec::new();
	while let Some(item) = stream.next().await {
		values.push(item.expect("item"));
	}
	assert_eq!(values, vec![0, 1]);

	drop(root);
	drop(client);
	let _ = timeout(Duration::from_secs(1), server).await;
}
