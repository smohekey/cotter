use std::{any::Any, cell::RefCell, process::ExitCode, sync::Arc};

use cotter::{
	Application, ApplicationClient, ApplicationConfig, ApplicationRpc, ApplicationServer, Client,
	DAEMON_ENV_VAR, ServerInitContext, block_on,
	rpc::{Object, Proxy},
};

pub(crate) type FixtureClient<A> = Client<FixtureApp<A>>;

pub(crate) struct FixtureApp<A>(Arc<A>);

struct ClientRequest {
	config: ApplicationConfig,
	client: Option<Box<dyn Any>>,
}

thread_local! {
	static REQUEST: RefCell<Option<ClientRequest>> = const { RefCell::new(None) };
}

struct ClearRequest;

impl Drop for ClearRequest {
	fn drop(&mut self) {
		let _ = REQUEST.take();
	}
}

/// Obtains a lazy client through the real foreground entry path. `block_on` polls the role
/// future on the calling test thread, allowing each fixture to keep its configuration local.
pub(crate) fn configured_client<A: ApplicationRpc>(config: ApplicationConfig) -> FixtureClient<A> {
	assert!(
		std::env::var_os(DAEMON_ENV_VAR).is_none(),
		"client fixture requires a foreground test process"
	);
	REQUEST.with_borrow_mut(|slot| {
		assert!(slot.is_none(), "a client fixture is already running on this thread");
		*slot = Some(ClientRequest {
			config,
			client: None,
		});
	});
	let _clear = ClearRequest;
	assert_eq!(block_on(FixtureApp::<A>::run()), ExitCode::SUCCESS);
	let client = REQUEST.take().and_then(|request| request.client).expect("foreground client");
	*client
		.downcast::<FixtureClient<A>>()
		.unwrap_or_else(|_| panic!("unexpected foreground client type"))
}

impl<A: ApplicationRpc> Application for FixtureApp<A> {
	type Error = A::Error;
	const HOME_RUNTIME_DIRECTORY: Option<&'static str> = A::HOME_RUNTIME_DIRECTORY;

	fn config() -> ApplicationConfig {
		REQUEST.with_borrow(|slot| slot.as_ref().expect("client fixture request").config.clone())
	}
}

impl<A: ApplicationRpc> ApplicationRpc for FixtureApp<A> {
	type Client = A::Client;

	fn fingerprint() -> u64 {
		A::fingerprint()
	}

	fn new_client(proxy: Proxy) -> Self::Client {
		A::new_client(proxy)
	}

	fn root_object(app: Arc<Self>) -> Arc<Object> {
		A::root_object(app.0.clone())
	}

	fn name() -> &'static str {
		A::name()
	}
}

impl<A: ApplicationRpc> ApplicationClient for FixtureApp<A> {
	async fn main(client: Client<Self>) -> ExitCode {
		REQUEST.with_borrow_mut(|slot| {
			slot.as_mut().expect("client fixture request").client = Some(Box::new(client));
		});
		ExitCode::SUCCESS
	}
}

impl<A: ApplicationRpc> ApplicationServer for FixtureApp<A> {
	type MainState = ();

	fn init(_: &mut ServerInitContext) -> Result<(Self, Self::MainState), Self::Error> {
		panic!("the integration entry point dispatches daemon invocations");
	}
}
