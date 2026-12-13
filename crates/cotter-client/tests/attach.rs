//! End-to-end: a client drives a server through `cotter-client`'s callback API.

use std::error::Error;

use cotter_client::Client;
use cotter_server::{RunningServer, Server};
use cotter_transport::Address;

fn address(name: &str) -> Address {
	let app = format!("cotter-client-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

/// Starts a server, which returns only once the endpoint is connectable.
fn spawn_server(address: &Address) -> RunningServer {
	let listener = cotter_transport_local::bind(address).expect("bind");
	Server::new(|_sessions| capnp_rpc::new_broken_cap(capnp::Error::failed("no app".to_owned())))
		.start(listener)
		.expect("start")
}

#[test]
fn attach_through_the_client() -> Result<(), Box<dyn Error>> {
	let address = address("attach");
	let server = spawn_server(&address);

	let client = Client::connect(&address)?;

	// One unit of work per call: the server learns when the session capability is dropped, so the
	// attachment ends when this closure returns.
	let (id, created) = client
		.call(|backplane| async move {
			let mut request = backplane.attach_request();
			request.get().set_id(0);
			let response = request.send().promise.await?;
			let created = response.get()?.get_created();

			let session = response.get()?.get_session()?;
			let id = session.id_request().send().promise.await?.get()?.get_id();

			// A second attachment to the same session is refused while the first is live.
			let mut again = backplane.attach_request();
			again.get().set_id(id);
			let refused = match again.send().promise.await {
				Ok(_) => panic!("a busy session should refuse a second attach"),
				Err(error) => error.to_string(),
			};
			assert!(refused.contains("already has a client attached"), "unexpected error: {refused}");

			// Detaching frees the session without closing the connection.
			session.detach_request().send().promise.await?;

			let mut reattach = backplane.attach_request();
			reattach.get().set_id(id);
			let response = reattach.send().promise.await?;
			assert!(!response.get()?.get_created(), "reattach must not mint");

			let listed = backplane.sessions_request().send().promise.await?;
			assert!(listed.get()?.get_ids()?.iter().any(|listed| listed == id));

			Ok::<_, capnp::Error>((id, created))
		})?
		.expect("attach");

	assert!(created, "attach(0) should mint a session");
	assert_eq!(id, 1, "the first session the server mints is 1");

	server.shutdown()?;
	Ok(())
}

#[test]
fn call_is_refused_from_inside_a_callback() -> Result<(), Box<dyn Error>> {
	let address = address("reentrant");
	let server = spawn_server(&address);

	let client = std::sync::Arc::new(Client::connect(&address)?);
	let nested = std::sync::Arc::clone(&client);

	let error = client
		.call(move |backplane| async move {
			let _ = backplane;
			nested.call(|_| async {}).map_err(|error| error.to_string())
		})?
		.expect_err("a re-entrant call must be refused rather than block");

	assert!(error.contains("inside a call() callback"), "{error}");
	server.shutdown()?;
	Ok(())
}

#[test]
fn connecting_to_a_dead_address_reports_it() {
	// Nothing is listening at this address.
	let address = address("absent");
	let error = match Client::connect(&address) {
		Ok(_) => panic!("connecting to a missing endpoint should fail"),
		Err(error) => error,
	};
	assert!(error.to_string().contains("could not connect"), "{error}");
}
