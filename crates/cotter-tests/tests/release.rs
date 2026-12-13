//! Does the server learn that a client dropped a session capability?

use std::error::Error;

use cotter_client::Client;
use cotter_server::{RunningServer, Server};
use cotter_transport::Address;

fn address(name: &str) -> Address {
	let app = format!("cotter-release-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

#[test]
fn attachment_ends_when_the_capability_is_dropped() -> Result<(), Box<dyn Error>> {
	let address = address("release");
	let server: RunningServer = {
		let listener = cotter_transport_local::bind(&address).expect("bind");
		Server::new(|_sessions| capnp_rpc::new_broken_cap(capnp::Error::failed("no app".to_owned())))
			.start(listener)
			.expect("start")
	};

	let client = Client::connect(&address)?;

	// Attach, take the id, and drop the session capability by leaving the closure.
	let id = client
		.call(|backplane| async move {
			let mut request = backplane.attach_request();
			request.get().set_id(0);
			let response = request.send().promise.await?;
			let id = response.get()?.get_session()?.id_request().send().promise.await?.get()?.get_id();
			Ok::<_, capnp::Error>(id)
		})?
		.expect("attach");

	// If the server heard the release, this attaches to the same session instead of being refused.
	let created = client
		.call(move |backplane| async move {
			let mut request = backplane.attach_request();
			request.get().set_id(id);
			let response = request.send().promise.await?;
			Ok::<_, capnp::Error>(response.get()?.get_created())
		})?
		.expect("reattach after the capability was dropped");

	assert!(!created, "the session should have been released on drop");
	server.shutdown()?;
	Ok(())
}
