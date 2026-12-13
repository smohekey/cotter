//! The whole point of the example: a consumer's own schema reaches the client through cotter's
//! untyped capability, and the application's state survives the call that created it.

use std::{error::Error, time::Duration};

use cotter::Address;
use cotter::client::Client;
use cotter::server::Server;

use cotter_example_counter::{CounterApp, attach, bump, value};

fn address(name: &str) -> Address {
	cotter::local::default_address(&format!("cotter-counter-test-{}-{name}", std::process::id()))
		.expect("valid address")
}

#[test]
fn a_consumer_drives_its_own_capability() -> Result<(), Box<dyn Error>> {
	let address = address("counter");
	let listener = cotter::local::bind(&address)?;
	let server = Server::new(CounterApp::capability).start(listener)?;

	let client = Client::connect(&address)?;
	let session = attach(&client)?;

	// The counter is keyed by the session id, and cotter serialises the handlers for it.
	assert_eq!(bump(&client, session, 2)?, 2);
	assert_eq!(bump(&client, session, 3)?, 5);
	assert_eq!(value(&client, session)?, 5);

	// An id that is not a session is refused by the framework, not guessed at by the application.
	let error = bump(&client, 999, 1).expect_err("no such session");
	assert!(error.to_string().contains("no session"), "{error}");

	// The counter belongs to the server, not to the connection that wrote it: the attachment made
	// by `attach` already ended when that call returned, and a fresh client reads the same value.
	let other = Client::connect(&address)?;
	assert_eq!(value(&other, session)?, 5);
	drop(other);

	server.shutdown()?;
	drop(client);
	std::thread::sleep(Duration::from_millis(10));
	Ok(())
}
