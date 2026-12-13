//! A minimal server used by the autostart tests, invoked the way a client invokes an application's
//! daemon: `daemon --cotter-daemon <address>`.

use std::{error::Error, time::Duration};

use cotter_server::Server;

fn main() -> Result<(), Box<dyn Error>> {
	let address =
		cotter_transport_local::daemon_address().ok_or("expected: --cotter-daemon <address>")??;
	let listener = cotter_transport_local::bind(&address)?;

	// Short and eager, so a test does not have to wait long for the daemon to run out of sessions.
	let running = Server::new(|_sessions| {
		capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
	})
	.idle_timeout(Duration::from_millis(300))
	.exit_when_empty()
	.start(listener)?;

	// Only a daemon that claimed the endpoint gets here, which is what the concurrency test counts.
	println!("cotter-daemon started pid={}", std::process::id());

	running.join()?;
	Ok(())
}
