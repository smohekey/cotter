//! A worked example of a `cotter` consumer.
//!
//! It has its own schema (`counter.capnp`), its own capability, and its own state; cotter supplies
//! the socket, the session registry, the dispatch helpers, and the graceful shutdown. The only
//! places the two meet are [`cotter::server::Sessions`] on the server side and
//! [`cotter::client::AppCapability`] on the client side.

use std::{error::Error, time::Duration};

use cotter::Address;
use cotter::client::{AppCapability, Client};
use cotter::server::Server;

pub mod counter_capnp;

mod app;

pub use self::app::CounterApp;

/// Runs a server on `address` until the process is asked to terminate, or until it has no sessions
/// left.
pub fn serve(address: &Address) -> Result<(), Box<dyn Error>> {
	let listener = cotter::local::bind(address)?;
	Server::new(CounterApp::capability)
		// A demo daemon should not outlive its usefulness: sessions are forgotten after ten idle
		// minutes, and the process exits once there are none left.
		.idle_timeout(Duration::from_secs(600))
		.exit_when_empty()
		.serve_with_signals(listener)?;
	Ok(())
}

/// Attaches to a fresh session and returns its id.
pub fn attach(client: &Client) -> Result<u64, Box<dyn Error>> {
	Ok(client.call(|backplane| async move {
		let mut request = backplane.attach_request();
		request.get().set_id(0);
		let response = request.send().promise.await?;
		let session = response.get()?.get_session()?;
		Ok::<_, capnp::Error>(session.id_request().send().promise.await?.get()?.get_id())
	})??)
}

/// Adds `by` to the counter the application keeps for `session`, returning the new value.
pub fn bump(client: &Client, session: u64, by: u32) -> Result<u64, Box<dyn Error>> {
	Ok(client.call(move |backplane| async move {
		let app: counter_capnp::app::Client = backplane.app().await?;
		let mut request = app.bump_request();
		request.get().set_session_id(session);
		request.get().set_by(by);
		Ok::<_, capnp::Error>(request.send().promise.await?.get()?.get_value())
	})??)
}

/// Reads the counter for `session`.
pub fn value(client: &Client, session: u64) -> Result<u64, Box<dyn Error>> {
	Ok(client.call(move |backplane| async move {
		let app: counter_capnp::app::Client = backplane.app().await?;
		let mut request = app.value_request();
		request.get().set_session_id(session);
		Ok::<_, capnp::Error>(request.send().promise.await?.get()?.get_value())
	})??)
}
