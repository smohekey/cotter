//! The release handle embedding code receives.

use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::{Duration, Instant},
};

use cotter_server::Server;
use cotter_transport::Address;

fn address(name: &str) -> Address {
	let app = format!("cotter-sessions-test-{}-{name}", std::process::id());
	cotter_transport_local::default_address(&app).expect("valid address")
}

#[test]
fn the_application_receives_a_live_handle() {
	let address = address("handle");
	let listener = cotter_transport_local::bind(&address).expect("bind");

	let usable = Arc::new(AtomicBool::new(false));
	let observed = Arc::clone(&usable);

	std::thread::spawn(move || {
		Server::new(move |sessions| {
			// The handle is usable before any client has connected.
			observed.store(sessions.ids().is_empty(), Ordering::SeqCst);

			capnp_rpc::new_broken_cap(capnp::Error::failed("no app in this test".to_owned()))
		})
		.serve(listener)
		.expect("serve");
	});

	// The factory runs before the server accepts anything, so this only needs to wait for it.
	let deadline = Instant::now() + Duration::from_secs(5);
	while !usable.load(Ordering::SeqCst) {
		assert!(Instant::now() < deadline, "the factory never received a usable handle");
		std::thread::sleep(Duration::from_millis(10));
	}
}
