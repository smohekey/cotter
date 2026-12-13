use std::error::Error;

use cotter::client::{AutoStart, Client};
use cotter::local::default_address;

use cotter_example_counter::{attach, bump, serve, value};

fn main() -> Result<(), Box<dyn Error>> {
	let args: Vec<String> = std::env::args().skip(1).collect();

	// A client started this process to serve. `daemon_requested` and `daemon_address` are
	// cotter's own contract, so the flag never appears in the application's user-facing interface.
	if cotter::daemon_requested() {
		let address =
			cotter::local::daemon_address().ok_or("the daemon flag was not followed by an address")??;
		return serve(&address);
	}

	let address = default_address("cotter-counter")?;

	match args.first().map(String::as_str) {
		Some("bump") => {
			let session: u64 = args.get(1).and_then(|raw| raw.parse().ok()).unwrap_or(0);
			let by: u32 = args.get(2).and_then(|raw| raw.parse().ok()).unwrap_or(1);

			let client = client(&address)?;
			let session = if session == 0 {
				attach(&client)?
			} else {
				session
			};
			println!("session {session}: {}", bump(&client, session, by)?);
			Ok(())
		}
		Some("value") => {
			let session: u64 = args.get(1).and_then(|raw| raw.parse().ok()).unwrap_or(0);
			println!("session {session}: {}", value(&client(&address)?, session)?);
			Ok(())
		}
		_ => {
			eprintln!("usage: counter bump <session|0> [by] | counter value <session>");
			eprintln!("socket: {address}");
			Ok(())
		}
	}
}

/// Connects to the daemon, starting it if this is the first invocation.
fn client(address: &cotter::Address) -> Result<Client, Box<dyn Error>> {
	let auto = AutoStart::current_executable()?;
	let (client, _origin) = Client::connect_or_start(address, &auto)?;
	Ok(client)
}
