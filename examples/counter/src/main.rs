use std::error::Error;

use cotter::client::Client;
use cotter::local::default_address;

use cotter_example_counter::{attach, bump, serve, value};

fn main() -> Result<(), Box<dyn Error>> {
	let args: Vec<String> = std::env::args().skip(1).collect();
	let address = default_address("cotter-counter")?;

	match args.first().map(String::as_str) {
		Some("serve") => serve(&address),
		Some("bump") => {
			let session: u64 = args.get(1).and_then(|raw| raw.parse().ok()).unwrap_or(0);
			let by: u32 = args.get(2).and_then(|raw| raw.parse().ok()).unwrap_or(1);

			let client = Client::connect(&address)?;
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
			let client = Client::connect(&address)?;
			println!("session {session}: {}", value(&client, session)?);
			Ok(())
		}
		_ => {
			eprintln!("usage: counter serve | counter bump <session|0> [by] | counter value <session>");
			eprintln!("socket: {address}");
			Ok(())
		}
	}
}
