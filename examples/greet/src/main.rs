use std::process::ExitCode;

use cotter::{Application, block_on};
use cotter_example_greet::{Greet, GreetApp};

fn main() -> ExitCode {
	// The ordering rule: create the application before parsing arguments. In the daemon child
	// started by another invocation this serves and never returns.
	let app = Application::<GreetApp>::new();
	let name = std::env::args().nth(1).unwrap_or_else(|| "world".to_owned());
	match block_on(app.greet(name)) {
		Ok(message) => {
			println!("{message}");
			ExitCode::SUCCESS
		}
		Err(error) => {
			eprintln!("greet failed: {error:?}");
			ExitCode::FAILURE
		}
	}
}
