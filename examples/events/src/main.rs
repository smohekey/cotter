use std::process::ExitCode;

use cotter::{Application, ApplicationConfig, block_on, local};
use cotter_example_events::{ADDRESS_ENV, Event, Events, EventsApp, EventsError};

fn drain(stream: &mut cotter::rpc::Stream<Event, EventsError>) -> Result<(), EventsError> {
	while let Some(item) = block_on(stream.next()) {
		let event = item?;
		println!("{}: {}", event.seq, event.message);
	}
	Ok(())
}

fn run(app: &Application<EventsApp>, command: &str, count: u32) -> Result<(), EventsError> {
	match command {
		"watch" => {
			let mut stream = block_on(app.watch(count))?;
			drain(&mut stream)
		}
		"fail" => {
			let mut stream = block_on(app.fail(count))?;
			drain(&mut stream)
		}
		_ => {
			eprintln!("usage: events watch|fail [count]");
			std::process::exit(2);
		}
	}
}

fn application() -> Application<EventsApp> {
	match std::env::var_os(ADDRESS_ENV) {
		Some(raw) => {
			let text = raw.into_string().unwrap_or_else(|_| {
				eprintln!("events: {ADDRESS_ENV} is not valid UTF-8");
				std::process::exit(2);
			});
			let address = local::parse_address(&text).unwrap_or_else(|error| {
				eprintln!("events: invalid {ADDRESS_ENV} {text:?}: {error}");
				std::process::exit(2);
			});
			Application::with_config(ApplicationConfig::new().address(address))
		}
		None => Application::new(),
	}
}

fn main() -> ExitCode {
	// The ordering rule: create the application before parsing arguments. In the daemon
	// child started by another invocation this serves and never returns.
	let app = application();
	let mut args = std::env::args().skip(1);
	let command = args.next().unwrap_or_else(|| "watch".to_owned());
	let count = match args.next() {
		Some(raw) => match raw.parse::<u32>() {
			Ok(count) => count,
			Err(_) => {
				eprintln!("usage: events watch|fail [count]");
				return ExitCode::from(2);
			}
		},
		None => 3,
	};
	match run(&app, &command, count) {
		Ok(()) => ExitCode::SUCCESS,
		Err(error) => {
			eprintln!("events failed: {error:?}");
			ExitCode::FAILURE
		}
	}
}
