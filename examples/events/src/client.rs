use std::process::ExitCode;

use crate::{ADDRESS_ENV, Event, Events, EventsApp, EventsError};
use cotter::{ApplicationClient, ApplicationConfig, Client, ClientContext, SpawnPolicy, local};

async fn drain(stream: &mut cotter::rpc::Stream<Event, EventsError>) -> Result<(), EventsError> {
	while let Some(item) = stream.next().await {
		let event = item?;
		println!("{}: {}", event.seq, event.message);
	}
	Ok(())
}

async fn run(app: &Client<EventsApp>, command: &str, count: u32) -> Result<(), EventsError> {
	match command {
		"watch" => {
			let mut stream = app.watch(count).await?;
			drain(&mut stream).await
		}
		"fail" => {
			let mut stream = app.fail(count).await?;
			drain(&mut stream).await
		}
		_ => {
			eprintln!("usage: events watch|fail [count]");
			std::process::exit(2);
		}
	}
}

pub(super) fn config() -> ApplicationConfig {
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
			ApplicationConfig::new().address(address)
		}
		None => ApplicationConfig::new(),
	}
}

impl ApplicationClient for EventsApp {
	async fn main(ctx: ClientContext<Self>) -> ExitCode {
		let app = ctx.client(SpawnPolicy::Auto);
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
		match run(&app, &command, count).await {
			Ok(()) => ExitCode::SUCCESS,
			Err(error) => {
				eprintln!("events failed: {error:?}");
				ExitCode::FAILURE
			}
		}
	}
}
