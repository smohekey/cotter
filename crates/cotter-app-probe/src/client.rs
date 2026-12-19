use std::time::Duration;

use crate::{AppError, AppRoot, ProbeApp};
use cotter::{ApplicationClient, ApplicationConfig, ClientContext, SpawnPolicy};

fn drain_from_env(config: ApplicationConfig) -> ApplicationConfig {
	match std::env::var("COTTER_PROBE_SHUTDOWN_DRAIN_MS") {
		Ok(raw) if raw == "none" => config.shutdown_drain(None),
		Ok(raw) => {
			let millis = raw.parse::<u64>().expect("COTTER_PROBE_SHUTDOWN_DRAIN_MS is a number");
			config.shutdown_drain(Some(Duration::from_millis(millis)))
		}
		Err(_) => config,
	}
}

fn abort_grace_from_env(config: ApplicationConfig) -> ApplicationConfig {
	match std::env::var("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS") {
		Ok(raw) if raw == "none" => config.shutdown_abort_grace(None),
		Ok(raw) => {
			let millis = raw.parse::<u64>().expect("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS is a number");
			config.shutdown_abort_grace(Some(Duration::from_millis(millis)))
		}
		Err(_) => config,
	}
}

pub(super) fn config() -> ApplicationConfig {
	abort_grace_from_env(drain_from_env(ApplicationConfig::new()))
}

impl ApplicationClient for ProbeApp {
	async fn main(ctx: ClientContext<Self>) -> std::process::ExitCode {
		let app = ctx.client(SpawnPolicy::Auto);
		let args: Vec<String> = std::env::args().skip(1).collect();

		let result = match args.first().map(String::as_str) {
			Some("bump") => app.bump().await.map(|value| value.to_string()),
			Some("value") => app.value().await.map(|value| value.to_string()),
			Some("keep-alive") => {
				let millis = args.get(1).and_then(|raw| raw.parse::<u64>().ok()).unwrap_or(100);
				app.keep_alive(millis).await.map(|()| "ok".to_owned())
			}
			Some("shutdown") => app.shutdown().await.map(|()| "ok".to_owned()),
			Some("wedge") => app.wedge().await.map(|()| "ok".to_owned()),
			_ => {
				eprintln!("usage: app bump | value | keep-alive <ms> | shutdown");
				std::process::exit(2);
			}
		};

		match result {
			Ok(output) => {
				println!("{output}");
				std::process::ExitCode::SUCCESS
			}
			Err(AppError::Refused(message)) => {
				eprintln!("refused: {message}");
				std::process::exit(1);
			}
			Err(AppError::Protocol(fault)) => {
				eprintln!("protocol: {fault}");
				std::process::exit(1);
			}
		}
	}
}
