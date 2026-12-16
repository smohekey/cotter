use std::time::Duration;

use cotter::{Application, ApplicationConfig};
use cotter_app_probe::{AppError, AppRoot, ProbeApp};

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

fn main() {
	// The ordering rule: create the application before parsing arguments, because the daemon
	// child runs the server here and never returns.
	let config = abort_grace_from_env(drain_from_env(ApplicationConfig::new()));
	let app = Application::<ProbeApp>::with_config(config);
	let args: Vec<String> = std::env::args().skip(1).collect();

	let result = match args.first().map(String::as_str) {
		Some("bump") => cotter::block_on(async { app.bump().await.map(|value| value.to_string()) }),
		Some("value") => cotter::block_on(async { app.value().await.map(|value| value.to_string()) }),
		Some("keep-alive") => {
			let millis = args.get(1).and_then(|raw| raw.parse::<u64>().ok()).unwrap_or(100);
			cotter::block_on(async { app.keep_alive(millis).await.map(|()| "ok".to_owned()) })
		}
		Some("shutdown") => cotter::block_on(async { app.shutdown().await.map(|()| "ok".to_owned()) }),
		Some("wedge") => cotter::block_on(async { app.wedge().await.map(|()| "ok".to_owned()) }),
		_ => {
			eprintln!("usage: app bump | value | keep-alive <ms> | shutdown");
			std::process::exit(2);
		}
	};

	match result {
		Ok(output) => println!("{output}"),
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
