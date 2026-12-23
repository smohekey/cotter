use std::{io::Read as _, time::Duration};

use crate::{AppError, ProbeApp};
use cotter::{ApplicationClient, ApplicationConfig, Client};

struct BlockingDrop;

impl Drop for BlockingDrop {
	fn drop(&mut self) {
		eprintln!("cotter-probe: dropping pending task");
		loop {
			std::thread::park();
		}
	}
}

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
	async fn main(app: Client<Self>) -> std::process::ExitCode {
		let args: Vec<String> = std::env::args().skip(1).collect();
		let command = args.first().map(String::as_str);

		let result = match command {
			Some("bump") => app.bump().await.map(|value| value.to_string()),
			Some("value") => app.value().await.map(|value| value.to_string()),
			Some("keep-alive") => {
				let millis = args.get(1).and_then(|raw| raw.parse::<u64>().ok()).unwrap_or(100);
				app.keep_alive(millis).await.map(|()| "ok".to_owned())
			}
			Some("shutdown") => app.shutdown().await.map(|()| "ok".to_owned()),
			Some("wedge") => app.wedge().await.map(|()| "ok".to_owned()),
			Some("pending-stdin" | "panic-pending-stdin") => {
				let (ready, started) = tokio::sync::oneshot::channel();
				tokio::task::spawn_blocking(move || {
					let _ = ready.send(());
					let _ = std::io::stdin().read_exact(&mut [0]);
				});
				started.await.expect("stdin task started");
				if command == Some("panic-pending-stdin") {
					panic!("cotter-probe: foreground panicked with a pending stdin read");
				}
				Ok("ok".to_owned())
			}
			Some("pending-drop" | "panic-pending-drop") => {
				let (ready, started) = tokio::sync::oneshot::channel();
				tokio::spawn(async move {
					let _guard = BlockingDrop;
					let _ = ready.send(());
					std::future::pending::<()>().await;
				});
				started.await.expect("pending task started");
				if command == Some("panic-pending-drop") {
					panic!("cotter-probe: foreground panicked with a pending task");
				}
				Ok("ok".to_owned())
			}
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
