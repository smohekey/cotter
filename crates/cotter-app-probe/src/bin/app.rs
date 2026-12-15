use cotter::Application;
use cotter_app_probe::{AppError, AppRoot, ProbeApp};

fn main() {
	// The ordering rule: create the application before parsing arguments, because the daemon
	// child runs the server here and never returns.
	let app = Application::<ProbeApp>::new();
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
