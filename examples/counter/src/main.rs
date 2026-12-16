use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cotter::{Application, ApplicationConfig, block_on, local};
use cotter_example_counter::{ADDRESS_ENV, CounterApp, CounterError, CounterRoot, Session};

#[derive(Parser)]
#[command(name = "counter", about = "A cotter application-owned session pattern example")]
struct Cli {
	#[command(subcommand)]
	command: Command,
}

#[derive(Subcommand)]
enum Command {
	/// Create a new session and print its id.
	Attach,
	/// Bump an attached session and print its new value.
	Bump {
		session: u64,
		#[arg(long, default_value_t = 1)]
		by: u64,
		#[arg(long)]
		takeover: bool,
	},
	/// Read an attached session's value.
	Value {
		session: u64,
	},
	/// Detach a session without removing its counter.
	Detach {
		session: u64,
	},
	/// Remove detached sessions idle for at least this many milliseconds.
	Sweep {
		#[arg(long, default_value_t = 600_000)]
		idle_ms: u64,
	},
	/// List known session ids.
	List,
	/// Stop the daemon.
	Stop,
}

fn application() -> Application<CounterApp> {
	match std::env::var_os(ADDRESS_ENV) {
		Some(raw) => {
			let text = raw.into_string().unwrap_or_else(|_| {
				eprintln!("counter: {ADDRESS_ENV} is not valid UTF-8");
				std::process::exit(2);
			});
			let address = local::parse_address(&text).unwrap_or_else(|error| {
				eprintln!("counter: invalid {ADDRESS_ENV} {text:?}: {error}");
				std::process::exit(2);
			});
			Application::with_config(ApplicationConfig::new().address(address))
		}
		None => Application::new(),
	}
}

fn session_client(
	session: &cotter::rpc::Cap<cotter_example_counter::SessionClient>,
) -> Result<&cotter::rpc::Proxy, CounterError> {
	session.client().ok_or_else(|| {
		CounterError::Protocol(cotter::rpc::Fault::internal("session capability is local"))
	})
}

fn run(app: &Application<CounterApp>, command: Command) -> Result<String, CounterError> {
	match command {
		Command::Attach => block_on(async {
			let session = app.create().await?;
			let id = session_client(&session)?.id().await?;
			Ok(format!("session {id}"))
		}),
		Command::Bump {
			session,
			by,
			takeover,
		} => block_on(async {
			let session = app.attach(session, takeover).await?;
			let client = session_client(&session)?;
			let id = client.id().await?;
			let value = client.bump(by).await?;
			Ok(format!("session {id}: {value}"))
		}),
		Command::Value {
			session,
		} => block_on(async {
			let session = app.attach(session, false).await?;
			let client = session_client(&session)?;
			let id = client.id().await?;
			let value = client.value().await?;
			Ok(format!("session {id}: {value}"))
		}),
		Command::Detach {
			session,
		} => block_on(async {
			let session = app.attach(session, false).await?;
			let client = session_client(&session)?;
			let id = client.id().await?;
			client.detach().await?;
			Ok(format!("detached {id}"))
		}),
		Command::Sweep {
			idle_ms,
		} => block_on(app.sweep(idle_ms)).map(|removed| format!("swept {removed}")),
		Command::List => {
			block_on(app.list()).map(|ids| ids.iter().map(u64::to_string).collect::<Vec<_>>().join(" "))
		}
		Command::Stop => {
			block_on(app.shutdown_daemon()).map(|()| "stopped".to_owned()).map_err(CounterError::Protocol)
		}
	}
}

fn main() -> ExitCode {
	// The ordering rule: create the application before parsing arguments. In the daemon child
	// started by another invocation this serves and never returns.
	let app = application();
	let cli = Cli::parse();
	match run(&app, cli.command) {
		Ok(output) => {
			if !output.is_empty() {
				println!("{output}");
			}
			ExitCode::SUCCESS
		}
		Err(error) => {
			eprintln!("counter failed: {error:?}");
			ExitCode::FAILURE
		}
	}
}
