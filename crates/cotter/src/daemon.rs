//! The daemon entry: listener, accept loop, connection lifecycle, and graceful shutdown.

use std::{ffi::OsString, sync::Arc, time::Duration};

use cotter_rpc::{Limits, accept_with, encode_error};
use cotter_transport::Listener;
use tokio_util::compat::FuturesAsyncReadCompatExt;
use tokio_util::sync::CancellationToken;

use crate::{
	app::{ApplicationRpc, ConnectionContext, ConnectionId, StartContext},
	task::Tracker,
};

const ACCEPT_RETRY_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_LIMIT: Duration = Duration::from_secs(1);
/// How long a graceful shutdown waits for connections and tracked tasks before aborting them.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a newly started daemon waits for its first completed handshake before exiting.
const FIRST_CONNECTION_GRACE: Duration = Duration::from_secs(5);

/// Runs the daemon in a process started with `COTTER_DAEMON=<address>`, then exits the process.
pub(crate) fn exit_as_daemon<A: ApplicationRpc>(raw: OsString, limits: Limits) -> ! {
	let result = run_daemon_process::<A>(raw, limits);
	match result {
		Ok(()) => std::process::exit(0),
		Err(message) => {
			eprintln!("cotter: {message}");
			std::process::exit(1);
		}
	}
}

fn run_daemon_process<A: ApplicationRpc>(raw: OsString, limits: Limits) -> Result<(), String> {
	let text =
		raw.into_string().map_err(|_| "the COTTER_DAEMON address is not valid UTF-8".to_owned())?;
	let address = cotter_transport_local::parse_address(&text)
		.map_err(|error| format!("invalid COTTER_DAEMON address {text:?}: {error}"))?;

	// The daemon gets its own thread and runtime so `Application::new()` also works when the
	// application's `main` is inside `#[tokio::main]`.
	let thread = std::thread::Builder::new()
		.name("cotter-daemon".to_owned())
		.spawn(move || -> Result<(), String> {
			let runtime = tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.build()
				.map_err(|error| format!("could not build the daemon runtime: {error}"))?;
			runtime.block_on(serve_daemon::<A>(address, limits))
		})
		.map_err(|error| format!("could not start the daemon thread: {error}"))?;
	match thread.join() {
		Ok(result) => result,
		Err(_) => Err("the daemon thread panicked".to_owned()),
	}
}

enum Exit {
	Shutdown,
	Empty,
}

async fn serve_daemon<A: ApplicationRpc>(
	address: cotter_transport::Address,
	limits: Limits,
) -> Result<(), String> {
	let cancellation = CancellationToken::new();
	let tracker = Tracker::new();
	let start_ctx = StartContext::new(address.clone(), cancellation.clone(), tracker.clone());

	// Claim the endpoint before starting the application, so a process that loses the
	// single-instance race exits without running application startup side effects.
	let mut listener = cotter_transport_local::bind(&address)
		.map_err(|error| format!("cannot bind {address}: {error}"))?;
	listener.prepare().map_err(|error| format!("cannot prepare {address}: {error}"))?;

	let app = match A::start(&start_ctx).await {
		Ok(app) => Arc::new(app),
		Err(error) => {
			let fault = encode_error::<A::Error>(error);
			return Err(format!("application start failed: {fault}"));
		}
	};
	let object = A::root_object(app.clone());
	let fingerprint = A::fingerprint();

	spawn_signal_watcher(cancellation.clone());

	let unserved = tracker.wait_never_served(FIRST_CONNECTION_GRACE);
	tokio::pin!(unserved);
	let mut next_connection = 0u64;
	let mut backoff = ACCEPT_RETRY_INITIAL;
	let exit = 'accept: loop {
		if cancellation.is_cancelled() {
			break Exit::Shutdown;
		}
		tokio::select! {
			biased;
			_ = cancellation.cancelled() => break Exit::Shutdown,
			_ = &mut unserved => break Exit::Empty,
			_ = tracker.wait_done() => break Exit::Empty,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					let id = ConnectionId::new(next_connection);
					next_connection += 1;
					let connection_token = cancellation.child_token();
					let context = ConnectionContext::new(id, connection_token.clone());
					let object = object.clone();
					let app = app.clone();
					let task_tracker = tracker.clone();
					let run_token = connection_token.clone();
					tracker.spawn(async move {
						let stream = stream.compat();
						let session = match accept_with(stream, object, fingerprint, limits).await {
							Ok(session) => session,
							Err(_fault) => return,
						};
						task_tracker.mark_served();
						app.connected(&context).await;
						let _ = session.run(Some(run_token)).await;
						connection_token.cancel();
						app.disconnected(&context).await;
					});
				}
				Err(_error) => {
					tokio::select! {
						biased;
						_ = cancellation.cancelled() => break 'accept Exit::Shutdown,
						_ = &mut unserved => break 'accept Exit::Empty,
						_ = tracker.wait_done() => break 'accept Exit::Empty,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	};
	// Stop listening before waiting on connections or running application cleanup, so a client
	// arriving during shutdown cannot connect to a daemon that is no longer accepting.
	drop(listener);
	cancellation.cancel();

	match exit {
		Exit::Shutdown => {
			let drained = tokio::time::timeout(SHUTDOWN_TIMEOUT, tracker.wait_empty()).await;
			if drained.is_err() {
				tracker.abort_all();
				let _ = tokio::time::timeout(Duration::from_secs(1), tracker.wait_empty()).await;
			}
			let _ = app.shutdown().await;
		}
		Exit::Empty => {
			let _ = app.shutdown().await;
		}
	}
	Ok(())
}

#[cfg(unix)]
fn spawn_signal_watcher(cancellation: CancellationToken) {
	tokio::spawn(async move {
		if let Ok(mut terminate) =
			tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
		{
			tokio::select! {
				_ = tokio::signal::ctrl_c() => {}
				_ = terminate.recv() => {}
			}
		} else {
			let _ = tokio::signal::ctrl_c().await;
		}
		cancellation.cancel();
	});
}

#[cfg(not(unix))]
fn spawn_signal_watcher(cancellation: CancellationToken) {
	tokio::spawn(async move {
		let _ = tokio::signal::ctrl_c().await;
		cancellation.cancel();
	});
}
