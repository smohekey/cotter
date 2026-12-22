//! The daemon entry: listener, accept loop, connection lifecycle, and graceful shutdown.

use std::{
	ffi::OsString,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::Duration,
};

use cotter_rpc::{HandshakeResponse, Object, accept_with_policy, encode_error};
use cotter_transport::{Address, Listener};
use tokio::task::JoinSet;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::{
	ApplicationConfig,
	app::{ApplicationRpc, ConnectionContext, ConnectionId, StartContext},
	control::{self, ControlPart, ShutdownState},
	task::Tracker,
};

const ACCEPT_RETRY_INITIAL: Duration = Duration::from_millis(10);
const ACCEPT_RETRY_LIMIT: Duration = Duration::from_secs(1);
/// How long a newly started daemon waits for its first completed handshake before exiting.
const FIRST_CONNECTION_GRACE: Duration = Duration::from_secs(5);
/// How long the retiring daemon waits for control connections to observe `Done` before closing.
const CONTROL_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
// The slash makes the marker invalid to older Windows daemons that expect a plain pipe name.
const RESTRICTED_PIPE_PREFIX: &str = "restricted-pipe-v1/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionKind {
	Application,
	Control,
}

pub(crate) fn launch_marker(address: &Address, restricted_named_pipe: bool) -> String {
	if cfg!(windows) && restricted_named_pipe {
		format!("{RESTRICTED_PIPE_PREFIX}{address}")
	} else {
		address.to_string()
	}
}

fn parse_launch_marker(text: &str) -> Result<(Address, bool), String> {
	let restricted_address = if cfg!(windows) {
		text.strip_prefix(RESTRICTED_PIPE_PREFIX)
	} else {
		None
	};
	let address = cotter_transport_local::parse_address(restricted_address.unwrap_or(text))
		.map_err(|error| format!("invalid COTTER_DAEMON address {text:?}: {error}"))?;
	Ok((address, restricted_address.is_some()))
}

/// Runs the daemon in a process started with `COTTER_DAEMON`, then exits the process.
pub(crate) fn exit_as_daemon<A: ApplicationRpc>(raw: OsString, config: ApplicationConfig) -> ! {
	let result = run_daemon_process::<A>(raw, config);
	match result {
		Ok(()) => std::process::exit(0),
		Err(message) => {
			eprintln!("cotter: {message}");
			std::process::exit(1);
		}
	}
}

fn run_daemon_process<A: ApplicationRpc>(
	raw: OsString,
	mut config: ApplicationConfig,
) -> Result<(), String> {
	let text =
		raw.into_string().map_err(|_| "the COTTER_DAEMON address is not valid UTF-8".to_owned())?;
	let (address, require_restricted_pipe) = parse_launch_marker(&text)?;
	config.restricted_named_pipe |= require_restricted_pipe;

	// The daemon gets its own thread and runtime so `Application::new()` also works when the
	// application's `main` is inside `#[tokio::main]`.
	let thread = std::thread::Builder::new()
		.name("cotter-daemon".to_owned())
		.spawn(move || -> Result<(), String> {
			let runtime = tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.build()
				.map_err(|error| format!("could not build the daemon runtime: {error}"))?;
			runtime.block_on(serve_daemon::<A>(address, config))
		})
		.map_err(|error| format!("could not start the daemon thread: {error}"))?;
	match thread.join() {
		Ok(result) => result,
		Err(_) => Err("the daemon thread panicked".to_owned()),
	}
}

async fn serve_daemon<A: ApplicationRpc>(
	address: Address,
	config: ApplicationConfig,
) -> Result<(), String> {
	let ApplicationConfig {
		limits,
		shutdown_drain,
		shutdown_abort_grace,
		restricted_named_pipe,
		..
	} = config;
	let shutdown = Arc::new(ShutdownState::new());
	let tracker = Tracker::new();
	let start_ctx = StartContext::new(address.clone(), shutdown.clone(), tracker.clone());

	// Claim the endpoint before starting the application, so a process that loses the
	// single-instance race exits without running application startup side effects.
	let mut listener = cotter_transport_local::bind_with_policy(&address, restricted_named_pipe)
		.map_err(|error| format!("cannot bind {address}: {error}"))?;
	listener.prepare().map_err(|error| format!("cannot prepare {address}: {error}"))?;

	let app = match A::start(&start_ctx).await {
		Ok(app) => Arc::new(app),
		Err(error) => {
			let fault = encode_error::<A::Error>(error);
			return Err(format!("application start failed: {fault}"));
		}
	};
	let root = A::root_object(app.clone());
	let fingerprint = A::fingerprint();
	let control_application = control::application_for(fingerprint);
	let control_object = Arc::new(Object::new().with(Arc::new(ControlPart::new(shutdown.clone()))));

	spawn_signal_watcher(shutdown.clone());

	let cancellation = shutdown.cancellation_token().clone();
	let next_connection = Arc::new(AtomicU64::new(0));
	let mut background: JoinSet<()> = JoinSet::new();
	let unserved = tracker.wait_never_served(FIRST_CONNECTION_GRACE);
	tokio::pin!(unserved);
	let mut backoff = ACCEPT_RETRY_INITIAL;
	'accept: loop {
		while background.try_join_next().is_some() {}
		if cancellation.is_cancelled() {
			break 'accept;
		}
		tokio::select! {
			biased;
			_ = cancellation.cancelled() => break 'accept,
			_ = &mut unserved => break 'accept,
			_ = tracker.wait_done() => break 'accept,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					let pending = tracker.begin_work();
					let io = stream.compat();
					let root = root.clone();
					let control_object = control_object.clone();
					let app_for_handshake = app.clone();
					let tracker_for_handshake = tracker.clone();
					let cancellation_for_handshake = cancellation.clone();
					let next_connection = next_connection.clone();
					background.spawn(async move {
						let accepted = tokio::select! {
							biased;
							_ = cancellation_for_handshake.cancelled() => {
								drop(pending);
								return;
							}
							result = accept_with_policy(io, limits, |peer| {
								if peer == fingerprint {
									HandshakeResponse::Accept {
										application: fingerprint,
										object: root.clone(),
										tag: ConnectionKind::Application,
									}
								} else if peer == control_application {
									HandshakeResponse::Accept {
										application: control_application,
										object: control_object.clone(),
										tag: ConnectionKind::Control,
									}
								} else {
									HandshakeResponse::Reject {
										reason: format!(
											"handshake mismatch: expected application {fingerprint:#018x}, got {peer:#018x}"
										),
										running: true,
									}
								}
							}) => result,
						};
						let Ok(Some(accepted)) = accepted else {
							drop(pending);
							return;
						};
						match accepted.tag {
							ConnectionKind::Control => {
								// Control connections are deliberately outside application work
								// tracking and lifecycle callbacks.
								drop(pending);
								let _ = accepted.connection.run(None).await;
							}
							ConnectionKind::Application => {
								let id = ConnectionId::new(
									next_connection.fetch_add(1, Ordering::Relaxed),
								);
								let connection_token = cancellation_for_handshake.child_token();
								let context = ConnectionContext::new(id, connection_token.clone());
								let run_token = connection_token.clone();
								let task_tracker = tracker_for_handshake.clone();
								let app = app_for_handshake;
								tracker_for_handshake.spawn(async move {
									task_tracker.mark_served();
									app.connected(&context).await;
									let _ = accepted.connection.run(Some(run_token)).await;
									connection_token.cancel();
									app.disconnected(&context).await;
								});
								drop(pending);
							}
						}
					});
				}
				Err(_error) => {
					tokio::select! {
						biased;
						_ = cancellation.cancelled() => break 'accept,
						_ = &mut unserved => break 'accept,
						_ = tracker.wait_done() => break 'accept,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	}

	// From here on the listener stays alive in retirement, answering new application handshakes
	// with `ShuttingDown`, while cleanup drains and the application shutdown hook runs. Dropping
	// the listener only after the hook returns releases the address claim.
	shutdown.request_shutdown();
	let cleanup = async {
		let drained = match shutdown_drain {
			Some(duration) => tokio::time::timeout(duration, tracker.wait_empty()).await.is_ok(),
			None => {
				tracker.wait_empty().await;
				true
			}
		};
		if !drained {
			tracker.abort_all();
			match shutdown_abort_grace {
				Some(grace) => {
					let _ = tokio::time::timeout(grace, tracker.wait_empty()).await;
				}
				None => tracker.wait_empty().await,
			}
		}
		let _ = app.shutdown().await;
	};
	tokio::pin!(cleanup);

	let mut backoff = ACCEPT_RETRY_INITIAL;
	'retire: loop {
		while background.try_join_next().is_some() {}
		tokio::select! {
			biased;
			_ = &mut cleanup => break 'retire,
			accepted = listener.accept() => match accepted {
				Ok(stream) => {
					backoff = ACCEPT_RETRY_INITIAL;
					let io = stream.compat();
					let control_object = control_object.clone();
					background.spawn(async move {
						let result = accept_with_policy(io, limits, |peer| {
							if peer == fingerprint {
								HandshakeResponse::ShuttingDown
							} else if peer == control_application {
								HandshakeResponse::Accept {
									application: control_application,
									object: control_object,
									tag: (),
								}
							} else {
								HandshakeResponse::Reject {
									reason: format!(
										"handshake mismatch: expected application {fingerprint:#018x}, got {peer:#018x}"
									),
									running: true,
								}
							}
						})
						.await;
						if let Ok(Some(accepted)) = result {
							let _ = accepted.connection.run(None).await;
						}
					});
				}
				Err(_error) => {
					tokio::select! {
						biased;
						_ = &mut cleanup => break 'retire,
						_ = tokio::time::sleep(backoff) => {}
					}
					backoff = (backoff * 2).min(ACCEPT_RETRY_LIMIT);
				}
			}
		}
	}

	drop(listener);
	shutdown.mark_done();

	// Let control clients observe `Done` and close their connections before the process exits.
	let _ = tokio::time::timeout(CONTROL_DRAIN_TIMEOUT, async {
		while background.join_next().await.is_some() {}
	})
	.await;
	background.abort_all();
	while background.join_next().await.is_some() {}
	Ok(())
}

#[cfg(unix)]
fn spawn_signal_watcher(shutdown: Arc<ShutdownState>) {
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
		shutdown.request_shutdown();
	});
}

#[cfg(not(unix))]
fn spawn_signal_watcher(shutdown: Arc<ShutdownState>) {
	tokio::spawn(async move {
		let _ = tokio::signal::ctrl_c().await;
		shutdown.request_shutdown();
	});
}

#[cfg(all(test, windows))]
mod tests {
	use cotter_transport::Address;

	use super::{launch_marker, parse_launch_marker};

	#[test]
	fn windows_launch_markers_preserve_the_address_and_restriction() {
		let address = Address::named_pipe("cotter-launch-test").expect("valid pipe name");
		let plain = launch_marker(&address, false);
		assert_eq!(plain, address.to_string());
		assert_eq!(parse_launch_marker(&plain), Ok((address.clone(), false)));

		let restricted = launch_marker(&address, true);
		assert!(cotter_transport_local::parse_address(&restricted).is_err());
		assert_eq!(parse_launch_marker(&restricted), Ok((address, true)));
	}

	#[test]
	fn invalid_restricted_launch_markers_are_rejected() {
		for marker in ["restricted-pipe-v1/", "restricted-pipe-v2/cotter-launch-test"] {
			assert!(parse_launch_marker(marker).is_err(), "{marker}");
		}
	}
}
