//! A blocking helper for CLI `main` functions.

use std::{
	future::Future,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	sync::{OnceLock, mpsc},
	time::Duration,
};

use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
const ENTRY_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Runs one future to completion on the process's shared client runtime.
///
/// Connection tasks spawned by an [`Client`](crate::Client) live on this runtime, so
/// several sequential `block_on` calls reuse one live link (and daemon) rather than dropping it
/// between calls. A TUI or an application that already owns a runtime should await the same calls
/// on its own runtime instead; calling this from inside another tokio runtime panics.
pub fn block_on<F: Future>(future: F) -> F::Output {
	let runtime = RUNTIME.get_or_init(|| {
		tokio::runtime::Builder::new_multi_thread()
			.enable_all()
			.build()
			.expect("could not build the shared client runtime for block_on")
	});
	runtime.block_on(future)
}

/// Runs the entry future on the process main thread, with no executor workers at startup.
/// Runtime teardown runs separately and can continue after the entry function returns.
pub fn entry<F: Future>(future: F) -> F::Output {
	let runtime = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.expect("could not build the Cotter entry runtime");
	let result = catch_unwind(AssertUnwindSafe(|| runtime.block_on(future)));
	shutdown_entry_runtime(runtime);
	match result {
		Ok(output) => output,
		Err(panic) => resume_unwind(panic),
	}
}

fn shutdown_entry_runtime(runtime: Runtime) {
	let (handoff, receive) = mpsc::channel::<Runtime>();
	let (finish, finished) = mpsc::channel();
	// Start the thread before moving the runtime so a spawn error cannot drop it here.
	let spawned =
		std::thread::Builder::new().name("cotter-entry-shutdown".to_owned()).spawn(move || {
			if let Ok(runtime) = receive.recv() {
				runtime.shutdown_timeout(ENTRY_SHUTDOWN_TIMEOUT);
			}
			let _ = finish.send(());
		});
	if spawned.is_err() {
		std::mem::forget(runtime);
		return;
	}
	if let Err(error) = handoff.send(runtime) {
		std::mem::forget(error.0);
		return;
	}
	// Tokio's own timeout does not bound synchronous drops of pending async tasks.
	let _ = finished.recv_timeout(ENTRY_SHUTDOWN_TIMEOUT);
}
