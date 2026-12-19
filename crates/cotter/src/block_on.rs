//! A blocking helper for CLI `main` functions.

use std::{future::Future, sync::OnceLock};

use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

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
pub fn entry<F: Future>(future: F) -> F::Output {
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.expect("could not build the Cotter entry runtime")
		.block_on(future)
}
