//! Detaching a handler from the call that started it.

use std::future::Future;

use tokio::task::JoinHandle;

/// Runs `handler` as its own task so that dropping the call cannot tear the work in half.
///
/// `capnp-rpc` drops a server handler when its peer disconnects — mid-`await`, with no cleanup hook
/// — so a client dying can leave application state half-updated. Awaiting this handle instead makes
/// the work outlive the call: if the caller's future is dropped, the task keeps running and only
/// the reply is lost. Paring it with a [`Cancellation`](crate::Cancellation) is what lets the
/// application stop the work deliberately rather than having it stopped by surprise.
///
/// Must be called from inside a `LocalSet`, because `capnp-rpc`'s reactor is not `Send`.
pub fn spawn_detached<F>(handler: F) -> JoinHandle<F::Output>
where
	F: Future + 'static,
{
	tokio::task::spawn_local(handler)
}

#[cfg(test)]
mod tests {
	use std::{cell::Cell, rc::Rc};

	use super::spawn_detached;

	#[test]
	fn returns_the_handlers_value() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		let value =
			local.block_on(&runtime, async { spawn_detached(async { 42 }).await.expect("join") });
		assert_eq!(value, 42);
	}

	#[test]
	fn dropping_the_handle_does_not_stop_the_work() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		local.block_on(&runtime, async {
			let finished = Rc::new(Cell::new(false));
			let flag = Rc::clone(&finished);

			let handle = spawn_detached(async move {
				tokio::task::yield_now().await;
				flag.set(true);
			});

			// This is the client dying mid-request: the call is dropped, the work is not.
			drop(handle);
			tokio::task::yield_now().await;
			tokio::task::yield_now().await;

			assert!(finished.get(), "the handler should have completed anyway");
		});
	}
}
