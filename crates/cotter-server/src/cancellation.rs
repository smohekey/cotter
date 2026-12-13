//! The signal a handler observes when the attachment it belongs to ends.

use tokio::sync::watch;

/// A handler's cancellation signal.
///
/// Handed to application code so long work can stop when its client detaches, is revoked, or the
/// server shuts down. Observing it is always optional: a handler that ignores it runs to completion,
/// which is the safe default for code that mutates application state.
#[derive(Clone)]
pub struct Cancellation(watch::Receiver<bool>);

/// The half cotter holds, used to fire [`Cancellation`].
pub struct CancellationSource(watch::Sender<bool>);

impl Cancellation {
	/// Creates a signal and the source that fires it.
	pub fn new() -> (CancellationSource, Self) {
		let (source, signal) = watch::channel(false);
		(CancellationSource(source), Self(signal))
	}

	/// Whether cancellation has already been signalled.
	pub fn is_cancelled(&self) -> bool {
		*self.0.borrow()
	}

	/// Resolves once cancellation is signalled, or immediately if it already has been.
	pub async fn cancelled(&mut self) {
		while !self.is_cancelled() {
			if self.0.changed().await.is_err() {
				// The source is gone, which can only mean the attachment ended.
				return;
			}
		}
	}
}

impl CancellationSource {
	/// Signals cancellation. Idempotent.
	pub fn cancel(&self) {
		let _ = self.0.send(true);
	}
}

#[cfg(test)]
mod tests {
	use super::Cancellation;

	#[test]
	fn signals_and_stays_signalled() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		local.block_on(&runtime, async {
			let (source, mut signal) = Cancellation::new();
			assert!(!signal.is_cancelled());
			source.cancel();
			signal.cancelled().await;
			assert!(signal.is_cancelled());

			// A second waiter also returns immediately.
			let mut second = signal.clone();
			second.cancelled().await;
		});
	}
}
