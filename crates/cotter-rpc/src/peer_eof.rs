use tokio_util::sync::CancellationToken;

tokio::task_local! {
	pub(crate) static CURRENT_PEER_EOF: PeerEof;
}

/// A read-only signal that the connection's reader saw clean EOF between RPC frames.
///
/// A peer can close its write half and keep reading replies. Servers still drain in-flight
/// handlers after EOF, and each handler can choose how to respond to the signal. Client-side
/// callbacks can be aborted as soon as the reader stops.
#[derive(Clone, Debug)]
pub struct PeerEof(CancellationToken);

impl PeerEof {
	pub(crate) fn new() -> Self {
		Self(CancellationToken::new())
	}

	pub(crate) fn observe(&self) {
		self.0.cancel();
	}

	/// Gets the signal for the current inbound dispatch, or `None` outside that scope.
	///
	/// Code awaited in the dispatch task shares this scope. To observe EOF in a spawned
	/// task, pass the handle to that task explicitly.
	pub fn current() -> Option<Self> {
		CURRENT_PEER_EOF.try_with(Clone::clone).ok()
	}

	/// Whether the connection's reader has observed clean EOF.
	pub fn is_observed(&self) -> bool {
		self.0.is_cancelled()
	}

	/// Waits for clean EOF, returning immediately if it was already observed.
	///
	/// The wait stays pending if the connection ends through local shutdown, a deadline, or
	/// a transport or protocol error without the reader observing clean EOF.
	pub async fn wait(&self) {
		self.0.cancelled().await;
	}
}
