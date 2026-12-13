use std::time::Duration;

use cotter_proto::cotter_capnp::{DetachReason, lifecycle_sink};

/// How long a lifecycle notice may take before it is abandoned.
///
/// A notice is best-effort: a client that cannot answer inside this window is told nothing, and its
/// connection is going away regardless. Without a bound, one suspended client could hold up a
/// revoke or a server shutdown indefinitely.
pub(crate) const NOTICE_TIMEOUT: Duration = Duration::from_secs(1);

/// Tells one lifecycle sink why its attachment ended.
///
/// A failure or a timeout is deliberately not an error: a sink that cannot be reached belongs to a
/// client that is already gone or wedged, and the attachment is ending either way.
pub(crate) async fn notify(sink: lifecycle_sink::Client, reason: DetachReason) {
	let mut request = sink.detached_request();
	request.get().set_reason(reason);
	let _ = tokio::time::timeout(NOTICE_TIMEOUT, request.send().promise).await;
}
