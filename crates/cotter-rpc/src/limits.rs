//! Per-connection budgets and deadlines.

use std::time::Duration;

use tokio::sync::Semaphore;

use crate::{Fault, wire};

/// Per-connection budgets and deadlines.
///
/// `serve` and `connect` use [`Default`]; `serve_with` and `connect_with` take a custom value.
/// The frame limit applies to every envelope, including the handshake. The handshake deadline
/// bounds the negotiation; an idle connection is unbounded by default unless [`idle`](Self::idle)
/// is set, because a client may legitimately wait for server-initiated calls.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
	/// Maximum concurrent calls in each direction.
	pub in_flight: usize,
	/// Maximum concurrent streams in each direction.
	pub streams: usize,
	/// Maximum receive window a stream may request.
	pub stream_window: u32,
	/// Maximum envelopes buffered between a caller and its writer.
	pub queued: usize,
	/// Maximum total encoded bytes buffered between callers and the writer.
	///
	/// Must be at least [`frame`](Self::frame) so one maximum-sized frame can always be queued.
	pub queued_bytes: usize,
	/// Maximum encoded frame size in bytes.
	pub frame: usize,
	/// How long a clean half-close drains in-flight handlers before they are aborted.
	pub drain: Duration,
	/// How long a single frame write may take before the connection fails; `None` disables it.
	///
	/// The deadline covers a whole frame, not progress within it.
	pub write: Option<Duration>,
	/// How long the handshake exchange may take before the connection fails; `None` disables it.
	pub handshake: Option<Duration>,
	/// How long a post-handshake connection may sit with no frames and no calls in flight before
	/// it closes cleanly; `None` (the default) leaves idle connections unbounded.
	pub idle: Option<Duration>,
}

impl Default for Limits {
	fn default() -> Self {
		Self {
			in_flight: 64,
			streams: 64,
			stream_window: 64,
			queued: 64,
			queued_bytes: wire::MAX_FRAME,
			frame: wire::MAX_FRAME,
			drain: Duration::from_secs(30),
			write: Some(Duration::from_secs(30)),
			handshake: Some(Duration::from_secs(30)),
			idle: None,
		}
	}
}

impl Limits {
	pub(crate) fn validate(&self) -> Result<(), Fault> {
		if self.in_flight == 0 || self.streams == 0 || self.queued == 0 || self.frame == 0 {
			return Err(Fault::internal(
				"connection limits must be non-zero (in_flight, streams, queued, frame)",
			));
		}
		if self.stream_window == 0 {
			return Err(Fault::internal("connection limits: stream_window must be non-zero"));
		}
		if self.queued_bytes == 0 {
			return Err(Fault::internal("connection limits: queued_bytes must be non-zero"));
		}
		if self.queued_bytes < self.frame {
			return Err(Fault::internal("connection limits: queued_bytes must be at least frame"));
		}
		if self.queued_bytes > Semaphore::MAX_PERMITS {
			return Err(Fault::internal("connection limits: queued_bytes exceeds the supported maximum"));
		}
		if matches!(self.write, Some(duration) if duration.is_zero()) {
			return Err(Fault::internal("connection limits: write must be non-zero or None"));
		}
		if matches!(self.handshake, Some(duration) if duration.is_zero()) {
			return Err(Fault::internal("connection limits: handshake must be non-zero or None"));
		}
		if matches!(self.idle, Some(duration) if duration.is_zero()) {
			return Err(Fault::internal("connection limits: idle must be non-zero or None"));
		}
		Ok(())
	}
}
