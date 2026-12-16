//! Internal daemon-control protocol: request shutdown and observe shutdown state.
//!
//! Control connections use their own application fingerprint and a control-only object. They are
//! deliberately outside the application lifecycle: no `connected`/`disconnected` callbacks, no
//! `Tracker` work, and no `mark_served`.

use std::{
	sync::{
		Arc, OnceLock,
		atomic::{AtomicU8, Ordering},
	},
	time::Duration,
};

use cotter_rpc::{
	__private::{
		decode_control_empty, decode_control_status, encode_control_empty, encode_control_status,
	},
	BoxFuture, ClientConnection, Fault, Handles, Part, Reply, encode_fault,
	fingerprint::Fingerprinter,
};
use tokio_util::sync::CancellationToken;

/// How often `shutdown_daemon` checks the shutdown status while cleanup is running.
pub(crate) const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(20);

fn domain_fingerprint(domain: &str) -> u64 {
	let mut state = Fingerprinter::new();
	state.mix_str(domain);
	state.finish()
}

/// The reserved application fingerprint used by control connections for `application`.
///
/// Mixing in the target application's root fingerprint ties a control connection to one
/// application: a daemon serving a different root protocol rejects it as incompatible.
pub(crate) fn application_for(application: u64) -> u64 {
	let mut state = Fingerprinter::new();
	state.mix_str("cotter.daemon.control.application.v1");
	state.mix(application);
	state.finish()
}

/// The reserved interface fingerprint answered by the control object.
pub(crate) fn interface() -> u64 {
	static ID: OnceLock<u64> = OnceLock::new();
	*ID.get_or_init(|| domain_fingerprint("cotter.daemon.control.interface.v1"))
}

const METHOD_REQUEST_SHUTDOWN: u16 = 0;
const METHOD_SHUTDOWN_STATUS: u16 = 1;

/// Daemon shutdown state, shared by the daemon task and control connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum ShutdownPhase {
	Running = 0,
	ShuttingDown = 1,
	Done = 2,
}

impl ShutdownPhase {
	fn from_raw(raw: u8) -> Option<Self> {
		match raw {
			0 => Some(Self::Running),
			1 => Some(Self::ShuttingDown),
			2 => Some(Self::Done),
			_ => None,
		}
	}
}

pub(crate) struct ShutdownState {
	phase: AtomicU8,
	cancellation: CancellationToken,
}

impl ShutdownState {
	pub(crate) fn new() -> Self {
		Self {
			phase: AtomicU8::new(ShutdownPhase::Running as u8),
			cancellation: CancellationToken::new(),
		}
	}

	pub(crate) fn cancellation_token(&self) -> &CancellationToken {
		&self.cancellation
	}

	pub(crate) fn is_cancelled(&self) -> bool {
		self.cancellation.is_cancelled()
	}

	pub(crate) fn phase(&self) -> ShutdownPhase {
		ShutdownPhase::from_raw(self.phase.load(Ordering::SeqCst)).unwrap_or(ShutdownPhase::Done)
	}

	/// Enters graceful shutdown. Idempotent and never regresses from `Done`.
	pub(crate) fn request_shutdown(&self) {
		let previous = self.phase.fetch_max(ShutdownPhase::ShuttingDown as u8, Ordering::SeqCst);
		if previous < ShutdownPhase::Done as u8 {
			self.cancellation.cancel();
		}
	}

	/// Marks cleanup finished after the listener has been released.
	pub(crate) fn mark_done(&self) {
		self.phase.fetch_max(ShutdownPhase::Done as u8, Ordering::SeqCst);
	}
}

/// The control-only object served to control connections.
pub(crate) struct ControlPart {
	state: Arc<ShutdownState>,
}

impl ControlPart {
	pub(crate) fn new(state: Arc<ShutdownState>) -> Self {
		Self {
			state,
		}
	}
}

impl Part for ControlPart {
	fn interface(&self) -> u64 {
		interface()
	}

	fn dispatch<'a>(
		&'a self,
		method: u16,
		params: &'a [u8],
		handles: &'a dyn Handles,
	) -> BoxFuture<'a, Result<Reply, Fault>> {
		Box::pin(async move {
			decode_control_empty(params, handles)
				.map_err(|error| Fault::decode_error(error.to_string()))?;
			match method {
				METHOD_REQUEST_SHUTDOWN => {
					self.state.request_shutdown();
					let bytes =
						encode_control_empty(handles).map_err(|error| encode_fault(handles, error))?;
					Ok(Reply::Value(bytes))
				}
				METHOD_SHUTDOWN_STATUS => {
					let bytes = encode_control_status(self.state.phase() as u8, handles)
						.map_err(|error| encode_fault(handles, error))?;
					Ok(Reply::Value(bytes))
				}
				_ => Err(Fault::unknown_method(interface(), method)),
			}
		})
	}
}

/// Asks the daemon on `connection` to shut down gracefully.
pub(crate) async fn request_shutdown(connection: &ClientConnection) -> Result<(), Fault> {
	let reply = connection
		.proxy()
		.call(interface(), METHOD_REQUEST_SHUTDOWN, Box::new(encode_control_empty))
		.await?;
	decode_control_empty(reply.bytes(), reply.handles())
		.map_err(|error| Fault::decode_error(error.to_string()))
}

/// Reads the daemon's current shutdown phase without blocking on cleanup.
pub(crate) async fn shutdown_status(connection: &ClientConnection) -> Result<ShutdownPhase, Fault> {
	let reply = connection
		.proxy()
		.call(interface(), METHOD_SHUTDOWN_STATUS, Box::new(encode_control_empty))
		.await?;
	let raw = decode_control_status(reply.bytes(), reply.handles())
		.map_err(|error| Fault::decode_error(error.to_string()))?;
	ShutdownPhase::from_raw(raw)
		.ok_or_else(|| Fault::internal(format!("unknown daemon shutdown status {raw}")))
}

#[cfg(test)]
mod tests {
	use super::application_for;

	#[test]
	fn control_application_fingerprints_are_scoped_to_the_target_application() {
		let first = application_for(0x1111);
		let second = application_for(0x2222);
		assert_ne!(first, second);
		assert_ne!(first, 0x1111);
		assert_eq!(first, application_for(0x1111));
	}
}
