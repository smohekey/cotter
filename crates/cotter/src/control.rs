//! Internal daemon-control protocol: request shutdown and observe shutdown state.
//!
//! Control connections use their own application fingerprint and a control-only object. They are
//! deliberately outside the application lifecycle: no `connected`/`disconnected` callbacks, no
//! `Tracker` work, and no `mark_served`.

use std::{
	sync::{
		Arc, OnceLock,
		atomic::{AtomicU8, AtomicU64, Ordering},
	},
	time::{Duration, SystemTime, UNIX_EPOCH},
};

use cotter_rpc::{
	__private::{
		decode_control_empty, decode_control_status, encode_control_empty, encode_control_status,
	},
	BoxFuture, ClientConnection, Fault, Handles, Part, Reply, encode_fault,
	fingerprint::Fingerprinter,
};
use tokio_util::sync::CancellationToken;
#[cfg(unix)]
use {std::sync::Mutex, tokio::sync::broadcast};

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

fn instance_fingerprint() -> u64 {
	static NEXT: AtomicU64 = AtomicU64::new(0);
	let counter = NEXT.fetch_add(1, Ordering::Relaxed);
	let pid = u64::from(std::process::id());
	let nanos = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.map(|duration| duration.as_nanos() as u64)
		.unwrap_or(0);
	let mut state = Fingerprinter::new();
	state.mix_str("cotter.daemon.control.instance.v1");
	state.mix(pid);
	state.mix(nanos);
	state.mix(counter);
	state.finish()
}

pub(crate) struct ShutdownState {
	phase: AtomicU8,
	cancellation: CancellationToken,
	instance: u64,
	#[cfg(unix)]
	signals: Mutex<Option<broadcast::Sender<i32>>>,
}

impl ShutdownState {
	pub(crate) fn new() -> Self {
		Self {
			phase: AtomicU8::new(ShutdownPhase::Running as u8),
			cancellation: CancellationToken::new(),
			instance: instance_fingerprint(),
			#[cfg(unix)]
			signals: Mutex::new(None),
		}
	}

	#[cfg(unix)]
	pub(crate) fn enable_signal_events(&self) {
		*self.signals.lock().unwrap() = Some(broadcast::channel(32).0);
	}

	#[cfg(unix)]
	pub(crate) fn subscribe_signals(&self) -> Option<broadcast::Receiver<i32>> {
		self.signals.lock().unwrap().as_ref().map(broadcast::Sender::subscribe)
	}

	#[cfg(unix)]
	pub(crate) fn publish_signal(&self, signal: i32) {
		let sender = self.signals.lock().unwrap().clone();
		if let Some(sender) = sender {
			let _ = sender.send(signal);
		}
	}

	pub(crate) fn instance(&self) -> u64 {
		self.instance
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

	/// Closes admission without waking cancellation waiters.
	pub(crate) fn close_admission(&self) -> bool {
		self.phase.fetch_max(ShutdownPhase::ShuttingDown as u8, Ordering::SeqCst)
			< ShutdownPhase::Done as u8
	}

	/// Enters graceful shutdown. Idempotent and never regresses from `Done`.
	pub(crate) fn request_shutdown(&self) {
		if self.close_admission() {
			self.cancellation.cancel();
			#[cfg(unix)]
			{
				let signals = self.signals.lock().unwrap().take();
				drop(signals);
			}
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
					let bytes =
						encode_control_status(self.state.phase() as u8, self.state.instance(), handles)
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

/// The phase and instance identity of the daemon answering a status query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShutdownStatus {
	pub(crate) phase: ShutdownPhase,
	pub(crate) instance: u64,
}

/// Reads the daemon's current shutdown phase and instance id without blocking on cleanup.
pub(crate) async fn shutdown_status(
	connection: &ClientConnection,
) -> Result<ShutdownStatus, Fault> {
	let reply = connection
		.proxy()
		.call(interface(), METHOD_SHUTDOWN_STATUS, Box::new(encode_control_empty))
		.await?;
	let (phase, instance) = decode_control_status(reply.bytes(), reply.handles())
		.map_err(|error| Fault::decode_error(error.to_string()))?;
	let phase = ShutdownPhase::from_raw(phase)
		.ok_or_else(|| Fault::internal(format!("unknown daemon shutdown status {phase}")))?;
	Ok(ShutdownStatus {
		phase,
		instance,
	})
}

#[cfg(test)]
mod tests {
	use super::{ShutdownState, application_for};

	#[test]
	fn control_application_fingerprints_are_scoped_to_the_target_application() {
		let first = application_for(0x1111);
		let second = application_for(0x2222);
		assert_ne!(first, second);
		assert_ne!(first, 0x1111);
		assert_eq!(first, application_for(0x1111));
	}

	#[test]
	fn shutdown_states_have_distinct_instance_ids() {
		assert_ne!(ShutdownState::new().instance(), ShutdownState::new().instance());
	}
}
