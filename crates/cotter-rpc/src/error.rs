//! Protocol errors and the application error boundary.

use std::{error::Error as StdError, fmt};

use cotter_codec::{Codec, from_bytes, to_bytes};

/// What went wrong, at the protocol level.
#[derive(Codec, Clone, Copy, PartialEq, Eq, Debug)]
pub enum FaultKind {
	Cancelled,
	Disconnected,
	UnknownInterface,
	UnknownMethod,
	Decode,
	Shutdown,
	Internal,
	Application,
	Undecodable,
	Protocol,
	ReExportUnsupported,
	IncompatibleDaemon,
	/// A dependent call failed because the call it was pipelined on failed.
	Dependency,
	/// A connection resource limit was reached.
	ResourceLimit,
	/// The promised answer needed by a pipelined target is no longer available.
	PromiseUnavailable,
}

/// Why a running daemon refused this client, and what the user can do about it.
///
/// Carried by a [`Fault`] with kind [`FaultKind::IncompatibleDaemon`] when the handshake finds a
/// different application fingerprint or the peer sends a rejecting handshake frame. A mismatch is
/// never repaired automatically: the daemon may hold state, so restarting it is an explicit action.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncompatibleDaemon {
	/// The reason the daemon gave (or the fingerprint mismatch that was detected).
	pub reason: String,
	/// Whether the daemon process is still alive and holding the endpoint.
	pub running: bool,
	/// A suggested next action.
	pub hint: String,
}

#[derive(Codec, Clone, Debug, PartialEq, Eq)]
struct IncompatibleDaemonPayload {
	reason: String,
	running: bool,
	hint: String,
}

/// An error crossing the RPC boundary.
///
/// Framework failures use a non-`Application` kind. An application error is encoded by
/// [`Error::encode`] into [`FaultKind::Application`] with its own payload in `app`.
#[derive(Codec, Clone, PartialEq, Eq, Debug)]
pub struct Fault {
	pub kind: FaultKind,
	pub message: String,
	pub app: Vec<u8>,
}

impl Fault {
	fn kind(kind: FaultKind, message: impl Into<String>) -> Self {
		Self {
			kind,
			message: message.into(),
			app: Vec::new(),
		}
	}

	pub fn cancelled() -> Self {
		Self::kind(FaultKind::Cancelled, "the call was cancelled")
	}

	pub fn disconnected(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::Disconnected, message)
	}

	pub fn unknown_interface(interface: u64) -> Self {
		Self::kind(
			FaultKind::UnknownInterface,
			format!("the object has no interface {interface:#018x}"),
		)
	}

	pub fn unknown_method(interface: u64, method: u16) -> Self {
		Self::kind(
			FaultKind::UnknownMethod,
			format!("interface {interface:#018x} has no method {method}"),
		)
	}

	pub fn decode_error(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::Decode, message)
	}

	pub fn shutdown() -> Self {
		Self::kind(FaultKind::Shutdown, "the peer shut down")
	}

	pub fn internal(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::Internal, message)
	}

	/// A protocol violation was detected on the connection.
	pub fn protocol(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::Protocol, message)
	}

	/// A capability received from the peer cannot be sent back to it in this version.
	pub fn re_export_unsupported(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::ReExportUnsupported, message)
	}

	/// A dependent call failed because its parent failed.
	///
	/// The original fault is encoded in the payload so it is not decoded with the dependent
	/// method's application error schema.
	pub fn dependency(fault: Fault) -> Self {
		let message = format!("the promised parent call failed: {}", fault.message);
		let app = to_bytes(&fault).unwrap_or_default();
		Self {
			kind: FaultKind::Dependency,
			message,
			app,
		}
	}

	/// The original parent fault carried by a dependency failure.
	pub fn dependency_cause(&self) -> Option<Fault> {
		if self.kind != FaultKind::Dependency {
			return None;
		}
		from_bytes::<Fault>(&self.app).ok()
	}

	/// Wraps a parent fault for propagation to a dependent call when it would otherwise be
	/// decoded using the dependent method's error schema.
	pub fn for_dependent(&self) -> Self {
		if self.kind == FaultKind::Application {
			Self::dependency(self.clone())
		} else {
			self.clone()
		}
	}

	pub fn resource_limit(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::ResourceLimit, message)
	}

	pub fn promise_unavailable(message: impl Into<String>) -> Self {
		Self::kind(FaultKind::PromiseUnavailable, message)
	}

	/// A handshake found a daemon speaking a different application protocol.
	pub fn incompatible_daemon(
		reason: impl Into<String>,
		running: bool,
		hint: impl Into<String>,
	) -> Self {
		let reason = reason.into();
		let hint = hint.into();
		let payload = IncompatibleDaemonPayload {
			reason: reason.clone(),
			running,
			hint,
		};
		let app = to_bytes(&payload).unwrap_or_default();
		Self {
			kind: FaultKind::IncompatibleDaemon,
			message: reason,
			app,
		}
	}

	/// Reads the structured payload of an [`IncompatibleDaemon`] fault, if this fault is one.
	pub fn incompatible(&self) -> Option<IncompatibleDaemon> {
		if self.kind != FaultKind::IncompatibleDaemon {
			return None;
		}
		if let Ok(payload) = from_bytes::<IncompatibleDaemonPayload>(&self.app) {
			return Some(IncompatibleDaemon {
				reason: payload.reason,
				running: payload.running,
				hint: payload.hint,
			});
		}
		Some(IncompatibleDaemon {
			reason: self.message.clone(),
			running: true,
			hint: restart_hint(),
		})
	}

	pub fn application(message: impl Into<String>, app: Vec<u8>) -> Self {
		Self {
			kind: FaultKind::Application,
			message: message.into(),
			app,
		}
	}

	pub fn undecodable(app: Vec<u8>) -> Self {
		Self {
			kind: FaultKind::Undecodable,
			message: "the application error could not be decoded".to_owned(),
			app,
		}
	}

	pub fn is_application(&self) -> bool {
		self.kind == FaultKind::Application
	}
}

impl fmt::Display for Fault {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(formatter, "{:?}: {}", self.kind, self.message)
	}
}

/// The default next step suggested for an incompatible daemon.
pub fn restart_hint() -> String {
	"stop the running daemon and retry so the new build can start".to_owned()
}

impl StdError for Fault {}

/// An application error type that can cross the RPC boundary.
///
/// Implement this directly, or derive it with `cotter::rpc::Error`. `decode` is only called for a
/// [`FaultKind::Application`] fault; every other kind goes to [`from_protocol`](Self::from_protocol).
pub trait Error: Sized + Send + Sync + 'static {
	/// Writes this error into the wire fault, consuming it.
	fn encode(self, out: &mut ErrorEncoder);

	/// Reconstructs an application error from a peer's payload.
	fn decode(reader: &ErrorReader<'_>) -> Result<Self, Fault>;

	/// Wraps a framework failure in this application's error type.
	fn from_protocol(fault: Fault) -> Self;

	/// Mixes this error's application payload into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut cotter_codec::fingerprint::Fingerprinter);
}

/// Builds the wire [`Fault`] from an application error.
pub struct ErrorEncoder {
	kind: FaultKind,
	message: String,
	app: Vec<u8>,
}

impl ErrorEncoder {
	pub fn new() -> Self {
		Self {
			kind: FaultKind::Internal,
			message: String::new(),
			app: Vec::new(),
		}
	}

	/// Copies a framework fault as-is.
	pub fn protocol(&mut self, fault: &Fault) {
		self.kind = fault.kind;
		self.message.clone_from(&fault.message);
		self.app.clone_from(&fault.app);
	}

	/// Marks the fault as an application error with an encoded payload.
	pub fn application(&mut self, message: impl Into<String>, app: Vec<u8>) {
		self.kind = FaultKind::Application;
		self.message = message.into();
		self.app = app;
	}

	pub fn finish(self) -> Fault {
		Fault {
			kind: self.kind,
			message: self.message,
			app: self.app,
		}
	}
}

impl Default for ErrorEncoder {
	fn default() -> Self {
		Self::new()
	}
}

/// The wire shape of a fault, as seen by an application error type.
#[derive(Clone, Copy, Debug)]
pub struct ErrorReader<'a> {
	pub kind: FaultKind,
	pub message: &'a str,
	pub app: &'a [u8],
}

impl<'a> ErrorReader<'a> {
	pub fn new(fault: &'a Fault) -> Self {
		Self {
			kind: fault.kind,
			message: &fault.message,
			app: &fault.app,
		}
	}
}

impl Error for Fault {
	fn encode(self, out: &mut ErrorEncoder) {
		out.protocol(&self);
	}

	fn decode(reader: &ErrorReader<'_>) -> Result<Self, Fault> {
		Ok(Self {
			kind: reader.kind,
			message: reader.message.to_owned(),
			app: reader.app.to_vec(),
		})
	}

	fn from_protocol(fault: Fault) -> Self {
		fault
	}

	fn fingerprint(state: &mut cotter_codec::fingerprint::Fingerprinter) {
		<Self as cotter_codec::Codec>::fingerprint(state);
	}
}

/// Encodes an application error for the wire.
pub fn encode_error<E: Error>(error: E) -> Fault {
	let mut encoder = ErrorEncoder::new();
	error.encode(&mut encoder);
	encoder.finish()
}

/// Turns a wire fault back into the application's error type.
pub fn decode_error<E: Error>(fault: Fault) -> E {
	if fault.is_application() {
		match E::decode(&ErrorReader::new(&fault)) {
			Ok(error) => error,
			Err(protocol) => E::from_protocol(protocol),
		}
	} else {
		E::from_protocol(fault)
	}
}

/// Classifies a failed message encode.
///
/// A capability the connection cannot forward gets its own kind; any other failure is internal.
pub fn encode_fault(handles: &dyn cotter_codec::Handles, error: cotter_codec::Error) -> Fault {
	if handles.take_refusal() {
		Fault::re_export_unsupported(error.to_string())
	} else {
		Fault::internal(error.to_string())
	}
}
