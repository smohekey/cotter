use std::{
	cell::{Cell, RefCell},
	collections::HashMap,
	num::NonZeroU64,
	rc::Rc,
	sync::Arc,
	time::{Duration, Instant},
};

use cotter_core::SessionId;
use cotter_proto::cotter_capnp::lifecycle_sink;

use crate::cancellation::{Cancellation, CancellationSource};

/// Why a session could not be attached.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AttachError {
	/// No session has that id.
	Unknown,
	/// The session already has a client attached.
	Busy,
	/// The server ran out of ids.
	Exhausted,
}

/// The live attachment's cancellation signal, kept so it can be fired and handed out.
struct AttachmentSignal {
	source: CancellationSource,
	signal: Cancellation,
}

/// What the server holds for one session.
pub(crate) struct SessionState {
	pub(crate) id: SessionId,
	/// Handed out as one turn at a time, so a session sees one handler per instant.
	gate: Arc<tokio::sync::Mutex<()>>,
	/// Bumped on every attachment. A handle minted for an earlier generation can no longer end the
	/// attachment, which is what stops a released client from detaching its successor.
	generation: Cell<u64>,
	signal: RefCell<Option<AttachmentSignal>>,
	/// Registered lifecycle sinks. They belong to the attachment, so they are taken and dropped
	/// with it, and they are held here rather than in the handle so that a revoke or a shutdown can
	/// still reach them.
	sinks: RefCell<Vec<lifecycle_sink::Client>>,
	/// When the session last became unattached, for the opt-in idle sweep.
	detached_at: Cell<Option<Instant>>,
}

impl SessionState {
	fn new(id: SessionId) -> Self {
		Self {
			id,
			gate: Arc::new(tokio::sync::Mutex::new(())),
			generation: Cell::new(0),
			signal: RefCell::new(None),
			sinks: RefCell::new(Vec::new()),
			detached_at: Cell::new(None),
		}
	}

	/// Starts an attachment, returning its generation and cancellation signal.
	fn begin_attachment(&self) -> (u64, Cancellation) {
		let generation = self.generation.get() + 1;
		self.generation.set(generation);
		self.detached_at.set(None);
		self.sinks.borrow_mut().clear();

		let (source, signal) = Cancellation::new();
		*self.signal.borrow_mut() = Some(AttachmentSignal {
			source,
			signal: signal.clone(),
		});
		(generation, signal)
	}

	pub(crate) fn gate(&self) -> Arc<tokio::sync::Mutex<()>> {
		Arc::clone(&self.gate)
	}

	pub(crate) fn is_attached(&self) -> bool {
		self.signal.borrow().is_some()
	}

	pub(crate) fn add_sink(&self, sink: lifecycle_sink::Client) {
		self.sinks.borrow_mut().push(sink);
	}

	/// Ends the attachment this generation owns, if it is still the current one.
	pub(crate) fn release_if_current(&self, generation: u64) -> Option<Vec<lifecycle_sink::Client>> {
		if generation != self.generation.get() {
			return None;
		}
		self.release()
	}

	/// Ends the attachment, whoever holds it, returning its sinks so the caller can tell them.
	fn release(&self) -> Option<Vec<lifecycle_sink::Client>> {
		let sinks = std::mem::take(&mut *self.sinks.borrow_mut());
		match self.signal.borrow_mut().take() {
			Some(signal) => {
				signal.source.cancel();
				self.detached_at.set(Some(Instant::now()));
				Some(sinks)
			}
			None => None,
		}
	}

	/// Takes the sinks registered with the live attachment, leaving the attachment in place.
	pub(crate) fn take_sinks(&self) -> Vec<lifecycle_sink::Client> {
		if !self.is_attached() {
			return Vec::new();
		}
		std::mem::take(&mut *self.sinks.borrow_mut())
	}

	pub(crate) fn cancellation(&self) -> Option<Cancellation> {
		self.signal.borrow().as_ref().map(|held| held.signal.clone())
	}

	/// Whether an unattached session has been unattached for at least `idle`.
	fn is_expired(&self, now: Instant, idle: Duration) -> bool {
		match self.detached_at.get() {
			Some(at) => now.duration_since(at) >= idle,
			None => false,
		}
	}
}

/// A session that has been attached, with the generation its handle belongs to.
pub(crate) struct Attached {
	pub(crate) state: Rc<SessionState>,
	pub(crate) generation: u64,
}

/// Every session the server holds, attached or not.
#[derive(Default)]
pub(crate) struct Registry {
	sessions: HashMap<SessionId, Rc<SessionState>>,
	next_id: u64,
}

impl Registry {
	/// Attaches to `requested`, or mints a new session when it is `0`.
	///
	/// Returns whether the session was created by this call.
	pub(crate) fn attach(&mut self, requested: u64) -> Result<(Attached, bool), AttachError> {
		let (state, created) = if requested == 0 {
			self.next_id += 1;
			let raw = NonZeroU64::new(self.next_id).ok_or(AttachError::Exhausted)?;
			let state = Rc::new(SessionState::new(SessionId::new(raw)));
			self.sessions.insert(state.id, Rc::clone(&state));
			(state, true)
		} else {
			let raw = NonZeroU64::new(requested).ok_or(AttachError::Unknown)?;
			let state = self.sessions.get(&SessionId::new(raw)).ok_or(AttachError::Unknown)?;
			if state.is_attached() {
				return Err(AttachError::Busy);
			}
			(Rc::clone(state), false)
		};

		let (generation, _) = state.begin_attachment();
		Ok((
			Attached {
				state,
				generation,
			},
			created,
		))
	}

	/// Ends a session's attachment, whoever holds it, returning its sinks.
	///
	/// `None` means there was no attachment to end.
	pub(crate) fn release(&self, id: SessionId) -> Option<Vec<lifecycle_sink::Client>> {
		self.sessions.get(&id).and_then(|state| state.release())
	}

	/// Ends a specific attachment, identified by the generation that created it.
	pub(crate) fn release_if(&self, id: SessionId, generation: u64) -> bool {
		self.sessions.get(&id).is_some_and(|state| state.release_if_current(generation).is_some())
	}

	/// Takes every attached session's sinks, for telling them the server is going away.
	pub(crate) fn take_all_sinks(&self) -> Vec<Vec<lifecycle_sink::Client>> {
		self
			.sessions
			.values()
			.map(|state| state.take_sinks())
			.filter(|sinks| !sinks.is_empty())
			.collect()
	}

	/// Forgets detached sessions that have been detached for at least `idle`.
	pub(crate) fn sweep(&mut self, now: Instant, idle: Duration) -> Vec<SessionId> {
		let mut swept = Vec::new();
		self.sessions.retain(|id, state| {
			let expired = state.is_expired(now, idle);
			if expired {
				swept.push(*id);
			}
			!expired
		});
		swept
	}

	/// Releases every attachment, used on shutdown.
	pub(crate) fn release_all(&self) {
		for state in self.sessions.values() {
			state.release();
		}
	}

	pub(crate) fn gate(&self, id: SessionId) -> Option<Arc<tokio::sync::Mutex<()>>> {
		self.sessions.get(&id).map(|state| state.gate())
	}

	pub(crate) fn is_attached(&self, id: SessionId) -> bool {
		self.sessions.get(&id).is_some_and(|state| state.is_attached())
	}

	pub(crate) fn cancellation(&self, id: SessionId) -> Option<Cancellation> {
		self.sessions.get(&id).and_then(|state| state.cancellation())
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.sessions.is_empty()
	}

	pub(crate) fn ids(&self) -> Vec<u64> {
		self.sessions.keys().map(|id| id.get().get()).collect()
	}
}

#[cfg(test)]
mod tests {
	use std::time::{Duration, Instant};

	use super::{AttachError, Registry};

	#[test]
	fn mints_then_refuses_a_second_attachment() {
		let mut registry = Registry::default();
		let (attached, created) = registry.attach(0).expect("mint");
		assert!(created);

		let id = attached.state.id;
		assert_eq!(registry.attach(id.get().get()).err(), Some(AttachError::Busy));
	}

	#[test]
	fn reattaches_after_release() {
		let mut registry = Registry::default();
		let (attached, _) = registry.attach(0).expect("mint");
		let id = attached.state.id;

		assert!(registry.release(id).is_some());
		let (_, created) = registry.attach(id.get().get()).expect("reattach");
		assert!(!created);
	}

	#[test]
	fn unknown_ids_are_reported() {
		let mut registry = Registry::default();
		assert_eq!(registry.attach(7).err(), Some(AttachError::Unknown));
	}

	#[test]
	fn release_fires_the_attachment_signal() {
		let mut registry = Registry::default();
		let (attached, _) = registry.attach(0).expect("mint");
		let id = attached.state.id;

		let signal = registry.cancellation(id).expect("attached");
		assert!(!signal.is_cancelled());
		assert!(registry.release(id).is_some());
		assert!(signal.is_cancelled(), "release must fire the signal");
		assert!(!registry.is_attached(id));
	}

	#[test]
	fn a_released_handle_cannot_end_the_next_attachment() {
		let mut registry = Registry::default();
		let (first, _) = registry.attach(0).expect("mint");
		let id = first.state.id;
		registry.release(id);

		let (second, _) = registry.attach(id.get().get()).expect("reattach");
		assert!(
			first.state.release_if_current(first.generation).is_none(),
			"the released generation must not release its successor"
		);
		assert!(registry.is_attached(id));
		assert!(second.state.release_if_current(second.generation).is_some());
	}

	#[test]
	fn sweeps_only_idle_detached_sessions() {
		let mut registry = Registry::default();
		let (attached, _) = registry.attach(0).expect("mint");
		let attached_id = attached.state.id;
		registry.release(attached_id);

		let (stays, _) = registry.attach(0).expect("mint");
		let stays_id = stays.state.id;

		let idle = Duration::from_secs(60);
		assert!(registry.sweep(Instant::now(), idle).is_empty(), "nothing is old enough yet");
		assert_eq!(registry.ids().len(), 2);

		let later = Instant::now() + idle;
		let swept = registry.sweep(later, idle);
		assert_eq!(swept, vec![attached_id]);
		assert!(registry.ids().contains(&stays_id.get().get()), "an attached session is never swept");
	}
}
