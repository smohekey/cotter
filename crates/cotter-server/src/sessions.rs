use std::{cell::RefCell, future::Future, rc::Rc, sync::Arc};

use cotter_core::SessionId;
use cotter_proto::cotter_capnp::DetachReason;
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
	cancellation::Cancellation, dispatch::spawn_detached, notice::notify, registry::Registry,
};

/// Why an exclusive handler could not run.
#[derive(Debug, thiserror::Error)]
pub enum ExclusiveError {
	/// No session has that id, so there is no turn to take.
	#[error("no session with that id")]
	UnknownSession,
	/// The handler panicked. cotter does not resume a panicked handler.
	#[error("the handler panicked")]
	Panicked,
}

/// Embedding code's handle to the server's sessions.
///
/// Handed to the application's capability builder, so an application can do to an attachment what
/// the framework will not do on its own: end it. Takeover is therefore release-then-attach, and the
/// application decides when that is acceptable.
///
/// Deliberately **not** a wire method: a `kill(id)` on the backplane would let any client end any
/// session. Only code running inside the server holds this.
///
/// Everything here runs on the server's thread, which is where application handlers run too, so
/// the handle is deliberately not `Send`.
#[derive(Clone)]
pub struct Sessions(Rc<RefCell<Registry>>);

impl Sessions {
	pub(crate) fn new(registry: Rc<RefCell<Registry>>) -> Self {
		Self(registry)
	}

	/// Every session the server holds, attached or not.
	pub fn ids(&self) -> Vec<SessionId> {
		self
			.0
			.borrow()
			.ids()
			.into_iter()
			.filter_map(|raw| std::num::NonZeroU64::new(raw).map(SessionId::new))
			.collect()
	}

	/// Whether a client currently holds the session.
	pub fn is_attached(&self, id: SessionId) -> bool {
		self.0.borrow().is_attached(id)
	}

	/// The live attachment's cancellation signal, if there is one.
	///
	/// A handler that knows which session it is serving can hold this and stop work when the
	/// attachment ends, instead of discovering it on the next call.
	pub fn cancellation(&self, id: SessionId) -> Option<Cancellation> {
		self.0.borrow().cancellation(id)
	}

	/// Ends the session's attachment, if any, firing its cancellation signal and telling the
	/// displaced client's lifecycle sinks that it was revoked.
	///
	/// Returns whether there was an attachment to end. The displaced client's session capability
	/// keeps working only in the sense that it can learn it is stale: its generation no longer
	/// matches, so it can neither end nor interfere with the next attachment.
	pub async fn release(&self, id: SessionId) -> bool {
		let sinks = match self.0.borrow().release(id) {
			Some(sinks) => sinks,
			None => return false,
		};

		for sink in sinks {
			notify(sink, DetachReason::Revoked).await;
		}
		true
	}

	/// Takes the session's turn, waiting for any handler already holding it.
	///
	/// A guard rather than a lock call, so a handler can hold it across `await` points without the
	/// caller needing to know where the session lives.
	pub async fn turn(&self, id: SessionId) -> Option<OwnedMutexGuard<()>> {
		let gate = self.gate(id)?;
		Some(gate.lock_owned().await)
	}

	/// Runs `handler` as the session's only handler, detached from the call that started it.
	///
	/// Three properties at once, none of which cotter can impose on a handler it does not wrap:
	///
	/// - **exclusive**: the turn is taken inside the spawned task, so handlers for one session
	///   cannot interleave;
	/// - **detached**: dropping the call leaves the work running, so a client dying mid-request
	///   cannot tear application state in half;
	/// - **serialised across detach**: because the turn lives in the spawned task rather than in
	///   the caller, a dropped call does not release it early.
	pub async fn exclusive<F, T>(&self, id: SessionId, handler: F) -> Result<T, ExclusiveError>
	where
		F: Future<Output = T> + 'static,
		T: 'static,
	{
		let gate = self.gate(id).ok_or(ExclusiveError::UnknownSession)?;

		let joined = spawn_detached(async move {
			let _turn = gate.lock_owned().await;
			handler.await
		});

		joined.await.map_err(|_| ExclusiveError::Panicked)
	}

	fn gate(&self, id: SessionId) -> Option<Arc<Mutex<()>>> {
		self.0.borrow().gate(id)
	}
}

#[cfg(test)]
mod tests {
	use std::{cell::RefCell, rc::Rc};

	use super::{ExclusiveError, Sessions};
	use crate::registry::Registry;

	#[test]
	fn handlers_for_one_session_do_not_interleave() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		local.block_on(&runtime, async {
			let registry = Rc::new(RefCell::new(Registry::default()));
			let sessions = Sessions::new(Rc::clone(&registry));
			let (attached, _) = registry.borrow_mut().attach(0).expect("mint");
			let id = attached.state.id;
			drop(attached);

			let log = Rc::new(RefCell::new(Vec::new()));

			let first = {
				let sessions = sessions.clone();
				let log = Rc::clone(&log);
				tokio::task::spawn_local(async move {
					sessions
						.exclusive(id, async move {
							log.borrow_mut().push(1);
							// Two yields are enough for a second handler to slip in if the turn
							// were not held.
							tokio::task::yield_now().await;
							tokio::task::yield_now().await;
							log.borrow_mut().push(2);
						})
						.await
				})
			};

			let second = {
				let sessions = sessions.clone();
				let log = Rc::clone(&log);
				tokio::task::spawn_local(async move {
					sessions
						.exclusive(id, async move {
							log.borrow_mut().push(3);
						})
						.await
				})
			};

			first.await.expect("join").expect("first");
			second.await.expect("join").expect("second");

			assert_eq!(*log.borrow(), vec![1, 2, 3], "the second handler must wait");
		});
	}

	#[test]
	fn release_tells_the_displaced_client() {
		use std::cell::RefCell;

		use cotter_proto::cotter_capnp::{DetachReason, lifecycle_sink};

		struct Sink {
			seen: Rc<RefCell<Vec<DetachReason>>>,
		}

		impl lifecycle_sink::Server for Sink {
			async fn detached(
				self: Rc<Self>,
				params: lifecycle_sink::DetachedParams,
				_results: lifecycle_sink::DetachedResults,
			) -> Result<(), capnp::Error> {
				self.seen.borrow_mut().push(params.get()?.get_reason()?);
				Ok(())
			}
		}

		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		local.block_on(&runtime, async {
			let registry = Rc::new(RefCell::new(Registry::default()));
			let sessions = Sessions::new(Rc::clone(&registry));
			let (attached, _) = registry.borrow_mut().attach(0).expect("mint");
			let id = attached.state.id;

			let seen = Rc::new(RefCell::new(Vec::new()));
			let sink: lifecycle_sink::Client = capnp_rpc::new_client(Sink {
				seen: Rc::clone(&seen),
			});
			attached.state.add_sink(sink);

			assert!(sessions.release(id).await, "release should report an attachment");
			assert_eq!(*seen.borrow(), vec![DetachReason::Revoked]);
		});
	}

	#[test]
	fn an_unknown_session_has_no_turn() {
		let runtime =
			tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
		let local = tokio::task::LocalSet::new();

		local.block_on(&runtime, async {
			let registry = Rc::new(RefCell::new(Registry::default()));
			let sessions = Sessions::new(registry);
			let id = cotter_core::SessionId::new(std::num::NonZeroU64::new(9).expect("non-zero"));

			let error = sessions.exclusive(id, async {}).await.expect_err("no such session");
			assert!(matches!(error, ExclusiveError::UnknownSession));
		});
	}
}
