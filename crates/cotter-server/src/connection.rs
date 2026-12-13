use std::{cell::RefCell, rc::Rc};

use capnp::capability::FromClientHook;
use cotter_core::SessionId;
use cotter_proto::cotter_capnp::{backplane, session};

use crate::{
	registry::{AttachError, Registry},
	session_handle::SessionHandle,
};

/// The bootstrap capability of one connection, plus the attachments it holds.
///
/// Attachments are recorded with the generation that created them, so that a connection ending
/// releases exactly what it took and nothing else — a session that was detached, revoked, and
/// re-attached by another client in the meantime is left alone.
pub(crate) struct Connection {
	registry: Rc<RefCell<Registry>>,
	app: capnp::capability::Client,
	attached: RefCell<Vec<(SessionId, u64)>>,
}

impl Connection {
	pub(crate) fn new(registry: Rc<RefCell<Registry>>, app: capnp::capability::Client) -> Self {
		Self {
			registry,
			app,
			attached: RefCell::new(Vec::new()),
		}
	}

	/// Releases every attachment this connection still holds, and is called when it ends.
	///
	/// Generation-guarded: an attachment that has already ended, or one that replaced it, is not
	/// this connection's to release.
	pub(crate) fn release_attachments(&self) {
		let registry = self.registry.borrow();
		for (id, generation) in self.attached.borrow().iter() {
			registry.release_if(*id, *generation);
		}
		self.attached.borrow_mut().clear();
	}
}

/// Records an attachment, replacing any earlier generation for the same session.
///
/// This vector only exists as a backstop for connection teardown, so one entry per session is
/// enough: an older generation can no longer release anything, and a client that re-attaches
/// repeatedly must not grow the list one entry per cycle.
fn remember(attached: &mut Vec<(SessionId, u64)>, id: SessionId, generation: u64) {
	attached.retain(|(existing, _)| *existing != id);
	attached.push((id, generation));
}

impl backplane::Server for Connection {
	async fn attach(
		self: Rc<Self>,
		params: backplane::AttachParams,
		mut results: backplane::AttachResults,
	) -> Result<(), capnp::Error> {
		let requested = params.get()?.get_id();

		let (attached, created) = {
			let mut registry = self.registry.borrow_mut();
			registry.attach(requested).map_err(|error| match error {
				AttachError::Unknown => capnp::Error::failed(format!("no session {requested}")),
				AttachError::Busy => {
					capnp::Error::failed(format!("session {requested} already has a client attached"))
				}
				AttachError::Exhausted => capnp::Error::failed("session ids exhausted".to_owned()),
			})?
		};

		remember(&mut self.attached.borrow_mut(), attached.state.id, attached.generation);
		let session: session::Client =
			capnp_rpc::new_client(SessionHandle::new(attached.state, attached.generation));

		let mut results = results.get();
		results.set_created(created);
		results.set_session(session);
		Ok(())
	}

	async fn sessions(
		self: Rc<Self>,
		_params: backplane::SessionsParams,
		mut results: backplane::SessionsResults,
	) -> Result<(), capnp::Error> {
		let ids = self.registry.borrow().ids();
		let mut list = results.get().init_ids(ids.len() as u32);
		for (index, id) in ids.into_iter().enumerate() {
			list.set(index as u32, id);
		}
		Ok(())
	}

	async fn app(
		self: Rc<Self>,
		_params: backplane::AppParams,
		mut results: backplane::AppResults,
	) -> Result<(), capnp::Error> {
		results.get().get_capability().set_as_capability(self.app.clone().into_client_hook());
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use std::num::NonZeroU64;

	use cotter_core::SessionId;

	use super::remember;

	fn session(raw: u64) -> SessionId {
		SessionId::new(NonZeroU64::new(raw).expect("non-zero"))
	}

	#[test]
	fn keeps_only_the_newest_generation_per_session() {
		let first = session(1);
		let other = session(2);
		let mut attached = Vec::new();

		remember(&mut attached, first, 1);
		remember(&mut attached, other, 1);
		remember(&mut attached, first, 2);

		assert_eq!(attached, vec![(other, 1), (first, 2)]);
	}
}
