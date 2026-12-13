use std::rc::Rc;

use cotter_proto::cotter_capnp::session;

use crate::registry::SessionState;

/// One attachment's handle on a session.
///
/// A fresh handle is minted per attach. Its lifecycle sinks are registered on the session state
/// rather than here, so a revoke or a shutdown can still reach them; they are cleared when the
/// attachment begins and when it ends. The handle remembers the generation it was minted for, so a
/// client whose attachment was revoked cannot end the one that replaced it.
pub(crate) struct SessionHandle {
	state: Rc<SessionState>,
	generation: u64,
}

impl SessionHandle {
	pub(crate) fn new(state: Rc<SessionState>, generation: u64) -> Self {
		Self {
			state,
			generation,
		}
	}
}

impl Drop for SessionHandle {
	fn drop(&mut self) {
		// `capnp-rpc` reports a client dropping a capability, so this is exactly where an
		// attachment ends when its holder goes away.
		self.state.release_if_current(self.generation);
	}
}

impl session::Server for SessionHandle {
	async fn id(
		self: Rc<Self>,
		_params: session::IdParams,
		mut results: session::IdResults,
	) -> Result<(), capnp::Error> {
		results.get().set_id(self.state.id.get().get());
		Ok(())
	}

	async fn detach(
		self: Rc<Self>,
		_params: session::DetachParams,
		_results: session::DetachResults,
	) -> Result<(), capnp::Error> {
		// The client asked, so its own sinks have nothing to learn.
		if self.state.release_if_current(self.generation).is_none() {
			return Err(capnp::Error::failed("this attachment has ended".to_owned()));
		}
		Ok(())
	}

	async fn watch(
		self: Rc<Self>,
		params: session::WatchParams,
		_results: session::WatchResults,
	) -> Result<(), capnp::Error> {
		let sink = params.get()?.get_sink()?;
		self.state.add_sink(sink);
		Ok(())
	}
}
