use std::{cell::RefCell, collections::HashMap, num::NonZeroU64, rc::Rc};

use cotter::SessionId;
use cotter::capnp_rpc::new_client;
use cotter::server::Sessions;

use crate::counter_capnp;

/// The application's capability, built once per server and handed to every client.
///
/// It owns the counters; cotter owns the session registry it consults.
pub struct CounterApp {
	sessions: Sessions,
	counters: Rc<RefCell<HashMap<u64, u64>>>,
}

impl CounterApp {
	pub fn new(sessions: Sessions) -> Self {
		Self {
			sessions,
			counters: Rc::new(RefCell::new(HashMap::new())),
		}
	}

	/// The factory a `cotter_server::Server` calls to obtain the application's root capability.
	pub fn capability(sessions: Sessions) -> cotter::capnp::capability::Client {
		let client: counter_capnp::app::Client = new_client(Self::new(sessions));
		client.client
	}
}

fn session(raw: u64) -> Result<SessionId, cotter::capnp::Error> {
	let raw = NonZeroU64::new(raw)
		.ok_or_else(|| cotter::capnp::Error::failed("0 is not a session id".to_owned()))?;
	Ok(SessionId::new(raw))
}

impl counter_capnp::app::Server for CounterApp {
	async fn bump(
		self: Rc<Self>,
		params: counter_capnp::app::BumpParams,
		mut results: counter_capnp::app::BumpResults,
	) -> Result<(), cotter::capnp::Error> {
		let params = params.get()?;
		let raw = params.get_session_id();
		let by = u64::from(params.get_by());
		let session = session(raw)?;

		// One handler per session at a time, detached from the call that started it: the
		// framework's dispatch helper, used the way an application would use it. An unknown
		// session id fails here, because cotter is the authority on which sessions exist.
		let counters = Rc::clone(&self.counters);
		let value = self
			.sessions
			.exclusive(session, async move {
				let mut counters = counters.borrow_mut();
				let value = counters.entry(raw).or_insert(0);
				*value += by;
				*value
			})
			.await
			.map_err(|error| cotter::capnp::Error::failed(error.to_string()))?;

		results.get().set_value(value);
		Ok(())
	}

	async fn value(
		self: Rc<Self>,
		params: counter_capnp::app::ValueParams,
		mut results: counter_capnp::app::ValueResults,
	) -> Result<(), cotter::capnp::Error> {
		let params = params.get()?;
		let raw = params.get_session_id();
		let session = session(raw)?;

		let counters = Rc::clone(&self.counters);
		let value = self
			.sessions
			.exclusive(session, async move { counters.borrow().get(&raw).copied().unwrap_or(0) })
			.await
			.map_err(|error| cotter::capnp::Error::failed(error.to_string()))?;

		results.get().set_value(value);
		Ok(())
	}
}
