//! The `counter` example: an application-owned session pattern on cotter capabilities.
//!
//! cotter has no session concept of its own. This application builds one from ordinary
//! capabilities: a root `create` mints a session capability, `attach` returns an existing one,
//! an id map holds the counters and attachment generations, takeover is release-then-attach,
//! dropping the capability (or calling `detach`) ends the attachment, and a tracked keepalive
//! task holds the daemon open between one-shot CLI invocations.
//!
//! The `counter` binary honors an optional `COTTER_COUNTER_ADDRESS` environment variable so the
//! demo can be pointed at an isolated endpoint (the CLI tests use it); otherwise it uses the
//! default address derived from the package name.

use std::{
	collections::HashMap,
	sync::{
		Arc, Mutex,
		atomic::{AtomicU64, Ordering},
	},
	time::{Duration, Instant},
};

use cotter::rpc::{Cap, Fault, Object, rpc};
use cotter::{Application, ApplicationServer, ServerInitContext};

/// The optional environment variable that overrides the counter example's address.
pub const ADDRESS_ENV: &str = "COTTER_COUNTER_ADDRESS";

#[derive(Debug, PartialEq, Eq, cotter::rpc::Error)]
pub enum CounterError {
	UnknownSession(u64),
	Busy(u64),
	Stale(u64),
	Detached(u64),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
pub trait CounterRoot {
	/// Creates a new session with a fresh counter and returns its session capability.
	async fn create(&self) -> Result<Cap<SessionClient>, CounterError>;

	/// Attaches to an existing session. `takeover` displaces the current attachment, while
	/// `false` refuses when one is already attached.
	async fn attach(&self, session: u64, takeover: bool) -> Result<Cap<SessionClient>, CounterError>;

	/// Removes detached sessions idle for at least `idle_millis`; returns the number removed.
	async fn sweep(&self, idle_millis: u64) -> Result<u64, CounterError>;

	/// Lists the known session ids in ascending order.
	async fn list(&self) -> Result<Vec<u64>, CounterError>;

	/// Asks the daemon to stop after draining this call.
	async fn stop(&self) -> Result<(), CounterError>;
}

#[rpc]
pub trait Session {
	async fn id(&self) -> Result<u64, CounterError>;
	async fn bump(&self, by: u64) -> Result<u64, CounterError>;
	async fn value(&self) -> Result<u64, CounterError>;
	async fn detach(&self) -> Result<(), CounterError>;
}

struct SessionState {
	counter: u64,
	generation: u64,
	attached: bool,
	detached_at: Option<Instant>,
}

struct CounterState {
	sessions: Mutex<HashMap<u64, SessionState>>,
	next_id: AtomicU64,
}

impl CounterState {
	fn new() -> Self {
		Self {
			sessions: Mutex::new(HashMap::new()),
			next_id: AtomicU64::new(0),
		}
	}
}

pub struct CounterApp {
	state: Arc<CounterState>,
	context: cotter::ServerContext,
}

struct SessionHandle {
	state: Arc<CounterState>,
	id: u64,
	generation: u64,
}

impl SessionHandle {
	fn with_current<T>(
		&self,
		action: impl FnOnce(&mut SessionState) -> Result<T, CounterError>,
	) -> Result<T, CounterError> {
		let mut sessions = self.state.sessions.lock().unwrap();
		let Some(state) = sessions.get_mut(&self.id) else {
			return Err(CounterError::UnknownSession(self.id));
		};
		if state.generation != self.generation {
			return Err(CounterError::Stale(self.id));
		}
		if !state.attached {
			return Err(CounterError::Detached(self.id));
		}
		action(state)
	}
}

impl Session for SessionHandle {
	async fn id(&self) -> Result<u64, CounterError> {
		Ok(self.id)
	}

	async fn bump(&self, by: u64) -> Result<u64, CounterError> {
		self.with_current(|state| {
			state.counter = state.counter.saturating_add(by);
			Ok(state.counter)
		})
	}

	async fn value(&self) -> Result<u64, CounterError> {
		self.with_current(|state| Ok(state.counter))
	}

	async fn detach(&self) -> Result<(), CounterError> {
		let mut sessions = self.state.sessions.lock().unwrap();
		let Some(state) = sessions.get_mut(&self.id) else {
			return Err(CounterError::UnknownSession(self.id));
		};
		if state.generation != self.generation {
			return Err(CounterError::Stale(self.id));
		}
		if state.attached {
			state.attached = false;
			state.detached_at = Some(Instant::now());
		}
		Ok(())
	}
}

impl Drop for SessionHandle {
	fn drop(&mut self) {
		let Ok(mut sessions) = self.state.sessions.lock() else {
			return;
		};
		let Some(state) = sessions.get_mut(&self.id) else {
			return;
		};
		if state.generation == self.generation && state.attached {
			state.attached = false;
			state.detached_at = Some(Instant::now());
		}
	}
}

impl CounterApp {
	fn session_capability(&self, id: u64, generation: u64) -> Cap<SessionClient> {
		let handle = SessionHandle {
			state: self.state.clone(),
			id,
			generation,
		};
		Cap::local(Arc::new(Object::new().implements_session(handle)))
	}
}

impl CounterRoot for CounterApp {
	async fn create(&self) -> Result<Cap<SessionClient>, CounterError> {
		let id = self.state.next_id.fetch_add(1, Ordering::SeqCst) + 1;
		let mut sessions = self.state.sessions.lock().unwrap();
		sessions.insert(
			id,
			SessionState {
				counter: 0,
				generation: 1,
				attached: true,
				detached_at: None,
			},
		);
		Ok(self.session_capability(id, 1))
	}

	async fn attach(&self, session: u64, takeover: bool) -> Result<Cap<SessionClient>, CounterError> {
		let generation = {
			let mut sessions = self.state.sessions.lock().unwrap();
			let Some(state) = sessions.get_mut(&session) else {
				return Err(CounterError::UnknownSession(session));
			};
			if state.attached && !takeover {
				return Err(CounterError::Busy(session));
			}
			state.generation += 1;
			state.attached = true;
			state.detached_at = None;
			state.generation
		};
		Ok(self.session_capability(session, generation))
	}

	async fn sweep(&self, idle_millis: u64) -> Result<u64, CounterError> {
		let idle = Duration::from_millis(idle_millis);
		let mut sessions = self.state.sessions.lock().unwrap();
		let before = sessions.len();
		sessions
			.retain(|_, state| !state.detached_at.is_some_and(|detached| detached.elapsed() >= idle));
		Ok((before - sessions.len()) as u64)
	}

	async fn list(&self) -> Result<Vec<u64>, CounterError> {
		let sessions = self.state.sessions.lock().unwrap();
		let mut ids: Vec<u64> = sessions.keys().copied().collect();
		ids.sort_unstable();
		Ok(ids)
	}

	async fn stop(&self) -> Result<(), CounterError> {
		self.context.shutdown();
		Ok(())
	}
}

#[cotter::application(rpc = crate::CounterRoot)]
impl Application for CounterApp {
	type Error = CounterError;

	fn config() -> cotter::ApplicationConfig {
		client::config()
	}
}
mod client;

impl ApplicationServer for CounterApp {
	type MainState = ();

	fn init(ctx: &mut ServerInitContext) -> Result<(Self, ()), Self::Error> {
		let server = ctx.server().clone();
		let cancellation = server.cancellation_token().clone();
		// Tracked work keeps the counters alive between invocations.
		ctx.spawn(move || async move {
			cancellation.cancelled().await;
		});
		Ok((
			Self {
				state: Arc::new(CounterState::new()),
				context: server,
			},
			(),
		))
	}
}
