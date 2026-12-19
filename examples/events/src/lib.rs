//! The `events` example: a typed server-to-client stream.
//!
//! One `#[cotter(stream)]` method emits a reliable stream of events and ends cleanly; a second emits the
//! same events and ends with a terminal application error. The first also returns a startup error
//! when asked for zero events.

use cotter::rpc::{Codec, Fault, Stream, StreamMode, rpc};
use cotter::{Application, ApplicationServer, ServerInitContext};

/// Optional endpoint override used to isolate the example's e2e tests.
pub const ADDRESS_ENV: &str = "COTTER_EVENTS_ADDRESS";

#[derive(Codec, Clone, Debug, PartialEq, Eq)]
pub struct Event {
	pub seq: u32,
	pub message: String,
}

#[derive(Debug, PartialEq, Eq, cotter::rpc::Error)]
pub enum EventsError {
	Empty,
	Stopped,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
pub trait Events {
	/// Stream `count` events, then end cleanly. `count == 0` fails before opening a stream.
	#[cotter(stream)]
	async fn watch(&self, count: u32) -> Result<Stream<Event, EventsError>, EventsError>;

	/// Stream `count` events, then end with a terminal application error.
	#[cotter(stream)]
	async fn fail(&self, count: u32) -> Result<Stream<Event, EventsError>, EventsError>;
}

pub struct EventsApp;

impl EventsApp {
	fn event(seq: u32) -> Event {
		Event {
			seq,
			message: format!("tick {seq}"),
		}
	}
}

impl Events for EventsApp {
	async fn watch(&self, count: u32) -> Result<Stream<Event, EventsError>, EventsError> {
		if count == 0 {
			return Err(EventsError::Empty);
		}
		Ok(Stream::spawn(StreamMode::reliable(4), move |tx| async move {
			for seq in 1..=count {
				tx.send(EventsApp::event(seq)).await.map_err(|_| EventsError::Stopped)?;
			}
			Ok(())
		}))
	}

	async fn fail(&self, count: u32) -> Result<Stream<Event, EventsError>, EventsError> {
		Ok(Stream::spawn(StreamMode::reliable(4), move |tx| async move {
			for seq in 1..=count {
				tx.send(EventsApp::event(seq)).await.map_err(|_| EventsError::Stopped)?;
			}
			Err(EventsError::Stopped)
		}))
	}
}

#[cotter::application(rpc = crate::Events)]
impl Application for EventsApp {
	type Error = EventsError;

	fn config() -> cotter::ApplicationConfig {
		client::config()
	}
}
mod client;

impl ApplicationServer for EventsApp {
	type MainState = ();

	fn init(ctx: &mut ServerInitContext) -> Result<(Self, ()), Self::Error> {
		let _ = ctx;
		Ok((Self, ()))
	}
}
