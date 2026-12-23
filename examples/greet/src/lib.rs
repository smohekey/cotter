//! The `greet` example: the smallest useful cotter application.
//!
//! One root trait, one lifecycle implementation, one binary. The first invocation starts the
//! daemon, completes one call, and leaves nothing running behind.

use cotter::rpc::{Fault, rpc};
use cotter::{Application, ApplicationServer, ServerInitContext};

#[derive(Debug, PartialEq, Eq, cotter::rpc::Error)]
pub enum GreetError {
	EmptyName,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[rpc]
pub trait Greet {
	async fn greet(&self, name: String) -> Result<String, GreetError>;
}

pub struct GreetApp;

impl Greet for GreetApp {
	async fn greet(&self, name: String) -> Result<String, GreetError> {
		if name.trim().is_empty() {
			return Err(GreetError::EmptyName);
		}
		Ok(format!("Hello, {name}!"))
	}
}

#[cotter::application(rpc = crate::Greet)]
impl Application for GreetApp {
	type Error = GreetError;
}
mod client;

impl ApplicationServer for GreetApp {
	type MainState = ();

	fn init(_: &mut ServerInitContext) -> Result<(Self, ()), Self::Error> {
		Ok((Self, ()))
	}
}
