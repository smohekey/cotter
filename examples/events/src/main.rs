use std::process::ExitCode;

use cotter::Application;
use cotter_example_events::EventsApp;

#[cotter::main]
async fn main() -> ExitCode {
	EventsApp::run().await
}
