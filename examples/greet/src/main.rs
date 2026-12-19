use std::process::ExitCode;

use cotter::Application;
use cotter_example_greet::GreetApp;

#[cotter::main]
async fn main() -> ExitCode {
	GreetApp::run().await
}
