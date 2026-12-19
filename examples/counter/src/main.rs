use std::process::ExitCode;

use cotter::Application;
use cotter_example_counter::CounterApp;

#[cotter::main]
async fn main() -> ExitCode {
	CounterApp::run().await
}
