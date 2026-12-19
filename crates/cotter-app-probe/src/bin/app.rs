use std::process::ExitCode;

use cotter::Application;
use cotter_app_probe::ProbeApp;

#[cotter::main]
async fn main() -> ExitCode {
	ProbeApp::run().await
}
