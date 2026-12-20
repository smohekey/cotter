use std::process::ExitCode;

use cotter::Application;
use cotter_app_probe::ProbeApp;

fn main() -> ExitCode {
	if std::env::var_os("COTTER_PROBE_SINGLE_BLOCKING_THREAD").is_some() {
		let runtime = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.max_blocking_threads(1)
			.build()
			.expect("probe runtime");
		let result = runtime.block_on(ProbeApp::run());
		runtime.shutdown_background();
		return result;
	}
	entry::main()
}

mod entry {
	use super::*;

	#[cotter::main]
	pub async fn main() -> ExitCode {
		ProbeApp::run().await
	}
}
