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

	#[cfg(unix)]
	use std::sync::atomic::{AtomicBool, Ordering};

	#[cfg(unix)]
	static TERMINATION_SEEN: AtomicBool = AtomicBool::new(false);

	#[cfg(unix)]
	extern "C" fn record_termination(_: libc::c_int) {
		TERMINATION_SEEN.store(true, Ordering::Relaxed);
	}

	#[cotter::main]
	pub async fn main() -> ExitCode {
		#[cfg(unix)]
		let custom_terminate = std::env::var_os("COTTER_PROBE_CUSTOM_TERMINATE").is_some();
		#[cfg(unix)]
		if custom_terminate {
			// SAFETY: the handler only sets a lock-free flag and has the C ABI.
			let previous = unsafe {
				libc::signal(libc::SIGTERM, record_termination as *const () as libc::sighandler_t)
			};
			assert_ne!(previous, libc::SIG_ERR);
		}
		if std::env::var_os("COTTER_PROBE_CANCEL_DAEMON_ENTRY").is_some() {
			let mut daemon = Box::pin(ProbeApp::run());
			tokio::select! {
				result = &mut daemon => panic!("the daemon entry returned before cancellation: {result:?}"),
				() = await_instruction() => {}
			}
			drop(daemon);
			// Keep the process alive while the test checks whether the worker shut down on its own.
			await_instruction().await;
			#[cfg(unix)]
			if custom_terminate {
				assert!(!TERMINATION_SEEN.load(Ordering::Relaxed));
				// SAFETY: raise delivers this valid signal to the current thread.
				assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
				assert!(TERMINATION_SEEN.load(Ordering::Relaxed), "SIGTERM handler was restored");
			}
			return ExitCode::SUCCESS;
		}
		#[cfg(unix)]
		if std::env::var_os("COTTER_PROBE_KEEP_RUNNING_AFTER_DAEMON").is_some() {
			// SAFETY: give SIGINT a known initial disposition for the test.
			assert_ne!(unsafe { libc::signal(libc::SIGINT, libc::SIG_DFL) }, libc::SIG_ERR);
			let result = ProbeApp::run().await;
			assert_eq!(result, ExitCode::SUCCESS);
			println!("cotter-app-probe daemon entry returned");
			await_instruction().await;
			return result;
		}
		ProbeApp::run().await
	}

	async fn await_instruction() {
		use std::io::Read as _;

		tokio::task::spawn_blocking(|| std::io::stdin().read_exact(&mut [0]))
			.await
			.expect("the test instruction reader did not panic")
			.expect("test instruction");
	}
}
