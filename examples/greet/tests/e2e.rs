//! End-to-end: the greet binary starts a daemon, answers one call, and leaves nothing behind.

use std::{
	process::Command,
	time::{Duration, Instant},
};

use cotter::{ApplicationRpc as _, block_on, local};
use cotter_example_greet::GreetApp;

fn wait_for_exit(address: &cotter::Address, timeout: Duration) -> bool {
	let deadline = Instant::now() + timeout;
	loop {
		if block_on(local::connect(address)).is_err() {
			return true;
		}
		if Instant::now() >= deadline {
			return false;
		}
		std::thread::sleep(Duration::from_millis(25));
	}
}

#[test]
fn a_one_shot_invocation_greets_and_leaves_no_daemon() {
	#[cfg(unix)]
	let runtime = {
		use std::{fs, os::unix::fs::PermissionsExt as _};

		let runtime = tempfile::tempdir_in("/tmp").expect("test runtime directory");
		fs::set_permissions(runtime.path(), fs::Permissions::from_mode(0o700))
			.expect("private runtime directory");
		let endpoint = runtime.path().join(GreetApp::name());
		fs::create_dir(&endpoint).expect("test endpoint directory");
		fs::set_permissions(endpoint, fs::Permissions::from_mode(0o700))
			.expect("private endpoint directory");
		runtime
	};
	#[cfg(unix)]
	let address = cotter::Address::unix_socket(
		runtime
			.path()
			.canonicalize()
			.expect("canonical runtime directory")
			.join(GreetApp::name())
			.join("daemon.sock"),
	)
	.expect("valid address");
	#[cfg(windows)]
	let address = local::default_address(GreetApp::name()).expect("valid address");
	let _ = std::fs::remove_file(cotter::daemon_log_path(&address));

	let run = |name: &str| {
		let mut command = Command::new(env!("CARGO_BIN_EXE_greet"));
		#[cfg(unix)]
		command.env("XDG_RUNTIME_DIR", runtime.path());
		command.arg(name).output().expect("run greet")
	};

	let output = run("cotter");
	assert!(output.status.success(), "greet failed: {output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "Hello, cotter!");
	#[cfg(unix)]
	assert!(cotter::daemon_log_path(&address).is_file(), "greet used the inferred test endpoint");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");

	let output = run("");
	assert!(!output.status.success(), "an empty name should be refused");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the second daemon did not exit");
}
