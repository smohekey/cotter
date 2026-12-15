//! End-to-end: the greet binary starts a daemon, answers one call, and leaves nothing behind.

use std::{
	process::Command,
	time::{Duration, Instant},
};

use cotter::{block_on, local};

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
	let address = local::default_address("cotter-example-greet").expect("valid address");
	let _ = std::fs::remove_file(cotter::daemon_log_path(&address));

	let output = Command::new(env!("CARGO_BIN_EXE_greet")).arg("cotter").output().expect("run greet");
	assert!(output.status.success(), "greet failed: {output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "Hello, cotter!");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");

	let output = Command::new(env!("CARGO_BIN_EXE_greet")).arg("").output().expect("run greet");
	assert!(!output.status.success(), "an empty name should be refused");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the second daemon did not exit");
}
