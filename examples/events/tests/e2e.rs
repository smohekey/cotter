//! End-to-end: the events binary streams events, ends cleanly, and surfaces terminal errors.

use std::{
	process::Command,
	time::{Duration, Instant},
};

use cotter::{block_on, local};
use cotter_example_events::ADDRESS_ENV;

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

fn address(name: &str) -> cotter::Address {
	let app = format!("cotter-example-events-{}-{name}", std::process::id());
	let address = local::default_address(&app).expect("valid address");
	let _ = std::fs::remove_file(cotter::daemon_log_path(&address));
	address
}

#[test]
fn a_stream_watch_prints_events_and_leaves_no_daemon() {
	let address = address("watch");
	let output = Command::new(env!("CARGO_BIN_EXE_events"))
		.env(ADDRESS_ENV, address.to_string())
		.args(["watch", "3"])
		.output()
		.expect("run events");
	assert!(output.status.success(), "events failed: {output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "1: tick 1\n2: tick 2\n3: tick 3");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");
}

#[test]
fn a_startup_error_is_reported() {
	let address = address("startup");
	let output = Command::new(env!("CARGO_BIN_EXE_events"))
		.env(ADDRESS_ENV, address.to_string())
		.args(["watch", "0"])
		.output()
		.expect("run events");
	assert!(!output.status.success(), "watch 0 should fail");
	assert!(String::from_utf8_lossy(&output.stderr).contains("Empty"), "{output:?}");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");
}

#[test]
fn a_terminal_stream_error_is_reported() {
	let address = address("terminal");
	let output = Command::new(env!("CARGO_BIN_EXE_events"))
		.env(ADDRESS_ENV, address.to_string())
		.args(["fail", "2"])
		.output()
		.expect("run events");
	assert!(!output.status.success(), "fail should exit nonzero");
	let stdout = String::from_utf8_lossy(&output.stdout);
	assert!(stdout.contains("1: tick 1"), "{output:?}");
	assert!(stdout.contains("2: tick 2"), "{output:?}");
	assert!(String::from_utf8_lossy(&output.stderr).contains("Stopped"), "{output:?}");
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");
}
