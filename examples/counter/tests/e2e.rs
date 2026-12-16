//! End-to-end: the counter's application-owned session pattern over real capabilities.

use std::{
	process::Command,
	time::{Duration, Instant},
};

use cotter::{Address, Application, ApplicationConfig, block_on, daemon_log_path, local};
use cotter_example_counter::{ADDRESS_ENV, CounterApp, CounterError, CounterRoot, Session};

fn address(name: &str) -> Address {
	let app = format!("cotter-counter-test-{}-{name}", std::process::id());
	let address = local::default_address(&app).expect("valid app name");
	let _ = std::fs::remove_file(daemon_log_path(&address));
	address
}

fn open_app(address: &Address) -> Application<CounterApp> {
	let config = ApplicationConfig::new()
		.address(address.clone())
		.executable(env!("CARGO_BIN_EXE_counter"))
		.start_timeout(Duration::from_secs(10));
	Application::with_config(config)
}

fn wait_for_exit(address: &Address, timeout: Duration) -> bool {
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

fn attach_when_free(
	app: &Application<CounterApp>,
	id: u64,
) -> cotter::rpc::Cap<cotter_example_counter::SessionClient> {
	let deadline = Instant::now() + Duration::from_secs(2);
	loop {
		match block_on(app.attach(id, false)) {
			Ok(session) => return session,
			Err(CounterError::Busy(_)) if Instant::now() < deadline => {
				std::thread::sleep(Duration::from_millis(10));
			}
			Err(error) => panic!("attach failed: {error:?}"),
		}
	}
}

#[test]
fn a_session_capability_persists_across_one_shot_invocations() {
	let address = address("persist");
	let app = open_app(&address);

	let session = block_on(app.create()).expect("create");
	let client = session.client().expect("remote session");
	let id = block_on(client.id()).expect("id");
	assert_eq!(id, 1);
	assert_eq!(block_on(client.bump(2)).expect("bump"), 2);
	assert_eq!(block_on(client.bump(3)).expect("bump"), 5);
	assert_eq!(block_on(client.value()).expect("value"), 5);
	drop(session);

	// The tracked keepalive task holds the daemon open after the first client goes away.
	let other = open_app(&address);
	let session = attach_when_free(&other, id);
	let client = session.client().expect("remote session");
	assert_eq!(block_on(client.value()).expect("value"), 5);
	drop(session);

	block_on(other.stop()).expect("stop");
	drop(app);
	drop(other);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn takeover_replaces_the_generation_and_stale_handles_are_refused() {
	let address = address("takeover");
	let app = open_app(&address);

	let first = block_on(app.create()).expect("create");
	let first_client = first.client().expect("remote session");
	let id = block_on(first_client.id()).expect("id");
	assert_eq!(block_on(first_client.bump(1)).expect("bump"), 1);

	assert!(matches!(
		block_on(app.attach(id, false)),
		Err(CounterError::Busy(busy)) if busy == id
	));

	let second = block_on(app.attach(id, true)).expect("takeover");
	let second_client = second.client().expect("remote session");
	assert_eq!(block_on(first_client.bump(1)), Err(CounterError::Stale(id)));
	assert_eq!(block_on(second_client.bump(2)).expect("bump"), 3);

	// Dropping the displaced capability must not detach its successor.
	drop(first);
	assert_eq!(block_on(second_client.value()).expect("value"), 3);

	drop(second);
	block_on(app.stop()).expect("stop");
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn detach_releases_the_attachment_and_sweep_forgets_idle_sessions() {
	let address = address("sweep");
	let app = open_app(&address);

	let session = block_on(app.create()).expect("create");
	let client = session.client().expect("remote session");
	let id = block_on(client.id()).expect("id");
	assert_eq!(block_on(client.bump(4)).expect("bump"), 4);

	block_on(client.detach()).expect("detach");
	assert_eq!(block_on(client.value()), Err(CounterError::Detached(id)));

	// A detached session can be attached again; the old capability becomes stale.
	let next = block_on(app.attach(id, false)).expect("reattach detached");
	let next_client = next.client().expect("remote session");
	assert_eq!(block_on(client.bump(1)), Err(CounterError::Stale(id)));
	assert_eq!(block_on(next_client.value()).expect("value"), 4);

	drop(session);
	drop(next);
	assert_eq!(block_on(app.sweep(60_000)).expect("sweep"), 0);
	std::thread::sleep(Duration::from_millis(20));
	assert_eq!(block_on(app.sweep(0)).expect("sweep"), 1);
	assert!(block_on(app.list()).expect("list").is_empty());
	assert!(matches!(
		block_on(app.attach(id, false)),
		Err(CounterError::UnknownSession(missing)) if missing == id
	));

	block_on(app.stop()).expect("stop");
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn the_cli_stop_is_a_noop_without_a_daemon() {
	let address = address("stopnone");
	let output = Command::new(env!("CARGO_BIN_EXE_counter"))
		.env(ADDRESS_ENV, address.to_string())
		.arg("stop")
		.output()
		.expect("run counter");
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "stopped");
	assert!(!daemon_log_path(&address).exists(), "stop must not spawn a daemon");
}

#[test]
fn the_cli_drives_sessions_through_one_daemon_and_stops_it() {
	let address = address("cli");
	let run = |args: &[&str]| {
		Command::new(env!("CARGO_BIN_EXE_counter"))
			.env(ADDRESS_ENV, address.to_string())
			.args(args)
			.output()
			.expect("run counter")
	};

	for args in [
		&["bump"][..],
		&["bump", "not-a-number"][..],
		&["value"][..],
		&["detach"][..],
		&["attach", "extra"][..],
	] {
		let output = run(args);
		assert!(!output.status.success(), "invalid args should fail: {args:?}");
		assert!(!output.stderr.is_empty(), "clap should explain the error: {args:?}");
	}

	let output = run(&["list"]);
	assert!(output.status.success(), "{output:?}");
	assert!(output.stdout.is_empty(), "invalid arguments must not create sessions");

	let output = run(&["attach"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "session 1");

	let output = run(&["bump", "1", "--by", "2"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "session 1: 2");

	let output = run(&["bump", "1", "--by", "3"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "session 1: 5");

	let output = run(&["value", "1"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "session 1: 5");

	let output = run(&["detach", "1"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "detached 1");

	let output = run(&["sweep", "--idle-ms", "0"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "swept 1");

	let output = run(&["stop"]);
	assert!(output.status.success(), "{output:?}");
	assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "stopped");
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}
