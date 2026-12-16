//! Process-level tests for the application face: autostart, lifetime, reconnect, and shutdown.

use std::{
	sync::Arc,
	time::{Duration, Instant},
};

use cotter::{
	Address, Application, ApplicationConfig, SpawnPolicy, block_on, daemon_log_path, local,
	rpc::{Fault, Object, rpc},
};
use cotter_app_probe::{AppError, AppRoot, Child, ProbeApp};

fn address(name: &str) -> Address {
	let app = format!("cotter-app-probe-test-{}-{name}", std::process::id());
	let address = local::default_address(&app).expect("valid application name");
	let _ = std::fs::remove_file(daemon_log_path(&address));
	address
}

fn config(address: &Address) -> ApplicationConfig {
	ApplicationConfig::new()
		.address(address.clone())
		.executable(env!("CARGO_BIN_EXE_app"))
		.start_timeout(Duration::from_secs(10))
}

fn open_app(address: &Address) -> Application<ProbeApp> {
	Application::with_config(config(address))
}

fn read_log(address: &Address) -> String {
	std::fs::read_to_string(daemon_log_path(address)).unwrap_or_default()
}

fn spawn_direct_daemon(address: &Address, extra_env: &[(&str, &str)]) -> std::process::Child {
	use std::process::{Command, Stdio};

	let log_path = daemon_log_path(address);
	if let Some(parent) = log_path.parent() {
		let _ = std::fs::create_dir_all(parent);
	}
	let log_file =
		std::fs::OpenOptions::new().create(true).append(true).open(&log_path).expect("log file");
	let mut command = Command::new(env!("CARGO_BIN_EXE_app"));
	command
		.env(cotter::DAEMON_ENV_VAR, address.to_string())
		.stdin(Stdio::null())
		.stdout(log_file.try_clone().expect("clone log"))
		.stderr(log_file);
	for (key, value) in extra_env {
		command.env(key, value);
	}
	command.spawn().expect("spawn daemon")
}

fn wait_for_log(address: &Address, needle: &str, timeout: Duration) -> String {
	let deadline = Instant::now() + timeout;
	loop {
		let contents = read_log(address);
		if contents.contains(needle) {
			return contents;
		}
		if Instant::now() >= deadline {
			panic!(
				"timed out waiting for {needle:?} in {:?}; contents: {contents:?}",
				daemon_log_path(address)
			);
		}
		std::thread::sleep(Duration::from_millis(20));
	}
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

#[test]
fn block_on_reuses_one_link_across_calls() {
	let address = address("reuse");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	// Two sequential block_on calls must keep the connection and the daemon state alive.
	assert_eq!(block_on(app.bump()).expect("bump"), 2);
	assert_eq!(block_on(app.value()).expect("value"), 2);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));

	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe started"), "{log:?}");
	assert!(log.contains("cotter-app-probe connected 0"), "{log:?}");
	assert!(log.contains("cotter-app-probe disconnected 0"), "{log:?}");
	assert!(log.contains("cotter-app-probe shutdown"), "{log:?}");
}

#[test]
fn a_one_shot_leaves_nothing_behind() {
	let address = address("oneshot");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)), "the daemon did not exit");

	// A later invocation starts a fresh daemon with fresh state.
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_tracked_task_keeps_the_daemon_alive() {
	let address = address("tracked");
	let app = open_app(&address);
	block_on(app.keep_alive(500)).expect("keep alive");
	drop(app);

	std::thread::sleep(Duration::from_millis(150));
	let log = read_log(&address);
	assert!(
		log.contains("cotter-app-probe disconnected 0"),
		"the connection should have closed: {log:?}"
	);
	assert!(
		!log.contains("cotter-app-probe shutdown"),
		"the tracked task should still hold the daemon: {log:?}"
	);

	wait_for_log(&address, "cotter-app-probe shutdown", Duration::from_secs(5));
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_held_handle_keeps_the_daemon_alive() {
	let address = address("handle");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	// An idle held handle keeps the connection and the daemon state alive.
	std::thread::sleep(Duration::from_millis(300));
	assert_eq!(block_on(app.value()).expect("value"), 1);

	// Clones share the link; dropping one does not close it.
	let clone = app.clone();
	drop(app);
	assert_eq!(block_on(clone.value()).expect("value"), 1);
	drop(clone);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_served_daemon_survives_past_the_startup_grace() {
	let address = address("pastgrace");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	// Hold the first connection idle past the never-served grace period.
	std::thread::sleep(Duration::from_millis(5500));
	assert_eq!(block_on(app.value()).expect("value"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn the_last_client_ends_the_daemon() {
	let address = address("last");
	let first = open_app(&address);
	let second = open_app(&address);
	assert_eq!(block_on(first.bump()).expect("first bump"), 1);
	assert_eq!(block_on(second.bump()).expect("second bump"), 2);

	drop(first);
	std::thread::sleep(Duration::from_millis(100));
	assert_eq!(block_on(second.value()).expect("value"), 2);

	drop(second);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn concurrent_first_calls_share_one_connection() {
	let address = address("singleflight");
	let app = open_app(&address);
	let barrier = Arc::new(std::sync::Barrier::new(4));
	let mut threads = Vec::new();
	for _ in 0..4 {
		let app = app.clone();
		let barrier = barrier.clone();
		threads.push(std::thread::spawn(move || {
			barrier.wait();
			block_on(app.bump()).expect("bump")
		}));
	}
	let mut values: Vec<u64> =
		threads.into_iter().map(|thread| thread.join().expect("thread")).collect();
	values.sort_unstable();
	assert_eq!(values, [1, 2, 3, 4]);

	let log = read_log(&address);
	let connections =
		log.lines().filter(|line| line.starts_with("cotter-app-probe connected ")).count();
	assert_eq!(connections, 1, "the single-flight link must open one connection: {log:?}");

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn concurrent_starting_clients_converge_on_one_daemon() {
	let address = address("concurrent");
	let barrier = Arc::new(std::sync::Barrier::new(4));
	let mut threads = Vec::new();
	for _ in 0..4 {
		let address = address.clone();
		let barrier = barrier.clone();
		threads.push(std::thread::spawn(move || {
			let app = open_app(&address);
			barrier.wait();
			let value = block_on(app.bump()).expect("bump");
			// Keep the handle alive until the join so the daemon does not exit early.
			(value, app)
		}));
	}
	let mut results = Vec::new();
	for thread in threads {
		results.push(thread.join().expect("thread"));
	}
	let mut values: Vec<u64> = results.iter().map(|(value, _)| *value).collect();
	values.sort_unstable();
	assert_eq!(values, [1, 2, 3, 4]);

	let log = read_log(&address);
	let started = log.lines().filter(|line| line.contains("cotter-app-probe started")).count();
	assert_eq!(started, 1, "only one daemon may bind the endpoint: {log:?}");

	drop(results);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_daemon_that_exits_early_is_reported_with_its_output() {
	let address = address("broken");
	let config = ApplicationConfig::new()
		.address(address.clone())
		.executable(env!("CARGO_BIN_EXE_broken_app"))
		.start_timeout(Duration::from_secs(10));
	let app = Application::<ProbeApp>::with_config(config);
	let started = Instant::now();
	let error = block_on(app.bump()).expect_err("a broken daemon cannot serve");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert!(fault.message.contains("daemon exited"), "{fault:?}");
	assert!(
		started.elapsed() < Duration::from_secs(6),
		"the early exit should be reported promptly, not after the full timeout"
	);

	let log = daemon_log_path(&address);
	let contents = std::fs::read_to_string(&log).unwrap_or_default();
	assert!(
		contents.contains("refusing to serve"),
		"the daemon's output should be in {log:?}: {contents:?}"
	);
}

#[test]
fn an_idle_policy_closes_the_link_and_the_next_call_reconnects() {
	let address = address("idle");
	let config = config(&address).idle_timeout(Duration::from_millis(100));
	let app = Application::<ProbeApp>::with_config(config);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	// Let the client's idle deadline close the connection; the daemon runs out of work and exits,
	// so the next call starts a fresh daemon with fresh state.
	std::thread::sleep(Duration::from_millis(500));
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn an_explicit_shutdown_reconnects_to_a_fresh_daemon() {
	let address = address("reconnect");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	assert_eq!(block_on(app.bump()).expect("bump"), 2);
	block_on(app.shutdown()).expect("shutdown");
	wait_for_log(&address, "cotter-app-probe shutdown", Duration::from_secs(5));
	// Give the old daemon a moment to release the endpoint.
	std::thread::sleep(Duration::from_millis(100));
	assert_eq!(block_on(app.bump()).expect("fresh daemon"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_root_call_can_return_a_callable_capability() {
	let address = address("capability");
	let app = open_app(&address);
	let child = block_on(app.open()).expect("open");
	let proxy = child.client().expect("remote capability");
	assert_eq!(block_on(proxy.double(21)).expect("double"), 42);
	drop(child);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_never_served_daemon_exits_after_its_startup_grace() {
	let address = address("grace");
	let started = Instant::now();
	let mut child = spawn_direct_daemon(&address, &[]);
	let status = child.wait().expect("wait");
	let elapsed = started.elapsed();
	assert!(status.success(), "the daemon should exit cleanly: {status:?}");
	assert!(elapsed >= Duration::from_secs(4), "the daemon should wait out its grace: {elapsed:?}");
	assert!(elapsed < Duration::from_secs(10), "the grace should be bounded: {elapsed:?}");

	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe started"), "{log:?}");
	assert!(
		log.contains("daemon_env=true"),
		"subprocesses inherit the daemon marker; applications use env_remove: {log:?}"
	);
	assert!(log.contains("cotter-app-probe shutdown cancelled=true"), "{log:?}");
}

#[test]
fn the_listener_closes_before_the_shutdown_hook_finishes() {
	let address = address("listener");
	// Keep this longer than the Windows named-pipe connect retry window (1s), so the post-shutdown
	// dial cannot outlast the hook.
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "3000")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	block_on(app.shutdown()).expect("shutdown");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	assert!(
		block_on(local::connect(&address)).is_err(),
		"the listener must be closed while the shutdown hook is still running"
	);
	assert!(
		child.try_wait().expect("try_wait").is_none(),
		"the daemon should still be inside its shutdown hook"
	);
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn a_panicking_start_hook_exits_nonzero_with_its_log() {
	let address = address("pstart");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "start")]);
	let status = child.wait().expect("wait");
	assert!(!status.success(), "a panicking start must fail the daemon process");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: start panicked"), "{log:?}");
}

#[test]
fn a_panicking_connected_hook_does_not_wedge_the_daemon() {
	let address = address("pconn");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "connected")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	assert!(block_on(app.value()).is_err(), "the panicked connection task should fail the call");
	let status = child.wait().expect("wait");
	assert!(status.success(), "the daemon should exit cleanly after the task panic: {status:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: connected panicked"), "{log:?}");
}

#[test]
fn a_panicking_disconnected_hook_does_not_wedge_the_daemon() {
	let address = address("pdisc");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "disconnected")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	assert_eq!(block_on(app.value()).expect("value"), 0);
	drop(app);
	let status = child.wait().expect("wait");
	assert!(status.success(), "the daemon should exit cleanly after the task panic: {status:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: disconnected panicked"), "{log:?}");
}

#[test]
fn a_panicking_shutdown_hook_exits_nonzero() {
	let address = address("pstop");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "shutdown")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let _ = block_on(app.shutdown());
	let status = child.wait().expect("wait");
	assert!(!status.success(), "a panicking shutdown hook must fail the daemon process");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: shutdown panicked"), "{log:?}");
}

#[test]
fn spawn_policy_never_does_not_start_a_daemon() {
	let address = address("never");
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let error = block_on(app.bump()).expect_err("nothing is listening");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert_eq!(fault.kind, cotter::rpc::FaultKind::Disconnected);
	assert!(!daemon_log_path(&address).exists(), "spawn policy never must not start a daemon");
}

#[rpc]
trait OtherRoot {
	async fn ping(&self) -> Result<u32, Fault>;
}

struct OtherService;

impl OtherRoot for OtherService {
	async fn ping(&self) -> Result<u32, Fault> {
		Ok(1)
	}
}

#[test]
fn an_incompatible_daemon_is_reported_with_reason_running_and_hint() {
	let address = address("incompatible");
	let listener = local::bind(&address).expect("bind");
	let fingerprint = <OtherService as OtherRoot>::interface_id();
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			use tokio_util::compat::FuturesAsyncReadCompatExt;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			let stream = listener.accept().await.expect("accept");
			let object = Arc::new(Object::new().implements_other_root(OtherService));
			let _ = cotter::rpc::serve(stream.compat(), object, fingerprint).await;
		});
	});
	ready_rx.recv().expect("listener ready");

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let error = block_on(app.bump()).expect_err("the fingerprint mismatch must be rejected");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert_eq!(fault.kind, cotter::rpc::FaultKind::IncompatibleDaemon);
	let incompatible = fault.incompatible().expect("structured incompatible-daemon fault");
	assert!(incompatible.reason.contains("handshake"), "{incompatible:?}");
	assert!(incompatible.running, "the daemon is still running");
	assert!(!incompatible.hint.is_empty(), "a restart hint should be present");
	server.join().expect("server thread");
}

#[cfg(unix)]
fn daemon_pid(address: &Address) -> u32 {
	let log = wait_for_log(address, "cotter-app-probe started pid=", Duration::from_secs(5));
	let line =
		log.lines().rfind(|line| line.contains("cotter-app-probe started pid=")).expect("started line");
	let raw = line.rsplit("pid=").next().expect("pid marker");
	let token = raw.split_whitespace().next().expect("pid token");
	token.parse().expect("numeric pid")
}

#[cfg(unix)]
#[test]
fn link_death_fails_in_flight_calls_and_the_next_call_reconnects() {
	let address = address("kill");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	let pid = daemon_pid(&address);

	let caller = app.clone();
	let call = std::thread::spawn(move || block_on(caller.wedge()));
	wait_for_log(&address, "cotter-app-probe wedge started", Duration::from_secs(5));

	let status =
		std::process::Command::new("kill").arg("-9").arg(pid.to_string()).status().expect("kill");
	assert!(status.success(), "kill -9 failed");

	let error = call.join().expect("caller thread").expect_err("the in-flight call must fail");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert_eq!(fault.kind, cotter::rpc::FaultKind::Disconnected, "{fault:?}");

	// Nothing is retried, but the next call spawns a fresh daemon with fresh state.
	assert_eq!(block_on(app.bump()).expect("fresh daemon"), 1);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[cfg(unix)]
#[test]
fn a_signal_shuts_the_daemon_down_gracefully() {
	use std::process::{Command, Stdio};

	let address = address("signal");
	let child = Command::new(env!("CARGO_BIN_EXE_app"))
		.env(cotter::DAEMON_ENV_VAR, address.to_string())
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawn daemon");

	// Wait until the endpoint is accepting connections.
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		if block_on(local::connect(&address)).is_ok() {
			break;
		}
		assert!(Instant::now() < deadline, "the daemon never started");
		std::thread::sleep(Duration::from_millis(20));
	}

	let status =
		Command::new("kill").arg("-TERM").arg(child.id().to_string()).status().expect("kill");
	assert!(status.success());
	let output = child.wait_with_output().expect("wait");
	assert!(output.status.success(), "signal shutdown should exit cleanly: {output:?}");
	let stdout = String::from_utf8_lossy(&output.stdout);
	assert!(stdout.contains("cotter-app-probe started"), "{stdout:?}");
	assert!(stdout.contains("cotter-app-probe shutdown"), "{stdout:?}");
}

#[cfg(unix)]
#[test]
fn shutdown_is_bounded_when_a_handler_wedges() {
	use std::process::{Command, Stdio};

	let address = address("wedged");
	let log_path = daemon_log_path(&address);
	if let Some(parent) = log_path.parent() {
		let _ = std::fs::create_dir_all(parent);
	}
	let log_file =
		std::fs::OpenOptions::new().create(true).append(true).open(&log_path).expect("log file");
	let mut child = Command::new(env!("CARGO_BIN_EXE_app"))
		.env(cotter::DAEMON_ENV_VAR, address.to_string())
		.stdin(Stdio::null())
		.stdout(log_file.try_clone().expect("clone log"))
		.stderr(log_file)
		.spawn()
		.expect("spawn daemon");

	// Wait until the endpoint is accepting connections.
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		if block_on(local::connect(&address)).is_ok() {
			break;
		}
		assert!(Instant::now() < deadline, "the daemon never started");
		std::thread::sleep(Duration::from_millis(20));
	}

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let caller = app.clone();
	let wedge = std::thread::spawn(move || block_on(caller.wedge()));
	wait_for_log(&address, "cotter-app-probe wedge started", Duration::from_secs(5));

	let started = Instant::now();
	let status =
		Command::new("kill").arg("-TERM").arg(child.id().to_string()).status().expect("kill");
	assert!(status.success());
	let status = child.wait().expect("wait");
	assert!(status.success(), "bounded shutdown should still exit cleanly: {status:?}");
	assert!(
		started.elapsed() < Duration::from_secs(5),
		"shutdown should be bounded, took {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe shutdown"), "{log:?}");

	// The wedged call fails with the connection teardown.
	let result = wedge.join().expect("caller thread");
	assert!(result.is_err(), "the wedged call should fail when the daemon exits");
}
