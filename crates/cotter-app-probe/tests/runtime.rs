//! Process-level tests for the application face: autostart, lifetime, reconnect, and shutdown.

use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::{Duration, Instant},
};

use cotter::{
	Address, Application, ApplicationConfig, ApplicationLifecycle, ApplicationRpc, SpawnPolicy,
	StartContext, block_on, daemon_log_path, local,
	rpc::{Fault, FaultKind, Object, rpc},
};
use cotter_app_probe::{AppError, ProbeApp};
use tokio_util::compat::FuturesAsyncReadCompatExt;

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

#[cfg(windows)]
#[test]
fn restricted_explicit_address_autostarts_a_default_daemon() {
	let address = address("restricted-autostart");
	let app = Application::<ProbeApp>::with_config(config(&address).restrict_named_pipe());

	assert_eq!(block_on(app.bump()).expect("dial the restricted daemon"), 1);
	block_on(app.shutdown_daemon()).expect("shut down through the restricted pipe");
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[cfg(windows)]
#[test]
fn restricted_inferred_address_supports_autostart_and_shutdown() {
	use cotter_app_probe::inferred_pipe::{APP_NAME_ENV, InferredProbeApp};

	let Address::NamedPipe(base) = InferredProbeApp::default_address().expect("inferred address")
	else {
		panic!("the inferred Windows address must be a named pipe");
	};
	let identity = cotter::PipeIdentity::current().expect("current pipe identity");
	let scoped = Address::named_pipe(format!(
		"{}-cotter-restricted-{}-{}",
		base.as_str(),
		identity.sid(),
		identity.session(),
	))
	.expect("scoped pipe name");
	let started = std::process::Command::new(env!("CARGO_BIN_EXE_app"))
		.env_remove(cotter::DAEMON_ENV_VAR)
		.env(APP_NAME_ENV, base.as_str())
		.args(["keep-alive", "20000"])
		.output()
		.expect("run the restricted probe");
	assert!(started.status.success(), "{started:?}");

	let dial_only = ApplicationConfig::new().spawn_policy(SpawnPolicy::Never);
	let unrestricted = Application::<InferredProbeApp>::with_config(dial_only.clone());
	let fault = block_on(unrestricted.value()).expect_err("the unrestricted default has no daemon");
	assert!(
		matches!(fault, AppError::Protocol(fault) if fault.message.contains("no daemon is listening"))
	);

	let restricted = dial_only.restrict_named_pipe();
	let explicit =
		Application::<InferredProbeApp>::with_config(restricted.clone().address(scoped.clone()));
	assert_eq!(block_on(explicit.bump()).expect("dial the explicitly configured pipe"), 1);
	drop(explicit);
	let inferred = Application::<InferredProbeApp>::with_config(restricted);
	assert_eq!(block_on(inferred.value()).expect("dial the inferred pipe"), 1);
	block_on(inferred.shutdown_daemon()).expect("shut down through the inferred pipe");
	assert!(wait_for_exit(&scoped, Duration::from_secs(5)));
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
	block_on(app.shutdown_daemon()).expect("await shutdown");
	assert_eq!(block_on(app.bump()).expect("fresh daemon"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn shutdown_daemon_resets_the_link_for_a_fresh_daemon() {
	let address = address("linkreset");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);
	assert_eq!(block_on(app.bump()).expect("bump"), 2);
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert_eq!(block_on(app.bump()).expect("fresh daemon"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_root_call_can_return_a_callable_capability() {
	let address = address("capability");
	let app = open_app(&address);
	let child = block_on(app.open()).expect("open");
	assert_eq!(block_on(child.double(21)).expect("double"), 42);
	assert_eq!(block_on(app.open().double(21)).expect("pipelined double"), 42);
	drop(child);
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_pipelined_call_does_not_reconnect_after_its_parent_connection_closes() {
	let address = address("bound");
	let app = open_app(&address);
	let stopper = app.clone();
	let client = app.clone();
	let log_address = address.clone();
	let result = block_on(async move {
		let parent = client.open_delayed(500);
		let view: cotter::rpc::Cap<cotter_app_probe::ChildClient> = parent.clone();
		let parent_task = tokio::spawn(parent);
		let deadline = Instant::now() + Duration::from_secs(2);
		while !read_log(&log_address).contains("delayed open started") {
			assert!(Instant::now() < deadline, "the delayed parent did not start");
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		// Drop the link's cached connection without completing daemon shutdown.
		let mut stop = Box::pin(stopper.shutdown_daemon());
		tokio::select! {
			biased;
			_ = &mut stop => {}
			_ = std::future::ready(()) => {}
		}
		drop(stop);

		let error = view.double(21).await.expect_err("the bound connection is closed");
		let bump = client.bump().await.expect("a new root call reconnects");
		let _ = parent_task.await;
		(error, bump)
	});
	match result.0 {
		AppError::Protocol(fault) => assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}"),
		other => panic!("expected a disconnected fault, got {other:?}"),
	}
	assert_eq!(result.1, 1);
	drop(app);
	let _ = wait_for_exit(&address, Duration::from_secs(5));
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
fn the_address_remains_claimed_while_the_shutdown_hook_runs() {
	let address = address("retiring");
	// Keep this longer than the Windows named-pipe connect retry window (1s), so the post-shutdown
	// dial cannot outlast the hook.
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "3000")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	block_on(app.shutdown()).expect("shutdown");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	let error = match local::bind(&address) {
		Ok(mut contender) => {
			use cotter::Listener;
			block_on(async { contender.prepare() })
				.expect_err("the address must stay claimed during the hook")
		}
		Err(error) => error,
	};
	assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");

	let io = block_on(local::connect(&address)).expect("the retiring listener still accepts");
	let fault = block_on(cotter::rpc::ClientConnection::connect_with(
		io.compat(),
		ProbeApp::fingerprint(),
		cotter::rpc::Limits::default(),
	))
	.expect_err("application handshakes are rejected while retiring");
	assert_eq!(fault.kind, FaultKind::Shutdown, "{fault:?}");
	assert!(
		child.try_wait().expect("try_wait").is_none(),
		"the daemon should still be inside its shutdown hook"
	);
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
	let mut listener = local::bind(&address).expect("bind after the hook finishes");
	{
		use cotter::Listener;
		block_on(async { listener.prepare() }).expect("the address is released once the hook finishes");
	}
	drop(listener);
}

#[test]
fn shutdown_daemon_waits_for_the_shutdown_hook() {
	let address = address("awaithook");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "600")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() >= Duration::from_millis(500),
		"shutdown_daemon returned before the hook finished: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn shutdown_daemon_after_a_root_stop_awaits_the_existing_shutdown() {
	let address = address("awaitstop");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "600")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = Application::<ProbeApp>::with_config(config);
	let started = Instant::now();
	block_on(app.shutdown()).expect("root stop");
	block_on(app.shutdown_daemon()).expect("await shutdown");
	assert!(
		started.elapsed() >= Duration::from_millis(500),
		"shutdown_daemon returned before the root-triggered hook finished: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	let shutdown_lines =
		log.lines().filter(|line| line.contains("cotter-app-probe shutdown cancelled=")).count();
	assert_eq!(shutdown_lines, 1, "shutdown must run once: {log:?}");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn shutdown_daemon_is_a_noop_when_no_daemon_is_running() {
	let address = address("nodmn");
	let app = open_app(&address);
	block_on(app.shutdown_daemon()).expect("nothing to shut down");
	assert!(block_on(local::connect(&address)).is_err(), "must not start a daemon");
	assert!(!daemon_log_path(&address).exists(), "must not open a daemon log");
}

#[test]
fn a_relaunch_during_shutdown_waits_for_the_old_daemon() {
	let address = address("relaunch");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "800")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let stopper =
		Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(stopper.shutdown()).expect("root stop");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	let relauncher = open_app(&address);
	let started = Instant::now();
	assert_eq!(block_on(relauncher.bump()).expect("replacement bump"), 1);
	assert!(
		started.elapsed() >= Duration::from_millis(300),
		"the relaunch should wait for the old daemon's cleanup: {:?}",
		started.elapsed()
	);
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
	let log = read_log(&address);
	let completed = log
		.find("cotter-app-probe shutdown complete")
		.unwrap_or_else(|| panic!("old shutdown did not complete: {log:?}"));
	let restarted = log
		.rfind("cotter-app-probe started")
		.unwrap_or_else(|| panic!("replacement did not start: {log:?}"));
	assert!(
		restarted > completed,
		"the replacement must start only after the old hook finishes: {log:?}"
	);
	drop(relauncher);
}

#[test]
fn an_ordinary_call_times_out_while_the_old_daemon_keeps_cleaning_up() {
	let address = address("calltimeout");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "1500")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let stopper =
		Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(stopper.shutdown()).expect("root stop");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	let app = Application::<ProbeApp>::with_config(
		config(&address).spawn_policy(SpawnPolicy::Never).start_timeout(Duration::from_millis(200)),
	);
	let started = Instant::now();
	let error = block_on(app.bump()).expect_err("the call must time out while retiring");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert_eq!(fault.kind, FaultKind::Shutdown, "{fault:?}");
	assert!(fault.message.contains("shutting down"), "{fault:?}");
	assert!(started.elapsed() < Duration::from_secs(1), "took {:?}", started.elapsed());
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn an_application_call_retries_a_handshake_cut_off_by_listener_release() {
	let address = address("appcut");
	let listener = local::bind(&address).expect("bind");
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			let stream = listener.accept().await.expect("accept");
			drop(stream);
			drop(listener);
		});
	});
	ready_rx.recv().expect("listener ready");

	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("replacement bump"), 1);
	server.join().expect("server thread");
	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[test]
fn a_handshake_retry_that_never_succeeds_reports_the_last_cause() {
	let address = address("retrytimeout");
	let listener = local::bind(&address).expect("bind");
	let stop = Arc::new(AtomicBool::new(false));
	let server_stop = stop.clone();
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			while !server_stop.load(Ordering::Relaxed) {
				tokio::select! {
					biased;
					_ = tokio::time::sleep(Duration::from_millis(5)) => {}
					stream = listener.accept() => {
						if let Ok(stream) = stream {
							drop(stream);
						}
					}
				}
			}
			drop(listener);
		});
	});
	ready_rx.recv().expect("listener ready");

	let app = Application::<ProbeApp>::with_config(
		config(&address).spawn_policy(SpawnPolicy::Never).start_timeout(Duration::from_millis(150)),
	);
	let started = Instant::now();
	let error = block_on(app.bump()).expect_err("every handshake is cut off");
	let AppError::Protocol(fault) = error else {
		panic!("unexpected error: {error:?}");
	};
	assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
	assert!(fault.message.contains("handshake"), "{fault:?}");
	assert!(!fault.message.contains("still shutting down"), "{fault:?}");
	assert!(
		started.elapsed() >= Duration::from_millis(100),
		"the retry budget was not respected: {:?}",
		started.elapsed()
	);
	assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
	stop.store(true, Ordering::Relaxed);
	server.join().expect("server thread");
}

#[test]
fn shutdown_daemon_retries_when_listener_release_cuts_off_the_handshake() {
	let address = address("controllost");
	let listener = local::bind(&address).expect("bind");
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			let stream = listener.accept().await.expect("accept");
			drop(stream);
			drop(listener);
		});
	});
	ready_rx.recv().expect("listener ready");

	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("a handshake cut off by listener release is completion");
	server.join().expect("server thread");
}

#[cfg(unix)]
#[test]
fn shutdown_daemon_returns_when_the_daemon_dies_during_cleanup() {
	let address = address("abruptexit");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "3000")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let pid = child.id();

	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	let waiter = std::thread::spawn(move || block_on(app.shutdown_daemon()));
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	let status =
		std::process::Command::new("kill").arg("-9").arg(pid.to_string()).status().expect("kill");
	assert!(status.success(), "kill -9 failed");
	assert!(
		waiter.join().expect("waiter thread").is_ok(),
		"shutdown_daemon should return Ok once the daemon is gone"
	);
	let _ = child.wait();
}

#[test]
fn shutdown_daemon_keeps_waiting_when_its_control_connection_drops() {
	let address = address("controldrop");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "500")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = Application::<ProbeApp>::with_config(
		config(&address).spawn_policy(SpawnPolicy::Never).idle_timeout(Duration::from_millis(5)),
	);
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() >= Duration::from_millis(400),
		"shutdown_daemon returned before cleanup finished: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn control_connections_bypass_the_application_lifecycle() {
	let address = address("controlhooks");
	let mut child = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
	let log = read_log(&address);
	assert!(!log.contains("cotter-app-probe connected"), "{log:?}");
	assert!(!log.contains("cotter-app-probe disconnected"), "{log:?}");
}

#[test]
fn an_unbounded_shutdown_drain_waits_for_tracked_work() {
	let address = address("nobound");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "none")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.keep_alive(300)).expect("keep alive");
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() >= Duration::from_millis(250),
		"the drain should wait for the tracked task: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	let finished = log
		.find("cotter-app-probe keep-alive finished")
		.unwrap_or_else(|| panic!("tracked task did not finish: {log:?}"));
	let shutdown = log
		.find("cotter-app-probe shutdown cancelled=true")
		.unwrap_or_else(|| panic!("shutdown hook did not run: {log:?}"));
	assert!(finished < shutdown, "tracked work must finish before the hook: {log:?}");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn an_unbounded_abort_grace_waits_for_aborted_tasks_to_unwind() {
	let address = address("abortnone");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "50"), ("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS", "none")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.keep_alive(1500)).expect("keep alive");
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() < Duration::from_secs(1),
		"aborting the sleep should let the drain finish promptly: {:?}",
		started.elapsed()
	);
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

#[test]
fn a_short_shutdown_drain_aborts_tracked_work_after_the_grace() {
	let address = address("bounded");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "100"), ("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS", "0")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.keep_alive(1500)).expect("keep alive");
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() < Duration::from_secs(1),
		"the configured drain should abort the tracked task promptly: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe keep-alive started"), "{log:?}");
	assert!(!log.contains("cotter-app-probe keep-alive finished"), "{log:?}");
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

#[cotter::application(rpc = crate::OtherRoot)]
impl ApplicationLifecycle for OtherService {
	type Error = Fault;

	async fn start(_ctx: &StartContext) -> Result<Self, Self::Error> {
		Ok(OtherService)
	}
}

#[test]
fn shutdown_daemon_rejects_an_incompatible_daemon() {
	let address = address("badapp");
	let mut child = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let other =
		Application::<OtherService>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	let fault = block_on(other.shutdown_daemon())
		.expect_err("an incompatible daemon must reject the control connection");
	assert_eq!(fault.kind, FaultKind::IncompatibleDaemon, "{fault:?}");
	assert!(
		child.try_wait().expect("try_wait").is_none(),
		"the incompatible daemon must still be running"
	);

	let app = Application::<ProbeApp>::with_config(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("the matching application can shut it down");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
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

#[cfg(unix)]
#[test]
fn dropping_a_detached_call_and_application_closes_the_lazy_connection() {
	use cotter::rpc::{BoxFuture, Fault, Handles, Limits, Object, Part, Reply, serve_with};
	use tokio::sync::Notify;

	struct WedgePart {
		started: Arc<Notify>,
	}

	impl Part for WedgePart {
		fn interface(&self) -> u64 {
			<ProbeApp as cotter_app_probe::AppRoot>::interface_id()
		}

		fn detached(&self, _method: u16) -> bool {
			true
		}

		fn dispatch<'a>(
			&'a self,
			_method: u16,
			_params: &'a [u8],
			_handles: &'a dyn Handles,
		) -> BoxFuture<'a, Result<Reply, Fault>> {
			let started = self.started.clone();
			Box::pin(async move {
				started.notify_one();
				std::future::pending::<Result<Reply, Fault>>().await
			})
		}
	}

	let socket_path = std::env::temp_dir().join(format!(
		"cotter-detached-lazy-{}-{}.sock",
		std::process::id(),
		format!("{:?}", std::thread::current().id()).replace(['(', ')'], "")
	));
	let _ = std::fs::remove_file(&socket_path);
	let runtime =
		tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
	runtime.block_on(async {
		let listener = tokio::net::UnixListener::bind(&socket_path).expect("bind");
		let started = Arc::new(Notify::new());
		let server_started = started.clone();
		let object = Arc::new(Object::new().with(Arc::new(WedgePart {
			started: server_started,
		})));
		let application = <ProbeApp as ApplicationRpc>::fingerprint();
		let mut server = tokio::spawn(async move {
			let (io, _) = listener.accept().await.expect("accept");
			serve_with(
				io,
				object,
				application,
				Limits {
					drain: Duration::from_millis(20),
					..Limits::default()
				},
			)
			.await
		});
		let address = Address::unix_socket(&socket_path).expect("address");
		let app = Application::<ProbeApp>::with_config(
			ApplicationConfig::new().address(address).spawn_policy(SpawnPolicy::Never),
		);
		let mut call = Box::pin(app.wedge());
		tokio::select! {
			_ = started.notified() => {}
			result = &mut call => panic!("unexpected wedge result: {result:?}"),
		}
		drop(call);
		drop(app);
		let closed = tokio::time::timeout(Duration::from_secs(1), &mut server).await;
		assert!(closed.is_ok(), "dropping the last user handle must close the lazy connection");
		let result = closed.expect("timeout").expect("server task");
		assert!(result.is_ok(), "{result:?}");
	});
	let _ = std::fs::remove_file(&socket_path);
}
