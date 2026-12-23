//! Process-level tests for the application face: autostart, lifetime, reconnect, and shutdown.

use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::{Duration, Instant},
};

use cotter::{
	Address, Application, ApplicationConfig, ApplicationRpc, ApplicationServer, SpawnPolicy,
	block_on, daemon_log_path, local,
	rpc::{Fault, FaultKind, Limits, Object, rpc},
};
use cotter_app_probe::{AppError, ProbeApp};
use cotter_transport_local::bind_application;
use tokio_util::compat::FuturesAsyncReadCompatExt;

#[path = "../../../tests/support/application_client.rs"]
mod application_client;
#[path = "../../../tests/support/local_endpoint.rs"]
mod local_endpoint;
use application_client::{FixtureClient, configured_client};
use local_endpoint::TestEndpoint;
#[path = "../../../tests/support/process_cases.rs"]
mod process_cases;
use process_cases::case;

const DAEMON_LAUNCH_ENV: &str = "COTTER_DAEMON_LAUNCH";

fn address(name: &str) -> TestEndpoint {
	TestEndpoint::new("cotter-probe", name)
}

fn config(address: &Address) -> ApplicationConfig {
	ApplicationConfig::new().address(address.clone()).start_timeout(Duration::from_secs(10))
}

fn probe_client(config: ApplicationConfig) -> FixtureClient<ProbeApp> {
	configured_client(config)
}

fn open_app(address: &Address) -> FixtureClient<ProbeApp> {
	probe_client(config(address))
}

fn read_log(address: &Address) -> String {
	std::fs::read_to_string(daemon_log_path(address)).unwrap_or_default()
}

fn daemon_command(address: &Address) -> std::process::Command {
	daemon_command_for(address, env!("CARGO_BIN_EXE_app"))
}

fn daemon_command_for(
	address: &Address,
	executable: impl AsRef<std::ffi::OsStr>,
) -> std::process::Command {
	use std::process::{Command, Stdio};

	let log_path = daemon_log_path(address);
	if let Some(parent) = log_path.parent() {
		let _ = std::fs::create_dir_all(parent);
	}
	let log_file =
		std::fs::OpenOptions::new().create(true).append(true).open(&log_path).expect("log file");
	let mut command = Command::new(executable);
	command
		.env(cotter::DAEMON_ENV_VAR, address.to_string())
		.stdin(Stdio::null())
		.stdout(log_file.try_clone().expect("clone log"))
		.stderr(log_file);
	command
}

fn spawn_direct_daemon(address: &Address, extra_env: &[(&str, &str)]) -> std::process::Child {
	daemon_command(address).envs(extra_env.iter().copied()).spawn().expect("spawn daemon")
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

const UNBOUND_PID: &str = "unbound daemon probe started pid=";

fn unbound_pids(log: &str) -> Vec<u32> {
	log
		.lines()
		.filter_map(|line| line.strip_prefix(UNBOUND_PID))
		.map(|pid| pid.parse().expect("numeric launcher pid"))
		.collect()
}

fn wait_for_launch_exit(pid: u32) {
	let deadline = Instant::now() + Duration::from_secs(5);
	while !launch_exited(pid) {
		assert!(Instant::now() < deadline, "unclaimed launcher {pid} was not reaped");
		std::thread::sleep(Duration::from_millis(20));
	}
}

#[cfg(unix)]
fn launch_exited(pid: u32) -> bool {
	// SAFETY: Signal zero checks whether the process exists without delivering a signal.
	let result = unsafe { libc::kill(pid.try_into().expect("valid process id"), 0) };
	result == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

#[cfg(windows)]
fn launch_exited(pid: u32) -> bool {
	use std::os::windows::io::{FromRawHandle as _, OwnedHandle};

	use windows_sys::Win32::{
		Foundation::{ERROR_INVALID_PARAMETER, WAIT_OBJECT_0, WAIT_TIMEOUT},
		System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject},
	};

	// SAFETY: The returned handle, when valid, is owned by this caller.
	let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
	if handle.is_null() {
		let error = std::io::Error::last_os_error();
		assert_eq!(error.raw_os_error(), Some(ERROR_INVALID_PARAMETER as i32), "{error}");
		return true;
	}
	// SAFETY: OpenProcess returned a valid owned handle with synchronization access.
	let _owned = unsafe { OwnedHandle::from_raw_handle(handle) };
	match unsafe { WaitForSingleObject(handle, 0) } {
		WAIT_OBJECT_0 => true,
		WAIT_TIMEOUT => false,
		_ => panic!("could not poll launcher {pid}: {}", std::io::Error::last_os_error()),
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

fn wait_for_child_exit(child: &mut std::process::Child) -> std::process::ExitStatus {
	wait_for_child_exit_with_timeout(child, Duration::from_secs(5))
}

fn wait_for_child_exit_with_timeout(
	child: &mut std::process::Child,
	timeout: Duration,
) -> std::process::ExitStatus {
	let deadline = Instant::now() + timeout;
	loop {
		if let Some(status) = child.try_wait().expect("poll daemon exit") {
			return status;
		}
		if Instant::now() >= deadline {
			let _ = child.kill();
			let _ = child.wait();
			panic!("child did not exit");
		}
		std::thread::sleep(Duration::from_millis(20));
	}
}

#[cfg(unix)]
fn the_test_endpoint_directory_is_removed_on_drop() {
	let address = address("fixture-cleanup");
	let log = daemon_log_path(&address);
	std::fs::write(&log, "daemon output").expect("write test daemon log");
	drop(address);
	assert!(!log.parent().unwrap().exists());
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn a_relative_daemon_socket_uses_the_launch_directory() {
	check_relative_daemon_socket("launch", "daemon.sock");
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn a_relative_daemon_socket_still_works_in_a_deep_launch_directory() {
	check_relative_daemon_socket(&"launch".repeat(20), "daemon.sock");
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn a_relative_daemon_socket_can_begin_with_the_old_launch_marker() {
	check_relative_daemon_socket("launch", "cotter-launch-v1\nnested/daemon.sock");
}

#[cfg(unix)]
struct WorkingDirectory(std::path::PathBuf);

#[cfg(unix)]
impl WorkingDirectory {
	fn enter(directory: &std::path::Path) -> Self {
		let previous = std::env::current_dir().expect("original working directory");
		std::env::set_current_dir(directory).expect("enter test directory");
		Self(previous)
	}
}

#[cfg(unix)]
impl Drop for WorkingDirectory {
	fn drop(&mut self) {
		let _ = std::env::set_current_dir(&self.0);
	}
}

#[cfg(unix)]
fn unix_autostart_restores_daemon_stdin() {
	let address = address("null-stdin");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("autostart with stdin restored"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn a_client_launches_and_logs_in_each_relative_socket_directory() {
	let scratch = tempfile::tempdir().expect("test directory");
	let first = scratch.path().join("first");
	let second = scratch.path().join("second".repeat(20));
	std::fs::create_dir(&first).expect("first launch directory");
	std::fs::create_dir(&second).expect("deep second launch directory");
	let _directory = WorkingDirectory::enter(&first);
	let address = Address::unix_socket("daemon.sock").expect("relative socket");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("start the first daemon"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown the first daemon");

	std::env::set_current_dir(&second).expect("enter the second launch directory");
	assert_eq!(block_on(app.bump()).expect("start the second daemon"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown the second daemon");
	for directory in [first, second] {
		let log = std::fs::read_to_string(directory.join("daemon.log")).expect("daemon log");
		assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	}
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn a_relative_socket_works_below_an_unsearchable_ancestor() {
	use std::{fs, os::unix::fs::PermissionsExt as _, path::PathBuf};

	// SAFETY: geteuid reads the effective user ID without changing process state.
	if unsafe { libc::geteuid() } == 0 {
		return;
	}
	struct RestoreSearch(PathBuf);
	impl Drop for RestoreSearch {
		fn drop(&mut self) {
			let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
		}
	}

	let scratch = tempfile::tempdir_in("/tmp").expect("test directory");
	let ancestor = scratch.path().join("ancestor");
	let launch = ancestor.join("launch");
	fs::create_dir_all(&launch).expect("create launch directory");
	Address::unix_socket(launch.canonicalize().expect("absolute path").join("daemon.sock"))
		.expect("the absolute spelling fits in a socket address");
	let _directory = WorkingDirectory::enter(&launch);
	let _search = RestoreSearch(ancestor.clone());
	fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o600)).expect("deny search");
	assert_eq!(
		fs::metadata(&launch).expect_err("cannot search ancestor").kind(),
		std::io::ErrorKind::PermissionDenied
	);

	let address = Address::unix_socket("daemon.sock").expect("relative socket");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bind and dial relative to the inherited directory"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
}

#[cfg(unix)]
fn a_relative_dial_works_in_a_search_only_directory() {
	use std::{fs, os::unix::fs::PermissionsExt as _};

	// SAFETY: geteuid only reads the current effective user ID.
	if unsafe { libc::geteuid() } == 0 {
		return;
	}
	let scratch = tempfile::tempdir_in("/tmp").expect("test directory");
	let absolute = Address::unix_socket(scratch.path().join("daemon.sock")).expect("absolute socket");
	let mut child = spawn_direct_daemon(&absolute, &[]);
	wait_for_log(&absolute, "cotter-app-probe started", Duration::from_secs(5));

	let _directory = WorkingDirectory::enter(scratch.path());
	let relative = Address::unix_socket("daemon.sock").expect("relative socket");
	let app = open_app(&relative);
	fs::set_permissions(".", fs::Permissions::from_mode(0o100)).expect("permit search only");
	let listing = fs::read_dir(".");
	let result = block_on(app.bump());
	fs::set_permissions(".", fs::Permissions::from_mode(0o700)).expect("restore directory access");

	assert_eq!(listing.unwrap_err().kind(), std::io::ErrorKind::PermissionDenied);
	assert_eq!(result.expect("dial the running daemon"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(wait_for_child_exit(&mut child).success());
}

#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
fn check_relative_daemon_socket(launch_name: &str, socket: &str) {
	let scratch = tempfile::tempdir_in("/tmp").expect("test directory");
	let launch = scratch.path().join(launch_name);
	let after_config = scratch.path().join("after-config");
	let after_init = scratch.path().join("after-init");
	std::fs::create_dir(&launch).expect("launch directory");
	std::fs::create_dir(&after_config).expect("directory used by config");
	std::fs::create_dir(&after_init).expect("directory used by init");
	let (address, init_address) =
		match Address::unix_socket(launch.canonicalize().unwrap().join(socket)) {
			Ok(address) => (address.clone(), address.to_string()),
			Err(cotter::AddressError::TooLong {
				..
			}) => {
				let alias = scratch.path().join("short");
				std::os::unix::fs::symlink(&launch, &alias).expect("short dial path");
				(Address::unix_socket(alias.join(socket)).unwrap(), socket.to_owned())
			}
			Err(error) => panic!("unexpected socket path error: {error}"),
		};
	let mut child = daemon_command(&address)
		.current_dir(&launch)
		.env(cotter::DAEMON_ENV_VAR, socket)
		.env(DAEMON_LAUNCH_ENV, "cotter-launch-v1\nstdin\nunused.sock")
		.env("COTTER_PROBE_CONFIG_CHDIR", &after_config)
		.env("COTTER_PROBE_INIT_CHDIR", &after_init)
		.spawn()
		.expect("spawn daemon");

	let log = wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("dial the launch directory"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(wait_for_child_exit(&mut child).success());
	assert!(log.contains(&format!("cotter-app-probe init address={init_address}\n")), "{log:?}");
	assert!(!after_config.join(socket).exists());
	assert!(!after_init.join(socket).exists());
}

#[cfg(windows)]
fn restricted_explicit_address_autostarts_a_default_daemon() {
	let address = address("restricted-autostart");
	let app = probe_client(config(&address).restrict_named_pipe());

	assert_eq!(block_on(app.bump()).expect("dial the restricted daemon"), 1);
	block_on(app.shutdown_daemon()).expect("shut down through the restricted pipe");
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

#[cfg(windows)]
fn restricted_inferred_address_supports_autostart_and_shutdown() {
	use std::sync::OnceLock;

	struct InferredProbe(Arc<ProbeApp>);

	impl Application for InferredProbe {
		type Error = AppError;
	}

	impl ApplicationRpc for InferredProbe {
		type Client = <ProbeApp as ApplicationRpc>::Client;

		fn fingerprint() -> u64 {
			ProbeApp::fingerprint()
		}

		fn new_client(proxy: cotter::rpc::Proxy) -> Self::Client {
			ProbeApp::new_client(proxy)
		}

		fn root_object(app: Arc<Self>) -> Arc<Object> {
			ProbeApp::root_object(app.0.clone())
		}

		fn name() -> &'static str {
			static NAME: OnceLock<String> = OnceLock::new();
			NAME.get_or_init(|| format!("cotter-probe-inferred-{}", std::process::id()))
		}
	}

	let unscoped = Address::named_pipe(InferredProbe::name()).expect("unscoped pipe name");
	let scoped = cotter_transport_local::scope_default_address(unscoped.clone(), true)
		.expect("scoped pipe name");
	assert_eq!(local::default_address(InferredProbe::name()).expect("inferred address"), scoped);
	let inferred = configured_client::<InferredProbe>(
		ApplicationConfig::new().start_timeout(Duration::from_millis(950)),
	);
	assert_eq!(block_on(inferred.bump()).expect("autostart with a subsecond startup budget"), 1);

	let explicit = probe_client(config(&scoped).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(explicit.bump()).expect("dial the explicitly configured pipe"), 2);
	drop(explicit);

	assert_eq!(
		block_on(local::connect(&unscoped)).err().expect("the unscoped name is unused").kind(),
		std::io::ErrorKind::NotFound,
	);
	block_on(inferred.shutdown_daemon()).expect("shut down through the inferred pipe");
	assert!(wait_for_exit(&scoped, Duration::from_secs(5)));
}

fn the_foreground_client_exits_with_a_pending_stdin_read() {
	use std::process::{Command, Stdio};

	let mut child = Command::new(env!("CARGO_BIN_EXE_app"))
		.arg("pending-stdin")
		.env_remove(cotter::DAEMON_ENV_VAR)
		.stdin(Stdio::piped())
		.stdout(Stdio::null())
		.spawn()
		.expect("spawn foreground client");
	let _open_stdin = child.stdin.take().expect("piped stdin");
	let exit = wait_for_child_exit(&mut child);
	assert!(exit.success(), "{exit:?}");
}

fn a_panicking_foreground_client_exits_with_a_pending_stdin_read() {
	use std::{
		io::Read as _,
		process::{Command, Stdio},
	};

	let mut child = Command::new(env!("CARGO_BIN_EXE_app"))
		.arg("panic-pending-stdin")
		.env_remove(cotter::DAEMON_ENV_VAR)
		.stdin(Stdio::piped())
		.stdout(Stdio::null())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawn foreground client");
	let _open_stdin = child.stdin.take().expect("piped stdin");
	let exit = wait_for_child_exit(&mut child);
	let mut stderr = String::new();
	child.stderr.take().expect("piped stderr").read_to_string(&mut stderr).expect("read stderr");
	assert!(!exit.success(), "{exit:?}");
	assert!(
		stderr.contains("cotter-probe: foreground panicked with a pending stdin read"),
		"{stderr:?}"
	);
}

fn the_foreground_client_exits_if_a_pending_task_blocks_on_drop() {
	use std::{
		io::Read as _,
		process::{Command, Stdio},
	};

	for (command, panics) in [("pending-drop", false), ("panic-pending-drop", true)] {
		let mut child = Command::new(env!("CARGO_BIN_EXE_app"))
			.arg(command)
			.env_remove(cotter::DAEMON_ENV_VAR)
			.stdout(Stdio::null())
			.stderr(Stdio::piped())
			.spawn()
			.expect("spawn foreground client");
		let exit = wait_for_child_exit(&mut child);
		let mut stderr = String::new();
		child.stderr.take().expect("piped stderr").read_to_string(&mut stderr).expect("read stderr");
		assert_eq!(exit.success(), !panics, "{command}: {exit:?}, {stderr:?}");
		assert!(stderr.contains("cotter-probe: dropping pending task"), "{stderr:?}");
		if panics {
			assert!(
				stderr.contains("cotter-probe: foreground panicked with a pending task"),
				"{stderr:?}"
			);
		}
	}
}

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

fn autostart_works_with_the_foreground_blocking_pool_occupied() {
	let address = address("autostart-with-busy-pool");
	let app = probe_client(config(&address).start_timeout(Duration::from_secs(5)));
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.max_blocking_threads(1)
		.build()
		.expect("test runtime")
		.block_on(async {
			let (occupied, wait_for_worker) = tokio::sync::oneshot::channel();
			let (release, wait_for_release) = std::sync::mpsc::channel();
			let blocker = tokio::task::spawn_blocking(move || {
				occupied.send(()).expect("report the occupied blocking pool");
				wait_for_release.recv_timeout(Duration::from_secs(10)).expect("release the worker");
			});
			wait_for_worker.await.expect("the blocking worker has started");

			let bump = app.bump().await;
			release.send(()).expect("release the blocking worker");
			blocker.await.expect("join the blocking worker");
			assert_eq!(bump.expect("launch and call the daemon with the blocking pool occupied"), 1);
			app.shutdown_daemon().await.expect("shut down the launched daemon");
		});
}

fn returning_from_main_cancels_before_main_state_destruction() {
	use std::{io::Write as _, process::Stdio};

	let address = address("main-returns");
	let mut child = daemon_command(&address)
		.env("COTTER_PROBE_RETURN_MAIN", "1")
		.stdin(Stdio::piped())
		.spawn()
		.expect("spawn daemon with a gated main loop");
	let mut instructions = child.stdin.take().expect("main and state release pipe");
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("RPC connection ready"), 1);

	instructions.write_all(b"r").expect("let the main loop return");
	wait_for_log(
		&address,
		"cotter-app-probe main state observed cancellation",
		Duration::from_secs(5),
	);
	wait_for_log(&address, "cotter-app-probe shutdown complete", Duration::from_secs(5));
	let error = cotter_transport_local::claim_application(&address)
		.err()
		.expect("the endpoint stays claimed during main state destruction");
	assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");

	instructions.write_all(b"d").expect("let main state destruction finish");
	let exit = wait_for_child_exit(&mut child);
	let log = read_log(&address);
	assert!(exit.success(), "{exit:?}, {log:?}");
	assert!(log.contains("cotter-app-probe main state dropped"), "{log:?}");
	let _replacement =
		cotter_transport_local::claim_application(&address).expect("endpoint released");
	drop(app);
}

fn forced_shutdown_reports_a_failed_main_loop() {
	use std::{io::Write as _, process::Stdio};

	for outcome in ["error", "panic"] {
		let address = address("failed-main-blocked-drop");
		let mut child = daemon_command(&address)
			.env("COTTER_PROBE_RETURN_MAIN", outcome)
			.stdin(Stdio::piped())
			.spawn()
			.expect("spawn daemon with a gated main loop");
		let mut instructions = child.stdin.take().expect("main and state release pipe");
		wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
		let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
		assert_eq!(block_on(app.bump()).expect("RPC connection ready"), 1);

		instructions.write_all(b"r").expect("let the main loop fail");
		wait_for_log(
			&address,
			"cotter-app-probe main state observed cancellation",
			Duration::from_secs(5),
		);
		// Keep the state destructor blocked until the watchdog exits the process.
		let exit = wait_for_child_exit(&mut child);
		let log = read_log(&address);
		assert_eq!(exit.code(), Some(1), "{outcome}: {exit:?}, {log:?}");
		assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
		assert!(!log.contains("cotter-app-probe main state dropped"), "{log:?}");
		drop(instructions);
		let _replacement =
			cotter_transport_local::claim_application(&address).expect("endpoint released");
		drop(app);
	}
}

fn shutdown_waits_for_main_thread_state_to_drop() {
	let address = address("main-cleanup");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_MAIN_CLEANUP_MS", "250")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("daemon running"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let log_at_shutdown = read_log(&address);
	let exit = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert!(log_at_shutdown.contains("cotter-app-probe main state dropped"), "{log_at_shutdown:?}");
	assert!(exit.success(), "{exit:?}");
}

fn cancelling_daemon_entry_shuts_down_the_worker_with_a_live_client() {
	use std::{io::Write as _, process::Stdio};

	let address = address("cancel-daemon-entry");
	let mut command = daemon_command(&address);
	#[cfg(unix)]
	command.env("COTTER_PROBE_CUSTOM_TERMINATE", "1");
	let mut child = command
		.env("COTTER_PROBE_CANCEL_DAEMON_ENTRY", "1")
		.stdin(Stdio::piped())
		.spawn()
		.expect("spawn daemon with a cancellable entry");
	let mut instructions = child.stdin.take().expect("test instruction pipe");
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("RPC connection ready"), 1);
	instructions.write_all(b"c").expect("cancel the daemon entry");

	wait_for_log(&address, "cotter-app-probe main state dropped", Duration::from_secs(5));
	wait_for_log(&address, "cotter-app-probe shutdown complete", Duration::from_secs(5));
	let deadline = Instant::now() + Duration::from_secs(5);
	let _replacement = loop {
		match cotter_transport_local::claim_application(&address) {
			Ok(listener) => break listener,
			Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}"),
		}
		assert!(Instant::now() < deadline, "the worker did not release the endpoint");
		std::thread::sleep(Duration::from_millis(20));
	};
	assert!(child.try_wait().expect("poll daemon process").is_none());
	drop(app);
	instructions.write_all(b"q").expect("let the probe process exit");
	assert!(wait_for_child_exit(&mut child).success());
}

fn the_shutdown_hook_can_wait_for_a_task_spawned_by_main() {
	let address = address("entry-task");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_WAIT_ENTRY_TASK", "1")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("daemon running"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let exit = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert!(exit.success(), "{exit:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
}

fn daemon_retires_when_the_application_main_thread_is_blocked() {
	let address = address("blocked-main");
	let mut child = spawn_direct_daemon(
		&address,
		&[
			("COTTER_PROBE_BLOCK_MAIN", "1"),
			("COTTER_PROBE_STARTUP_TIMER", "1"),
			("COTTER_PROBE_MAIN_TIMER", "1"),
			("COTTER_PROBE_BLOCK_WORKER_TASK", "1"),
		],
	);
	wait_for_log(&address, "cotter-app-probe blocking main", Duration::from_secs(5));
	wait_for_log(&address, "cotter-app-probe startup timer completed", Duration::from_secs(5));
	wait_for_log(&address, "cotter-app-probe main timer completed", Duration::from_secs(5));
	wait_for_log(&address, "cotter-app-probe blocking worker task", Duration::from_secs(5));

	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("RPC worker still handles requests"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let exit = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert!(exit.success(), "{exit:?}");
}

fn forced_shutdown_exits_with_the_only_tokio_worker_blocked() {
	let address = address("blocked-shutdown-worker");
	let mut child = spawn_direct_daemon(
		&address,
		&[
			("TOKIO_WORKER_THREADS", "1"),
			("COTTER_PROBE_BLOCK_MAIN", "1"),
			("COTTER_PROBE_BLOCK_SHUTDOWN_WORKER", "1"),
		],
	);
	let exit = wait_for_child_exit(&mut child);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe blocking main"), "{log:?}");
	assert!(log.contains("cotter-app-probe blocking the only Tokio worker"), "{log:?}");
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	assert_eq!(exit.code(), Some(0), "{exit:?}");
	let _replacement = cotter_transport_local::claim_application(&address)
		.expect("a replacement can claim the endpoint after forced exit");
}

#[cfg(unix)]
fn forced_shutdown_keeps_the_endpoint_claimed_until_exit() {
	use tokio::io::AsyncReadExt as _;

	let address = address("forced-claim");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_BLOCK_MAIN", "1"), ("COTTER_PROBE_SHUTDOWN_MS", "500")],
	);
	wait_for_log(&address, "cotter-app-probe blocking main", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown()).expect("start retirement");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	// Leave an accepted handshake open through process exit so a control drain would take time.
	let _pending = block_on(async {
		tokio::time::timeout(Duration::from_secs(3), async {
			let mut stream = local::connect(&address).await.expect("dial during retirement").compat();
			stream.read_u8().await.expect("read the retiring daemon's prelude");
			stream
		})
		.await
		.expect("retiring daemon accepts a handshake")
	});

	let deadline = Instant::now() + Duration::from_secs(5);
	let _replacement = loop {
		match cotter_transport_local::claim_application(&address) {
			Ok(listener) => break listener,
			Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}"),
		}
		if Instant::now() >= deadline {
			let _ = child.kill();
			let _ = child.wait();
			panic!("the retiring daemon held the endpoint past its shutdown deadline");
		}
		std::thread::sleep(Duration::from_millis(20));
	};
	// The kernel can release the descriptor just before waitpid reports exit.
	let exit = wait_for_child_exit_with_timeout(&mut child, Duration::from_millis(250));
	assert!(exit.success(), "{exit:?}");
}

fn a_panicking_shutdown_hook_exits_with_stderr_locked() {
	let address = address("blocked-stderr");
	let mut child = spawn_direct_daemon(
		&address,
		&[
			("COTTER_PROBE_BLOCK_MAIN", "1"),
			("COTTER_PROBE_BLOCK_STDERR", "1"),
			("COTTER_PROBE_PANIC", "shutdown"),
		],
	);
	wait_for_log(&address, "cotter-app-probe blocking main", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let exit = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert_eq!(exit.code(), Some(1), "{exit:?}");
	let _replacement =
		cotter_transport_local::claim_application(&address).expect("endpoint released");
}

#[cfg(unix)]
fn forced_shutdown_skips_the_blocked_native_exit_handler() {
	check_forced_shutdown("blocked-exit-handler", "", "cotter-app-probe shutdown complete", 0);
}

#[cfg(unix)]
fn a_panicking_shutdown_hook_skips_the_blocked_native_exit_handler() {
	check_forced_shutdown("panic-exit-handler", "shutdown", "cotter-probe: shutdown panicked", 1);
}

#[cfg(unix)]
fn check_forced_shutdown(name: &str, panic: &str, expected_log: &str, status: i32) {
	let address = address(name);
	let mut child = spawn_direct_daemon(
		&address,
		&[
			("COTTER_PROBE_BLOCK_MAIN", "1"),
			("COTTER_PROBE_BLOCK_EXIT_HANDLER", "1"),
			("COTTER_PROBE_PANIC", panic),
		],
	);
	wait_for_log(
		&address,
		"cotter-app-probe registered blocking exit handler",
		Duration::from_secs(5),
	);
	wait_for_log(&address, "cotter-app-probe blocking main", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("daemon running"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let released = wait_for_exit(&address, Duration::from_secs(5));
	let log = read_log(&address);
	let exit = wait_for_child_exit(&mut child);

	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert!(log.contains(expected_log), "{log:?}");
	assert!(released, "shutdown released the endpoint");
	assert_eq!(exit.code(), Some(status), "{exit:?}");
}

fn daemon_exits_when_an_entry_runtime_blocking_task_is_still_running() {
	check_exit_with_blocking_task(
		"blocked-entry-task",
		&[("COTTER_PROBE_BLOCK_ENTRY_TASK", "1")],
		"cotter-app-probe blocking entry task",
		0,
	);
}

fn daemon_exits_when_the_entry_runtime_blocking_pool_is_full() {
	check_exit_with_blocking_task(
		"full-entry-pool",
		&[("COTTER_PROBE_SINGLE_BLOCKING_THREAD", "1"), ("COTTER_PROBE_BLOCK_ENTRY_TASK", "1")],
		"cotter-app-probe blocking entry task",
		0,
	);
}

fn daemon_exits_when_a_worker_runtime_blocking_task_is_still_running() {
	check_exit_with_blocking_task(
		"blocked-worker-task",
		&[("COTTER_PROBE_BLOCK_WORKER_TASK", "1")],
		"cotter-app-probe blocking worker task",
		0,
	);
}

fn a_panicking_service_destructor_keeps_worker_shutdown_bounded() {
	let log = check_exit_with_blocking_task(
		"panic-service-drop",
		&[("COTTER_PROBE_BLOCK_WORKER_TASK", "1"), ("COTTER_PROBE_PANIC", "service-drop")],
		"cotter-app-probe blocking worker task",
		1,
	);
	assert!(log.contains("cotter-probe: service-drop panicked"), "{log:?}");
	assert!(log.contains("cotter: the daemon worker panicked"), "{log:?}");
}

fn a_blocked_connected_callback_does_not_hold_the_daemon_open() {
	check_exit_with_blocked_connection_hook("connected");
}

fn a_blocked_disconnected_callback_does_not_hold_the_daemon_open() {
	check_exit_with_blocked_connection_hook("disconnected");
}

fn check_exit_with_blocked_connection_hook(hook: &str) {
	let address = address(hook);
	let mut child = spawn_direct_daemon(
		&address,
		&[
			("TOKIO_WORKER_THREADS", "2"),
			("COTTER_PROBE_BLOCK_CONNECTION_HOOK", hook),
			("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "20"),
			("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS", "20"),
		],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	block_on(async {
		let stream =
			cotter_transport_local::connect_application(&address).await.expect("connect to the daemon");
		cotter::rpc::ClientConnection::connect_with(
			stream.compat(),
			ProbeApp::fingerprint(),
			Limits::default(),
		)
		.await
		.expect("complete the application handshake")
	});
	wait_for_log(&address, &format!("cotter-app-probe blocking {hook} hook"), Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(5), app.shutdown_daemon()).await });
	let log = read_log(&address);
	if !matches!(&shutdown, Ok(Ok(()))) {
		let _ = child.kill();
		let _ = child.wait();
		panic!("shutdown RPC failed: {shutdown:?}\n{log}");
	}
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	let exit = wait_for_child_exit(&mut child);
	assert!(exit.success(), "{exit:?}");
	let _replacement =
		cotter_transport_local::claim_application(&address).expect("endpoint released");
}

fn check_exit_with_blocking_task(
	name: &str,
	env: &[(&str, &str)],
	log_marker: &str,
	expected_exit: i32,
) -> String {
	let address = address(name);
	let mut child = spawn_direct_daemon(&address, env);
	wait_for_log(&address, log_marker, Duration::from_secs(5));
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("daemon running"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let exit = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	let log = read_log(&address);
	assert_eq!(exit.code(), Some(expected_exit), "{exit:?}, {log:?}");
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	assert!(log.contains("cotter-app-probe main state dropped"), "{log:?}");
	log
}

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

fn a_served_daemon_survives_past_its_startup_deadlines() {
	let address = address("pastgrace");
	let app = open_app(&address);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	// Hold the first connection idle past the readiness deadline and never-served grace.
	std::thread::sleep(ProbeApp::STARTUP_TIMEOUT + Duration::from_millis(200));
	assert_eq!(block_on(app.value()).expect("value"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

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

fn concurrent_clients_wait_for_the_daemon_that_claimed_the_endpoint() {
	let address = address("slow-init");
	let first = configured_client::<ProbeApp>(config(&address).limits(Limits {
		handshake: Some(Duration::from_millis(500)),
		..Limits::default()
	}));
	let call = {
		let first = first.clone();
		std::thread::spawn(move || block_on(first.bump()))
	};
	wait_for_log(&address, "refusing to serve", Duration::from_secs(5));

	let trace = ("COTTER_PROBE_TRACE_STARTUP", "1");
	let mut winner = spawn_direct_daemon(&address, &[trace, ("COTTER_PROBE_INIT_DELAY_MS", "4000")]);
	wait_for_log(&address, "cotter-app-probe waiting in init", Duration::from_secs(5));
	let mut loser = spawn_direct_daemon(&address, &[trace]);

	let second = open_app(&address);
	let second_value = block_on(second.bump()).expect("second client");
	let first_value =
		call.join().expect("client thread").expect("first client after its child exits");
	let mut values = [first_value, second_value];
	values.sort_unstable();
	assert_eq!(values, [1, 2]);

	let exit = wait_for_child_exit(&mut loser);
	assert!(!exit.success(), "{exit:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter: cannot bind"), "{log:?}");
	assert_eq!(log.matches("cotter-app-probe configuring").count(), 1, "{log:?}");
	assert_eq!(log.matches("cotter-app-probe initializing").count(), 1, "{log:?}");
	block_on(first.shutdown_daemon()).expect("shutdown the winning daemon");
	assert!(wait_for_child_exit(&mut winner).success());
}

fn a_daemon_stalled_in_config_releases_its_endpoint() {
	check_stalled_startup("config");
}

fn a_daemon_stalled_in_init_releases_its_endpoint() {
	check_stalled_startup("init");
}

fn worker_setup_failure_holds_the_endpoint_during_main_state_destruction() {
	use std::{
		io::Write as _,
		process::{Command, Stdio},
	};

	for (panic_at, stall) in [("fingerprint", false), ("root", false), ("root", true)] {
		let address = address("failed-worker");
		let log = std::fs::File::create(daemon_log_path(&address)).expect("worker failure log");
		let mut child = Command::new(std::env::current_exe().expect("test executable"))
			.env(cotter::DAEMON_ENV_VAR, address.to_string())
			.env(process_cases::DAEMON_MODE, "failed-worker-setup")
			.env("COTTER_PROBE_WORKER_PANIC_AT", panic_at)
			.env(
				"COTTER_PROBE_STALL_FAILED_WORKER_DROP",
				if stall {
					"1"
				} else {
					"0"
				},
			)
			.stdin(Stdio::piped())
			.stdout(log.try_clone().expect("clone log"))
			.stderr(log)
			.spawn()
			.expect("spawn daemon with a worker setup failure");
		let mut release = child.stdin.take().expect("main state release pipe");
		wait_for_log(
			&address,
			"dropping failed-worker main state on the entry thread",
			Duration::from_secs(5),
		);
		let check_until = Instant::now() + Duration::from_millis(250);
		while Instant::now() < check_until {
			let error = cotter_transport_local::claim_application(&address)
				.err()
				.expect("a replacement must wait for failed startup cleanup");
			assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");
			std::thread::sleep(Duration::from_millis(20));
		}
		if !stall {
			release.write_all(b"r").expect("let main state destruction finish");
		}
		let exit = wait_for_child_exit_with_timeout(&mut child, Duration::from_secs(8));
		let log = read_log(&address);
		assert!(log.contains("dropping failed-worker main state on the entry thread"), "{log:?}");
		assert!(log.contains(&format!("worker setup panic at {panic_at}")), "{log:?}");
		assert!(!log.contains("failed-worker task factory started"), "{log:?}");
		assert_eq!(
			exit.code(),
			Some(if stall {
				124
			} else {
				1
			}),
			"{exit:?}, {log:?}"
		);
		if !stall {
			assert!(log.contains("cotter: the daemon worker panicked"), "{log:?}");
			assert!(log.contains("cancelled before dropping failed-worker service"), "{log:?}");
			assert!(log.contains("cancelled before dropping failed-worker task factory"), "{log:?}");
		}
		let _replacement = cotter_transport_local::claim_application(&address)
			.expect("a replacement can claim the endpoint after the daemon exits");
	}
}

fn check_stalled_startup(hook: &str) {
	let address = address(hook);
	let mut stalled = spawn_direct_daemon(&address, &[("COTTER_PROBE_STALL_STARTUP", hook)]);
	wait_for_log(&address, &format!("cotter-app-probe blocked in {hook}"), Duration::from_secs(5));
	let error = cotter_transport_local::claim_application(&address)
		.err()
		.expect("the starting daemon holds the endpoint");
	assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");

	let exit = wait_for_child_exit_with_timeout(
		&mut stalled,
		ProbeApp::STARTUP_TIMEOUT + Duration::from_secs(5),
	);
	assert_eq!(exit.code(), Some(124), "{exit:?}");

	let mut replacement = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("replacement uses the released endpoint"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown replacement");
	assert!(wait_for_child_exit(&mut replacement).success());
}

fn the_launching_clients_timeout_keeps_the_shared_daemon_alive() {
	use cotter_app_probe::StartupCounter;

	let address = address("staggered-start");
	let launcher =
		configured_client::<StartupCounter>(config(&address).start_timeout(Duration::from_secs(4)));
	let call = std::thread::spawn(move || {
		block_on(async { tokio::time::timeout(Duration::from_secs(8), launcher.increment()).await })
	});
	wait_for_log(&address, "launching client's handshake held open", Duration::from_secs(5));

	let peer = configured_client::<StartupCounter>(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(peer.increment()).expect("second client uses the daemon"), 1);
	assert!(!call.is_finished(), "the second client must connect before the launch timeout");

	let fault = call
		.join()
		.expect("launcher thread")
		.expect("the startup deadline bounds the launch")
		.expect_err("the launching client's handshake was held open");
	assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
	assert!(fault.message.contains("timed out waiting"), "{fault:?}");

	assert_eq!(block_on(peer.increment()).expect("same daemon after the launch timeout"), 2);
	drop(peer);
	wait_for_log(&address, "staggered startup daemon released its endpoint", Duration::from_secs(5));
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

fn repeated_startup_timeouts_reap_launches_that_never_claim_the_endpoint() {
	let address = address("unclaimed-timeout");
	let app = probe_client(config(&address).start_timeout(Duration::from_millis(1500)));

	for expected in 1..=2 {
		let AppError::Protocol(fault) = block_on(app.bump()).expect_err("launcher never claims") else {
			panic!("expected a protocol fault");
		};
		assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
		assert!(fault.message.contains("timed out waiting"), "{fault:?}");
		let log = read_log(&address);
		let pids = unbound_pids(&log);
		assert_eq!(pids.len(), expected, "{log:?}");
		wait_for_launch_exit(pids[expected - 1]);
	}
}

fn cancelling_startup_reaps_a_launch_that_never_claims_the_endpoint() {
	let address = address("unclaimed-cancel");
	let app = open_app(&address);
	let runtime = block_on(async { tokio::runtime::Handle::current() });
	let call = runtime.spawn(async move { app.bump().await });

	let log = wait_for_log(&address, UNBOUND_PID, Duration::from_secs(5));
	let [pid] = unbound_pids(&log)[..] else {
		panic!("expected one launcher: {log:?}");
	};
	call.abort();
	assert!(block_on(call).expect_err("call was cancelled").is_cancelled());
	wait_for_launch_exit(pid);
}

fn the_first_dial_observes_the_startup_deadline() {
	let address = address("first-dial-deadline");
	let _listener = cotter_transport_local::claim_application(&address).expect("claim endpoint");
	let app = probe_client(
		config(&address).spawn_policy(SpawnPolicy::Never).start_timeout(Duration::from_millis(200)),
	);
	let result = block_on(async { tokio::time::timeout(Duration::from_secs(3), app.bump()).await })
		.expect("the startup deadline covers the first handshake");
	let AppError::Protocol(fault) = result.expect_err("the endpoint is not serving yet") else {
		panic!("expected a startup fault");
	};
	assert!(fault.message.contains("timed out waiting"), "{fault:?}");
}

#[cfg(unix)]
fn startup_recovers_after_replacing_a_fifo_log() {
	use std::{ffi::CString, os::unix::ffi::OsStrExt as _};

	let address = address("fifo-log");
	let log = daemon_log_path(&address);
	let path = CString::new(log.as_os_str().as_bytes()).expect("log path");
	// SAFETY: The path is NUL-terminated and belongs to the test directory.
	assert_eq!(
		unsafe { libc::mkfifo(path.as_ptr(), 0o600) },
		0,
		"{}",
		std::io::Error::last_os_error()
	);
	let app = open_app(&address);
	let result = block_on(async { tokio::time::timeout(Duration::from_secs(3), app.bump()).await })
		.expect("startup must reject a FIFO before reaching the startup timeout");
	let AppError::Protocol(fault) = result.expect_err("the daemon requires a regular log file")
	else {
		panic!("expected a protocol fault");
	};
	assert!(fault.message.contains("daemon log must be a regular file"), "{fault:?}");
	std::fs::remove_file(&log).expect("remove FIFO");
	std::fs::write(&log, []).expect("replace FIFO with a regular file");
	assert_eq!(block_on(app.bump()).expect("same client starts daemon after log replacement"), 1);
	block_on(app.shutdown_daemon()).expect("shutdown the daemon");
	assert!(read_log(&address).contains("cotter-app-probe shutdown complete"));
}

fn an_oversized_start_timeout_returns_a_configuration_fault() {
	let address = address("oversized-timeout");
	let app = probe_client(config(&address).start_timeout(Duration::MAX));
	let AppError::Protocol(startup) = block_on(app.bump()).expect_err("unrepresentable deadline")
	else {
		panic!("expected a protocol fault");
	};
	let shutdown = block_on(app.shutdown_daemon()).expect_err("unrepresentable shutdown deadline");
	assert_eq!(startup, shutdown);
	assert_eq!(startup.kind, FaultKind::Internal);
	assert_eq!(startup.message, "the configured start_timeout is too large to represent a deadline");
}

fn a_daemon_that_exits_early_is_reported_with_its_output() {
	let address = address("broken");
	let app = configured_client::<ProbeApp>(config(&address));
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

fn an_idle_policy_closes_the_link_and_the_next_call_reconnects() {
	let address = address("idle");
	let config = config(&address).idle_timeout(Duration::from_millis(100));
	let app = probe_client(config);
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	// Let the client's idle deadline close the connection; the daemon runs out of work and exits,
	// so the next call starts a fresh daemon with fresh state.
	std::thread::sleep(Duration::from_millis(500));
	assert_eq!(block_on(app.bump()).expect("bump"), 1);

	drop(app);
	assert!(wait_for_exit(&address, Duration::from_secs(5)));
}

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

fn the_address_remains_claimed_while_the_shutdown_hook_runs() {
	let address = address("retiring");
	// Keep this longer than the Windows named-pipe connect retry window (1s), so the post-shutdown
	// dial cannot outlast the hook.
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "3000")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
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

fn shutdown_daemon_waits_for_the_shutdown_hook() {
	let address = address("awaithook");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "600")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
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

fn shutdown_daemon_after_a_root_stop_awaits_the_existing_shutdown() {
	let address = address("awaitstop");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "600")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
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

fn shutdown_daemon_is_a_noop_when_no_daemon_is_running() {
	let address = address("nodmn");
	let app = open_app(&address);
	block_on(app.shutdown_daemon()).expect("nothing to shut down");
	assert!(block_on(local::connect(&address)).is_err(), "must not start a daemon");
	assert!(!daemon_log_path(&address).exists(), "must not open a daemon log");
}

fn a_relaunch_during_shutdown_waits_for_the_old_daemon() {
	let address = address("relaunch");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "800")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let stopper = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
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

fn an_ordinary_call_times_out_while_the_old_daemon_keeps_cleaning_up() {
	let address = address("calltimeout");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "1500")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let stopper = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(stopper.shutdown()).expect("root stop");
	wait_for_log(&address, "cotter-app-probe shutdown cancelled=true", Duration::from_secs(5));

	let app = probe_client(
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

#[cfg(unix)]
fn a_replacement_that_never_binds_reports_a_startup_timeout() {
	use cotter::{
		Listener,
		rpc::{HandshakeResponse, Limits, accept_with_policy},
	};

	let address = address("replacement-timeout");
	let mut listener = bind_application(&address).expect("bind retiring mock daemon");
	let app = configured_client::<ProbeApp>(config(&address).start_timeout(Duration::from_secs(2)));
	let ((), result) = block_on(async {
		listener.prepare().expect("prepare retiring mock daemon");
		let retire = async move {
			let stream = tokio::time::timeout(Duration::from_secs(5), listener.accept())
				.await
				.expect("client dials the retiring listener")
				.expect("accept");
			let response = accept_with_policy(stream.compat(), Limits::default(), |_| {
				HandshakeResponse::<()>::ShuttingDown
			})
			.await
			.expect("send shutdown response");
			assert!(response.is_none());
			drop(listener);
		};
		tokio::join!(retire, app.bump())
	});
	let AppError::Protocol(fault) = result.expect_err("the replacement never binds") else {
		panic!("expected a protocol fault");
	};
	let log = read_log(&address);
	let [pid] = unbound_pids(&log)[..] else {
		panic!("expected one replacement launcher: {log:?}");
	};
	assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
	assert!(fault.message.contains("timed out waiting"), "{fault:?}");
	wait_for_launch_exit(pid);
}

fn an_application_call_retries_a_handshake_cut_off_by_listener_release() {
	let address = address("appcut");
	let listener = bind_application(&address).expect("bind");
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			let stream = listener.accept().await.expect("accept");
			assert!(cut_off_handshake(stream).await, "client wrote the RPC prelude");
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

async fn cut_off_handshake(stream: <local::LocalListener as cotter::Listener>::Connection) -> bool {
	use std::io::ErrorKind;

	use tokio::io::AsyncReadExt as _;

	// The client writes the prelude only after transport authentication succeeds.
	let mut stream = stream.compat();
	match tokio::time::timeout(Duration::from_secs(3), stream.read_u8())
		.await
		.expect("handshake begins")
	{
		Ok(_) => true,
		Err(error)
			if matches!(
				error.kind(),
				ErrorKind::UnexpectedEof
					| ErrorKind::BrokenPipe
					| ErrorKind::ConnectionReset
					| ErrorKind::ConnectionAborted
					| ErrorKind::NotConnected
			) =>
		{
			false
		}
		Err(error) => panic!("could not read the start of the client prelude: {error}"),
	}
}

fn a_handshake_retry_that_never_succeeds_reports_the_last_cause() {
	let address = address("retrytimeout");
	let listener = bind_application(&address).expect("bind");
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
			let mut saw_prelude = false;
			while !server_stop.load(Ordering::Relaxed) {
				tokio::select! {
					biased;
					_ = tokio::time::sleep(Duration::from_millis(5)) => {}
					stream = listener.accept() => {
						if let Ok(stream) = stream {
							// The deadline may close the last attempt before it can write.
							saw_prelude |= cut_off_handshake(stream).await;
						}
					}
				}
			}
			saw_prelude
		})
	});
	ready_rx.recv().expect("listener ready");

	let app = probe_client(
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
	assert!(server.join().expect("server thread"), "at least one RPC prelude was cut off");
}

fn shutdown_daemon_retries_when_listener_release_cuts_off_the_handshake() {
	let address = address("controllost");
	let listener = bind_application(&address).expect("bind");
	let (ready_tx, ready_rx) = std::sync::mpsc::channel();
	let server = std::thread::spawn(move || {
		let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
		runtime.block_on(async move {
			use cotter::Listener;
			let mut listener = listener;
			listener.prepare().expect("prepare");
			let _ = ready_tx.send(());
			let stream = listener.accept().await.expect("accept");
			assert!(cut_off_handshake(stream).await, "client wrote the RPC prelude");
			drop(listener);
		});
	});
	ready_rx.recv().expect("listener ready");

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("a handshake cut off by listener release is completion");
	server.join().expect("server thread");
}

#[cfg(windows)]
fn shutdown_daemon_times_out_while_the_only_pipe_instance_is_busy() {
	let address = address("controlbusy");
	let _listener = cotter_transport_local::claim_application(&address).expect("claim pipe");
	let app = probe_client(config(&address).start_timeout(Duration::from_millis(1500)));
	let result = block_on(async {
		let _occupied = local::connect(&address).await.expect("occupy the startup pipe");
		tokio::time::timeout(Duration::from_secs(5), app.shutdown_daemon()).await
	})
	.expect("shutdown respects the startup timeout");
	let fault = result.expect_err("a busy startup pipe cannot confirm shutdown");
	assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
	assert!(fault.message.contains("confirm shutdown"), "{fault:?}");
}

fn shutdown_daemon_times_out_waiting_for_status_after_the_handshake() {
	use cotter::{
		Listener,
		rpc::{HandshakeResponse, accept_with_policy},
	};

	let address = address("controlsilent");
	let mut listener = bind_application(&address).expect("bind");
	let app = probe_client(config(&address).start_timeout(Duration::from_millis(500)));
	let result = block_on(async {
		listener.prepare().expect("prepare");
		let (finished, keep_open) = tokio::sync::oneshot::channel();
		let peer = async {
			let stream = tokio::time::timeout(Duration::from_secs(2), listener.accept())
				.await
				.expect("client dials")
				.expect("accept");
			let _accepted = accept_with_policy(stream.compat(), Limits::default(), |application| {
				HandshakeResponse::Accept {
					application,
					object: Arc::new(Object::new()),
					tag: (),
				}
			})
			.await
			.expect("control handshake succeeds")
			.expect("connection accepted");
			// Hold the connection open without dispatching the status request.
			let _ = keep_open.await;
		};
		let client = async {
			let result = tokio::time::timeout(Duration::from_secs(3), app.shutdown_daemon()).await;
			let _ = finished.send(());
			result
		};
		let ((), result) = tokio::join!(peer, client);
		result
	})
	.expect("shutdown respects the startup timeout after connecting");
	let fault = result.expect_err("shutdown was never confirmed");
	assert_eq!(fault.kind, FaultKind::Disconnected, "{fault:?}");
	assert!(fault.message.contains("confirm shutdown"), "{fault:?}");
}

#[cfg(unix)]
fn shutdown_daemon_returns_when_the_daemon_dies_during_cleanup() {
	let address = address("abruptexit");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "3000")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let pid = child.id();

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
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

fn shutdown_daemon_keeps_waiting_when_its_control_connection_drops() {
	let address = address("controldrop");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_SHUTDOWN_MS", "1500")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(
		config(&address)
			.spawn_policy(SpawnPolicy::Never)
			.start_timeout(Duration::from_secs(1))
			.idle_timeout(Duration::from_millis(5)),
	);
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() >= Duration::from_millis(1400),
		"shutdown_daemon returned before cleanup finished: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

fn control_connections_bypass_the_application_lifecycle() {
	let address = address("controlhooks");
	let mut child = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
	let log = read_log(&address);
	assert!(!log.contains("cotter-app-probe connected"), "{log:?}");
	assert!(!log.contains("cotter-app-probe disconnected"), "{log:?}");
}

fn an_unbounded_shutdown_drain_waits_for_tracked_work() {
	let address = address("nobound");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "none"), ("COTTER_PROBE_CHECK_CLOSED_REGISTRATION", "1")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.keep_alive(300)).expect("keep alive");
	let started = Instant::now();
	block_on(app.shutdown_daemon()).expect("shutdown daemon");
	assert!(
		started.elapsed() >= Duration::from_millis(250),
		"the drain should wait for the tracked task: {:?}",
		started.elapsed()
	);
	let log = read_log(&address);
	assert!(log.contains("cotter-app-probe rejected late task"), "{log:?}");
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

fn an_unbounded_abort_grace_waits_for_aborted_tasks_to_unwind() {
	let address = address("abortnone");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "50"), ("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS", "none")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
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

fn a_short_shutdown_drain_aborts_tracked_work_after_the_grace() {
	let address = address("bounded");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_SHUTDOWN_DRAIN_MS", "100"), ("COTTER_PROBE_SHUTDOWN_ABORT_GRACE_MS", "0")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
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

fn a_panicking_start_hook_exits_nonzero_with_its_log() {
	let address = address("pstart");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "start")]);
	let status = child.wait().expect("wait");
	assert!(!status.success(), "a panicking start must fail the daemon process");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: start panicked"), "{log:?}");
}

fn a_panicking_server_main_runs_daemon_cleanup() {
	for mode in ["main-construction", "main-poll"] {
		let address = address(mode);
		let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", mode)]);
		let exit = wait_for_child_exit(&mut child);
		let log = read_log(&address);
		assert!(!exit.success(), "{mode}: {exit:?}, {log:?}");
		assert!(log.contains(&format!("cotter-probe: {mode} panicked")), "{log:?}");
		assert!(log.contains("cotter-app-probe main state dropped"), "{log:?}");
		let drained = log.find("cotter-app-probe tracked startup work drained").expect(&log);
		let shutdown = log.find("cotter-app-probe shutdown cancelled=true").expect(&log);
		assert!(drained < shutdown, "{log:?}");
		assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
		assert!(
			wait_for_exit(&address, Duration::from_secs(5)),
			"endpoint still reachable after {mode}"
		);
	}
}

fn a_panicking_connected_hook_does_not_wedge_the_daemon() {
	let address = address("pconn");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "connected")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
	assert!(block_on(app.value()).is_err(), "the panicked connection task should fail the call");
	let status = child.wait().expect("wait");
	assert!(status.success(), "the daemon should exit cleanly after the task panic: {status:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: connected panicked"), "{log:?}");
}

fn a_panicking_disconnected_hook_does_not_wedge_the_daemon() {
	let address = address("pdisc");
	let mut child = spawn_direct_daemon(&address, &[("COTTER_PROBE_PANIC", "disconnected")]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
	assert_eq!(block_on(app.value()).expect("value"), 0);
	drop(app);
	let status = child.wait().expect("wait");
	assert!(status.success(), "the daemon should exit cleanly after the task panic: {status:?}");
	let log = read_log(&address);
	assert!(log.contains("cotter-probe: disconnected panicked"), "{log:?}");
}

fn a_panicking_shutdown_hook_waits_for_main_state_to_drop() {
	let address = address("pstop");
	let mut child = spawn_direct_daemon(
		&address,
		&[("COTTER_PROBE_PANIC", "shutdown"), ("COTTER_PROBE_MAIN_CLEANUP_MS", "250")],
	);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
	assert_eq!(block_on(app.bump()).expect("daemon running"), 1);
	let shutdown =
		block_on(async { tokio::time::timeout(Duration::from_secs(8), app.shutdown_daemon()).await });
	let log = read_log(&address);
	let status = wait_for_child_exit(&mut child);
	shutdown.expect("shutdown deadline").expect("shutdown RPC");
	assert_eq!(status.code(), Some(1), "{status:?}");
	assert!(log.contains("cotter-app-probe main state dropped"), "{log:?}");
	assert!(log.contains("cotter-probe: shutdown panicked"), "{log:?}");
}

fn spawn_policy_never_does_not_start_a_daemon() {
	let address = address("never");
	let config = config(&address).spawn_policy(SpawnPolicy::Never);
	let app = probe_client(config);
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
impl Application for OtherService {
	type Error = Fault;
}

fn shutdown_daemon_rejects_an_incompatible_daemon() {
	let address = address("badapp");
	let mut child = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let other = configured_client::<OtherService>(config(&address).spawn_policy(SpawnPolicy::Never));
	let fault = block_on(other.shutdown_daemon())
		.expect_err("an incompatible daemon must reject the control connection");
	assert_eq!(fault.kind, FaultKind::IncompatibleDaemon, "{fault:?}");
	assert!(
		child.try_wait().expect("try_wait").is_none(),
		"the incompatible daemon must still be running"
	);

	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	block_on(app.shutdown_daemon()).expect("the matching application can shut it down");
	let status = child.wait().expect("wait");
	assert!(status.success(), "{status:?}");
}

fn an_incompatible_daemon_is_reported_with_reason_running_and_hint() {
	let address = address("incompatible");
	let listener = bind_application(&address).expect("bind");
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
	let app = probe_client(config);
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

#[allow(dead_code, reason = "the fixture mirrors the probe's full RPC schema")]
mod renamed_rpc {
	use cotter::rpc::{Cap, rpc};
	use cotter_app_probe::AppError;

	#[rpc(wire_id = "cotter_app_probe::Child")]
	pub trait Session {
		async fn double(&self, value: u64) -> Result<u64, AppError>;
	}

	macro_rules! app_service {
		($bump_result:ty) => {
			#[rpc(wire_id = "cotter_app_probe::AppRoot")]
			pub trait AppService {
				async fn bump(&self) -> Result<$bump_result, AppError>;
				async fn value(&self) -> Result<u64, AppError>;
				async fn keep_alive(&self, millis: u64) -> Result<(), AppError>;
				async fn shutdown(&self) -> Result<(), AppError>;
				async fn open(&self) -> Result<Cap<SessionClient>, AppError>;
				async fn open_delayed(&self, millis: u64) -> Result<Cap<SessionClient>, AppError>;
				#[cotter(detached)]
				async fn wedge(&self) -> Result<(), AppError>;
			}
		};
	}

	app_service!(u64);

	pub mod changed_schema {
		use super::{AppError, Cap, SessionClient, rpc};

		app_service!(u32);
	}
}

fn pinned_wire_ids_preserve_compatibility_with_the_legacy_daemon() {
	use cotter::rpc::{CapInterface, ClientConnection, Proxy};
	use cotter_app_probe::ChildClient;

	// The unpinned probe's fingerprints before wire_id support.
	assert_eq!(ProbeApp::fingerprint(), 0x2aa5_a4df_80e2_752a);
	let legacy_child_id = 0x8b94_b47b_8616_b59e;
	assert_eq!(ChildClient::cap_interface_id(), legacy_child_id);
	assert_eq!(renamed_rpc::SessionClient::cap_interface_id(), legacy_child_id);

	let address = address("pinned-wire");
	let mut daemon = spawn_direct_daemon(&address, &[]);
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));

	let connect = |fingerprint| {
		let address = &*address;
		async move {
			let stream = cotter_transport_local::connect_application(address)
				.await
				.map_err(|error| Fault::disconnected(error.to_string()))?;
			ClientConnection::connect(stream.compat(), fingerprint).await
		}
	};
	let outcomes = block_on(async {
		tokio::time::timeout(Duration::from_secs(5), async {
			let fingerprint = <Proxy as renamed_rpc::AppService>::interface_id();
			let connection = connect(fingerprint).await?;
			let compatible = async {
				let app = renamed_rpc::AppServiceClient::from(connection.proxy().clone());
				app.open().await?.double(7).await
			}
			.await;
			let changed_fingerprint = <Proxy as renamed_rpc::changed_schema::AppService>::interface_id();
			let incompatible = connect(changed_fingerprint).await.map(drop);
			// Keep the daemon from retiring before it can reject the changed schema.
			drop(connection);
			Ok::<_, Fault>((compatible, incompatible))
		})
		.await
	});

	let original = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	let shutdown = block_on(original.shutdown_daemon());
	let status = wait_for_child_exit(&mut daemon);
	shutdown.expect("stop the probe daemon");
	assert!(status.success(), "{status:?}");

	let (compatible, incompatible) = outcomes
		.expect("both connections must finish within the deadline")
		.expect("complete the compatible handshake");
	assert_eq!(compatible.expect("call the renamed capability"), 14);
	let fault = incompatible.expect_err("the schema change must fail the handshake");
	assert_eq!(fault.kind, FaultKind::IncompatibleDaemon, "{fault:?}");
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
fn selected_signals_are_delivered_to_the_daemon_subscription() {
	let address = address("managed-signals");
	let mut child = daemon_command_for(&address, std::env::current_exe().expect("test executable"))
		.env(process_cases::DAEMON_MODE, "managed-signals")
		.spawn()
		.expect("spawn daemon with a managed signal subscription");
	wait_for_log(&address, "managed signal probe received SIGUSR1", Duration::from_secs(5));
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	assert_eq!(block_on(app.bump()).expect("SIGUSR1 kept the daemon serving"), 1);

	let pid = child.id().try_into().expect("process id");
	let send_terminate = || {
		// SAFETY: the test owns the live process and SIGTERM is a valid signal.
		assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
	};
	send_terminate();
	wait_for_log(&address, "managed signal probe received its first SIGTERM", Duration::from_secs(5));
	assert_eq!(block_on(app.bump()).expect("the first SIGTERM kept the daemon serving"), 2);
	send_terminate();
	let exit = wait_for_child_exit(&mut child);
	let log = read_log(&address);
	assert!(exit.success(), "{exit:?}, {log:?}");
	assert!(log.contains("managed signal probe closed its subscription"), "{log:?}");
	assert!(log.contains("managed signal probe dispositions restored"), "{log:?}");
}

#[cfg(unix)]
fn invalid_and_conflicting_signal_registrations_fail_startup() {
	for (mode, message) in [
		("invalid-signals", "cannot be selected for daemon delivery"),
		("conflicting-signals", "already has a non-default disposition"),
	] {
		let address = address(mode);
		let mut child = daemon_command_for(&address, std::env::current_exe().expect("test executable"))
			.env(process_cases::DAEMON_MODE, mode)
			.spawn()
			.expect("spawn daemon with invalid signal setup");
		let exit = wait_for_child_exit(&mut child);
		let log = read_log(&address);
		assert_eq!(exit.code(), Some(1), "{exit:?}, {log:?}");
		assert!(log.contains(message), "{log:?}");
		assert!(log.contains("managed signal probe dispositions restored"), "{log:?}");
		let _replacement =
			cotter_transport_local::claim_application(&address).expect("endpoint released");
	}
}

#[cfg(unix)]
fn unix_default_signal_behavior_resumes_after_daemon_entry_returns() {
	use std::{os::unix::process::ExitStatusExt as _, process::Stdio};

	let address = address("signal-after-daemon");
	let mut child = daemon_command(&address)
		.env("COTTER_PROBE_KEEP_RUNNING_AFTER_DAEMON", "1")
		.stdin(Stdio::piped())
		.spawn()
		.expect("spawn daemon with a surviving entry");
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	wait_for_log(&address, "cotter-app-probe started", Duration::from_secs(5));
	assert_eq!(block_on(app.bump()).expect("RPC connection ready"), 1);
	block_on(app.shutdown_daemon()).expect("shut down daemon");
	wait_for_log(&address, "cotter-app-probe daemon entry returned", Duration::from_secs(5));
	assert!(child.try_wait().expect("poll surviving process").is_none());

	// SAFETY: the child is still alive and owns this process ID.
	assert_eq!(unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) }, 0);
	assert_eq!(wait_for_child_exit(&mut child).signal(), Some(libc::SIGINT));
}

#[cfg(unix)]
fn a_signal_at_readiness_is_handled_before_the_watcher_can_run() {
	use std::{io::Write as _, process::Stdio};

	let address = address("signal-at-ready");
	let mut command = daemon_command(&address);
	command
		.env("TOKIO_WORKER_THREADS", "1")
		.env("COTTER_PROBE_SIGNAL_AT_READY", "1")
		.stdin(Stdio::piped());
	// The first-connection grace is five seconds. Only a signal can retire this daemon sooner.
	let deadline = Instant::now() + Duration::from_secs(4);
	let mut child = command.spawn().expect("spawn daemon with a gated worker");
	let mut gate = child.stdin.take().expect("worker release pipe");
	wait_for_log(
		&address,
		"cotter-app-probe handled signal at readiness",
		deadline.saturating_duration_since(Instant::now()),
	);
	gate.write_all(b"r").expect("release the worker after delivery");

	let exit = wait_for_child_exit_with_timeout(
		&mut child,
		deadline.saturating_duration_since(Instant::now()),
	);
	let log = read_log(&address);
	assert!(exit.success(), "{exit:?}, {log:?}");
	assert!(log.contains("cotter-app-probe main state dropped"), "{log:?}");
	assert!(log.contains("cotter-app-probe shutdown complete"), "{log:?}");
}

#[cfg(unix)]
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
	let app = probe_client(config);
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
fn dropping_a_detached_call_and_application_closes_the_lazy_connection() {
	use cotter::{
		Listener as _,
		rpc::{BoxFuture, Fault, Handles, Limits, Object, Part, Reply, serve_with},
	};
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

	let address = address("detached-lazy");
	let app = probe_client(config(&address).spawn_policy(SpawnPolicy::Never));
	let mut listener = bind_application(&address).expect("bind");
	let runtime =
		tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
	runtime.block_on(async {
		let started = Arc::new(Notify::new());
		let server_started = started.clone();
		let object = Arc::new(Object::new().with(Arc::new(WedgePart {
			started: server_started,
		})));
		let application = <ProbeApp as ApplicationRpc>::fingerprint();
		let mut server = tokio::spawn(async move {
			let io = listener.accept().await.expect("accept");
			serve_with(
				io.compat(),
				object,
				application,
				Limits {
					drain: Duration::from_millis(20),
					..Limits::default()
				},
			)
			.await
		});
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
}

mod daemon_entry {
	use super::*;

	#[cotter::main]
	pub async fn main() -> std::process::ExitCode {
		ProbeApp::run().await
	}
}

#[cfg(unix)]
mod managed_signals {
	use std::process::ExitCode;

	use super::*;

	struct ManagedSignals<const FIRST: i32, const SECOND: i32>(Arc<ProbeApp>);

	impl<const FIRST: i32, const SECOND: i32> Application for ManagedSignals<FIRST, SECOND> {
		type Error = AppError;
	}

	impl<const FIRST: i32, const SECOND: i32> ApplicationRpc for ManagedSignals<FIRST, SECOND> {
		type Client = ();

		fn fingerprint() -> u64 {
			ProbeApp::fingerprint()
		}

		fn new_client(_: cotter::rpc::Proxy) {}

		fn root_object(app: Arc<Self>) -> Arc<Object> {
			ProbeApp::root_object(app.0.clone())
		}

		fn name() -> &'static str {
			"managed-signals"
		}
	}

	impl<const FIRST: i32, const SECOND: i32> cotter::ApplicationClient
		for ManagedSignals<FIRST, SECOND>
	{
		async fn main(_: cotter::Client<Self>) -> ExitCode {
			unreachable!("the fixture runs only as a daemon");
		}
	}

	impl<const FIRST: i32, const SECOND: i32> ApplicationServer for ManagedSignals<FIRST, SECOND> {
		const UNIX_SIGNALS: &'static [i32] = &[FIRST, SECOND];
		type MainState = (cotter_app_probe::ProbeMainState, tokio::sync::broadcast::Receiver<i32>);

		fn init(ctx: &mut cotter::ServerInitContext) -> Result<(Self, Self::MainState), AppError> {
			let events = ctx.server().subscribe_signals().expect("subscribe before readiness");
			let (app, state) = ProbeApp::init(ctx)?;
			Ok((Self(Arc::new(app)), (state, events)))
		}

		async fn main(
			ctx: &cotter::ServerContext,
			(_, events): &mut Self::MainState,
		) -> Result<(), AppError> {
			// SAFETY: the selected SIGUSR1 handler is installed before readiness.
			assert_eq!(unsafe { libc::raise(libc::SIGUSR1) }, 0);
			assert_eq!(events.recv().await, Ok(libc::SIGUSR1));
			println!("managed signal probe received SIGUSR1");
			assert_eq!(events.recv().await, Ok(libc::SIGTERM));
			println!("managed signal probe received its first SIGTERM");
			assert_eq!(events.recv().await, Ok(libc::SIGTERM));
			ctx.shutdown();
			assert_eq!(events.recv().await, Err(tokio::sync::broadcast::error::RecvError::Closed));
			println!("managed signal probe closed its subscription");
			Ok(())
		}
	}

	#[cotter::main]
	pub async fn main() -> ExitCode {
		let mode = std::env::var(process_cases::DAEMON_MODE).expect("managed signal probe mode");
		let conflict = mode == "conflicting-signals";
		let usr2 = if conflict {
			libc::SIG_IGN
		} else {
			libc::SIG_DFL
		};
		let dispositions = [
			(libc::SIGINT, libc::SIG_DFL),
			(libc::SIGTERM, libc::SIG_DFL),
			(libc::SIGUSR1, libc::SIG_DFL),
			(libc::SIGUSR2, usr2),
		];
		// SAFETY: this subprocess sets known dispositions before Cotter installs any handlers.
		for (signal, action) in dispositions {
			assert_ne!(unsafe { libc::signal(signal, action) }, libc::SIG_ERR);
		}
		let result = match mode.as_str() {
			"invalid-signals" => ManagedSignals::<{ libc::SIGKILL }, { libc::SIGUSR1 }>::run().await,
			"conflicting-signals" => ManagedSignals::<{ libc::SIGUSR1 }, { libc::SIGUSR2 }>::run().await,
			_ => ManagedSignals::<{ libc::SIGUSR1 }, { libc::SIGTERM }>::run().await,
		};
		// SAFETY: daemon mode has returned. Check that the restored action matches each original.
		for (signal, action) in dispositions {
			assert_eq!(unsafe { libc::signal(signal, action) }, action, "signal {signal}");
		}
		println!("managed signal probe dispositions restored");
		result
	}
}

mod failed_worker_setup {
	use std::process::ExitCode;

	use tokio_util::sync::CancellationToken;

	use super::*;

	struct FailedWorker {
		_service: WaitForCancellation,
	}
	struct MainState(std::thread::ThreadId);

	struct WaitForCancellation(&'static str, CancellationToken);

	impl Drop for WaitForCancellation {
		fn drop(&mut self) {
			// A separate runtime lets the destructor wait even when it is called on the worker.
			std::thread::scope(|scope| {
				scope
					.spawn(|| {
						tokio::runtime::Builder::new_current_thread()
							.build()
							.expect("cancellation waiter runtime")
							.block_on(self.1.cancelled());
					})
					.join()
					.expect("wait for server cancellation");
			});
			println!("cancelled before dropping {}", self.0);
		}
	}

	impl Drop for MainState {
		fn drop(&mut self) {
			use std::io::Read as _;

			assert_eq!(self.0, std::thread::current().id());
			println!("dropping failed-worker main state on the entry thread");
			if std::env::var("COTTER_PROBE_STALL_FAILED_WORKER_DROP").as_deref() == Ok("1") {
				loop {
					std::thread::park();
				}
			}
			std::io::stdin().read_exact(&mut [0]).expect("wait for permission to drop main state");
		}
	}

	impl Application for FailedWorker {
		type Error = AppError;
	}

	impl ApplicationRpc for FailedWorker {
		type Client = ();

		fn fingerprint() -> u64 {
			if std::env::var("COTTER_PROBE_WORKER_PANIC_AT").as_deref() == Ok("fingerprint") {
				panic!("worker setup panic at fingerprint");
			}
			ProbeApp::fingerprint()
		}

		fn new_client(_: cotter::rpc::Proxy) -> Self::Client {}

		fn root_object(_: Arc<Self>) -> Arc<Object> {
			panic!("worker setup panic at root");
		}

		fn name() -> &'static str {
			"failed-worker-setup"
		}
	}

	impl cotter::ApplicationClient for FailedWorker {
		async fn main(_: cotter::Client<Self>) -> ExitCode {
			unreachable!("the fixture runs only as a daemon");
		}
	}

	impl ApplicationServer for FailedWorker {
		const STARTUP_TIMEOUT: Duration = Duration::from_secs(3);
		type MainState = MainState;

		fn init(ctx: &mut cotter::ServerInitContext) -> Result<(Self, Self::MainState), AppError> {
			let token = ctx.server().cancellation_token().clone();
			let factory = WaitForCancellation("failed-worker task factory", token.clone());
			ctx.spawn(move || {
				println!("failed-worker task factory started");
				async move { drop(factory) }
			});
			let app = Self {
				_service: WaitForCancellation("failed-worker service", token),
			};
			Ok((app, MainState(std::thread::current().id())))
		}
	}

	#[cotter::main]
	pub async fn main() -> ExitCode {
		FailedWorker::run().await
	}
}

mod staggered_daemon {
	use std::process::ExitCode;

	use cotter::{DAEMON_ENV_VAR, Listener as _, rpc::accept_with};
	use cotter_app_probe::StartupCounter;
	use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

	use super::*;

	#[cotter::main]
	pub async fn main() -> ExitCode {
		assert_eq!(std::env::var(DAEMON_ENV_VAR).expect("daemon role marker"), "");
		let raw = std::env::var(DAEMON_LAUNCH_ENV).expect("private launch data");
		let (handoff, address) = raw
			.strip_prefix("cotter-launch-v1\n")
			.and_then(|marker| marker.split_once('\n'))
			.expect("autostart marker with handoff");
		let address = local::parse_address(address).expect("valid daemon address");
		tokio::time::timeout(Duration::from_secs(15), async {
			let mut listener = bind_application(&address).expect("bind");
			listener.prepare().expect("prepare");

			// Acknowledge the private launch handoff before simulating the RPC daemon.
			#[cfg(unix)]
			let mut stream = {
				use std::os::{fd::AsFd as _, unix::net::UnixStream};

				assert_eq!(handoff, "stdin");
				let inherited = std::io::stdin().as_fd().try_clone_to_owned().expect("handoff fd");
				let stream = UnixStream::from(inherited);
				stream.set_nonblocking(true).expect("set nonblocking");
				let mut stream = tokio::net::UnixStream::from_std(stream).expect("open handoff stream");
				stream.write_u8(2).await.expect("claim");
				stream
			};
			#[cfg(windows)]
			let mut stream = {
				let handoff = local::parse_address(handoff).expect("valid handoff address");
				cotter_transport_local::connect_application(&handoff)
					.await
					.expect("connect to launcher")
					.compat()
			};
			assert_eq!(stream.read_u8().await.expect("launch permission"), 1);
			stream.write_u8(1).await.expect("acknowledge launch permission");
			drop(stream);

			let pending = listener.accept().await.expect("accept launching client");
			println!("launching client's handshake held open");

			let stream = listener.accept().await.expect("accept second client");
			let root = StartupCounter::root_object(Arc::new(StartupCounter::default()));
			let connection =
				accept_with(stream.compat(), root, StartupCounter::fingerprint(), Limits::default())
					.await
					.expect("second client's handshake");
			let _ = connection.run(None).await;
			drop(pending);
			drop(listener);
			println!("staggered startup daemon released its endpoint");
		})
		.await
		.expect("staggered startup fixture deadline");
		ExitCode::SUCCESS
	}
}

fn main() -> std::process::ExitCode {
	if std::env::var_os(cotter::DAEMON_ENV_VAR).is_some() {
		return match std::env::var(process_cases::DAEMON_MODE).as_deref() {
			Ok("broken") => {
				eprintln!("refusing to serve: broken daemon probe");
				std::process::ExitCode::from(2)
			}
			Ok("unbound") => {
				println!("{UNBOUND_PID}{}", std::process::id());
				std::thread::sleep(Duration::from_secs(15));
				std::process::ExitCode::FAILURE
			}
			Ok("staggered") => staggered_daemon::main(),
			Ok("failed-worker-setup") => failed_worker_setup::main(),
			#[cfg(unix)]
			Ok("managed-signals" | "invalid-signals" | "conflicting-signals") => managed_signals::main(),
			_ => daemon_entry::main(),
		};
	}
	process_cases::run(&[
		#[cfg(unix)]
		case!(the_test_endpoint_directory_is_removed_on_drop),
		#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
		case!(a_relative_daemon_socket_uses_the_launch_directory),
		#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
		case!(a_relative_daemon_socket_still_works_in_a_deep_launch_directory),
		#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
		case!(a_relative_daemon_socket_can_begin_with_the_old_launch_marker),
		#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
		case!(a_relative_socket_works_below_an_unsearchable_ancestor),
		#[cfg(unix)]
		case!(a_relative_dial_works_in_a_search_only_directory),
		#[cfg(unix)]
		case!(unix_autostart_restores_daemon_stdin, "check-stdin"),
		#[cfg(all(unix, not(any(target_os = "redox", target_os = "espidf"))))]
		case!(a_client_launches_and_logs_in_each_relative_socket_directory),
		#[cfg(windows)]
		case!(restricted_explicit_address_autostarts_a_default_daemon),
		#[cfg(windows)]
		case!(restricted_inferred_address_supports_autostart_and_shutdown),
		case!(the_foreground_client_exits_with_a_pending_stdin_read),
		case!(a_panicking_foreground_client_exits_with_a_pending_stdin_read),
		case!(the_foreground_client_exits_if_a_pending_task_blocks_on_drop),
		case!(block_on_reuses_one_link_across_calls),
		case!(autostart_works_with_the_foreground_blocking_pool_occupied),
		case!(returning_from_main_cancels_before_main_state_destruction),
		case!(forced_shutdown_reports_a_failed_main_loop),
		case!(shutdown_waits_for_main_thread_state_to_drop),
		case!(cancelling_daemon_entry_shuts_down_the_worker_with_a_live_client),
		case!(the_shutdown_hook_can_wait_for_a_task_spawned_by_main),
		case!(daemon_retires_when_the_application_main_thread_is_blocked),
		case!(forced_shutdown_exits_with_the_only_tokio_worker_blocked),
		#[cfg(unix)]
		case!(forced_shutdown_keeps_the_endpoint_claimed_until_exit),
		case!(a_panicking_shutdown_hook_exits_with_stderr_locked),
		#[cfg(unix)]
		case!(forced_shutdown_skips_the_blocked_native_exit_handler),
		#[cfg(unix)]
		case!(a_panicking_shutdown_hook_skips_the_blocked_native_exit_handler),
		case!(daemon_exits_when_an_entry_runtime_blocking_task_is_still_running),
		case!(daemon_exits_when_the_entry_runtime_blocking_pool_is_full),
		case!(daemon_exits_when_a_worker_runtime_blocking_task_is_still_running),
		case!(a_panicking_service_destructor_keeps_worker_shutdown_bounded),
		case!(a_blocked_connected_callback_does_not_hold_the_daemon_open),
		case!(a_blocked_disconnected_callback_does_not_hold_the_daemon_open),
		case!(a_one_shot_leaves_nothing_behind),
		case!(a_tracked_task_keeps_the_daemon_alive),
		case!(a_held_handle_keeps_the_daemon_alive),
		case!(a_served_daemon_survives_past_its_startup_deadlines),
		case!(the_last_client_ends_the_daemon),
		case!(concurrent_first_calls_share_one_connection),
		case!(concurrent_starting_clients_converge_on_one_daemon),
		case!(concurrent_clients_wait_for_the_daemon_that_claimed_the_endpoint, "broken"),
		case!(a_daemon_stalled_in_config_releases_its_endpoint),
		case!(a_daemon_stalled_in_init_releases_its_endpoint),
		case!(worker_setup_failure_holds_the_endpoint_during_main_state_destruction),
		case!(the_launching_clients_timeout_keeps_the_shared_daemon_alive, "staggered"),
		case!(repeated_startup_timeouts_reap_launches_that_never_claim_the_endpoint, "unbound"),
		case!(cancelling_startup_reaps_a_launch_that_never_claims_the_endpoint, "unbound"),
		case!(the_first_dial_observes_the_startup_deadline),
		#[cfg(unix)]
		case!(startup_recovers_after_replacing_a_fifo_log),
		case!(an_oversized_start_timeout_returns_a_configuration_fault),
		case!(a_daemon_that_exits_early_is_reported_with_its_output, "broken"),
		case!(an_idle_policy_closes_the_link_and_the_next_call_reconnects),
		case!(an_explicit_shutdown_reconnects_to_a_fresh_daemon),
		case!(shutdown_daemon_resets_the_link_for_a_fresh_daemon),
		case!(a_root_call_can_return_a_callable_capability),
		case!(a_pipelined_call_does_not_reconnect_after_its_parent_connection_closes),
		#[cfg(unix)]
		case!(dropping_a_detached_call_and_application_closes_the_lazy_connection),
		case!(a_never_served_daemon_exits_after_its_startup_grace),
		case!(the_address_remains_claimed_while_the_shutdown_hook_runs),
		case!(shutdown_daemon_waits_for_the_shutdown_hook),
		case!(shutdown_daemon_after_a_root_stop_awaits_the_existing_shutdown),
		case!(shutdown_daemon_is_a_noop_when_no_daemon_is_running),
		case!(a_relaunch_during_shutdown_waits_for_the_old_daemon),
		case!(an_ordinary_call_times_out_while_the_old_daemon_keeps_cleaning_up),
		#[cfg(unix)]
		case!(a_replacement_that_never_binds_reports_a_startup_timeout, "unbound"),
		case!(an_application_call_retries_a_handshake_cut_off_by_listener_release),
		case!(a_handshake_retry_that_never_succeeds_reports_the_last_cause),
		case!(shutdown_daemon_retries_when_listener_release_cuts_off_the_handshake),
		#[cfg(windows)]
		case!(shutdown_daemon_times_out_while_the_only_pipe_instance_is_busy),
		case!(shutdown_daemon_times_out_waiting_for_status_after_the_handshake),
		#[cfg(unix)]
		case!(shutdown_daemon_returns_when_the_daemon_dies_during_cleanup),
		case!(shutdown_daemon_keeps_waiting_when_its_control_connection_drops),
		case!(control_connections_bypass_the_application_lifecycle),
		case!(an_unbounded_shutdown_drain_waits_for_tracked_work),
		case!(an_unbounded_abort_grace_waits_for_aborted_tasks_to_unwind),
		case!(a_short_shutdown_drain_aborts_tracked_work_after_the_grace),
		case!(a_panicking_start_hook_exits_nonzero_with_its_log),
		case!(a_panicking_server_main_runs_daemon_cleanup),
		case!(a_panicking_connected_hook_does_not_wedge_the_daemon),
		case!(a_panicking_disconnected_hook_does_not_wedge_the_daemon),
		case!(a_panicking_shutdown_hook_waits_for_main_state_to_drop),
		case!(spawn_policy_never_does_not_start_a_daemon),
		case!(shutdown_daemon_rejects_an_incompatible_daemon),
		case!(an_incompatible_daemon_is_reported_with_reason_running_and_hint),
		case!(pinned_wire_ids_preserve_compatibility_with_the_legacy_daemon),
		#[cfg(unix)]
		case!(link_death_fails_in_flight_calls_and_the_next_call_reconnects),
		#[cfg(unix)]
		case!(a_signal_shuts_the_daemon_down_gracefully),
		#[cfg(unix)]
		case!(selected_signals_are_delivered_to_the_daemon_subscription),
		#[cfg(unix)]
		case!(invalid_and_conflicting_signal_registrations_fail_startup),
		#[cfg(unix)]
		case!(unix_default_signal_behavior_resumes_after_daemon_entry_returns),
		#[cfg(unix)]
		case!(a_signal_at_readiness_is_handled_before_the_watcher_can_run),
		#[cfg(unix)]
		case!(shutdown_is_bounded_when_a_handler_wedges),
	])
}
