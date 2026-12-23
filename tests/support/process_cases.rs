//! Runs integration scenarios in processes that can also enter the daemon role.

use std::{
	env,
	process::{Command, ExitCode},
	sync::atomic::{AtomicUsize, Ordering},
	thread,
};

pub(crate) const DAEMON_MODE: &str = "COTTER_TEST_DAEMON_MODE";
const CASE_ARGUMENT: &str = "--cotter-case";

pub(crate) struct Case {
	name: &'static str,
	run: fn(),
	daemon_mode: Option<&'static str>,
}

macro_rules! case {
	($test:ident) => {
		process_cases::Case::new(stringify!($test), $test, None)
	};
	($test:ident, $mode:literal) => {
		process_cases::Case::new(stringify!($test), $test, Some($mode))
	};
}
pub(crate) use case;

impl Case {
	pub(crate) fn new(name: &'static str, run: fn(), daemon_mode: Option<&'static str>) -> Self {
		Self {
			name,
			run,
			daemon_mode,
		}
	}
}

pub(crate) fn run(cases: &[Case]) -> ExitCode {
	let mut args = env::args().skip(1).peekable();
	if args.peek().is_some_and(|arg| arg == CASE_ARGUMENT) {
		let name = args.nth(1).expect("integration case name");
		let case = cases.iter().find(|case| case.name == name).expect("known integration case");
		(case.run)();
		return ExitCode::SUCCESS;
	}

	let mut list = false;
	let mut ignored_only = false;
	let mut exact = false;
	let mut show_output = false;
	let mut filters = Vec::new();
	let mut skips = Vec::new();
	let mut threads = env::var("RUST_TEST_THREADS")
		.ok()
		.and_then(|n| n.parse().ok())
		.unwrap_or_else(|| thread::available_parallelism().map_or(1, |n| n.get().min(4)));
	while let Some(arg) = args.next() {
		match arg.as_str() {
			"--list" => list = true,
			"--ignored" => ignored_only = true,
			"--exact" => exact = true,
			"--quiet" | "-q" | "--format=pretty" | "--format=terse" | "--include-ignored" => {}
			"--color=auto" | "--color=always" | "--color=never" => {}
			"--color" => {
				if !matches!(args.next().as_deref(), Some("auto" | "always" | "never")) {
					eprintln!("--color requires auto, always, or never");
					return ExitCode::FAILURE;
				}
			}
			"--format" => {
				if !matches!(args.next().as_deref(), Some("pretty" | "terse")) {
					eprintln!("the integration runner supports --format pretty and --format terse");
					return ExitCode::FAILURE;
				}
			}
			"--nocapture" | "--no-capture" | "--show-output" => show_output = true,
			"--test-threads" => {
				threads = args.next().expect("thread count").parse().expect("valid thread count")
			}
			"--skip" => skips.push(args.next().expect("test name to skip")),
			_ if arg.starts_with("--skip=") => {
				skips.push(arg["--skip=".len()..].to_owned());
			}
			_ if arg.starts_with("--test-threads=") => {
				threads = arg["--test-threads=".len()..].parse().expect("valid thread count");
			}
			_ if arg.starts_with('-') => {
				eprintln!("unsupported integration runner argument {arg}");
				return ExitCode::FAILURE;
			}
			_ => filters.push(arg),
		}
	}

	let matches = |name: &str, filter: &str| {
		if exact {
			name == filter
		} else {
			name.contains(filter)
		}
	};
	let selected: Vec<_> = cases
		.iter()
		.filter(|case| {
			!ignored_only
				&& (filters.is_empty() || filters.iter().any(|filter| matches(case.name, filter)))
				&& !skips.iter().any(|filter| matches(case.name, filter))
		})
		.collect();
	if list {
		for case in selected {
			println!("{}: test", case.name);
		}
		return ExitCode::SUCCESS;
	}

	let executable = env::current_exe().expect("integration executable");
	println!("running {} tests", selected.len());
	let next = AtomicUsize::new(0);
	let failed = AtomicUsize::new(0);
	thread::scope(|scope| {
		for _ in 0..threads.max(1).min(selected.len()) {
			scope.spawn(|| {
				while let Some(case) = selected.get(next.fetch_add(1, Ordering::Relaxed)) {
					let mut command = Command::new(&executable);
					command.args([CASE_ARGUMENT, case.name]).env_remove(DAEMON_MODE);
					if let Some(mode) = case.daemon_mode {
						command.env(DAEMON_MODE, mode);
					}
					let output = command.output().expect("run integration case");
					let result = if output.status.success() {
						"ok"
					} else {
						"FAILED"
					};
					if show_output || !output.status.success() {
						println!(
							"test {} ... {result}\n{}{}",
							case.name,
							String::from_utf8_lossy(&output.stdout),
							String::from_utf8_lossy(&output.stderr),
						);
					} else {
						println!("test {} ... {result}", case.name);
					}
					if !output.status.success() {
						failed.fetch_add(1, Ordering::Relaxed);
					}
				}
			});
		}
	});
	let failed = failed.load(Ordering::Relaxed);
	let result = if failed == 0 {
		"ok"
	} else {
		"FAILED"
	};
	println!(
		"test result: {result}. {} passed; {failed} failed; {} filtered out",
		selected.len() - failed,
		cases.len() - selected.len()
	);
	if failed == 0 {
		ExitCode::SUCCESS
	} else {
		ExitCode::FAILURE
	}
}
