//! The contract between a client that starts a daemon and the process it starts.

/// The argument a client passes when it re-executes an application to start its daemon.
///
/// Applications check [`daemon_requested`] at the top of `main` and run the server half when it is
/// true. Keeping the flag in the framework means every application does not invent its own
/// hidden subcommand, and a client can start a daemon it was not written against.
pub const DAEMON_FLAG: &str = "--cotter-daemon";

/// Whether this process was started as a daemon by a cotter client.
pub fn daemon_requested() -> bool {
	std::env::args_os().any(|argument| argument == DAEMON_FLAG)
}

#[cfg(test)]
mod tests {
	use super::DAEMON_FLAG;

	#[test]
	fn the_flag_is_unlikely_to_collide() {
		assert!(DAEMON_FLAG.starts_with("--"));
		assert!(DAEMON_FLAG.contains("cotter"));
	}
}
