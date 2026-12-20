use std::ops::Deref;

use cotter::Address;

pub(crate) struct TestEndpoint {
	address: Address,
	#[cfg(unix)]
	_directory: tempfile::TempDir,
}

impl Deref for TestEndpoint {
	type Target = Address;

	fn deref(&self) -> &Address {
		&self.address
	}
}

impl TestEndpoint {
	#[cfg(unix)]
	pub(crate) fn new(prefix: &str, name: &str) -> Self {
		use std::os::unix::fs::PermissionsExt;

		// Keep the path short enough for sun_path, including on macOS.
		let directory = tempfile::Builder::new()
			.prefix(&format!("{prefix}-{name}-"))
			.permissions(std::fs::Permissions::from_mode(0o700))
			.tempdir_in("/tmp")
			.expect("test socket directory");
		let address = Address::unix_socket(directory.path().join("daemon.sock")).expect("socket path");
		Self {
			address,
			_directory: directory,
		}
	}

	#[cfg(windows)]
	pub(crate) fn new(prefix: &str, name: &str) -> Self {
		let pipe = format!("{prefix}-{}-{name}", std::process::id());
		let address = Address::named_pipe(pipe).expect("test pipe name");
		let _ = std::fs::remove_file(cotter::daemon_log_path(&address));
		Self {
			address,
		}
	}
}
