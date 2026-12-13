use std::{
	fmt,
	path::{Path, PathBuf},
};

use super::AddressError;

/// Longest Unix domain socket path a bind accepts, in bytes.
///
/// The kernel stores the path in `sun_path`: 104 bytes on macOS and the BSDs, 108 on Linux, both
/// including the terminating NUL. Linux tolerates a full 108 bytes without a NUL, but no other
/// platform does, so the portable limit is one byte less than each buffer.
pub(crate) const MAX_PATH_BYTES: usize = if cfg!(target_os = "linux") {
	107
} else {
	103
};

/// A filesystem path validated for use as a Unix domain socket address.
///
/// Checking at construction rather than at `bind` turns the two failures a user can actually hit
/// — a path too long for `sun_path`, and a path with an embedded NUL — into one error at the point
/// where the address is chosen, instead of a syscall error deep in the accept loop.
///
/// Relative paths are accepted. They are legal, and they resolve against the working directory of
/// whichever process binds or connects, which is why callers that care about that usually make the
/// path absolute first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnixSocketPath(PathBuf);

impl UnixSocketPath {
	/// Validates a filesystem path as a Unix domain socket address.
	pub fn new(path: impl Into<PathBuf>) -> Result<Self, AddressError> {
		let path = path.into();
		if path.as_os_str().is_empty() {
			return Err(AddressError::Empty);
		}

		// `as_encoded_bytes` is cross-platform, so this crate compiles and validates on Windows
		// too even though only Unix will ever bind a path.
		let bytes = path.as_os_str().as_encoded_bytes();
		if bytes.contains(&0) {
			return Err(AddressError::NulByte);
		}
		if bytes.len() > MAX_PATH_BYTES {
			return Err(AddressError::TooLong {
				limit: MAX_PATH_BYTES,
			});
		}

		Ok(Self(path))
	}

	/// Returns the path.
	pub fn as_path(&self) -> &Path {
		&self.0
	}

	/// Returns the path, taking ownership.
	pub fn into_path_buf(self) -> PathBuf {
		self.0
	}
}

impl AsRef<Path> for UnixSocketPath {
	fn as_ref(&self) -> &Path {
		&self.0
	}
}

impl fmt::Display for UnixSocketPath {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Display::fmt(&self.0.display(), f)
	}
}

#[cfg(test)]
mod tests {
	use std::path::Path;

	use super::{MAX_PATH_BYTES, UnixSocketPath};

	#[test]
	fn accepts_a_normal_path() {
		let path = UnixSocketPath::new("/tmp/cotter.sock").expect("valid");
		assert_eq!(path.as_path(), Path::new("/tmp/cotter.sock"));
	}

	#[test]
	fn accepts_a_relative_path() {
		assert!(UnixSocketPath::new("cotter.sock").is_ok());
	}

	#[test]
	fn rejects_an_empty_path() {
		assert!(UnixSocketPath::new("").is_err());
	}

	#[test]
	fn rejects_a_nul_byte() {
		assert!(UnixSocketPath::new("/tmp/cot\0ter.sock").is_err());
	}

	#[test]
	fn enforces_the_platform_limit() {
		assert!(UnixSocketPath::new("a".repeat(MAX_PATH_BYTES)).is_ok());
		assert!(UnixSocketPath::new("a".repeat(MAX_PATH_BYTES + 1)).is_err());
	}
}
