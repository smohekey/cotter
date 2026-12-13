use std::fmt;

use super::AddressError;

/// Longest bare pipe name, in bytes.
///
/// Windows allows the *entire* pipe name string — the `\\.\pipe\` prefix plus the name — to be
/// 256 characters, so the name gets whatever the prefix leaves. Windows counts characters and we
/// count UTF-8 bytes, which is conservative in the right direction: a name accepted here is one
/// Windows accepts too.
const MAX_NAME_BYTES: usize = 256 - PREFIX.len();

/// The namespace every local named pipe lives in.
const PREFIX: &str = "\\\\.\\pipe\\";

/// A Windows named-pipe name, validated.
///
/// The stored value is the bare name — the part after `\\.\pipe\` — while [`Display`] renders the
/// full path, which is what a user or a log line wants to see. [`PipeName::new`] accepts either
/// form.
///
/// Pipe names are a flat namespace, not a tree, and Windows treats them case-insensitively. A name
/// containing a separator is rejected rather than interpreted.
///
/// [`Display`]: std::fmt::Display
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PipeName(String);

impl PipeName {
	/// Validates a named-pipe name, with or without the `\\.\pipe\` prefix.
	pub fn new(name: impl Into<String>) -> Result<Self, AddressError> {
		let name = name.into();
		let name = name.strip_prefix(PREFIX).unwrap_or(&name).to_owned();

		if name.is_empty() {
			return Err(AddressError::Empty);
		}
		if name.contains(['\\', '/']) {
			return Err(AddressError::Separator);
		}
		if name.contains('\0') {
			return Err(AddressError::NulByte);
		}
		if name.len() > MAX_NAME_BYTES {
			return Err(AddressError::TooLong {
				limit: MAX_NAME_BYTES,
			});
		}

		Ok(Self(name))
	}

	/// Returns the bare name, without the `\\.\pipe\` prefix.
	pub fn as_str(&self) -> &str {
		&self.0
	}
}

impl fmt::Display for PipeName {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{PREFIX}{}", self.0)
	}
}

#[cfg(test)]
mod tests {
	use super::{MAX_NAME_BYTES, PREFIX, PipeName};

	#[test]
	fn stores_the_bare_name() {
		let name = PipeName::new(r"\\.\pipe\cotter").expect("valid");
		assert_eq!(name.as_str(), "cotter");
		assert_eq!(name.to_string(), r"\\.\pipe\cotter");
	}

	#[test]
	fn accepts_a_bare_name() {
		assert!(PipeName::new("cotter").is_ok());
	}

	#[test]
	fn rejects_an_empty_name() {
		assert!(PipeName::new("").is_err());
		assert!(PipeName::new(PREFIX).is_err());
	}

	#[test]
	fn rejects_a_separator() {
		assert!(PipeName::new("cotter/server").is_err());
	}

	#[test]
	fn the_limit_counts_the_prefix() {
		// `PREFIX` is `\\.\pipe\`, nine bytes, and the documented ceiling is the whole string.
		assert_eq!(MAX_NAME_BYTES + PREFIX.len(), 256);
	}

	#[test]
	fn enforces_the_namespace_limit() {
		assert!(PipeName::new("a".repeat(MAX_NAME_BYTES)).is_ok());
		assert!(PipeName::new("a".repeat(MAX_NAME_BYTES + 1)).is_err());
	}
}
