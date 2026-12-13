use std::path::PathBuf;

use super::{AddressError, PipeName, UnixSocketPath};

/// Where a local `cotter` server can be reached.
///
/// This is the platform-neutral value that configuration, command-line flags, and discovery pass
/// around. It is deliberately not what the transport traits accept: each implementation takes its
/// own variant's newtype, so a Unix socket path cannot be handed to a Windows named-pipe
/// implementation by mistake.
///
/// Both variants are available on every platform, so a config file or a test written on one
/// platform still parses on another. Only binding and connecting is platform-specific.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Address {
	/// A Unix domain socket path.
	UnixSocket(UnixSocketPath),
	/// A Windows named-pipe name.
	NamedPipe(PipeName),
}

impl Address {
	/// Builds a Unix domain socket address, validating the path.
	pub fn unix_socket(path: impl Into<PathBuf>) -> Result<Self, AddressError> {
		UnixSocketPath::new(path).map(Self::UnixSocket)
	}

	/// Builds a Windows named-pipe address, validating the name.
	pub fn named_pipe(name: impl Into<String>) -> Result<Self, AddressError> {
		PipeName::new(name).map(Self::NamedPipe)
	}
}

impl From<UnixSocketPath> for Address {
	fn from(path: UnixSocketPath) -> Self {
		Self::UnixSocket(path)
	}
}

impl From<PipeName> for Address {
	fn from(name: PipeName) -> Self {
		Self::NamedPipe(name)
	}
}

impl std::fmt::Display for Address {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::UnixSocket(path) => path.fmt(f),
			Self::NamedPipe(name) => name.fmt(f),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::Address;

	#[test]
	fn renders_each_variant_in_its_native_form() {
		let socket = Address::unix_socket("/tmp/cotter.sock").expect("valid path");
		assert_eq!(socket.to_string(), "/tmp/cotter.sock");

		let pipe = Address::named_pipe("cotter").expect("valid name");
		assert_eq!(pipe.to_string(), r"\\.\pipe\cotter");
	}
}
