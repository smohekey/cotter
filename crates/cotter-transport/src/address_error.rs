/// Reasons an [`Address`] cannot be built.
///
/// [`Address`]: crate::Address
#[derive(Debug, thiserror::Error)]
pub enum AddressError {
	/// The address has no path or name.
	#[error("address is empty")]
	Empty,
	/// The address contains a NUL byte, which neither a path syscall nor a pipe name accepts.
	#[error("address contains a NUL byte")]
	NulByte,
	/// The address exceeds the length its platform allows.
	#[error("address is longer than {limit} bytes")]
	TooLong {
		/// The longest address the platform accepts, in bytes.
		limit: usize,
	},
	/// A name contains a path separator. Pipe names are a flat namespace, and an application name
	/// becomes a file name, so neither may contain one.
	#[error("address names cannot contain path separators")]
	Separator,
}
