use std::{
	fmt,
	num::{NonZeroU64, ParseIntError},
	str::FromStr,
};

/// Identifies a session hosted by a `cotter` server.
///
/// The server allocates the identifier when a session is created and keeps it stable for the
/// session's lifetime, so a client that detaches can name the session it wants to reattach to.
/// Identifiers are opaque to clients: the only thing required of them is that a detached client
/// can carry one across a process boundary and present it again later.
///
/// The representation is non-zero so that `Option<SessionId>` stays eight bytes, and so that zero
/// remains free as an explicit "no session" sentinel in hand-written protocol fields.
///
/// Nothing here depends on how the value reaches the wire. Text is handled through [`Display`] and
/// [`FromStr`]; an encoding crate adds whatever derive it needs when the wire format is chosen.
///
/// [`Display`]: std::fmt::Display
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionId(NonZeroU64);

impl SessionId {
	/// Wraps a raw identifier.
	pub const fn new(raw: NonZeroU64) -> Self {
		Self(raw)
	}

	/// Returns the raw identifier.
	pub const fn get(self) -> NonZeroU64 {
		self.0
	}
}

impl fmt::Display for SessionId {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Display::fmt(&self.0, f)
	}
}

impl FromStr for SessionId {
	type Err = ParseSessionIdError;

	fn from_str(text: &str) -> Result<Self, Self::Err> {
		let value = text.parse::<u64>()?;
		let value = NonZeroU64::new(value).ok_or(ParseSessionIdError::Zero)?;
		Ok(Self(value))
	}
}

/// Reasons a [`SessionId`] cannot be parsed from text.
#[derive(Debug, thiserror::Error)]
pub enum ParseSessionIdError {
	/// The text is not a decimal `u64`.
	#[error("session identifier is not a decimal integer")]
	Invalid(#[from] ParseIntError),
	/// The text is `0`, which [`SessionId`] reserves.
	#[error("session identifier 0 is reserved")]
	Zero,
}

#[cfg(test)]
mod tests {
	use std::num::NonZeroU64;

	use super::SessionId;

	#[test]
	fn text_round_trips() {
		let id = SessionId::new(NonZeroU64::new(42).expect("non-zero"));
		assert_eq!(id.to_string(), "42");
		assert_eq!("42".parse::<SessionId>().expect("valid"), id);
	}

	#[test]
	fn zero_is_rejected() {
		assert!("0".parse::<SessionId>().is_err());
	}

	#[test]
	fn non_numeric_is_rejected() {
		assert!("abc".parse::<SessionId>().is_err());
	}

	#[test]
	fn option_stays_compact() {
		assert_eq!(size_of::<Option<SessionId>>(), size_of::<u64>());
	}
}
