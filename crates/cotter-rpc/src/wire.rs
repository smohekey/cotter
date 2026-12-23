//! Fixed prelude, envelope, and length-prefixed frames.
//!
//! All fixed-width integers on the wire are little-endian. The prelude is written by both sides
//! before any capnp is parsed; a frame is one capnp message after a `u32` length prefix. After the
//! handshake the frames are `Call`, `Return`, `Cancel`, `Release`, `Reject`, and the streaming
//! frames `StreamItem`, `StreamEnd`, and `StreamCredit`.

use std::io;

use cotter_codec::{Codec, from_bytes, to_bytes};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Eight bytes that begin every connection.
pub const MAGIC: &[u8; 8] = b"COTTERP2";
/// The envelope version this crate speaks.
pub const ENVELOPE_VERSION: u16 = 4;
/// No flags are defined yet.
pub const FLAGS: u16 = 0;
/// The default maximum size of one encoded frame, also used by [`crate::Limits`].
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Hello {
	pub envelope_version: u16,
	pub application: u64,
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Welcome {
	pub application: u64,
	pub root: u64,
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Reject {
	pub reason: String,
	pub running: bool,
}

pub use cotter_codec::__private::pipeline::PromisedOp;

/// A target that is the result path of an earlier in-flight or completed call.
#[derive(Codec, Clone, Debug, PartialEq, Eq)]
pub struct PromisedAnswer {
	pub request: u64,
	pub path: Vec<PromisedOp>,
}

/// Where a call is dispatched.
#[derive(Codec, Clone, Debug, PartialEq, Eq)]
pub enum CallTarget {
	/// A concrete object handle exported by the peer.
	Handle(u64),
	/// A capability reached through a promised answer path.
	Promised(PromisedAnswer),
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Call {
	pub request: u64,
	#[cotter(union)]
	pub target: CallTarget,
	pub interface: u64,
	pub method: u16,
	pub params: Vec<u8>,
	/// Exports the caller granted while encoding the parameters, one entry per reference.
	pub grants: Vec<u64>,
	/// Whether this call is a streaming-method start; stream answers are never retained.
	pub stream: bool,
	/// Whether the caller declares the method detached. The callee only uses this to defer
	/// cancellation of a pending promised target; the resolved target's policy remains authoritative.
	pub detached: bool,
}

/// The descriptor a streaming method returns on its initial `Return`.
#[derive(Codec, Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamStart {
	pub window: u32,
}

/// One streamed item. `item` is an encoded value of the stream's item type.
#[derive(Codec, Clone, Debug, PartialEq)]
pub struct StreamItem {
	pub request: u64,
	pub item: Vec<u8>,
	/// Exports the producer granted while encoding the item.
	pub grants: Vec<u64>,
}

/// Ends a stream. `fault` is `Some` for a terminal error and `None` for a clean end.
/// When `dependency` is set, `fault` is the original parent fault carried once.
#[derive(Codec, Clone, Debug, PartialEq)]
pub struct StreamEnd {
	pub request: u64,
	pub fault: Option<super::Fault>,
	pub dependency: bool,
}

/// Replenishes a stream's receive window.
#[derive(Codec, Clone, Debug, PartialEq)]
pub struct StreamCredit {
	pub request: u64,
	pub credits: u32,
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Return {
	pub request: u64,
	#[cotter(union)]
	pub outcome: Outcome,
	/// Exports granted while encoding an `Ok` result.
	pub result_grants: Vec<u64>,
	/// Parameter grants the callee did not import.
	pub unused_grants: Vec<u64>,
	/// Whether the callee retained the answer for later promised-answer calls.
	pub retained: bool,
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub enum Outcome {
	Ok(Vec<u8>),
	Err(super::Fault),
	/// The original failure of a parent call whose promised answer this call targeted.
	Dependency(super::Fault),
}

#[derive(Codec, Clone, Debug, PartialEq)]
pub enum Frame {
	Hello(Hello),
	Welcome(Welcome),
	Reject(Reject),
	Call(Call),
	Return(Return),
	Release(u64),
	Cancel(u64),
	Finish(u64),
	StreamItem(StreamItem),
	StreamEnd(StreamEnd),
	StreamCredit(StreamCredit),
	ShuttingDown,
}

/// The one capnp message in a frame.
#[derive(Codec, Clone, Debug, PartialEq)]
pub struct Envelope {
	#[cotter(union)]
	pub frame: Frame,
}

#[derive(Debug, thiserror::Error)]
pub enum WireError {
	#[error("i/o: {0}")]
	Io(#[from] io::Error),
	#[error("bad connection magic")]
	BadMagic,
	#[error("unsupported envelope version {0}")]
	UnsupportedVersion(u16),
	#[error("unsupported flags {0:#06x}")]
	UnsupportedFlags(u16),
	#[error("frame is {0} bytes, limit is {MAX_FRAME}")]
	FrameTooLarge(usize),
	#[error("outgoing frame is {0} bytes, limit is {MAX_FRAME}")]
	OutgoingFrameTooLarge(usize),
	#[error("frame was truncated")]
	Truncated,
	#[error("peer closed during the connection prelude")]
	PreludeEof,
	#[error("frame write timed out")]
	TimedOut,
	#[error("frame encode failed: {0}")]
	Encode(cotter_codec::Error),
	#[error("frame decode failed: {0}")]
	Decode(cotter_codec::Error),
}

impl WireError {
	/// Maps a framing failure onto the wire-visible fault kind.
	pub fn into_fault(self) -> crate::Fault {
		let message = self.to_string();
		match self {
			Self::Decode(error) => crate::Fault::decode_error(error.to_string()),
			Self::Io(error) => crate::Fault::disconnected(error.to_string()),
			Self::Truncated => crate::Fault::decode_error(message),
			Self::PreludeEof => crate::Fault::disconnected("peer closed during the connection prelude"),
			Self::TimedOut => crate::Fault::disconnected(message),
			Self::BadMagic
			| Self::UnsupportedVersion(_)
			| Self::UnsupportedFlags(_)
			| Self::FrameTooLarge(_) => crate::Fault::protocol(message),
			Self::Encode(_) | Self::OutgoingFrameTooLarge(_) => crate::Fault::internal(message),
		}
	}
}

/// Writes the fixed connection prelude.
pub async fn write_prelude<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<(), WireError> {
	writer.write_all(MAGIC).await?;
	writer.write_all(&ENVELOPE_VERSION.to_le_bytes()).await?;
	writer.write_all(&FLAGS.to_le_bytes()).await?;
	writer.flush().await?;
	Ok(())
}

/// Reads and validates the peer's connection prelude.
///
/// A peer that closes during the prelude is [`WireError::PreludeEof`], not a truncated frame; the
/// handshake maps that to a disconnected fault.
pub async fn read_prelude<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(), WireError> {
	let mut magic = [0u8; 8];
	read_full(reader, &mut magic).await.map_err(prelude_error)?;
	if &magic != MAGIC {
		return Err(WireError::BadMagic);
	}
	let mut version = [0u8; 2];
	read_full(reader, &mut version).await.map_err(prelude_error)?;
	let version = u16::from_le_bytes(version);
	if version != ENVELOPE_VERSION {
		return Err(WireError::UnsupportedVersion(version));
	}
	let mut flags = [0u8; 2];
	read_full(reader, &mut flags).await.map_err(prelude_error)?;
	let flags = u16::from_le_bytes(flags);
	if flags != FLAGS {
		return Err(WireError::UnsupportedFlags(flags));
	}
	Ok(())
}

/// Writes one length-prefixed capnp envelope with the default frame limit.
///
/// Test support: the connection always passes its own limit.
#[cfg(test)]
pub async fn write_frame<W: AsyncWrite + Unpin>(
	writer: &mut W,
	envelope: &Envelope,
) -> Result<(), WireError> {
	write_frame_with(writer, envelope, MAX_FRAME).await
}

/// Encodes one envelope, refusing frames larger than `limit`.
///
/// The connection encodes at queue time so the byte budget can account for the exact frame size;
/// the writer then writes the already encoded bytes.
pub fn encode_frame(envelope: &Envelope, limit: usize) -> Result<Vec<u8>, WireError> {
	let bytes = to_bytes(envelope).map_err(WireError::Encode)?;
	let length =
		u32::try_from(bytes.len()).map_err(|_| WireError::OutgoingFrameTooLarge(bytes.len()))?;
	debug_assert_eq!(length as usize, bytes.len());
	if bytes.len() > limit {
		return Err(WireError::OutgoingFrameTooLarge(bytes.len()));
	}
	Ok(bytes)
}

/// Writes one already-encoded envelope with its length prefix.
pub async fn write_encoded_frame<W: AsyncWrite + Unpin>(
	writer: &mut W,
	bytes: &[u8],
) -> Result<(), WireError> {
	let length =
		u32::try_from(bytes.len()).map_err(|_| WireError::OutgoingFrameTooLarge(bytes.len()))?;
	writer.write_all(&length.to_le_bytes()).await?;
	writer.write_all(bytes).await?;
	writer.flush().await?;
	Ok(())
}

/// Writes one length-prefixed capnp envelope, refusing frames larger than `limit`.
pub async fn write_frame_with<W: AsyncWrite + Unpin>(
	writer: &mut W,
	envelope: &Envelope,
	limit: usize,
) -> Result<(), WireError> {
	let bytes = encode_frame(envelope, limit)?;
	write_encoded_frame(writer, &bytes).await
}

/// Reads one length-prefixed capnp envelope with the default frame limit.
///
/// `None` means the peer closed cleanly between frames. A close in the middle of the length
/// prefix or body is [`WireError::Truncated`]. Test support: the connection passes its own limit.
#[cfg(test)]
pub async fn read_frame<R: AsyncRead + Unpin>(
	reader: &mut R,
) -> Result<Option<Envelope>, WireError> {
	read_frame_with(reader, MAX_FRAME).await
}

/// Reads one envelope, refusing frames larger than `limit`.
pub async fn read_frame_with<R: AsyncRead + Unpin>(
	reader: &mut R,
	limit: usize,
) -> Result<Option<Envelope>, WireError> {
	let Some(length) = read_length(reader).await? else {
		return Ok(None);
	};
	if length > limit {
		return Err(WireError::FrameTooLarge(length));
	}
	let mut bytes = vec![0u8; length];
	read_full(reader, &mut bytes).await?;
	from_bytes(&bytes).map(Some).map_err(WireError::Decode)
}

async fn read_length<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<usize>, WireError> {
	let mut prefix = [0u8; 4];
	let mut filled = 0;
	while filled < prefix.len() {
		match reader.read(&mut prefix[filled..]).await {
			Ok(0) if filled == 0 => return Ok(None),
			Ok(0) => return Err(WireError::Truncated),
			Ok(read) => filled += read,
			Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
			Err(error) => return Err(WireError::Io(error)),
		}
	}
	Ok(Some(u32::from_le_bytes(prefix) as usize))
}

/// Converts a truncated prelude read into the prelude-specific error.
fn prelude_error(error: WireError) -> WireError {
	match error {
		WireError::Truncated => WireError::PreludeEof,
		other => other,
	}
}

/// Reads exactly `buffer.len()` bytes, retrying interrupted reads. A peer that closes before the
/// buffer is full is a truncated frame.
async fn read_full<R: AsyncRead + Unpin>(
	reader: &mut R,
	mut buffer: &mut [u8],
) -> Result<(), WireError> {
	while !buffer.is_empty() {
		match reader.read(buffer).await {
			Ok(0) => return Err(WireError::Truncated),
			Ok(read) => {
				let (_, rest) = buffer.split_at_mut(read);
				buffer = rest;
			}
			Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
			Err(error) => return Err(WireError::Io(error)),
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use std::{
		io,
		pin::Pin,
		task::{Context, Poll},
	};

	use tokio::io::{AsyncRead, ReadBuf, duplex};

	use super::*;

	fn hello() -> Envelope {
		Envelope {
			frame: Frame::Hello(Hello {
				envelope_version: ENVELOPE_VERSION,
				application: 7,
			}),
		}
	}

	#[tokio::test]
	async fn a_frame_round_trips() {
		let (mut writer, mut reader) = duplex(1024);
		write_frame(&mut writer, &hello()).await.expect("write");
		let decoded = read_frame(&mut reader).await.expect("read").expect("frame");
		assert_eq!(decoded, hello());
	}

	#[tokio::test]
	async fn a_shutting_down_handshake_frame_round_trips() {
		let envelope = Envelope {
			frame: Frame::ShuttingDown,
		};
		let (mut writer, mut reader) = duplex(1024);
		write_frame(&mut writer, &envelope).await.expect("write");
		let decoded = read_frame(&mut reader).await.expect("read").expect("frame");
		assert_eq!(decoded, envelope);
	}

	#[tokio::test]
	async fn a_clean_close_between_frames_is_none() {
		let (mut reader, writer) = duplex(64);
		drop(writer);
		assert!(read_frame(&mut reader).await.expect("clean eof").is_none());
	}

	#[tokio::test]
	async fn a_partial_length_prefix_is_truncated() {
		let (mut reader, mut writer) = duplex(64);
		writer.write_all(&[1, 2]).await.expect("partial prefix");
		drop(writer);
		assert!(matches!(read_frame(&mut reader).await, Err(WireError::Truncated)));
	}

	#[tokio::test]
	async fn a_partial_body_is_truncated() {
		let (mut reader, mut writer) = duplex(64);
		writer.write_all(&10u32.to_le_bytes()).await.expect("length");
		writer.write_all(&[1, 2, 3]).await.expect("partial body");
		drop(writer);
		assert!(matches!(read_frame(&mut reader).await, Err(WireError::Truncated)));
	}

	#[tokio::test]
	async fn a_close_before_the_prelude_is_prelude_eof() {
		let (mut reader, writer) = duplex(64);
		drop(writer);
		assert!(matches!(read_prelude(&mut reader).await, Err(WireError::PreludeEof)));
	}

	#[tokio::test]
	async fn a_partial_prelude_is_prelude_eof() {
		let (mut reader, mut writer) = duplex(64);
		writer.write_all(&[1, 2, 3, 4]).await.expect("partial prelude");
		drop(writer);
		assert!(matches!(read_prelude(&mut reader).await, Err(WireError::PreludeEof)));
	}

	#[test]
	fn framing_failures_map_to_fault_kinds() {
		let kind = |error: WireError| error.into_fault().kind;
		assert_eq!(kind(WireError::BadMagic), crate::FaultKind::Protocol);
		assert_eq!(kind(WireError::UnsupportedVersion(7)), crate::FaultKind::Protocol);
		assert_eq!(kind(WireError::UnsupportedFlags(1)), crate::FaultKind::Protocol);
		assert_eq!(kind(WireError::FrameTooLarge(MAX_FRAME + 1)), crate::FaultKind::Protocol);
		assert_eq!(kind(WireError::OutgoingFrameTooLarge(MAX_FRAME + 1)), crate::FaultKind::Internal);
		assert_eq!(kind(WireError::PreludeEof), crate::FaultKind::Disconnected);
	}

	struct InterruptAfter {
		inner: tokio::io::DuplexStream,
		after: usize,
		bytes: usize,
		armed: bool,
	}

	impl AsyncRead for InterruptAfter {
		fn poll_read(
			mut self: Pin<&mut Self>,
			context: &mut Context<'_>,
			buffer: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			if self.armed && self.bytes >= self.after {
				self.armed = false;
				return Poll::Ready(Err(io::Error::from(io::ErrorKind::Interrupted)));
			}
			let before = buffer.filled().len();
			let result = Pin::new(&mut self.inner).poll_read(context, buffer);
			if matches!(result, Poll::Ready(Ok(()))) {
				self.bytes += buffer.filled().len() - before;
			}
			result
		}
	}

	#[tokio::test]
	async fn interrupted_prefix_reads_are_retried() {
		let (mut writer, reader) = duplex(1024);
		write_frame(&mut writer, &hello()).await.expect("write");
		let mut reader = InterruptAfter {
			inner: reader,
			after: 0,
			bytes: 0,
			armed: true,
		};
		let decoded = read_frame(&mut reader).await.expect("read").expect("frame");
		assert_eq!(decoded, hello());
	}

	#[tokio::test]
	async fn interrupted_body_reads_are_retried() {
		let (mut writer, reader) = duplex(1024);
		write_frame(&mut writer, &hello()).await.expect("write");
		let mut reader = InterruptAfter {
			inner: reader,
			after: 4,
			bytes: 0,
			armed: true,
		};
		let decoded = read_frame(&mut reader).await.expect("read").expect("frame");
		assert_eq!(decoded, hello());
	}
}

#[cfg(test)]
mod properties {
	use cotter_codec::{from_bytes, to_bytes};
	use proptest::prelude::*;

	use super::Envelope;
	use crate::{Fault, FaultKind};

	fn fault_kind() -> impl Strategy<Value = FaultKind> {
		prop_oneof![
			Just(FaultKind::Cancelled),
			Just(FaultKind::Disconnected),
			Just(FaultKind::UnknownInterface),
			Just(FaultKind::UnknownMethod),
			Just(FaultKind::Decode),
			Just(FaultKind::Shutdown),
			Just(FaultKind::Internal),
			Just(FaultKind::Application),
			Just(FaultKind::Undecodable),
			Just(FaultKind::Protocol),
			Just(FaultKind::ReExportUnsupported),
			Just(FaultKind::IncompatibleDaemon),
			Just(FaultKind::Dependency),
			Just(FaultKind::ResourceLimit),
			Just(FaultKind::PromiseUnavailable),
		]
	}

	proptest! {
		#[test]
		fn arbitrary_envelopes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..4096)) {
			let _ = from_bytes::<Envelope>(&bytes);
		}

		#[test]
		fn arbitrary_fault_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..1024)) {
			let _ = from_bytes::<Fault>(&bytes);
		}

		#[test]
		fn faults_round_trip(
			kind in fault_kind(),
			message in ".{0,80}",
			app in prop::collection::vec(any::<u8>(), 0..64),
		) {
			let fault = Fault { kind, message, app };
			let bytes = to_bytes(&fault).expect("encode");
			let decoded: Fault = from_bytes(&bytes).expect("decode");
			prop_assert_eq!(decoded, fault);
		}

		#[test]
		fn mutated_envelopes_never_panic(
			bytes in prop::collection::vec(any::<u8>(), 0..512),
			byte in any::<usize>(),
			replacement in any::<u8>(),
		) {
			let mut mutated = bytes;
			if !mutated.is_empty() {
				let index = byte % mutated.len();
				mutated[index] = replacement;
			}
			let _ = from_bytes::<Envelope>(&mutated);
		}
	}
}
