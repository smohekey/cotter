//! Hidden codec helpers for the facade's internal daemon-control protocol.

use cotter_codec::{Capnp, Handles, capnp, from_bytes_with, to_bytes_with};

/// Empty parameters and results for control methods.
#[derive(Capnp)]
pub struct ControlEmpty {}

/// Result of a control status query.
#[derive(Capnp)]
pub struct ControlStatusResult {
	pub status: u8,
	pub instance: u64,
}

pub fn encode_control_empty(handles: &dyn Handles) -> capnp::Result<Vec<u8>> {
	to_bytes_with(&ControlEmpty {}, handles)
}

pub fn decode_control_empty(bytes: &[u8], handles: &dyn Handles) -> capnp::Result<()> {
	let _: ControlEmpty = from_bytes_with(bytes, handles)?;
	Ok(())
}

pub fn encode_control_status(
	status: u8,
	instance: u64,
	handles: &dyn Handles,
) -> capnp::Result<Vec<u8>> {
	to_bytes_with(
		&ControlStatusResult {
			status,
			instance,
		},
		handles,
	)
}

pub fn decode_control_status(bytes: &[u8], handles: &dyn Handles) -> capnp::Result<(u8, u64)> {
	let result: ControlStatusResult = from_bytes_with(bytes, handles)?;
	Ok((result.status, result.instance))
}

#[cfg(test)]
mod tests {
	use super::{
		decode_control_empty, decode_control_status, encode_control_empty, encode_control_status,
	};
	use cotter_codec::NoHandles;

	#[test]
	fn control_status_round_trips_phase_and_instance() {
		let bytes = encode_control_status(2, 0x0123_4567_89ab_cdef, &NoHandles).expect("encode");
		assert_eq!(
			decode_control_status(&bytes, &NoHandles).expect("decode"),
			(2, 0x0123_4567_89ab_cdef)
		);
		let empty = encode_control_empty(&NoHandles).expect("encode empty");
		decode_control_empty(&empty, &NoHandles).expect("decode empty");
	}
}
