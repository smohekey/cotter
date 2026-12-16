//! Hidden codec helpers for the facade's internal daemon-control protocol.

use cotter_codec::{Capnp, Handles, capnp, from_bytes_with, to_bytes_with};

/// Empty parameters and results for control methods.
#[derive(Capnp)]
pub struct ControlEmpty {}

/// Result of a control status query.
#[derive(Capnp)]
pub struct ControlStatusResult {
	pub status: u8,
}

pub fn encode_control_empty(handles: &dyn Handles) -> capnp::Result<Vec<u8>> {
	to_bytes_with(&ControlEmpty {}, handles)
}

pub fn decode_control_empty(bytes: &[u8], handles: &dyn Handles) -> capnp::Result<()> {
	let _: ControlEmpty = from_bytes_with(bytes, handles)?;
	Ok(())
}

pub fn encode_control_status(status: u8, handles: &dyn Handles) -> capnp::Result<Vec<u8>> {
	to_bytes_with(
		&ControlStatusResult {
			status,
		},
		handles,
	)
}

pub fn decode_control_status(bytes: &[u8], handles: &dyn Handles) -> capnp::Result<u8> {
	let result: ControlStatusResult = from_bytes_with(bytes, handles)?;
	Ok(result.status)
}
