//! The application error boundary and the fault wire shape.

use cotter_codec::{from_bytes, to_bytes};
use cotter_rpc::{Error, ErrorEncoder, ErrorReader, Fault, FaultKind, decode_error, encode_error};

#[derive(Debug, PartialEq, Eq)]
enum AppError {
	Refused(u32),
	Protocol(Fault),
}

impl Error for AppError {
	fn encode(self, out: &mut ErrorEncoder) {
		match self {
			Self::Refused(code) => {
				out.application(format!("refused {code}"), code.to_le_bytes().to_vec());
			}
			Self::Protocol(fault) => out.protocol(&fault),
		}
	}

	fn decode(reader: &ErrorReader<'_>) -> Result<Self, Fault> {
		let bytes: [u8; 4] =
			reader.app.try_into().map_err(|_| Fault::undecodable(reader.app.to_vec()))?;
		Ok(Self::Refused(u32::from_le_bytes(bytes)))
	}

	fn from_protocol(fault: Fault) -> Self {
		Self::Protocol(fault)
	}

	fn fingerprint(state: &mut cotter_rpc::fingerprint::Fingerprinter) {
		state.mix(1);
	}
}

#[test]
fn faults_round_trip_as_capnp() {
	let fault = Fault::application("boom", vec![1, 2, 3]);
	let bytes = to_bytes(&fault).expect("encode");
	assert_eq!(from_bytes::<Fault>(&bytes).expect("decode"), fault);
}

#[test]
fn application_errors_round_trip_through_the_boundary() {
	let encoded = encode_error(AppError::Refused(7));
	assert_eq!(decode_error::<AppError>(encoded), AppError::Refused(7));
}

#[test]
fn framework_faults_go_to_the_protocol_variant() {
	let fault = Fault::disconnected("the peer left");
	match decode_error::<AppError>(fault.clone()) {
		AppError::Protocol(got) => assert_eq!(got, fault),
		other => panic!("expected the protocol variant, got {other:?}"),
	}
}

#[test]
fn unreadable_application_payloads_are_undecodable() {
	let fault = Fault::application("boom", vec![0, 1]);
	let decoded = decode_error::<AppError>(fault);
	match decoded {
		AppError::Protocol(got) => assert_eq!(got.kind, FaultKind::Undecodable),
		other => panic!("expected the protocol variant, got {other:?}"),
	}
}
