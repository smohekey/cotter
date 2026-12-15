//! Property-based robustness tests for envelope, fault, and error decoding.

use cotter_codec::{from_bytes, to_bytes};
use cotter_rpc::__private::{decode_envelope, decode_fault};
use cotter_rpc::{Fault, FaultKind};
use proptest::prelude::*;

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
	]
}

proptest! {
	#[test]
	fn arbitrary_envelopes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..4096)) {
		let _ = decode_envelope(&bytes);
	}

	#[test]
	fn arbitrary_fault_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..1024)) {
		let _ = decode_fault(&bytes);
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
		let _ = decode_envelope(&mutated);
	}
}
