//! The `Error` derive: application payloads round-trip and protocol faults stay separate.

use std::{error::Error as StdError, fmt};

use cotter_codec::Codec;
use cotter_rpc::{Error, Fault, FaultKind, decode_error, encode_error};

#[derive(Clone, Debug, PartialEq, Eq, Error)]
enum AppError {
	Refused {
		code: u32,
	},
	Missing(String),
	Empty,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[derive(Debug, PartialEq, Eq, Error)]
enum OtherError {
	Refused {
		code: u64,
	},
	#[cotter(protocol)]
	Protocol(Fault),
}

#[test]
fn display_works_with_a_formatter_static_in_scope() {
	#[allow(non_upper_case_globals)]
	static formatter: &str = "Refused";

	#[derive(Debug, Error)]
	enum LocalError {
		Refused,
		#[cotter(protocol)]
		Protocol(Fault),
	}

	assert_eq!(LocalError::Refused.to_string(), formatter);
}

#[test]
fn application_variants_display_their_name_and_payload() {
	for (error, expected) in [
		(AppError::Empty, "Empty"),
		(AppError::Missing("item".into()), r#"Missing("item")"#),
		(
			AppError::Refused {
				code: 7,
			},
			"Refused { code: 7 }",
		),
	] {
		assert_eq!(error.to_string(), expected);
		assert!(StdError::source(&error).is_none());
	}
}

#[derive(Debug, Error)]
enum NamedProtocol {
	Refused,
	#[cotter(protocol)]
	Protocol {
		cause: Fault,
	},
}

#[test]
fn tuple_and_named_protocol_variants_display_and_chain_their_fault() {
	let fault = Fault::disconnected("gone");
	let tuple = AppError::Protocol(fault.clone());
	let named = NamedProtocol::Protocol {
		cause: fault.clone(),
	};
	for error in [&tuple as &dyn StdError, &named] {
		assert_eq!(error.to_string(), fault.to_string());
		let source = error.source().expect("protocol error has a source");
		assert_eq!(source.downcast_ref::<Fault>(), Some(&fault));
	}
}

#[derive(Debug, PartialEq, Eq, Error)]
#[cotter(no_std_error)]
enum CustomError {
	Refused,
	#[cotter(protocol)]
	Protocol(Fault),
}

impl fmt::Display for CustomError {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str("custom error")
	}
}

impl StdError for CustomError {}

#[test]
fn opting_out_preserves_manual_implementations_and_rpc_encoding() {
	let error = decode_error::<CustomError>(encode_error(CustomError::Refused));
	assert_eq!(error, CustomError::Refused);
	assert_eq!(error.to_string(), "custom error");
	assert!(StdError::source(&error).is_none());
}

#[test]
fn opting_out_allows_an_error_without_debug() {
	#[derive(Error)]
	#[cotter(no_std_error)]
	enum WireError {
		Refused,
		#[cotter(protocol)]
		Protocol(Fault),
	}

	let error = decode_error::<WireError>(encode_error(WireError::Refused));
	assert!(matches!(error, WireError::Refused));
}

#[test]
fn application_variants_round_trip() {
	for error in [
		AppError::Refused {
			code: 7,
		},
		AppError::Missing("missing".to_owned()),
		AppError::Empty,
	] {
		assert_eq!(decode_error::<AppError>(encode_error(error.clone())), error);
	}
}

#[test]
fn protocol_faults_come_back_as_the_protocol_variant() {
	let fault = Fault::disconnected("gone");
	match decode_error::<AppError>(encode_error(AppError::Protocol(fault.clone()))) {
		AppError::Protocol(got) => assert_eq!(got, fault),
		other => panic!("expected the protocol variant, got {other:?}"),
	}
}

#[test]
fn undecodable_payloads_become_protocol_faults() {
	let fault = Fault::application("boom", vec![0xff; 8]);
	match decode_error::<AppError>(fault) {
		AppError::Protocol(got) => assert_eq!(got.kind, FaultKind::Undecodable),
		other => panic!("expected the protocol variant, got {other:?}"),
	}
}

fn error_fingerprint<E: Error>() -> u64 {
	let mut state = cotter_rpc::fingerprint::Fingerprinter::new();
	E::fingerprint(&mut state);
	state.finish()
}

#[test]
fn the_error_fingerprint_covers_application_fields() {
	assert_ne!(error_fingerprint::<AppError>(), error_fingerprint::<OtherError>());
}

#[derive(Debug, PartialEq, Eq, Error)]
enum UnitOnly {
	Only,
	#[cotter(protocol)]
	Protocol(Fault),
}

#[derive(Debug, PartialEq, Eq, Error)]
enum TupleOnly {
	Only(u32),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[derive(Debug, PartialEq, Eq, Error)]
enum NamedOnly {
	Only {
		code: u32,
	},
	#[cotter(protocol)]
	Protocol(Fault),
}

#[test]
fn single_application_variants_round_trip() {
	assert_eq!(decode_error::<UnitOnly>(encode_error(UnitOnly::Only)), UnitOnly::Only);
	assert_eq!(decode_error::<TupleOnly>(encode_error(TupleOnly::Only(7))), TupleOnly::Only(7));
	assert_eq!(
		decode_error::<NamedOnly>(encode_error(NamedOnly::Only {
			code: 7
		})),
		NamedOnly::Only {
			code: 7
		}
	);
}

#[derive(Codec, Debug, PartialEq)]
struct NotClone {
	value: u32,
}

#[derive(Debug, PartialEq, Error)]
enum WithNonClone {
	Data(NotClone),
	#[cotter(protocol)]
	Protocol(Fault),
}

#[test]
fn non_clone_payloads_are_moved_not_cloned() {
	let encoded = encode_error(WithNonClone::Data(NotClone {
		value: 7,
	}));
	assert_eq!(
		decode_error::<WithNonClone>(encoded),
		WithNonClone::Data(NotClone {
			value: 7
		}),
	);
}
