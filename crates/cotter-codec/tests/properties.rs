//! Property-based round-trip and decode-robustness tests for the codec.

use cotter_codec::{Capnp, from_bytes, to_bytes};
use proptest::prelude::*;

#[derive(Capnp, Clone, Debug, PartialEq)]
enum Choice {
	None,
	Number(u64),
	Text(String),
	Pair {
		flag: bool,
		value: i32,
	},
}

#[derive(Capnp, Clone, Debug, PartialEq)]
struct Message {
	id: u32,
	small: i8,
	wide: i64,
	ratio: f64,
	text: String,
	data: Vec<u8>,
	numbers: Vec<u32>,
	matrix: Vec<Vec<u32>>,
	blobs: Vec<Vec<u8>>,
	flag: bool,
	optional_text: Option<String>,
	optional_number: Option<u32>,
	#[cotter(union)]
	choice: Choice,
}

fn message() -> impl Strategy<Value = Message> {
	(
		any::<u32>(),
		any::<i8>(),
		any::<i64>(),
		(-1_000_000.0f64..1_000_000.0),
		".{0,32}",
		prop::collection::vec(any::<u8>(), 0..64),
		prop::collection::vec(any::<u32>(), 0..16),
		(
			prop::collection::vec(prop::collection::vec(any::<u32>(), 0..4), 0..5),
			prop::collection::vec(prop::collection::vec(any::<u8>(), 0..16), 0..4),
		),
		any::<bool>(),
		prop::option::of(".{0,24}"),
		prop::option::of(any::<u32>()),
		prop_oneof![
			Just(Choice::None),
			any::<u64>().prop_map(Choice::Number),
			".{0,24}".prop_map(Choice::Text),
			(any::<bool>(), any::<i32>()).prop_map(|(flag, value)| Choice::Pair {
				flag,
				value
			}),
		],
	)
		.prop_map(
			|(
				id,
				small,
				wide,
				ratio,
				text,
				data,
				numbers,
				(matrix, blobs),
				flag,
				optional_text,
				optional_number,
				choice,
			)| Message {
				id,
				small,
				wide,
				ratio,
				text,
				data,
				numbers,
				matrix,
				blobs,
				flag,
				optional_text,
				optional_number,
				choice,
			},
		)
}

proptest! {
	#[test]
	fn arbitrary_messages_round_trip(message in message()) {
		let bytes = to_bytes(&message).expect("encode");
		let decoded: Message = from_bytes(&bytes).expect("decode");
		prop_assert_eq!(decoded, message);
	}

	#[test]
	fn arbitrary_bytes_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..1024)) {
		let _ = from_bytes::<Message>(&bytes);
	}

	#[test]
	fn mutated_messages_never_panic(
		message in message(),
		byte in any::<usize>(),
		replacement in any::<u8>(),
	) {
		let mut bytes = to_bytes(&message).expect("encode");
		if !bytes.is_empty() {
			let index = byte % bytes.len();
			bytes[index] = replacement;
		}
		let _ = from_bytes::<Message>(&bytes);
	}
}
