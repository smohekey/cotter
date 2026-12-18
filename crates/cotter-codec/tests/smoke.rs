//! The codec's own round-trip tests. Wire compatibility with `capnpc` lives in `round_trip.rs`.

use cotter_codec::{Codec, from_bytes, to_bytes};

#[derive(Codec, PartialEq, Debug)]
struct Nested {
	x: u32,
	y: String,
}

#[derive(Codec, PartialEq, Debug)]
struct Message {
	flag: bool,
	count: u64,
	name: String,
	note: Option<String>,
	values: Vec<u32>,
	nested: Nested,
	children: Vec<Nested>,
	names: Vec<String>,
}

#[derive(Codec, PartialEq, Debug)]
enum Color {
	Red,
	Green,
	Blue,
}

#[derive(Codec, PartialEq, Debug)]
struct Palette {
	primary: Color,
	others: Vec<Color>,
}

#[test]
fn a_struct_round_trips() {
	let value = Message {
		flag: true,
		count: 0x0102_0304_0506_0708,
		name: "cotter".to_owned(),
		note: None,
		values: vec![1, 2, 3, 0xffff_ffff],
		nested: Nested {
			x: 7,
			y: "nested".to_owned(),
		},
		children: vec![
			Nested {
				x: 1,
				y: "one".to_owned(),
			},
			Nested {
				x: 2,
				y: "two".to_owned(),
			},
		],
		names: vec!["a".to_owned(), String::new(), "ccc".to_owned()],
	};

	let bytes = to_bytes(&value).expect("encode");
	let decoded: Message = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, value);
}

#[test]
fn a_present_option_is_distinct_from_null() {
	#[derive(Codec, PartialEq, Debug)]
	struct Holder {
		text: Option<String>,
	}

	let some = Holder {
		text: Some(String::new()),
	};
	let none = Holder {
		text: None,
	};

	let some_bytes = to_bytes(&some).expect("encode");
	let none_bytes = to_bytes(&none).expect("encode");
	assert_ne!(some_bytes, none_bytes);

	let decoded: Holder = from_bytes(&some_bytes).expect("decode");
	assert_eq!(decoded.text, Some(String::new()));
	let decoded: Holder = from_bytes(&none_bytes).expect("decode");
	assert_eq!(decoded.text, None);
}

#[derive(Codec, PartialEq, Debug)]
struct Blobs {
	blob: Vec<u8>,
	optional: Option<Vec<u8>>,
}

#[test]
fn bytes_round_trip_as_data() {
	let value = Blobs {
		blob: vec![0, 1, 2, 253, 254, 255],
		optional: Some(Vec::new()),
	};
	let bytes = to_bytes(&value).expect("encode");
	let decoded: Blobs = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, value);
}

#[test]
fn unit_enums_are_data_fields_and_list_elements() {
	let value = Palette {
		primary: Color::Blue,
		others: vec![Color::Red, Color::Green, Color::Blue],
	};
	let bytes = to_bytes(&value).expect("encode");
	let decoded: Palette = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, value);
}

#[test]
fn ordinals_control_layout_not_declaration_order() {
	#[derive(Codec, PartialEq, Debug)]
	struct Ordered {
		#[cotter(ordinal = 0)]
		first: u8,
		#[cotter(ordinal = 1)]
		second: u64,
	}

	let value = Ordered {
		first: 9,
		second: 0x1122_3344_5566_7788,
	};
	let bytes = to_bytes(&value).expect("encode");
	let decoded: Ordered = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, value);
}

#[derive(Codec, PartialEq, Debug)]
struct OptionalScalars {
	small: Option<u32>,
	wide: Option<u64>,
	color: Option<Color>,
}

#[test]
fn optional_scalars_round_trip() {
	let value = OptionalScalars {
		small: Some(1),
		wide: Some(u64::MAX),
		color: Some(Color::Green),
	};
	let bytes = to_bytes(&value).expect("encode");
	assert_eq!(from_bytes::<OptionalScalars>(&bytes).expect("decode"), value);

	let empty = OptionalScalars {
		small: None,
		wide: None,
		color: None,
	};
	let bytes = to_bytes(&empty).expect("encode");
	assert_eq!(from_bytes::<OptionalScalars>(&bytes).expect("decode"), empty);
	assert_eq!(__COTTER_ORDINALS_OPTIONALSCALARS, 6);
}

type OptionalCount = Option<u32>;

#[derive(Codec, PartialEq, Debug)]
struct AliasedOptional {
	value: OptionalCount,
}

#[test]
fn optional_scalars_behind_an_alias_round_trip() {
	assert_eq!(__COTTER_ORDINALS_ALIASEDOPTIONAL, 2);

	for value in [None, Some(5), Some(u32::MAX)] {
		let original = AliasedOptional {
			value,
		};
		let bytes = to_bytes(&original).expect("encode");
		assert_eq!(from_bytes::<AliasedOptional>(&bytes).expect("decode"), original);
	}
}

#[derive(Codec, PartialEq, Debug)]
struct NestedLists {
	matrix: Vec<Vec<u32>>,
	rows: Vec<Vec<String>>,
	blobs: Vec<Vec<u8>>,
	children: Vec<Vec<Nested>>,
	colors: Vec<Vec<Color>>,
	optional: Option<Vec<Vec<u16>>>,
}

#[test]
fn nested_lists_round_trip() {
	let value = NestedLists {
		matrix: vec![vec![1, 2, 3], vec![], vec![u32::MAX]],
		rows: vec![vec!["a".to_owned(), String::new()], vec![], vec!["cotter".to_owned()]],
		blobs: vec![vec![], vec![0, 1, 253, 255]],
		children: vec![
			vec![
				Nested {
					x: 1,
					y: "one".to_owned(),
				},
				Nested {
					x: 2,
					y: "two".to_owned(),
				},
			],
			vec![],
		],
		colors: vec![vec![Color::Red, Color::Blue], vec![]],
		optional: Some(vec![vec![], vec![7, 8]]),
	};
	let bytes = to_bytes(&value).expect("encode");
	let decoded: NestedLists = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, value);
}

#[derive(Codec, PartialEq, Debug)]
struct DeepLists {
	cube: Vec<Vec<Vec<u16>>>,
}

#[test]
fn nested_lists_keep_empty_inners_and_depth_distinct() {
	#[derive(Codec, PartialEq, Debug)]
	struct Square {
		cells: Vec<Vec<u32>>,
	}

	let outer_empty = Square {
		cells: vec![],
	};
	let one_empty_outer = Square {
		cells: vec![vec![]],
	};
	let both = Square {
		cells: vec![vec![], vec![1, 2]],
	};

	assert_ne!(to_bytes(&outer_empty).expect("encode"), to_bytes(&one_empty_outer).expect("encode"));
	for value in [outer_empty, one_empty_outer, both] {
		let bytes = to_bytes(&value).expect("encode");
		let decoded: Square = from_bytes(&bytes).expect("decode");
		assert_eq!(decoded, value);
	}

	let deep = DeepLists {
		cube: vec![vec![vec![1, 2], vec![]], vec![], vec![vec![u16::MAX]]],
	};
	let bytes = to_bytes(&deep).expect("encode");
	assert_eq!(from_bytes::<DeepLists>(&bytes).expect("decode"), deep);

	let empty_nested_lists = || NestedLists {
		matrix: vec![],
		rows: vec![],
		blobs: vec![],
		children: vec![],
		colors: vec![],
		optional: None,
	};
	let some_empty = NestedLists {
		optional: Some(vec![]),
		..empty_nested_lists()
	};
	let none = empty_nested_lists();
	let some_bytes = to_bytes(&some_empty).expect("encode");
	let none_bytes = to_bytes(&none).expect("encode");
	assert_ne!(some_bytes, none_bytes);
	assert_eq!(from_bytes::<NestedLists>(&some_bytes).expect("decode"), some_empty);
	assert_eq!(from_bytes::<NestedLists>(&none_bytes).expect("decode"), none);
}

#[derive(Codec, PartialEq, Debug)]
struct Empty {}

#[test]
fn empty_structs_round_trip() {
	assert_eq!(__COTTER_ORDINALS_EMPTY, 0);
	let bytes = to_bytes(&Empty {}).expect("encode");
	assert_eq!(from_bytes::<Empty>(&bytes).expect("decode"), Empty {});
	let size = <Empty as cotter_codec::Codec>::STRUCT_SIZE;
	assert_eq!((size.data, size.pointers), (0, 0));
}
