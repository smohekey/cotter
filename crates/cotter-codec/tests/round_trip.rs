//! Wire compatibility against `capnpc`-generated bindings.
//!
//! These tests are the gate for the layout algorithm: the same values must produce the same bytes,
//! and each side must read the other's messages.

use capnp::traits::HasStructSize;
use cotter_codec::{Capnp, Codec, from_bytes, to_bytes};

#[path = "fixture/packed_capnp.rs"]
mod packed_capnp;

#[path = "fixture/nested_lists_capnp.rs"]
mod nested_lists_capnp;

#[derive(Capnp, PartialEq, Debug)]
struct Nested {
	x: u32,
	y: String,
}

#[derive(Capnp, PartialEq, Debug)]
enum Color {
	Red,
	Green,
	Blue,
}

#[derive(Capnp, PartialEq, Debug)]
struct Packed {
	bool_a: bool,
	u8_a: u8,
	u16_a: u16,
	u32_a: u32,
	u64_a: u64,
	i8_a: i8,
	i16_a: i16,
	i32_a: i32,
	i64_a: i64,
	f32_a: f32,
	f64_a: f64,
	text: String,
	bytes: Vec<u8>,
	list: Vec<u32>,
	nested: Nested,
	nested_list: Vec<Nested>,
	text_list: Vec<String>,
	bool_b: bool,
	u8_b: u8,
	color: Color,
	note: Option<String>,
	colors: Vec<Color>,
	bools: Vec<bool>,
}

fn sample() -> Packed {
	Packed {
		bool_a: true,
		u8_a: 0xab,
		u16_a: 0xabcd,
		u32_a: 0xdead_beef,
		u64_a: 0x0102_0304_0506_0708,
		i8_a: -7,
		i16_a: -1234,
		i32_a: -123_456,
		i64_a: -1_234_567_890,
		f32_a: 1.5,
		f64_a: -2.25,
		text: "cotter".to_owned(),
		bytes: vec![0, 1, 2, 253, 254, 255],
		list: vec![0, 1, 0xffff_ffff],
		nested: Nested {
			x: 0x0bad_f00d,
			y: "nested".to_owned(),
		},
		nested_list: vec![
			Nested {
				x: 1,
				y: "one".to_owned(),
			},
			Nested {
				x: 2,
				y: "two".to_owned(),
			},
		],
		text_list: vec!["a".to_owned(), String::new(), "ccc".to_owned()],
		bool_b: false,
		u8_b: 3,
		color: Color::Blue,
		note: Some("note".to_owned()),
		colors: vec![Color::Red, Color::Green, Color::Blue],
		bools: vec![true, false, true, true, false, false, false, true, true, false, true],
	}
}

fn capnpc_color(color: &Color) -> packed_capnp::Color {
	match color {
		Color::Red => packed_capnp::Color::Red,
		Color::Green => packed_capnp::Color::Green,
		Color::Blue => packed_capnp::Color::Blue,
	}
}

fn capnpc_bytes(value: &Packed) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<packed_capnp::packed::Builder>();
		root.set_bool_a(value.bool_a);
		root.set_u8_a(value.u8_a);
		root.set_u16_a(value.u16_a);
		root.set_u32_a(value.u32_a);
		root.set_u64_a(value.u64_a);
		root.set_i8_a(value.i8_a);
		root.set_i16_a(value.i16_a);
		root.set_i32_a(value.i32_a);
		root.set_i64_a(value.i64_a);
		root.set_f32_a(value.f32_a);
		root.set_f64_a(value.f64_a);
		root.set_text(capnp::text::Reader::from(value.text.as_str()));

		let bytes = root.reborrow().init_bytes(value.bytes.len() as u32);
		bytes.copy_from_slice(&value.bytes);
		let mut list = root.reborrow().init_list(value.list.len() as u32);
		for (index, item) in value.list.iter().enumerate() {
			list.set(index as u32, *item);
		}

		let mut nested = root.reborrow().init_nested();
		nested.set_x(value.nested.x);
		nested.set_y(capnp::text::Reader::from(value.nested.y.as_str()));

		let mut nested_list = root.reborrow().init_nested_list(value.nested_list.len() as u32);
		for (index, item) in value.nested_list.iter().enumerate() {
			let mut element = nested_list.reborrow().get(index as u32);
			element.set_x(item.x);
			element.set_y(capnp::text::Reader::from(item.y.as_str()));
		}

		let mut text_list = root.reborrow().init_text_list(value.text_list.len() as u32);
		for (index, item) in value.text_list.iter().enumerate() {
			text_list.set(index as u32, capnp::text::Reader::from(item.as_str()));
		}

		root.set_bool_b(value.bool_b);
		root.set_u8_b(value.u8_b);
		root.set_color(capnpc_color(&value.color));
		if let Some(note) = &value.note {
			root.set_note(capnp::text::Reader::from(note.as_str()));
		}
		let mut colors = root.reborrow().init_colors(value.colors.len() as u32);
		for (index, color) in value.colors.iter().enumerate() {
			colors.set(index as u32, capnpc_color(color));
		}
		let mut bools = root.reborrow().init_bools(value.bools.len() as u32);
		for (index, item) in value.bools.iter().enumerate() {
			bools.set(index as u32, *item);
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn the_layout_matches_capnpc() {
	use capnp::traits::HasStructSize;

	let ours = <Packed as Codec>::STRUCT_SIZE;
	let theirs = <packed_capnp::packed::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!((ours.data, ours.pointers), (theirs.data, theirs.pointers));
}

#[test]
fn the_bytes_match_capnpc() {
	assert_eq!(to_bytes(&sample()).expect("encode"), capnpc_bytes(&sample()));
}

#[test]
fn capnpc_reads_our_message() {
	let bytes = to_bytes(&sample()).expect("encode");
	let mut slice = bytes.as_slice();
	let reader = capnp::serialize::read_message(&mut slice, Default::default()).expect("read");
	let root = reader.get_root::<packed_capnp::packed::Reader>().expect("root");

	let value = sample();
	assert_eq!(root.get_bool_a(), value.bool_a);
	assert_eq!(root.get_u64_a(), value.u64_a);
	assert_eq!(root.get_i64_a(), value.i64_a);
	assert_eq!(root.get_f32_a(), value.f32_a);
	assert_eq!(root.get_f64_a(), value.f64_a);
	assert_eq!(root.get_text().expect("text").to_str().expect("utf8"), value.text);
	assert_eq!(root.get_bytes().expect("bytes"), value.bytes.as_slice());
	assert_eq!(root.get_list().expect("list").len(), 3);
	assert_eq!(root.get_nested().expect("nested").get_x(), value.nested.x);
	assert_eq!(root.get_nested_list().expect("list").len(), 2);
	assert_eq!(root.get_text_list().expect("list").len(), 3);
	assert_eq!(root.get_color().expect("color"), packed_capnp::Color::Blue);
	assert_eq!(root.get_note().expect("note").to_str().expect("utf8"), "note");
	assert_eq!(root.get_colors().expect("colors").len(), 3);
	assert_eq!(root.get_bools().expect("bools").len(), 11);
}

#[test]
fn we_read_capnpc_message() {
	let bytes = capnpc_bytes(&sample());
	let decoded: Packed = from_bytes(&bytes).expect("decode");
	assert_eq!(decoded, sample());
}

#[test]
fn empty_lists_and_text_match_capnpc() {
	let mut value = sample();
	value.text = String::new();
	value.bytes = Vec::new();
	value.list = Vec::new();
	value.nested.y = String::new();
	value.nested_list = Vec::new();
	value.text_list = Vec::new();
	value.note = None;
	value.colors = Vec::new();
	value.bools = Vec::new();

	let ours = to_bytes(&value).expect("encode");
	assert_eq!(ours, capnpc_bytes(&value));
	assert_eq!(from_bytes::<Packed>(&ours).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
struct ManyBools {
	b0: bool,
	b1: bool,
	b2: bool,
	b3: bool,
	b4: bool,
	b5: bool,
	b6: bool,
	b7: bool,
	b8: bool,
	b9: bool,
}

fn capnpc_many_bools_bytes(value: &ManyBools) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<packed_capnp::many_bools::Builder>();
		root.set_b0(value.b0);
		root.set_b1(value.b1);
		root.set_b2(value.b2);
		root.set_b3(value.b3);
		root.set_b4(value.b4);
		root.set_b5(value.b5);
		root.set_b6(value.b6);
		root.set_b7(value.b7);
		root.set_b8(value.b8);
		root.set_b9(value.b9);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn more_than_eight_bools_match_capnpc() {
	let value = ManyBools {
		b0: true,
		b1: false,
		b2: true,
		b3: true,
		b4: false,
		b5: false,
		b6: true,
		b7: false,
		b8: true,
		b9: true,
	};
	let theirs = capnpc_many_bools_bytes(&value);
	assert_eq!(to_bytes(&value).expect("encode"), theirs);
	assert_eq!(from_bytes::<ManyBools>(&theirs).expect("decode"), value);
}

#[test]
fn an_absent_pointer_is_none() {
	let mut value = sample();
	value.note = None;
	let ours = to_bytes(&value).expect("encode");
	let theirs = capnpc_bytes(&value);
	assert_eq!(ours, theirs);

	let mut slice = ours.as_slice();
	let reader = capnp::serialize::read_message(&mut slice, Default::default()).expect("read");
	let root = reader.get_root::<packed_capnp::packed::Reader>().expect("root");
	assert!(!root.has_note());
	assert_eq!(from_bytes::<Packed>(&ours).expect("decode").note, None);
}

#[derive(Capnp, PartialEq, Debug)]
struct Ordered {
	#[cotter(ordinal = 1)]
	a: u8,
	#[cotter(ordinal = 0)]
	b: u64,
	#[cotter(ordinal = 2)]
	c: bool,
}

#[test]
fn ordinal_order_matches_capnpc() {
	use capnp::traits::HasStructSize;

	let ours = <Ordered as Codec>::STRUCT_SIZE;
	let theirs = <packed_capnp::ordered::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!((ours.data, ours.pointers), (theirs.data, theirs.pointers));

	let value = Ordered {
		a: 0xab,
		b: 0x0102_0304_0506_0708,
		c: true,
	};
	let our_bytes = to_bytes(&value).expect("encode");

	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<packed_capnp::ordered::Builder>();
		root.set_a(value.a);
		root.set_b(value.b);
		root.set_c(value.c);
	}
	let mut their_bytes = Vec::new();
	capnp::serialize::write_message(&mut their_bytes, &message).expect("serialize");
	assert_eq!(our_bytes, their_bytes);
}

#[derive(Capnp, PartialEq, Debug)]
struct Linked {
	value: u32,
	next: Option<Box<Linked>>,
}

fn capnpc_linked_bytes(value: &Linked) -> Vec<u8> {
	fn build(builder: packed_capnp::linked::Builder<'_>, value: &Linked) {
		let mut builder = builder;
		builder.set_value(value.value);
		if let Some(next) = &value.next {
			build(builder.init_next(), next);
		}
	}

	let mut message = capnp::message::Builder::new_default();
	build(message.init_root::<packed_capnp::linked::Builder>(), value);
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn boxed_recursive_structs_match_capnpc() {
	let value = Linked {
		value: 1,
		next: Some(Box::new(Linked {
			value: 2,
			next: Some(Box::new(Linked {
				value: 3,
				next: None,
			})),
		})),
	};

	let theirs = <packed_capnp::linked::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Linked as Codec>::STRUCT_SIZE.data, <Linked as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);
	assert_eq!(__COTTER_ORDINALS_LINKED, 2);

	let ours = to_bytes(&value).expect("encode");
	assert_eq!(ours, capnpc_linked_bytes(&value));
	assert_eq!(from_bytes::<Linked>(&capnpc_linked_bytes(&value)).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
struct PinnedOptionalText {
	#[cotter(ordinal = 0)]
	before: u16,
	#[cotter(ordinal = 1)]
	note: Option<String>,
	#[cotter(ordinal = 2)]
	after: u32,
}

fn capnpc_pinned_optional_text_bytes(value: &PinnedOptionalText) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<packed_capnp::pinned_optional_text::Builder>();
		root.set_before(value.before);
		if let Some(note) = &value.note {
			root.set_note(note.as_str());
		}
		root.set_after(value.after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn pinned_optional_pointers_match_capnpc() {
	let theirs = <packed_capnp::pinned_optional_text::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(
			<PinnedOptionalText as Codec>::STRUCT_SIZE.data,
			<PinnedOptionalText as Codec>::STRUCT_SIZE.pointers
		),
		(theirs.data, theirs.pointers)
	);
	assert_eq!(__COTTER_ORDINALS_PINNEDOPTIONALTEXT, 3);

	for note in [None, Some(String::new()), Some("note".to_owned())] {
		let value = PinnedOptionalText {
			before: 1,
			note,
			after: 2,
		};
		let capnpc = capnpc_pinned_optional_text_bytes(&value);
		assert_eq!(to_bytes(&value).expect("encode"), capnpc);
		assert_eq!(from_bytes::<PinnedOptionalText>(&capnpc).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
struct NestedLists {
	matrix: Vec<Vec<u32>>,
	rows: Vec<Vec<String>>,
	blobs: Vec<Vec<u8>>,
	children: Vec<Vec<Nested>>,
	colors: Vec<Vec<Color>>,
	deep: Vec<Vec<Vec<u16>>>,
	blob_grid: Vec<Vec<Vec<u8>>>,
}

fn nested_capnpc_color(color: &Color) -> nested_lists_capnp::Color {
	match color {
		Color::Red => nested_lists_capnp::Color::Red,
		Color::Green => nested_lists_capnp::Color::Green,
		Color::Blue => nested_lists_capnp::Color::Blue,
	}
}

fn capnpc_nested_lists_bytes(value: &NestedLists) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_lists_capnp::nested_lists::Builder>();

		let mut matrix = root.reborrow().init_matrix(value.matrix.len() as u32);
		for (index, row) in value.matrix.iter().enumerate() {
			let mut list = matrix.reborrow().init(index as u32, row.len() as u32);
			for (position, item) in row.iter().enumerate() {
				list.set(position as u32, *item);
			}
		}

		let mut rows = root.reborrow().init_rows(value.rows.len() as u32);
		for (index, row) in value.rows.iter().enumerate() {
			let mut list = rows.reborrow().init(index as u32, row.len() as u32);
			for (position, item) in row.iter().enumerate() {
				list.set(position as u32, capnp::text::Reader::from(item.as_str()));
			}
		}

		let mut blobs = root.reborrow().init_blobs(value.blobs.len() as u32);
		for (index, blob) in value.blobs.iter().enumerate() {
			blobs.set(index as u32, blob.as_slice());
		}

		let mut children = root.reborrow().init_children(value.children.len() as u32);
		for (index, row) in value.children.iter().enumerate() {
			let mut list = children.reborrow().init(index as u32, row.len() as u32);
			for (position, item) in row.iter().enumerate() {
				let mut element = list.reborrow().get(position as u32);
				element.set_x(item.x);
				element.set_y(capnp::text::Reader::from(item.y.as_str()));
			}
		}

		let mut colors = root.reborrow().init_colors(value.colors.len() as u32);
		for (index, row) in value.colors.iter().enumerate() {
			let mut list = colors.reborrow().init(index as u32, row.len() as u32);
			for (position, item) in row.iter().enumerate() {
				list.set(position as u32, nested_capnpc_color(item));
			}
		}

		let mut deep = root.reborrow().init_deep(value.deep.len() as u32);
		for (index, plane) in value.deep.iter().enumerate() {
			let mut outer = deep.reborrow().init(index as u32, plane.len() as u32);
			for (row_index, row) in plane.iter().enumerate() {
				let mut list = outer.reborrow().init(row_index as u32, row.len() as u32);
				for (position, item) in row.iter().enumerate() {
					list.set(position as u32, *item);
				}
			}
		}

		let mut blob_grid = root.reborrow().init_blob_grid(value.blob_grid.len() as u32);
		for (index, plane) in value.blob_grid.iter().enumerate() {
			let mut outer = blob_grid.reborrow().init(index as u32, plane.len() as u32);
			for (row_index, blob) in plane.iter().enumerate() {
				outer.set(row_index as u32, blob.as_slice());
			}
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

fn nested_lists_sample() -> NestedLists {
	NestedLists {
		matrix: vec![vec![0, 1, u32::MAX], vec![], vec![42]],
		rows: vec![vec!["a".to_owned(), String::new()], vec![], vec!["cotter".to_owned()]],
		blobs: vec![vec![], vec![0, 1, 2, 253, 255]],
		children: vec![
			vec![
				Nested {
					x: 1,
					y: "one".to_owned(),
				},
				Nested {
					x: 2,
					y: String::new(),
				},
			],
			vec![],
		],
		colors: vec![vec![Color::Red, Color::Green, Color::Blue], vec![]],
		deep: vec![vec![vec![1, 2], vec![]], vec![], vec![vec![u16::MAX]]],
		blob_grid: vec![vec![vec![], vec![0, 255]], vec![], vec![vec![1, 2, 3]]],
	}
}

#[test]
fn nested_lists_match_capnpc() {
	let theirs = <nested_lists_capnp::nested_lists::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	let ours = <NestedLists as Codec>::STRUCT_SIZE;
	assert_eq!((ours.data, ours.pointers), (theirs.data, theirs.pointers));

	for value in [
		nested_lists_sample(),
		NestedLists {
			matrix: vec![],
			rows: vec![],
			blobs: vec![],
			children: vec![],
			colors: vec![],
			deep: vec![],
			blob_grid: vec![],
		},
		NestedLists {
			matrix: vec![vec![]],
			rows: vec![vec![]],
			blobs: vec![vec![]],
			children: vec![vec![]],
			colors: vec![vec![]],
			deep: vec![vec![vec![]]],
			blob_grid: vec![vec![vec![]]],
		},
	] {
		let theirs = capnpc_nested_lists_bytes(&value);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, theirs);
		assert_eq!(from_bytes::<NestedLists>(&theirs).expect("decode"), value);
	}
}
