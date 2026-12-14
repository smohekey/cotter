//! A derived inline union must produce the same bytes as the `capnpc` union fixture.

#[path = "fixture/union_capnp.rs"]
mod union_capnp;

use capnp::traits::HasStructSize;
use cotter_codec::{Capnp, Codec, from_bytes, to_bytes};

#[derive(Capnp, PartialEq, Debug)]
enum Kind {
	None,
	Count(u64),
	Text(String),
	Pair {
		a: u16,
		b: String,
	},
}

#[derive(Capnp, PartialEq, Debug)]
struct Holder {
	before: u16,
	#[cotter(union)]
	kind: Kind,
	after: u32,
}

fn capnpc_bytes_parts(before: u16, kind: &Kind, after: u32) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<union_capnp::unionish::Builder>();
		root.set_before(before);
		{
			let mut union = root.reborrow().init_u();
			match kind {
				Kind::None => {}
				Kind::Count(count) => union.set_count(*count),
				Kind::Text(text) => {
					union.set_text(capnp::text::Reader::from(text.as_str()));
				}
				Kind::Pair {
					a,
					b,
				} => {
					let mut pair = union.init_pair();
					pair.set_a(*a);
					pair.set_b(capnp::text::Reader::from(b.as_str()));
				}
			}
		}
		root.set_after(after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

fn capnpc_bytes(value: &Holder) -> Vec<u8> {
	capnpc_bytes_parts(value.before, &value.kind, value.after)
}

fn sample(kind: Kind) -> Holder {
	Holder {
		before: 0xabcd,
		kind,
		after: 0xdead_beef,
	}
}

#[test]
fn the_derived_union_matches_capnpc_for_every_variant() {
	let theirs = <union_capnp::unionish::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Holder as Codec>::STRUCT_SIZE.data, <Holder as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	for kind in [
		Kind::None,
		Kind::Count(0x0102_0304_0506_0708),
		Kind::Text("cotter".to_owned()),
		Kind::Pair {
			a: 0x1234,
			b: "pair".to_owned(),
		},
	] {
		let value = sample(kind);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, capnpc_bytes(&value));
		assert_eq!(from_bytes::<Holder>(&capnpc_bytes(&value)).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
struct Holders {
	items: Vec<Holder>,
}

#[test]
fn union_structs_work_in_struct_lists() {
	let value = Holders {
		items: vec![sample(Kind::None), sample(Kind::Text("list".to_owned()))],
	};
	let bytes = to_bytes(&value).expect("encode");
	assert_eq!(from_bytes::<Holders>(&bytes).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
struct PinnedHolder {
	#[cotter(ordinal = 0)]
	before: u16,
	#[cotter(ordinal = 1, union)]
	kind: Kind,
	#[cotter(ordinal = 6)]
	after: u32,
}

#[test]
fn pinned_union_block_ordinals_are_accepted() {
	let value = PinnedHolder {
		before: 1,
		kind: Kind::Pair {
			a: 2,
			b: "three".to_owned(),
		},
		after: 4,
	};
	let ours = to_bytes(&value).expect("encode");
	assert_eq!(ours, capnpc_bytes_parts(value.before, &value.kind, value.after));
	assert_eq!(from_bytes::<PinnedHolder>(&ours).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
enum Flag {
	Off,
	On,
}

#[derive(Capnp, PartialEq, Debug)]
struct Switch {
	#[cotter(union)]
	flag: Flag,
	after: u32,
}

#[test]
fn a_unit_enum_can_be_a_union_field() {
	let value = Switch {
		flag: Flag::On,
		after: 7,
	};
	let bytes = to_bytes(&value).expect("encode");
	assert_eq!(from_bytes::<Switch>(&bytes).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
enum First {
	None,
	Value(u32),
	Text(String),
}

#[derive(Capnp, PartialEq, Debug)]
enum Second {
	None2,
	Byte(u8),
	Blob(Vec<u8>),
}

#[derive(Capnp, PartialEq, Debug)]
struct TwoUnions {
	#[cotter(ordinal = 0)]
	before: u16,
	#[cotter(ordinal = 1, union)]
	first: First,
	#[cotter(ordinal = 4)]
	middle: u32,
	#[cotter(ordinal = 5, union)]
	second: Second,
	#[cotter(ordinal = 8)]
	after: u32,
}

fn capnpc_two_unions_parts(
	before: u16,
	first: &First,
	middle: u32,
	second: &Second,
	after: u32,
) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<union_capnp::two_unions::Builder>();
		root.set_before(before);
		{
			let mut first_builder = root.reborrow().init_first();
			match first {
				First::None => {}
				First::Value(item) => first_builder.set_value(*item),
				First::Text(text) => {
					first_builder.set_text(capnp::text::Reader::from(text.as_str()));
				}
			}
		}
		root.set_middle(middle);
		{
			let mut second_builder = root.reborrow().init_second();
			match second {
				Second::None2 => {}
				Second::Byte(byte) => second_builder.set_byte(*byte),
				Second::Blob(blob) => second_builder.set_blob(blob.as_slice()),
			}
		}
		root.set_after(after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

fn capnpc_two_unions_bytes(value: &TwoUnions) -> Vec<u8> {
	capnpc_two_unions_parts(value.before, &value.first, value.middle, &value.second, value.after)
}

#[test]
fn two_inline_unions_match_capnpc() {
	let theirs = <union_capnp::two_unions::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<TwoUnions as Codec>::STRUCT_SIZE.data, <TwoUnions as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	for (first, second) in [
		(First::None, Second::None2),
		(First::Value(9), Second::Byte(3)),
		(First::Text("first".to_owned()), Second::Blob(vec![1, 2, 3])),
	] {
		let value = TwoUnions {
			before: 1,
			first,
			middle: 2,
			second,
			after: 3,
		};
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, capnpc_two_unions_bytes(&value));
		assert_eq!(from_bytes::<TwoUnions>(&capnpc_two_unions_bytes(&value)).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
struct AutoTwoUnions {
	before: u16,
	#[cotter(union)]
	first: First,
	middle: u32,
	#[cotter(union)]
	second: Second,
	after: u32,
}

#[test]
fn auto_union_block_ordinals_include_following_fields() {
	assert_eq!(__COTTER_ORDINALS_AUTOTWOUNIONS, 9);
	assert_eq!(__COTTER_ORDINALS_TWOUNIONS, 9);
	assert_eq!(__COTTER_ORDINALS_HOLDER, 7);
	assert_eq!(__COTTER_ORDINALS_REORDEREDHOLDER, 7);
	assert_eq!(__COTTER_ORDINALS_ORDEREDHOLDER, 5);
	assert_eq!(__COTTER_ORDINALS_PINNEDHOLDER, 7);
	assert_eq!(__COTTER_ORDINALS_SWITCH, 3);

	for (first, second) in [
		(First::None, Second::None2),
		(First::Value(9), Second::Byte(3)),
		(First::Text("first".to_owned()), Second::Blob(vec![1, 2, 3])),
	] {
		let value = AutoTwoUnions {
			before: 1,
			first,
			middle: 2,
			second,
			after: 3,
		};
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(
			ours,
			capnpc_two_unions_parts(value.before, &value.first, value.middle, &value.second, value.after,)
		);
		assert_eq!(from_bytes::<AutoTwoUnions>(&ours).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
enum ReorderedKind {
	#[cotter(ordinal = 3)]
	Pair {
		a: u16,
		b: String,
	},
	#[cotter(ordinal = 2)]
	Text(String),
	#[cotter(ordinal = 1)]
	Count(u64),
	#[cotter(ordinal = 0)]
	None,
}

#[derive(Capnp, PartialEq, Debug)]
struct ReorderedHolder {
	before: u16,
	#[cotter(union)]
	kind: ReorderedKind,
	after: u32,
}

fn capnpc_reordered_bytes(value: &ReorderedHolder) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<union_capnp::unionish::Builder>();
		root.set_before(value.before);
		{
			let mut union = root.reborrow().init_u();
			match &value.kind {
				ReorderedKind::None => {}
				ReorderedKind::Count(count) => union.set_count(*count),
				ReorderedKind::Text(text) => {
					union.set_text(capnp::text::Reader::from(text.as_str()));
				}
				ReorderedKind::Pair {
					a,
					b,
				} => {
					let mut pair = union.init_pair();
					pair.set_a(*a);
					pair.set_b(capnp::text::Reader::from(b.as_str()));
				}
			}
		}
		root.set_after(value.after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn explicit_variant_ordinals_match_capnpc() {
	for kind in [
		ReorderedKind::None,
		ReorderedKind::Count(7),
		ReorderedKind::Text("text".to_owned()),
		ReorderedKind::Pair {
			a: 8,
			b: "pair".to_owned(),
		},
	] {
		let value = ReorderedHolder {
			before: 1,
			kind,
			after: 2,
		};
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, capnpc_reordered_bytes(&value));
		assert_eq!(
			from_bytes::<ReorderedHolder>(&capnpc_reordered_bytes(&value)).expect("decode"),
			value
		);
	}
}

#[derive(Capnp, PartialEq, Debug)]
enum OrderedKind {
	None,
	Pair {
		#[cotter(ordinal = 1)]
		b: String,
		#[cotter(ordinal = 0)]
		a: u16,
	},
}

#[derive(Capnp, PartialEq, Debug)]
struct OrderedHolder {
	before: u16,
	#[cotter(union)]
	kind: OrderedKind,
	after: u32,
}

fn capnpc_ordered_bytes(value: &OrderedHolder) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<union_capnp::ordered_union::Builder>();
		root.set_before(value.before);
		{
			let union = root.reborrow().init_u();
			match &value.kind {
				OrderedKind::None => {}
				OrderedKind::Pair {
					a,
					b,
				} => {
					let mut pair = union.init_pair();
					pair.set_a(*a);
					pair.set_b(capnp::text::Reader::from(b.as_str()));
				}
			}
		}
		root.set_after(value.after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn named_variant_field_ordinals_match_capnpc() {
	for kind in [
		OrderedKind::None,
		OrderedKind::Pair {
			b: "pair".to_owned(),
			a: 5,
		},
	] {
		let value = OrderedHolder {
			before: 1,
			kind,
			after: 2,
		};
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, capnpc_ordered_bytes(&value));
		assert_eq!(from_bytes::<OrderedHolder>(&capnpc_ordered_bytes(&value)).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
struct Maybe {
	before: u16,
	maybe: Option<u32>,
	after: u32,
}

fn capnpc_maybe_bytes(value: &Maybe) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<union_capnp::maybe::Builder>();
		root.set_before(value.before);
		{
			let mut maybe = root.reborrow().init_value();
			if let Some(item) = value.maybe {
				maybe.set_some(item);
			}
		}
		root.set_after(value.after);
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[derive(Capnp, PartialEq, Debug)]
struct PinnedMaybe {
	#[cotter(ordinal = 0)]
	before: u16,
	#[cotter(ordinal = 1)]
	maybe: Option<u32>,
	#[cotter(ordinal = 3)]
	after: u32,
}

#[test]
fn pinned_optional_scalars_match_capnpc() {
	let value = PinnedMaybe {
		before: 1,
		maybe: Some(9),
		after: 2,
	};
	let ours = to_bytes(&value).expect("encode");
	let capnpc = {
		let mut message = capnp::message::Builder::new_default();
		{
			let mut root = message.init_root::<union_capnp::maybe::Builder>();
			root.set_before(value.before);
			root.reborrow().init_value().set_some(9);
			root.set_after(value.after);
		}
		let mut bytes = Vec::new();
		capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
		bytes
	};
	assert_eq!(ours, capnpc);
	assert_eq!(from_bytes::<PinnedMaybe>(&capnpc).expect("decode"), value);
	assert_eq!(__COTTER_ORDINALS_PINNEDMAYBE, 4);
}

#[test]
fn optional_scalars_match_capnpc() {
	assert_eq!(__COTTER_ORDINALS_MAYBE, 4);

	for maybe in [None, Some(9), Some(u32::MAX)] {
		let value = Maybe {
			before: 1,
			maybe,
			after: 2,
		};
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, capnpc_maybe_bytes(&value));
		assert_eq!(from_bytes::<Maybe>(&capnpc_maybe_bytes(&value)).expect("decode"), value);
	}
}

#[test]
fn none_clears_a_previous_scalar_option() {
	let mut message = capnp::message::Builder::new_default();
	{
		let init: <Maybe as Codec>::Init<'_> = message.init_root();
		let builder: capnp::private::layout::StructBuilder<'_> = init.into();
		let mut builder = cotter_codec::EncodeStruct::new(builder, &cotter_codec::NoHandles);
		Maybe {
			before: 1,
			maybe: Some(7),
			after: 2,
		}
		.encode_into(&mut builder)
		.expect("encode some");
		Maybe {
			before: 1,
			maybe: None,
			after: 2,
		}
		.encode_into(&mut builder)
		.expect("encode none");
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	assert_eq!(
		bytes,
		to_bytes(&Maybe {
			before: 1,
			maybe: None,
			after: 2,
		})
		.expect("fresh encode"),
	);
}

#[derive(Capnp, PartialEq, Debug)]
enum OptionalMember {
	Empty,
	Text(Option<String>),
}

#[derive(Capnp, PartialEq, Debug)]
struct MemberHolder {
	#[cotter(union)]
	payload: OptionalMember,
}

#[test]
fn pointer_options_work_as_union_members() {
	for text in [None, Some("hello".to_owned()), Some(String::new())] {
		let value = MemberHolder {
			payload: OptionalMember::Text(text),
		};
		let bytes = to_bytes(&value).expect("encode");
		assert_eq!(from_bytes::<MemberHolder>(&bytes).expect("decode"), value);
	}
}
