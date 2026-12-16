//! Nested inline unions and scalar options inside variants must match `capnpc`.

#[path = "fixture/nested_union_capnp.rs"]
mod nested_union_capnp;

use capnp::traits::HasStructSize;
use cotter_codec::{Capnp, Codec, from_bytes, to_bytes};

#[derive(Capnp, PartialEq, Debug)]
enum ItemKind {
	Thinking,
	Reply,
	Tool {
		name: String,
		input: String,
	},
}

#[derive(Capnp, PartialEq, Debug)]
enum EventKind {
	Text {
		id: u64,
		delta: String,
	},
	ItemStarted {
		id: u64,
		#[cotter(union)]
		kind: ItemKind,
	},
	ItemFinished {
		id: u64,
		end: String,
	},
}

#[derive(Capnp, PartialEq, Debug)]
struct Event {
	before: u16,
	#[cotter(union)]
	kind: EventKind,
	after: u32,
}

fn capnpc_event_parts(before: u16, kind: &EventKind, after: u32) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_union_capnp::event::Builder>();
		root.set_before(before);
		root.set_after(after);
		match kind {
			EventKind::Text {
				id,
				delta,
			} => {
				let mut text = root.reborrow().init_text();
				text.set_id(*id);
				text.set_delta(capnp::text::Reader::from(delta.as_str()));
			}
			EventKind::ItemStarted {
				id,
				kind,
			} => {
				let mut started = root.reborrow().init_item_started();
				started.set_id(*id);
				let mut nested = started.reborrow().init_kind();
				match kind {
					ItemKind::Thinking => nested.set_thinking(()),
					ItemKind::Reply => nested.set_reply(()),
					ItemKind::Tool {
						name,
						input,
					} => {
						let mut tool = nested.reborrow().init_tool();
						tool.set_name(capnp::text::Reader::from(name.as_str()));
						tool.set_input(capnp::text::Reader::from(input.as_str()));
					}
				}
			}
			EventKind::ItemFinished {
				id,
				end,
			} => {
				let mut finished = root.reborrow().init_item_finished();
				finished.set_id(*id);
				finished.set_end(capnp::text::Reader::from(end.as_str()));
			}
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn event_nested_union_matches_capnpc() {
	let theirs = <nested_union_capnp::event::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Event as Codec>::STRUCT_SIZE.data, <Event as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	let cases = [
		EventKind::Text {
			id: 0x0102_0304_0506_0708,
			delta: "hello".to_owned(),
		},
		EventKind::ItemStarted {
			id: 7,
			kind: ItemKind::Thinking,
		},
		EventKind::ItemStarted {
			id: 8,
			kind: ItemKind::Reply,
		},
		EventKind::ItemStarted {
			id: 9,
			kind: ItemKind::Tool {
				name: "git".to_owned(),
				input: "status".to_owned(),
			},
		},
		EventKind::ItemFinished {
			id: 10,
			end: "done".to_owned(),
		},
	];
	for kind in cases {
		let value = Event {
			before: 0xabcd,
			kind,
			after: 0xdead_beef,
		};
		let theirs = capnpc_event_parts(value.before, &value.kind, value.after);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, theirs);
		assert_eq!(from_bytes::<Event>(&theirs).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
enum Inner {
	A(u16),
	B {
		x: u32,
		y: String,
	},
}

#[derive(Capnp, PartialEq, Debug)]
enum Outer {
	Nested(#[cotter(union)] Inner),
	Other(u64),
}

#[derive(Capnp, PartialEq, Debug)]
struct Direct {
	#[cotter(union)]
	value: Outer,
}

fn capnpc_direct(value: &Direct) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_union_capnp::direct::Builder>();
		match &value.value {
			Outer::Nested(inner) => {
				let mut nested = root.reborrow().init_nested();
				match inner {
					Inner::A(a) => nested.set_a(*a),
					Inner::B {
						x,
						y,
					} => {
						let mut b = nested.reborrow().init_b();
						b.set_x(*x);
						b.set_y(capnp::text::Reader::from(y.as_str()));
					}
				}
			}
			Outer::Other(other) => root.set_other(*other),
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn direct_tuple_variant_nested_union_matches_capnpc() {
	let theirs = <nested_union_capnp::direct::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Direct as Codec>::STRUCT_SIZE.data, <Direct as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	for value in [
		Direct {
			value: Outer::Nested(Inner::A(0x1234)),
		},
		Direct {
			value: Outer::Nested(Inner::B {
				x: 0xdead_beef,
				y: "nested".to_owned(),
			}),
		},
		Direct {
			value: Outer::Other(0x0102_0304_0506_0708),
		},
	] {
		let theirs = capnpc_direct(&value);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, theirs);
		assert_eq!(from_bytes::<Direct>(&theirs).expect("decode"), value);
	}
}

type MaybeU32 = Option<u32>;

#[derive(Capnp, PartialEq, Debug)]
enum MaybeVariant {
	Named {
		always: u16,
		maybe: Option<u32>,
	},
	Single(MaybeU32),
	Other(u64),
}

#[derive(Capnp, PartialEq, Debug)]
struct Options {
	#[cotter(union)]
	value: MaybeVariant,
}

fn capnpc_options(value: &Options) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_union_capnp::options::Builder>();
		match &value.value {
			MaybeVariant::Named {
				always,
				maybe,
			} => {
				let mut named = root.reborrow().init_named();
				named.set_always(*always);
				let mut maybe_builder = named.init_maybe();
				match maybe {
					Some(some) => maybe_builder.set_some(*some),
					None => maybe_builder.set_none(()),
				}
			}
			MaybeVariant::Single(maybe) => {
				let mut single = root.reborrow().init_single();
				match maybe {
					Some(some) => single.set_some(*some),
					None => single.set_none(()),
				}
			}
			MaybeVariant::Other(other) => root.set_other(*other),
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn scalar_options_inside_variants_match_capnpc() {
	let theirs = <nested_union_capnp::options::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Options as Codec>::STRUCT_SIZE.data, <Options as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	for value in [
		Options {
			value: MaybeVariant::Named {
				always: 0xabcd,
				maybe: None,
			},
		},
		Options {
			value: MaybeVariant::Named {
				always: 0xabcd,
				maybe: Some(0x1122_3344),
			},
		},
		Options {
			value: MaybeVariant::Single(None),
		},
		Options {
			value: MaybeVariant::Single(Some(0x5566_7788)),
		},
		Options {
			value: MaybeVariant::Other(0x0102_0304_0506_0708),
		},
	] {
		let theirs = capnpc_options(&value);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, theirs);
		assert_eq!(from_bytes::<Options>(&theirs).expect("decode"), value);
	}
}

#[derive(Capnp, PartialEq, Debug)]
enum PinnedEventKind {
	Text {
		#[cotter(ordinal = 0)]
		id: u64,
		#[cotter(ordinal = 1)]
		delta: String,
	},
	ItemStarted {
		#[cotter(ordinal = 0)]
		id: u64,
		#[cotter(ordinal = 1, union)]
		kind: ItemKind,
	},
	ItemFinished {
		#[cotter(ordinal = 0)]
		id: u64,
		#[cotter(ordinal = 1)]
		end: String,
	},
}

#[derive(Capnp, PartialEq, Debug)]
struct PinnedEvent {
	#[cotter(ordinal = 0)]
	before: u16,
	#[cotter(ordinal = 1, union)]
	kind: PinnedEventKind,
	#[cotter(ordinal = 10)]
	after: u32,
}

#[test]
fn pinned_nested_union_matches_capnpc() {
	let value = PinnedEvent {
		before: 0xabcd,
		kind: PinnedEventKind::ItemStarted {
			id: 9,
			kind: ItemKind::Tool {
				name: "git".to_owned(),
				input: "diff".to_owned(),
			},
		},
		after: 0xdead_beef,
	};
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_union_capnp::event::Builder>();
		root.set_before(value.before);
		root.set_after(value.after);
		let mut started = root.reborrow().init_item_started();
		started.set_id(9);
		let mut nested = started.reborrow().init_kind();
		let mut tool = nested.reborrow().init_tool();
		tool.set_name(capnp::text::Reader::from("git"));
		tool.set_input(capnp::text::Reader::from("diff"));
	}
	let mut theirs = Vec::new();
	capnp::serialize::write_message(&mut theirs, &message).expect("serialize");
	let ours = to_bytes(&value).expect("encode");
	assert_eq!(ours, theirs);
	assert_eq!(from_bytes::<PinnedEvent>(&theirs).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
struct Events {
	items: Vec<Event>,
}

#[test]
fn nested_union_structs_work_in_struct_lists() {
	let value = Events {
		items: vec![
			Event {
				before: 1,
				kind: EventKind::Text {
					id: 2,
					delta: "list".to_owned(),
				},
				after: 3,
			},
			Event {
				before: 4,
				kind: EventKind::ItemStarted {
					id: 5,
					kind: ItemKind::Reply,
				},
				after: 6,
			},
		],
	};
	let bytes = to_bytes(&value).expect("encode");
	assert_eq!(from_bytes::<Events>(&bytes).expect("decode"), value);
}

#[derive(Capnp, PartialEq, Debug)]
enum DeepInner {
	A(u16),
	B {
		maybe: Option<u32>,
	},
}

#[derive(Capnp, PartialEq, Debug)]
enum DeepVariant {
	Left {
		#[cotter(union)]
		inner: DeepInner,
	},
	Right(u64),
}

#[derive(Capnp, PartialEq, Debug)]
struct Deep {
	#[cotter(union)]
	value: DeepVariant,
}

fn capnpc_deep(value: &Deep) -> Vec<u8> {
	let mut message = capnp::message::Builder::new_default();
	{
		let mut root = message.init_root::<nested_union_capnp::deep::Builder>();
		match &value.value {
			DeepVariant::Left {
				inner,
			} => {
				let mut left = root.reborrow().init_left();
				let mut inner_builder = left.reborrow().init_inner();
				match inner {
					DeepInner::A(a) => inner_builder.set_a(*a),
					DeepInner::B {
						maybe,
					} => {
						let mut b = inner_builder.reborrow().init_b();
						let mut maybe_builder = b.reborrow().init_maybe();
						match maybe {
							Some(some) => maybe_builder.set_some(*some),
							None => maybe_builder.set_none(()),
						}
					}
				}
			}
			DeepVariant::Right(right) => root.set_right(*right),
		}
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message).expect("serialize");
	bytes
}

#[test]
fn deeply_nested_union_and_option_match_capnpc() {
	let theirs = <nested_union_capnp::deep::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!(
		(<Deep as Codec>::STRUCT_SIZE.data, <Deep as Codec>::STRUCT_SIZE.pointers),
		(theirs.data, theirs.pointers)
	);

	for value in [
		Deep {
			value: DeepVariant::Left {
				inner: DeepInner::A(0x1234),
			},
		},
		Deep {
			value: DeepVariant::Left {
				inner: DeepInner::B {
					maybe: None,
				},
			},
		},
		Deep {
			value: DeepVariant::Left {
				inner: DeepInner::B {
					maybe: Some(0xdead_beef),
				},
			},
		},
		Deep {
			value: DeepVariant::Right(0x0102_0304_0506_0708),
		},
	] {
		let theirs = capnpc_deep(&value);
		let ours = to_bytes(&value).expect("encode");
		assert_eq!(ours, theirs);
		assert_eq!(from_bytes::<Deep>(&theirs).expect("decode"), value);
	}
}

#[test]
fn nested_union_layout_contexts_match_capnpc_offsets() {
	use cotter_codec::union_layout::{Spec, UnionField, offset_of, union_context_at};

	const EVENT_SPECS: &[Spec] =
		&[Spec::Data(4), Spec::Union(<EventKind as UnionField>::SPEC), Spec::Data(5)];

	assert_eq!(offset_of(EVENT_SPECS, &[0]), 0);
	assert_eq!(offset_of(EVENT_SPECS, &[1, 1, 0]), 1);
	assert_eq!(offset_of(EVENT_SPECS, &[1, 1, 1, 2, 0]), 0);
	assert_eq!(offset_of(EVENT_SPECS, &[1, 1, 1, 2, 1]), 1);
	assert_eq!(offset_of(EVENT_SPECS, &[2]), 4);

	let kind = union_context_at(EVENT_SPECS, &[1, 1, 1]);
	let root = kind.node(0);
	assert_eq!(root.discriminant, 2);
	assert_eq!(root.count, 4);
	assert_eq!(&root.offsets[..4], &[0, 0, 0, 1]);
}
