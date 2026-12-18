//! Structural fingerprints: names are excluded, wire changes are not, and recursion terminates.

use std::any::TypeId;

use cotter_codec::{
	Codec, Field,
	fingerprint::{self, Fingerprinter},
	union_layout::UnionField,
};

fn codec<T: Codec>() -> u64 {
	fingerprint::codec::<T>()
}

fn field<T: Field>() -> u64 {
	fingerprint::field::<T>()
}

fn union<T: UnionField>() -> u64 {
	fingerprint::union::<T>()
}

#[derive(Codec)]
struct Pair {
	a: u32,
	b: String,
}

#[derive(Codec)]
struct Renamed {
	left: u32,
	right: String,
}

type Alias = Pair;

#[derive(Codec)]
struct Wider {
	a: u64,
	b: String,
}

#[derive(Codec)]
struct Pinned {
	#[cotter(ordinal = 1)]
	a: u32,
	#[cotter(ordinal = 0)]
	b: String,
}

#[derive(Codec)]
enum Small {
	One,
	Two,
}

#[derive(Codec)]
enum SameShape {
	Alpha,
	Beta,
}

#[derive(Codec)]
enum Many {
	One,
	Two,
	Three,
}

#[derive(Codec)]
struct OptionalPair {
	a: Option<u32>,
	b: Option<String>,
}

#[derive(Codec)]
enum Message {
	Empty,
	Text(String),
}

#[derive(Codec)]
enum OtherMessage {
	Empty,
	Text(u64),
}

#[derive(Codec)]
struct Tree {
	value: u32,
	children: Vec<Tree>,
}

#[derive(Codec)]
struct NestedTree {
	value: u32,
	children: Vec<Vec<NestedTree>>,
}

#[derive(Codec)]
struct SmallLeaf {
	value: u32,
}

#[derive(Codec)]
struct WideLeaf {
	value: u64,
}

#[derive(Codec)]
struct BoxedSmall {
	leaf: Box<SmallLeaf>,
}

#[derive(Codec)]
struct BoxedWide {
	leaf: Box<WideLeaf>,
}

#[test]
fn renames_and_aliases_keep_the_fingerprint() {
	assert_eq!(codec::<Pair>(), codec::<Renamed>());
	assert_eq!(codec::<Pair>(), codec::<Alias>());
	assert_eq!(field::<Small>(), field::<SameShape>());
}

#[test]
fn wire_changes_move_the_fingerprint() {
	assert_ne!(codec::<Pair>(), codec::<Wider>());
	assert_ne!(codec::<Pair>(), codec::<Pinned>());
	assert_ne!(field::<Small>(), field::<Many>());
	assert_ne!(union::<Message>(), union::<OtherMessage>());
}

#[test]
fn nullability_is_distinct_from_an_inline_option() {
	// `Option<String>` is a nullable pointer; `Option<u32>` is an inline union.
	assert_ne!(field::<Option<String>>(), field::<Option<Vec<u8>>>());
	assert_ne!(field::<Option<u32>>(), field::<Option<String>>());
	assert_ne!(codec::<OptionalPair>(), codec::<Pair>());
}

#[test]
fn data_is_distinct_from_a_byte_list_wrapper() {
	assert_ne!(field::<Vec<u8>>(), field::<Vec<u32>>());
}

#[test]
fn recursive_lists_terminate() {
	let first = codec::<Tree>();
	let second = codec::<Tree>();
	assert_eq!(first, second);
	assert_ne!(first, 0);

	let nested = codec::<NestedTree>();
	assert_eq!(nested, codec::<NestedTree>());
	assert_ne!(nested, 0);
	assert_ne!(nested, first);
}

#[test]
fn nested_lists_keep_depth_and_element_shape_distinct() {
	assert_ne!(field::<Vec<u8>>(), field::<Vec<Vec<u8>>>());
	assert_ne!(field::<Vec<u32>>(), field::<Vec<Vec<u32>>>());
	assert_ne!(field::<Vec<Vec<u8>>>(), field::<Vec<Vec<u32>>>());
	assert_ne!(field::<Vec<Vec<String>>>(), field::<Vec<Vec<u32>>>());
	assert_ne!(field::<Vec<Vec<u32>>>(), field::<Vec<Vec<Vec<u32>>>>());
}

#[test]
fn boxed_pointees_are_part_of_the_fingerprint() {
	assert_ne!(codec::<BoxedSmall>(), codec::<BoxedWide>());
}

#[test]
fn back_references_are_deterministic() {
	fn walk() -> u64 {
		let mut state = Fingerprinter::new();
		assert!(state.enter(TypeId::of::<u32>()));
		state.mix(7);
		assert!(!state.enter(TypeId::of::<u32>()));
		state.finish()
	}

	assert_eq!(walk(), walk());
}

#[derive(Codec)]
enum RenamedMessage {
	Empty,
	Text(String),
}

#[derive(Codec)]
enum NestedMessage {
	Empty,
	Value(#[cotter(union)] Message),
}

#[derive(Codec)]
enum NestedOtherMessage {
	Empty,
	Value(#[cotter(union)] OtherMessage),
}

#[derive(Codec)]
enum RenamedNestedMessage {
	Empty,
	Value(#[cotter(union)] RenamedMessage),
}

#[test]
fn nested_unions_are_part_of_the_fingerprint() {
	assert_ne!(union::<NestedMessage>(), union::<NestedOtherMessage>());
	assert_eq!(union::<NestedMessage>(), union::<RenamedNestedMessage>());
}
