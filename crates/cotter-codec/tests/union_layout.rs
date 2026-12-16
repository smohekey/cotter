//! Gate for inline unions: the const union/group layout must match `capnpc`.

#[path = "fixture/union_capnp.rs"]
mod union_capnp;

use capnp::private::layout::StructSize;
use capnp::traits::HasStructSize;
use cotter_codec::union_layout::{Spec, UnionContext, offset_of, struct_size, union_context};

const UNION_MEMBERS: &[Spec] =
	&[Spec::Void, Spec::Data(6), Spec::Pointer, Spec::Group(&[Spec::Data(4), Spec::Pointer])];
const FIELDS: &[Spec] = &[Spec::Data(4), Spec::Union(UNION_MEMBERS), Spec::Data(5)];

const SIZE: StructSize = struct_size(FIELDS);
const CONTEXT: UnionContext = union_context(FIELDS, 1);

#[test]
fn the_union_and_group_layout_matches_capnpc() {
	let theirs = <union_capnp::unionish::Builder<'_> as HasStructSize>::STRUCT_SIZE;
	assert_eq!((SIZE.data, SIZE.pointers), (theirs.data, theirs.pointers));

	assert_eq!(offset_of(FIELDS, &[0]), 0);
	assert_eq!(offset_of(FIELDS, &[2]), 1);

	assert_eq!(offset_of(FIELDS, &[1, 0]), 0);
	assert_eq!(offset_of(FIELDS, &[1, 1]), 1);
	assert_eq!(offset_of(FIELDS, &[1, 2]), 0);
	assert_eq!(offset_of(FIELDS, &[1, 3, 0]), 4);
	assert_eq!(offset_of(FIELDS, &[1, 3, 1]), 0);
}

#[test]
fn the_union_context_matches_the_layout() {
	let root = CONTEXT.node(0);
	assert_eq!(root.discriminant, 1);
	assert_eq!(root.count, 5);
	assert_eq!(&root.offsets[..5], &[0, 1, 0, 4, 0]);
}
