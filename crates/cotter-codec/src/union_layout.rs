//! Const layout for structs: fields, groups, and inline unions.
//!
//! This is the half of Cap'n Proto's compiler layout algorithm that decides where fields go,
//! ported to `const fn` so the derive can compute a layout at compile time. Every struct uses it,
//! not just unions. A parent layout absorbs an inline union's discriminant and member fields,
//! including named groups and nested inline unions, so an inline union costs no pointer and its
//! wire bytes match `capnpc`.
//!
//! The state is fixed-size: a union may have at most `MAX_UNION_LOCATIONS` data/pointer locations
//! and a `UnionContext` holds at most `MAX_UNION_OFFSETS` member slots and
//! `MAX_UNION_CONTEXT_NODES` union nodes. Exceeding any limit or the nesting depth is a
//! compile-time error rather than a silently different layout.

use capnp::Result;
use capnp::private::layout::StructSize;

use crate::{DecodeStruct, EncodeStruct, Holes, Top};

/// One field in a prototype layout.
#[derive(Clone, Copy, Debug)]
pub enum Spec {
	/// A data-section field, with `lg` the base-2 logarithm of its size in bits.
	Data(u8),
	Pointer,
	Void,
	/// An inline group: its fields are laid out in the surrounding scope.
	Group(&'static [Spec]),
	/// An inline union: a discriminant plus overlapping member storage.
	Union(&'static [Spec]),
}

/// A payload enum used as an inline union field.
///
/// The parent struct expands [`SPEC`](Self::SPEC) into its own layout and passes the resulting
/// [`UnionContext`] and node index to these methods, so the union costs no pointer and shares the
/// parent's data and pointer sections.
pub trait UnionField: Sized + 'static {
	const SPEC: &'static [Spec];

	/// How many ordinals this inline union's members occupy in its parent.
	const ORDINAL_COUNT: u16;

	/// Mixes this union's structural wire shape into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut crate::fingerprint::Fingerprinter);

	fn encode_union(
		&self,
		builder: &mut EncodeStruct<'_>,
		context: &UnionContext,
		node: u16,
	) -> Result<()>;

	fn decode_union(reader: &DecodeStruct<'_>, context: &UnionContext, node: u16) -> Result<Self>;
}

/// The placement of a direct `Option<scalar>`-style inline union field.
#[derive(Clone, Copy, Debug)]
pub struct UnionPlacement {
	pub discriminant: u32,
	pub offsets: [u32; MAX_UNION_OFFSETS],
	pub count: u16,
}

/// One union's layout data in a [`UnionContext`] tree.
#[derive(Clone, Copy, Debug)]
pub struct UnionNode {
	pub discriminant: u32,
	pub offsets: [u32; MAX_UNION_OFFSETS],
	pub count: u16,
	slots: [u32; MAX_UNION_OFFSETS],
	slot_count: u16,
}

impl UnionNode {
	const fn empty() -> Self {
		Self {
			discriminant: 0,
			offsets: [0; MAX_UNION_OFFSETS],
			count: 0,
			slots: [0; MAX_UNION_OFFSETS],
			slot_count: 0,
		}
	}

	const fn placement(&self) -> UnionPlacement {
		UnionPlacement {
			discriminant: self.discriminant,
			offsets: self.offsets,
			count: self.count,
		}
	}
}

const SLOT_CHILD_BIT: u32 = 0x8000_0000;

/// A union field's layout tree: the root node plus any nested union fields, in traversal order.
#[derive(Clone, Copy, Debug)]
pub struct UnionContext {
	nodes: [UnionNode; MAX_UNION_CONTEXT_NODES],
	node_count: u16,
}

impl UnionContext {
	/// Returns the node at `index` (0 is the union this context describes).
	pub const fn node(&self, index: u16) -> &UnionNode {
		if index >= self.node_count {
			panic!("union context node index is out of range");
		}
		&self.nodes[index as usize]
	}

	/// Returns the field placement for a direct field slot of `node`.
	pub const fn field_placement(&self, node: u16, slot: u16) -> FieldPlacement {
		if node >= self.node_count {
			panic!("union context node index is out of range");
		}
		let encoded = self.nodes[node as usize].slots[slot as usize];
		if encoded & SLOT_CHILD_BIT != 0 {
			let child = (encoded & !SLOT_CHILD_BIT) as usize;
			FieldPlacement::Union(self.nodes[child].placement())
		} else {
			FieldPlacement::Offset(encoded)
		}
	}

	/// Returns the child union node recorded in a direct field slot of `node`.
	pub const fn child_node(&self, node: u16, slot: u16) -> u16 {
		if node >= self.node_count {
			panic!("union context node index is out of range");
		}
		let encoded = self.nodes[node as usize].slots[slot as usize];
		if encoded & SLOT_CHILD_BIT == 0 {
			panic!("the field at this slot is not an inline union");
		}
		(encoded & !SLOT_CHILD_BIT) as u16
	}
}

/// Where a field lives in its parent.
///
/// The union variant is larger, but this is a const descriptor stored once per optional/union
/// field, not a value collected in bulk, and const evaluation cannot allocate a box for it.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug)]
pub enum FieldPlacement {
	/// A direct field offset.
	Offset(u32),
	/// The inline `none`/`some` or nested union placement, when the field itself is a union.
	Union(UnionPlacement),
}

impl FieldPlacement {
	/// Resolves an ordinary field offset. An inline union has no single offset.
	pub fn as_offset(&self) -> Result<u32> {
		match self {
			Self::Offset(offset) => Ok(*offset),
			Self::Union(_) => {
				Err(capnp::Error::failed("an inline union field needs a union placement".to_owned()))
			}
		}
	}
}

const OPTION_VOID: &[Spec] = &[Spec::Void, Spec::Void];
const OPTION_0: &[Spec] = &[Spec::Void, Spec::Data(0)];
const OPTION_1: &[Spec] = &[Spec::Void, Spec::Data(1)];
const OPTION_2: &[Spec] = &[Spec::Void, Spec::Data(2)];
const OPTION_3: &[Spec] = &[Spec::Void, Spec::Data(3)];
const OPTION_4: &[Spec] = &[Spec::Void, Spec::Data(4)];
const OPTION_5: &[Spec] = &[Spec::Void, Spec::Data(5)];
const OPTION_6: &[Spec] = &[Spec::Void, Spec::Data(6)];

/// The layout of an `Option<T>` field: nullability for pointer types, `none`/`some` otherwise.
pub const fn option_spec(spec: Spec) -> Spec {
	match spec {
		Spec::Pointer => Spec::Pointer,
		Spec::Void => Spec::Union(OPTION_VOID),
		Spec::Data(0) => Spec::Union(OPTION_0),
		Spec::Data(1) => Spec::Union(OPTION_1),
		Spec::Data(2) => Spec::Union(OPTION_2),
		Spec::Data(3) => Spec::Union(OPTION_3),
		Spec::Data(4) => Spec::Union(OPTION_4),
		Spec::Data(5) => Spec::Union(OPTION_5),
		Spec::Data(6) => Spec::Union(OPTION_6),
		Spec::Data(_) => panic!("unsupported Option field width"),
		Spec::Group(_) | Spec::Union(_) => panic!("nested unions are not supported in Option<T>"),
	}
}

/// Resolves an `Option<T>` field's placement from the parent's spec list.
pub const fn field_placement(specs: &[Spec], field_index: u16) -> FieldPlacement {
	field_placement_at(specs, &[field_index])
}

/// The maximum number of data or pointer locations a single union may create.
const MAX_UNION_LOCATIONS: usize = 64;
/// The maximum number of member-field offsets or slots a single inline union may need.
pub const MAX_UNION_OFFSETS: usize = 64;
/// The maximum nesting depth of inline unions.
pub const MAX_NESTED_UNION_DEPTH: usize = 16;
/// The maximum number of union nodes in one [`UnionContext`] tree.
const MAX_UNION_CONTEXT_NODES: usize = 16;

#[derive(Clone, Copy)]
struct DataLocation {
	lg_size: u8,
	offset: u32,
}

#[derive(Clone, Copy)]
struct Usage {
	is_used: bool,
	lg_size_used: u8,
	holes: Holes,
}

impl Usage {
	const fn empty() -> Self {
		Self {
			is_used: false,
			lg_size_used: 0,
			holes: Holes::new(),
		}
	}

	const fn new(lg_size: u8) -> Self {
		Self {
			is_used: true,
			lg_size_used: lg_size,
			holes: Holes::new(),
		}
	}

	const fn smallest_hole_at_least(&self, location: DataLocation, lg: u8) -> Option<u8> {
		if !self.is_used {
			if lg <= location.lg_size {
				Some(location.lg_size)
			} else {
				None
			}
		} else if lg >= self.lg_size_used {
			if lg < location.lg_size {
				Some(lg)
			} else {
				None
			}
		} else {
			match self.holes.smallest_at_least(lg) {
				Some(hole) => Some(hole),
				None => {
					if self.lg_size_used < location.lg_size {
						Some(self.lg_size_used)
					} else {
						None
					}
				}
			}
		}
	}

	const fn allocate_from_hole(&mut self, location: DataLocation, lg: u8) -> u32 {
		let result;
		if !self.is_used {
			result = 0;
			self.is_used = true;
			self.lg_size_used = lg;
		} else if lg >= self.lg_size_used {
			self.holes.add_holes_at_end_with_limit(self.lg_size_used, 1, lg);
			self.lg_size_used = lg + 1;
			result = 1;
		} else {
			match self.holes.try_allocate(lg) {
				Some(hole) => {
					result = hole;
				}
				None => {
					result = 1 << (self.lg_size_used - lg);
					self.holes.add_holes_at_end_with_limit(lg, result + 1, self.lg_size_used);
					self.lg_size_used += 1;
				}
			}
		}
		let location_offset = location.offset << (location.lg_size - lg);
		location_offset + result
	}
}

#[derive(Clone, Copy)]
struct UnionState {
	group_count: u32,
	discriminant: Option<u32>,
	data_locations: [DataLocation; MAX_UNION_LOCATIONS],
	data_count: usize,
	pointer_locations: [u32; MAX_UNION_LOCATIONS],
	pointer_count: usize,
}

impl UnionState {
	const fn new() -> Self {
		Self {
			group_count: 0,
			discriminant: None,
			data_locations: [DataLocation {
				lg_size: 0,
				offset: 0,
			}; MAX_UNION_LOCATIONS],
			data_count: 0,
			pointer_locations: [0; MAX_UNION_LOCATIONS],
			pointer_count: 0,
		}
	}
}

#[derive(Clone, Copy)]
struct GroupState {
	usage: [Usage; MAX_UNION_LOCATIONS],
	usage_count: usize,
	pointer_usage: u32,
	has_members: bool,
}

impl GroupState {
	const fn new() -> Self {
		Self {
			usage: [Usage::empty(); MAX_UNION_LOCATIONS],
			usage_count: 0,
			pointer_usage: 0,
			has_members: false,
		}
	}
}

struct Layout {
	top: Top,
	unions: [UnionState; MAX_NESTED_UNION_DEPTH],
	groups: [GroupState; MAX_NESTED_UNION_DEPTH],
}

impl Layout {
	const fn new() -> Self {
		Self {
			top: Top::new(),
			unions: [UnionState::new(); MAX_NESTED_UNION_DEPTH],
			groups: [GroupState::new(); MAX_NESTED_UNION_DEPTH],
		}
	}
}

const fn parent_scope_add_data(layout: &mut Layout, union_depth: usize, lg: u8) -> u32 {
	if union_depth == 0 {
		layout.top.add_data(lg)
	} else {
		group_add_data(layout, union_depth - 1, lg)
	}
}

const fn parent_scope_add_pointer(layout: &mut Layout, union_depth: usize) -> u32 {
	if union_depth == 0 {
		layout.top.add_pointer()
	} else {
		group_add_pointer(layout, union_depth - 1)
	}
}

const fn parent_scope_add_void(layout: &mut Layout, union_depth: usize) {
	if union_depth > 0 {
		group_add_void(layout, union_depth - 1);
	}
}

const fn parent_scope_try_expand_data(
	layout: &mut Layout,
	union_depth: usize,
	old_lg: u8,
	old_offset: u32,
	factors: u8,
) -> bool {
	if union_depth == 0 {
		layout.top.try_expand_data(old_lg, old_offset, factors)
	} else {
		group_try_expand_data(layout, union_depth - 1, old_lg, old_offset, factors)
	}
}

const fn group_try_expand_data(
	layout: &mut Layout,
	depth: usize,
	old_lg: u8,
	old_offset: u32,
	factors: u8,
) -> bool {
	if old_lg + factors > 6 || (old_offset & ((1 << factors) - 1)) != 0 {
		return false;
	}
	let mut group = layout.groups[depth];
	let mut union = layout.unions[depth];
	let mut index = 0;
	while index < union.data_count {
		let location = union.data_locations[index];
		if location.lg_size >= old_lg && (old_offset >> (location.lg_size - old_lg)) == location.offset
		{
			let local_old_offset = old_offset - (location.offset << (location.lg_size - old_lg));
			let mut updated = location;
			let result = usage_try_expand(
				layout,
				depth,
				&mut group.usage[index],
				&mut updated,
				old_lg,
				local_old_offset,
				factors,
			);
			union.data_locations[index] = updated;
			layout.groups[depth] = group;
			layout.unions[depth] = union;
			return result;
		}
		index += 1;
	}
	panic!("tried to expand field that was never allocated");
}

const fn usage_try_expand(
	layout: &mut Layout,
	depth: usize,
	usage: &mut Usage,
	location: &mut DataLocation,
	old_lg: u8,
	old_offset: u32,
	factors: u8,
) -> bool {
	if old_offset == 0 && usage.lg_size_used == old_lg {
		usage_try_expand_usage(layout, depth, usage, location, old_lg + factors, false)
	} else {
		usage.holes.try_expand(old_lg, old_offset, factors)
	}
}

const fn usage_try_expand_usage(
	layout: &mut Layout,
	union_depth: usize,
	usage: &mut Usage,
	location: &mut DataLocation,
	desired: u8,
	new_holes: bool,
) -> bool {
	if desired > location.lg_size && !location_try_expand_to(layout, union_depth, location, desired) {
		return false;
	}
	if new_holes {
		usage.holes.add_holes_at_end_with_limit(usage.lg_size_used, 1, desired);
	}
	usage.lg_size_used = desired;
	true
}

const fn location_try_expand_to(
	layout: &mut Layout,
	union_depth: usize,
	location: &mut DataLocation,
	new_lg: u8,
) -> bool {
	if new_lg <= location.lg_size {
		return true;
	}
	if parent_scope_try_expand_data(
		layout,
		union_depth,
		location.lg_size,
		location.offset,
		new_lg - location.lg_size,
	) {
		location.offset >>= new_lg - location.lg_size;
		location.lg_size = new_lg;
		true
	} else {
		false
	}
}

const fn usage_try_allocate_by_expanding(
	layout: &mut Layout,
	union_depth: usize,
	usage: &mut Usage,
	location: &mut DataLocation,
	lg: u8,
) -> Option<u32> {
	if !usage.is_used {
		if location_try_expand_to(layout, union_depth, location, lg) {
			usage.is_used = true;
			usage.lg_size_used = lg;
			return Some(location.offset << (location.lg_size - lg));
		}
		return None;
	}
	let new_size = if usage.lg_size_used > lg {
		usage.lg_size_used + 1
	} else {
		lg + 1
	};
	if usage_try_expand_usage(layout, union_depth, usage, location, new_size, true) {
		match usage.holes.try_allocate(lg) {
			Some(result) => {
				let location_offset = location.offset << (location.lg_size - lg);
				Some(location_offset + result)
			}
			None => None,
		}
	} else {
		None
	}
}

const fn group_add_member(layout: &mut Layout, depth: usize) {
	let mut group = layout.groups[depth];
	if group.has_members {
		return;
	}
	group.has_members = true;
	layout.groups[depth] = group;

	let mut union = layout.unions[depth];
	union.group_count += 1;
	let needs_discriminant = union.group_count == 2 && union.discriminant.is_none();
	layout.unions[depth] = union;
	if needs_discriminant {
		let offset = parent_scope_add_data(layout, depth, 4);
		let mut union = layout.unions[depth];
		union.discriminant = Some(offset);
		layout.unions[depth] = union;
	}
}

const fn group_add_data(layout: &mut Layout, depth: usize, lg: u8) -> u32 {
	group_add_member(layout, depth);

	let union = layout.unions[depth];
	let mut group = layout.groups[depth];
	let mut best: Option<(u8, usize)> = None;
	let mut index = 0;
	while index < union.data_count {
		if group.usage_count == index {
			group.usage[index] = Usage::empty();
			group.usage_count = index + 1;
		}
		if let Some(hole) = group.usage[index].smallest_hole_at_least(union.data_locations[index], lg) {
			let better = match best {
				Some((best_size, _)) => hole < best_size,
				None => true,
			};
			if better {
				best = Some((hole, index));
			}
		}
		index += 1;
	}
	if let Some((_, index)) = best {
		let result = group.usage[index].allocate_from_hole(union.data_locations[index], lg);
		layout.groups[depth] = group;
		return result;
	}

	index = 0;
	while index < union.data_count {
		let mut location = union.data_locations[index];
		if let Some(result) =
			usage_try_allocate_by_expanding(layout, depth, &mut group.usage[index], &mut location, lg)
		{
			let mut union = layout.unions[depth];
			union.data_locations[index] = location;
			layout.groups[depth] = group;
			layout.unions[depth] = union;
			return result;
		}
		index += 1;
	}

	let result = parent_scope_add_data(layout, depth, lg);
	let mut union = layout.unions[depth];
	if union.data_count >= MAX_UNION_LOCATIONS {
		panic!("union needs more data locations than cotter supports");
	}
	union.data_locations[union.data_count] = DataLocation {
		lg_size: lg,
		offset: result,
	};
	union.data_count += 1;
	if group.usage_count >= MAX_UNION_LOCATIONS {
		panic!("union group needs more data locations than cotter supports");
	}
	group.usage[group.usage_count] = Usage::new(lg);
	group.usage_count += 1;
	layout.groups[depth] = group;
	layout.unions[depth] = union;
	result
}

const fn group_add_pointer(layout: &mut Layout, depth: usize) -> u32 {
	group_add_member(layout, depth);
	let mut group = layout.groups[depth];
	let index = group.pointer_usage as usize;
	group.pointer_usage += 1;
	let union = layout.unions[depth];
	if index < union.pointer_count {
		layout.groups[depth] = group;
		return union.pointer_locations[index];
	}
	let result = parent_scope_add_pointer(layout, depth);
	let mut union = layout.unions[depth];
	if union.pointer_count >= MAX_UNION_LOCATIONS {
		panic!("union needs more pointer locations than cotter supports");
	}
	union.pointer_locations[union.pointer_count] = result;
	union.pointer_count += 1;
	layout.groups[depth] = group;
	layout.unions[depth] = union;
	result
}

const fn group_add_void(layout: &mut Layout, depth: usize) {
	group_add_member(layout, depth);
	parent_scope_add_void(layout, depth);
}

const fn ensure_union_discriminant(layout: &mut Layout, depth: usize) {
	let union = layout.unions[depth];
	if union.discriminant.is_some() {
		return;
	}
	let offset = parent_scope_add_data(layout, depth, 4);
	let mut union = layout.unions[depth];
	union.discriminant = Some(offset);
	layout.unions[depth] = union;
}

const fn layout_union(members: &[Spec], layout: &mut Layout, depth: usize) {
	if depth >= MAX_NESTED_UNION_DEPTH {
		panic!("inline union nesting exceeds cotter supports");
	}
	layout.unions[depth] = UnionState::new();
	let mut index = 0;
	while index < members.len() {
		layout.groups[depth] = GroupState::new();
		member_size(members[index], layout, depth);
		index += 1;
	}
	ensure_union_discriminant(layout, depth);
}

const fn member_size(spec: Spec, layout: &mut Layout, depth: usize) {
	match spec {
		Spec::Data(lg) => {
			group_add_data(layout, depth, lg);
		}
		Spec::Pointer => {
			group_add_pointer(layout, depth);
		}
		Spec::Void => {
			group_add_void(layout, depth);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				group_field_size(fields[index], layout, depth);
				index += 1;
			}
		}
		Spec::Union(inner) => layout_union(inner, layout, depth + 1),
	}
}

const fn group_field_size(spec: Spec, layout: &mut Layout, depth: usize) {
	match spec {
		Spec::Data(lg) => {
			group_add_data(layout, depth, lg);
		}
		Spec::Pointer => {
			group_add_pointer(layout, depth);
		}
		Spec::Void => {
			group_add_void(layout, depth);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				group_field_size(fields[index], layout, depth);
				index += 1;
			}
		}
		Spec::Union(inner) => layout_union(inner, layout, depth + 1),
	}
}

const fn top_layout_spec(spec: Spec, layout: &mut Layout) {
	match spec {
		Spec::Data(lg) => {
			layout.top.add_data(lg);
		}
		Spec::Pointer => {
			layout.top.add_pointer();
		}
		Spec::Void => {}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				top_layout_spec(fields[index], layout);
				index += 1;
			}
		}
		Spec::Union(members) => layout_union(members, layout, 0),
	}
}

/// Lays out a struct and returns its data and pointer sizes.
pub const fn struct_size(specs: &[Spec]) -> StructSize {
	let mut layout = Layout::new();
	let mut index = 0;
	while index < specs.len() {
		top_layout_spec(specs[index], &mut layout);
		index += 1;
	}
	layout.top.struct_size()
}

const fn measure_top(specs: &[Spec], path: &[u16], pos: usize, layout: &mut Layout) -> u32 {
	if pos >= path.len() {
		panic!("a path must name a field");
	}
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < specs.len() {
		let spec = specs[index];
		if index == target {
			return match spec {
				Spec::Data(lg) => {
					if pos + 1 != path.len() {
						panic!("path continues past a data field");
					}
					layout.top.add_data(lg)
				}
				Spec::Pointer => {
					if pos + 1 != path.len() {
						panic!("path continues past a pointer field");
					}
					layout.top.add_pointer()
				}
				Spec::Void => {
					if pos + 1 != path.len() {
						panic!("path continues past a void field");
					}
					0
				}
				Spec::Group(fields) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					measure_top(fields, path, pos + 1, layout)
				}
				Spec::Union(members) => {
					if pos + 1 == path.len() {
						panic!("path stops before a union member");
					}
					measure_union(members, path, pos + 1, layout, 0)
				}
			};
		}
		top_layout_spec(spec, layout);
		index += 1;
	}
	panic!("path does not name a field");
}

const fn measure_group_fields(
	fields: &[Spec],
	path: &[u16],
	pos: usize,
	layout: &mut Layout,
	depth: usize,
) -> u32 {
	if pos >= path.len() {
		panic!("a path must name a field");
	}
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < fields.len() {
		let spec = fields[index];
		if index == target {
			return match spec {
				Spec::Data(lg) => {
					if pos + 1 != path.len() {
						panic!("path continues past a data field");
					}
					group_add_data(layout, depth, lg)
				}
				Spec::Pointer => {
					if pos + 1 != path.len() {
						panic!("path continues past a pointer field");
					}
					group_add_pointer(layout, depth)
				}
				Spec::Void => {
					if pos + 1 != path.len() {
						panic!("path continues past a void field");
					}
					group_add_void(layout, depth);
					0
				}
				Spec::Group(inner) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					measure_group_fields(inner, path, pos + 1, layout, depth)
				}
				Spec::Union(inner) => {
					if pos + 1 == path.len() {
						panic!("path stops before a union member");
					}
					measure_union(inner, path, pos + 1, layout, depth + 1)
				}
			};
		}
		group_field_size(spec, layout, depth);
		index += 1;
	}
	panic!("path does not name a group field");
}

const fn measure_union(
	members: &[Spec],
	path: &[u16],
	pos: usize,
	layout: &mut Layout,
	depth: usize,
) -> u32 {
	if depth >= MAX_NESTED_UNION_DEPTH {
		panic!("inline union nesting exceeds cotter supports");
	}
	if pos >= path.len() {
		panic!("a path must name a union member");
	}
	layout.unions[depth] = UnionState::new();
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < members.len() {
		let spec = members[index];
		layout.groups[depth] = GroupState::new();
		if index == target {
			return match spec {
				Spec::Data(lg) => {
					if pos + 1 != path.len() {
						panic!("path continues past a data field");
					}
					group_add_data(layout, depth, lg)
				}
				Spec::Pointer => {
					if pos + 1 != path.len() {
						panic!("path continues past a pointer field");
					}
					group_add_pointer(layout, depth)
				}
				Spec::Void => {
					if pos + 1 != path.len() {
						panic!("path continues past a void field");
					}
					group_add_void(layout, depth);
					0
				}
				Spec::Group(fields) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					measure_group_fields(fields, path, pos + 1, layout, depth)
				}
				Spec::Union(inner) => {
					if pos + 1 == path.len() {
						panic!("path stops before a union member");
					}
					measure_union(inner, path, pos + 1, layout, depth + 1)
				}
			};
		}
		member_size(spec, layout, depth);
		index += 1;
	}
	panic!("path does not name a union member");
}

/// Returns the wire offset of the field named by `path`.
///
/// The first path index names a field in `specs`; deeper indices descend into groups, union
/// members, and nested unions.
pub const fn offset_of(specs: &[Spec], path: &[u16]) -> u32 {
	let mut layout = Layout::new();
	measure_top(specs, path, 0, &mut layout)
}

const fn spec_at(specs: &[Spec], path: &[u16], pos: usize) -> Spec {
	if pos >= path.len() {
		panic!("a path must name a field");
	}
	let index = path[pos] as usize;
	if index >= specs.len() {
		panic!("path index is past the end of the spec list");
	}
	let spec = specs[index];
	if pos + 1 == path.len() {
		return spec;
	}
	match spec {
		Spec::Group(fields) => spec_at(fields, path, pos + 1),
		Spec::Union(members) => spec_at(members, path, pos + 1),
		_ => panic!("path continues past a leaf field"),
	}
}

/// Returns the placement of the field named by `path`.
pub const fn field_placement_at(specs: &[Spec], path: &[u16]) -> FieldPlacement {
	match spec_at(specs, path, 0) {
		Spec::Union(_) => {
			let context = union_context_at(specs, path);
			FieldPlacement::Union(context.node(0).placement())
		}
		Spec::Data(_) | Spec::Pointer | Spec::Void => FieldPlacement::Offset(offset_of(specs, path)),
		Spec::Group(_) => panic!("a group is not a field placement"),
	}
}

/// Checks that `path` names a union, panicking with a clear message otherwise.
const fn assert_union_path(specs: &[Spec], path: &[u16]) {
	match spec_at(specs, path, 0) {
		Spec::Union(_) => {}
		_ => panic!("the path does not name an inline union"),
	}
}

#[derive(Clone, Copy)]
struct ContextBuilder {
	nodes: [UnionNode; MAX_UNION_CONTEXT_NODES],
	node_count: u16,
}

impl ContextBuilder {
	const fn root() -> Self {
		let mut nodes = [UnionNode::empty(); MAX_UNION_CONTEXT_NODES];
		nodes[0] = UnionNode::empty();
		Self {
			nodes,
			node_count: 1,
		}
	}

	const fn new_child(&mut self) -> u16 {
		let index = self.node_count;
		if index as usize >= MAX_UNION_CONTEXT_NODES {
			panic!("inline union context has too many nested unions");
		}
		self.nodes[index as usize] = UnionNode::empty();
		self.node_count += 1;
		index
	}

	const fn record_offset(&mut self, node: u16, offset: u32) {
		let node = &mut self.nodes[node as usize];
		if node.count as usize >= MAX_UNION_OFFSETS {
			panic!("union has more fields than cotter supports");
		}
		node.offsets[node.count as usize] = offset;
		node.count += 1;
	}

	const fn record_slot_offset(&mut self, node: u16, offset: u32) {
		let node = &mut self.nodes[node as usize];
		if node.slot_count as usize >= MAX_UNION_OFFSETS {
			panic!("union has more fields than cotter supports");
		}
		node.slots[node.slot_count as usize] = offset;
		node.slot_count += 1;
	}

	const fn record_slot_child(&mut self, node: u16, child: u16) {
		let node = &mut self.nodes[node as usize];
		if node.slot_count as usize >= MAX_UNION_OFFSETS {
			panic!("union has more fields than cotter supports");
		}
		node.slots[node.slot_count as usize] = SLOT_CHILD_BIT | child as u32;
		node.slot_count += 1;
	}

	const fn finish(self) -> UnionContext {
		UnionContext {
			nodes: self.nodes,
			node_count: self.node_count,
		}
	}
}

const fn collect_member(
	spec: Spec,
	layout: &mut Layout,
	depth: usize,
	builder: &mut ContextBuilder,
	node: u16,
) {
	match spec {
		Spec::Data(lg) => {
			let offset = group_add_data(layout, depth, lg);
			builder.record_offset(node, offset);
			builder.record_slot_offset(node, offset);
		}
		Spec::Pointer => {
			let offset = group_add_pointer(layout, depth);
			builder.record_offset(node, offset);
			builder.record_slot_offset(node, offset);
		}
		Spec::Void => {
			group_add_void(layout, depth);
			builder.record_offset(node, 0);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				collect_group_field(fields[index], layout, depth, builder, node);
				index += 1;
			}
		}
		Spec::Union(inner) => {
			let child = builder.new_child();
			builder.record_slot_child(node, child);
			collect_union(inner, layout, depth + 1, builder, child);
		}
	}
}

const fn collect_group_field(
	spec: Spec,
	layout: &mut Layout,
	depth: usize,
	builder: &mut ContextBuilder,
	node: u16,
) {
	match spec {
		Spec::Data(lg) => {
			let offset = group_add_data(layout, depth, lg);
			builder.record_offset(node, offset);
			builder.record_slot_offset(node, offset);
		}
		Spec::Pointer => {
			let offset = group_add_pointer(layout, depth);
			builder.record_offset(node, offset);
			builder.record_slot_offset(node, offset);
		}
		Spec::Void => {
			group_add_void(layout, depth);
			builder.record_offset(node, 0);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				collect_group_field(fields[index], layout, depth, builder, node);
				index += 1;
			}
		}
		Spec::Union(inner) => {
			let child = builder.new_child();
			builder.record_slot_child(node, child);
			collect_union(inner, layout, depth + 1, builder, child);
		}
	}
}

const fn collect_union(
	members: &[Spec],
	layout: &mut Layout,
	depth: usize,
	builder: &mut ContextBuilder,
	node: u16,
) {
	if depth >= MAX_NESTED_UNION_DEPTH {
		panic!("inline union nesting exceeds cotter supports");
	}
	layout.unions[depth] = UnionState::new();
	let mut index = 0;
	while index < members.len() {
		layout.groups[depth] = GroupState::new();
		collect_member(members[index], layout, depth, builder, node);
		index += 1;
	}
	ensure_union_discriminant(layout, depth);
	let discriminant = match layout.unions[depth].discriminant {
		Some(value) => value,
		None => panic!("union has no discriminant"),
	};
	builder.nodes[node as usize].discriminant = discriminant;
}

const fn context_top(
	specs: &[Spec],
	path: &[u16],
	pos: usize,
	layout: &mut Layout,
) -> UnionContext {
	if pos >= path.len() {
		panic!("a path must name a field");
	}
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < specs.len() {
		let spec = specs[index];
		if index == target {
			return match spec {
				Spec::Union(members) => {
					if pos + 1 == path.len() {
						let mut builder = ContextBuilder::root();
						collect_union(members, layout, 0, &mut builder, 0);
						builder.finish()
					} else {
						context_union_member(members, path, pos + 1, layout, 0)
					}
				}
				Spec::Group(fields) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					context_top(fields, path, pos + 1, layout)
				}
				_ => panic!("the path does not name an inline union"),
			};
		}
		top_layout_spec(spec, layout);
		index += 1;
	}
	panic!("path does not name a field");
}

const fn context_group_fields(
	fields: &[Spec],
	path: &[u16],
	pos: usize,
	layout: &mut Layout,
	depth: usize,
) -> UnionContext {
	if pos >= path.len() {
		panic!("a path must name a field");
	}
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < fields.len() {
		let spec = fields[index];
		if index == target {
			return match spec {
				Spec::Union(inner) => {
					if pos + 1 == path.len() {
						let mut builder = ContextBuilder::root();
						collect_union(inner, layout, depth + 1, &mut builder, 0);
						builder.finish()
					} else {
						context_union_member(inner, path, pos + 1, layout, depth + 1)
					}
				}
				Spec::Group(inner) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					context_group_fields(inner, path, pos + 1, layout, depth)
				}
				_ => panic!("the path does not name an inline union"),
			};
		}
		group_field_size(spec, layout, depth);
		index += 1;
	}
	panic!("path does not name a group field");
}

const fn context_union_member(
	members: &[Spec],
	path: &[u16],
	pos: usize,
	layout: &mut Layout,
	depth: usize,
) -> UnionContext {
	if depth >= MAX_NESTED_UNION_DEPTH {
		panic!("inline union nesting exceeds cotter supports");
	}
	if pos >= path.len() {
		panic!("a path must name a union member");
	}
	layout.unions[depth] = UnionState::new();
	let target = path[pos] as usize;
	let mut index = 0usize;
	while index < members.len() {
		let spec = members[index];
		layout.groups[depth] = GroupState::new();
		if index == target {
			return match spec {
				Spec::Union(inner) => {
					if pos + 1 == path.len() {
						let mut builder = ContextBuilder::root();
						collect_union(inner, layout, depth + 1, &mut builder, 0);
						builder.finish()
					} else {
						context_union_member(inner, path, pos + 1, layout, depth + 1)
					}
				}
				Spec::Group(fields) => {
					if pos + 1 == path.len() {
						panic!("path stops before a group field");
					}
					context_group_fields(fields, path, pos + 1, layout, depth)
				}
				_ => panic!("the path does not name an inline union"),
			};
		}
		member_size(spec, layout, depth);
		index += 1;
	}
	panic!("path does not name a union member");
}

/// Returns the discriminant and field slots for the inline union at `path`.
pub const fn union_context_at(specs: &[Spec], path: &[u16]) -> UnionContext {
	assert_union_path(specs, path);
	let mut layout = Layout::new();
	context_top(specs, path, 0, &mut layout)
}

/// Returns the discriminant and member offsets for the inline union at `field_index`.
pub const fn union_context(specs: &[Spec], field_index: u16) -> UnionContext {
	union_context_at(specs, &[field_index])
}

#[cfg(test)]
mod tests {
	use super::{Spec, offset_of, struct_size};

	#[test]
	fn data_offsets_are_not_limited_to_16_bits() {
		// A legal capnp struct can have 65,535 data words; a byte-or-smaller field after the
		// first 64 KiB therefore has an offset beyond `u16::MAX`.
		let mut bytes = [Spec::Data(6); 8193];
		bytes[8192] = Spec::Data(3);
		assert_eq!(struct_size(&bytes).data, 8193);
		assert_eq!(offset_of(&bytes, &[8192]), 65_536);

		let mut bits = [Spec::Data(6); 8193];
		bits[8192] = Spec::Data(0);
		assert_eq!(offset_of(&bits, &[8192]), 524_288);
	}
}
