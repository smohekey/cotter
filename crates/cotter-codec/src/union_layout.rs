//! Const layout for structs: fields, groups, and inline unions.
//!
//! This is the half of Cap'n Proto's compiler layout algorithm that decides where fields go,
//! ported to `const fn` so the derive can compute a layout at compile time. Every struct uses it,
//! not just unions. A parent layout absorbs an inline union's discriminant and member fields,
//! including named groups, so an inline union costs no pointer and its wire bytes match
//! `capnpc`.
//!
//! The state is fixed-size: a union may have at most `MAX_UNION_LOCATIONS` data/pointer locations
//! and a `UnionContext` holds at most `MAX_UNION_OFFSETS` member-field offsets. Exceeding either
//! is a compile-time error rather than a silently different layout.

use capnp::Result;
use capnp::private::layout::{StructBuilder, StructReader, StructSize};

use crate::{Holes, Top};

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
/// [`UnionContext`] to these methods, so the union costs no pointer and shares the parent's data
/// and pointer sections.
pub trait UnionField: Sized + 'static {
	const SPEC: &'static [Spec];

	/// How many ordinals this inline union's members occupy in its parent.
	const ORDINAL_COUNT: u16;

	/// Mixes this union's structural wire shape into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut crate::fingerprint::Fingerprinter);

	fn encode_union(&self, builder: &mut StructBuilder<'_>, context: &UnionContext) -> Result<()>;

	fn decode_union(reader: &StructReader<'_>, context: &UnionContext) -> Result<Self>;
}

/// The offsets an inline union field needs from its parent's layout.
///
/// `offsets` is in member declaration order: a unit member contributes one zero, a single-field
/// member one offset, and a named-group member one offset per field (groups flattened). The
/// generated code for the union enum indexes into this array in the same order.
#[derive(Clone, Copy, Debug)]
pub struct UnionContext {
	pub discriminant: u32,
	pub offsets: [u32; MAX_UNION_OFFSETS],
	pub count: u16,
}

impl UnionContext {
	const fn empty() -> Self {
		Self {
			discriminant: 0,
			offsets: [0; MAX_UNION_OFFSETS],
			count: 0,
		}
	}
}

/// Where an `Option<T>` field lives in its parent.
///
/// The union variant is larger, but this is a const descriptor stored once per optional field, not
/// a value collected in bulk, and const evaluation cannot allocate a box for it.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug)]
pub enum FieldPlacement {
	/// A pointer offset, when `T` is pointer-encoded and `Option` is nullability.
	Offset(u32),
	/// The inline `none`/`some` union, when `T` is a scalar.
	Union(UnionContext),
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
		Spec::Group(_) | Spec::Union(_) => panic!("nested unions are not supported"),
	}
}

/// Resolves an `Option<T>` field's placement from the parent's spec list.
pub const fn field_placement(specs: &[Spec], field_index: u16) -> FieldPlacement {
	match specs[field_index as usize] {
		Spec::Union(_) => FieldPlacement::Union(union_context(specs, field_index)),
		_ => FieldPlacement::Offset(offset_of(specs, &[field_index])),
	}
}

/// The maximum number of data or pointer locations a single union may create.
const MAX_UNION_LOCATIONS: usize = 64;
/// The maximum number of member-field offsets a single inline union may need.
pub const MAX_UNION_OFFSETS: usize = 64;

#[derive(Clone, Copy)]
struct DataLocation {
	lg_size: u8,
	offset: u32,
}

impl DataLocation {
	const fn try_expand_to(&mut self, top: &mut Top, new_lg: u8) -> bool {
		if new_lg <= self.lg_size {
			return true;
		}
		if top.try_expand_data(self.lg_size, self.offset, new_lg - self.lg_size) {
			self.offset >>= new_lg - self.lg_size;
			self.lg_size = new_lg;
			true
		} else {
			false
		}
	}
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

	const fn try_allocate_by_expanding(
		&mut self,
		top: &mut Top,
		location: &mut DataLocation,
		lg: u8,
	) -> Option<u32> {
		if !self.is_used {
			if location.try_expand_to(top, lg) {
				self.is_used = true;
				self.lg_size_used = lg;
				return Some(location.offset << (location.lg_size - lg));
			}
			return None;
		}

		let new_size = if self.lg_size_used > lg {
			self.lg_size_used + 1
		} else {
			lg + 1
		};
		if self.try_expand_usage(top, location, new_size, true) {
			match self.holes.try_allocate(lg) {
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

	const fn try_expand_usage(
		&mut self,
		top: &mut Top,
		location: &mut DataLocation,
		desired: u8,
		new_holes: bool,
	) -> bool {
		if desired > location.lg_size && !location.try_expand_to(top, desired) {
			return false;
		}
		if new_holes {
			self.holes.add_holes_at_end_with_limit(self.lg_size_used, 1, desired);
		}
		self.lg_size_used = desired;
		true
	}
}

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

	const fn add_discriminant(&mut self, top: &mut Top) {
		if self.discriminant.is_none() {
			self.discriminant = Some(top.add_data(4));
		}
	}

	const fn add_new_data_location(&mut self, top: &mut Top, lg: u8) -> u32 {
		if self.data_count >= MAX_UNION_LOCATIONS {
			panic!("union needs more data locations than cotter supports");
		}
		let offset = top.add_data(lg);
		self.data_locations[self.data_count] = DataLocation {
			lg_size: lg,
			offset,
		};
		self.data_count += 1;
		offset
	}

	const fn add_pointer_location(&mut self, top: &mut Top) -> u32 {
		if self.pointer_count >= MAX_UNION_LOCATIONS {
			panic!("union needs more pointer locations than cotter supports");
		}
		let offset = top.add_pointer();
		self.pointer_locations[self.pointer_count] = offset;
		self.pointer_count += 1;
		offset
	}
}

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

	const fn add_member(&mut self, union: &mut UnionState, top: &mut Top) {
		if self.has_members {
			return;
		}
		self.has_members = true;
		union.group_count += 1;
		if union.group_count == 2 {
			union.add_discriminant(top);
		}
	}

	const fn add_data(&mut self, union: &mut UnionState, top: &mut Top, lg: u8) -> u32 {
		self.add_member(union, top);

		let mut best: Option<(u8, usize)> = None;
		let mut index = 0;
		while index < union.data_count {
			if self.usage_count == index {
				self.usage[index] = Usage::empty();
				self.usage_count = index + 1;
			}
			if let Some(hole) = self.usage[index].smallest_hole_at_least(union.data_locations[index], lg)
			{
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
			return self.usage[index].allocate_from_hole(union.data_locations[index], lg);
		}

		index = 0;
		while index < union.data_count {
			let mut location = union.data_locations[index];
			if let Some(result) = self.usage[index].try_allocate_by_expanding(top, &mut location, lg) {
				union.data_locations[index] = location;
				return result;
			}
			index += 1;
		}

		let result = union.add_new_data_location(top, lg);
		if self.usage_count >= MAX_UNION_LOCATIONS {
			panic!("union group needs more data locations than cotter supports");
		}
		self.usage[self.usage_count] = Usage::new(lg);
		self.usage_count += 1;
		result
	}

	const fn add_pointer(&mut self, union: &mut UnionState, top: &mut Top) -> u32 {
		self.add_member(union, top);
		let index = self.pointer_usage as usize;
		self.pointer_usage += 1;
		if index < union.pointer_count {
			union.pointer_locations[index]
		} else {
			union.add_pointer_location(top)
		}
	}

	const fn add_void(&mut self, union: &mut UnionState, top: &mut Top) {
		self.add_member(union, top);
	}
}

const fn member_size(spec: Spec, union: &mut UnionState, group: &mut GroupState, top: &mut Top) {
	match spec {
		Spec::Data(lg) => {
			group.add_data(union, top, lg);
		}
		Spec::Pointer => {
			group.add_pointer(union, top);
		}
		Spec::Void => {
			group.add_void(union, top);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				group_field_size(fields[index], union, group, top);
				index += 1;
			}
		}
		Spec::Union(_) => {
			panic!("nested unions are not supported");
		}
	}
}

const fn group_field_size(
	spec: Spec,
	union: &mut UnionState,
	group: &mut GroupState,
	top: &mut Top,
) {
	match spec {
		Spec::Data(lg) => {
			group.add_data(union, top, lg);
		}
		Spec::Pointer => {
			group.add_pointer(union, top);
		}
		Spec::Void => {
			group.add_void(union, top);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				group_field_size(fields[index], union, group, top);
				index += 1;
			}
		}
		Spec::Union(_) => {
			panic!("nested unions are not supported");
		}
	}
}

const fn union_size(members: &[Spec], top: &mut Top) {
	let mut union = UnionState::new();
	let mut index = 0;
	while index < members.len() {
		let mut group = GroupState::new();
		member_size(members[index], &mut union, &mut group, top);
		index += 1;
	}
	union.add_discriminant(top);
}

const fn field_size(spec: Spec, top: &mut Top) {
	match spec {
		Spec::Data(lg) => {
			top.add_data(lg);
		}
		Spec::Pointer => {
			top.add_pointer();
		}
		Spec::Void => {}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				field_size(fields[index], top);
				index += 1;
			}
		}
		Spec::Union(members) => union_size(members, top),
	}
}

/// Lays out a struct and returns its data and pointer sizes.
pub const fn struct_size(specs: &[Spec]) -> StructSize {
	let mut top = Top::new();
	let mut index = 0;
	while index < specs.len() {
		field_size(specs[index], &mut top);
		index += 1;
	}
	top.struct_size()
}

const fn top_group_offset(fields: &[Spec], path: &[u16], position: usize, top: &mut Top) -> u32 {
	if position >= path.len() {
		panic!("a group path must name a field");
	}
	let mut index = 0u16;
	while (index as usize) < fields.len() {
		let spec = fields[index as usize];
		if index == path[position] {
			return match spec {
				Spec::Data(lg) => {
					if path.len() != position + 1 {
						panic!("path continues past a data field");
					}
					top.add_data(lg)
				}
				Spec::Pointer => {
					if path.len() != position + 1 {
						panic!("path continues past a pointer field");
					}
					top.add_pointer()
				}
				Spec::Void => {
					if path.len() != position + 1 {
						panic!("path continues past a void field");
					}
					0
				}
				Spec::Group(inner) => {
					if path.len() <= position + 1 {
						panic!("path stops before a group field");
					}
					top_group_offset(inner, path, position + 1, top)
				}
				Spec::Union(members) => {
					if path.len() <= position + 1 {
						panic!("path stops before a union member");
					}
					union_offset(members, path, position + 1, top)
				}
			};
		}
		field_size(spec, top);
		index += 1;
	}
	panic!("path does not name a field");
}

const fn member_group_offset(
	fields: &[Spec],
	path: &[u16],
	position: usize,
	union: &mut UnionState,
	group: &mut GroupState,
	top: &mut Top,
) -> u32 {
	if position >= path.len() {
		panic!("a group path must name a field");
	}
	let mut index = 0u16;
	while (index as usize) < fields.len() {
		let spec = fields[index as usize];
		if index == path[position] {
			return match spec {
				Spec::Data(lg) => {
					if path.len() != position + 1 {
						panic!("path continues past a data field");
					}
					group.add_data(union, top, lg)
				}
				Spec::Pointer => {
					if path.len() != position + 1 {
						panic!("path continues past a pointer field");
					}
					group.add_pointer(union, top)
				}
				Spec::Void => {
					if path.len() != position + 1 {
						panic!("path continues past a void field");
					}
					0
				}
				Spec::Group(inner) => {
					if path.len() <= position + 1 {
						panic!("path stops before a group field");
					}
					member_group_offset(inner, path, position + 1, union, group, top)
				}
				Spec::Union(_) => {
					panic!("nested unions are not supported");
				}
			};
		}
		group_field_size(spec, union, group, top);
		index += 1;
	}
	panic!("path does not name a group field");
}

const fn union_offset(members: &[Spec], path: &[u16], position: usize, top: &mut Top) -> u32 {
	if position >= path.len() {
		panic!("a union path must name a member");
	}
	let mut union = UnionState::new();
	let mut index = 0u16;
	while (index as usize) < members.len() {
		let spec = members[index as usize];
		let mut group = GroupState::new();
		if index == path[position] {
			return match spec {
				Spec::Data(lg) => {
					if path.len() != position + 1 {
						panic!("path continues past a data field");
					}
					group.add_data(&mut union, top, lg)
				}
				Spec::Pointer => {
					if path.len() != position + 1 {
						panic!("path continues past a pointer field");
					}
					group.add_pointer(&mut union, top)
				}
				Spec::Void => {
					if path.len() != position + 1 {
						panic!("path continues past a void field");
					}
					0
				}
				Spec::Group(fields) => {
					if path.len() <= position + 1 {
						panic!("path stops before a group field");
					}
					member_group_offset(fields, path, position + 1, &mut union, &mut group, top)
				}
				Spec::Union(_) => {
					panic!("nested unions are not supported");
				}
			};
		}
		member_size(spec, &mut union, &mut group, top);
		index += 1;
	}
	panic!("path does not name a union member");
}

/// Returns the wire offset of the field named by `path`.
///
/// The first path index is the top-level field; deeper indices address a group child or a union
/// member (and, for a named member group, its fields).
pub const fn offset_of(specs: &[Spec], path: &[u16]) -> u32 {
	if path.is_empty() {
		panic!("a path must name a field");
	}
	let position = 0usize;
	let mut top = Top::new();
	let mut index = 0u16;
	while (index as usize) < specs.len() {
		let spec = specs[index as usize];
		if index == path[position] {
			return match spec {
				Spec::Data(lg) => {
					if path.len() != position + 1 {
						panic!("path continues past a data field");
					}
					top.add_data(lg)
				}
				Spec::Pointer => {
					if path.len() != position + 1 {
						panic!("path continues past a pointer field");
					}
					top.add_pointer()
				}
				Spec::Void => {
					if path.len() != position + 1 {
						panic!("path continues past a void field");
					}
					0
				}
				Spec::Group(fields) => {
					if path.len() <= position + 1 {
						panic!("path stops before a group field");
					}
					top_group_offset(fields, path, 1, &mut top)
				}
				Spec::Union(members) => {
					if path.len() <= position + 1 {
						panic!("path stops before a union member");
					}
					union_offset(members, path, 1, &mut top)
				}
			};
		}
		field_size(spec, &mut top);
		index += 1;
	}
	panic!("path does not name a field");
}

const fn push_offset(context: &mut UnionContext, offset: u32) {
	if context.count as usize >= MAX_UNION_OFFSETS {
		panic!("union has more fields than cotter supports");
	}
	context.offsets[context.count as usize] = offset;
	context.count += 1;
}

const fn collect_member(
	spec: Spec,
	union: &mut UnionState,
	group: &mut GroupState,
	top: &mut Top,
	context: &mut UnionContext,
) {
	match spec {
		Spec::Data(lg) => push_offset(context, group.add_data(union, top, lg)),
		Spec::Pointer => push_offset(context, group.add_pointer(union, top)),
		Spec::Void => {
			group.add_void(union, top);
			push_offset(context, 0);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				collect_group_field(fields[index], union, group, top, context);
				index += 1;
			}
		}
		Spec::Union(_) => {
			panic!("nested unions are not supported");
		}
	}
}

const fn collect_group_field(
	spec: Spec,
	union: &mut UnionState,
	group: &mut GroupState,
	top: &mut Top,
	context: &mut UnionContext,
) {
	match spec {
		Spec::Data(lg) => push_offset(context, group.add_data(union, top, lg)),
		Spec::Pointer => push_offset(context, group.add_pointer(union, top)),
		Spec::Void => {
			group.add_void(union, top);
			push_offset(context, 0);
		}
		Spec::Group(fields) => {
			let mut index = 0;
			while index < fields.len() {
				collect_group_field(fields[index], union, group, top, context);
				index += 1;
			}
		}
		Spec::Union(_) => {
			panic!("nested unions are not supported");
		}
	}
}

const fn union_context_at(members: &[Spec], top: &mut Top) -> UnionContext {
	let mut union = UnionState::new();
	let mut context = UnionContext::empty();
	let mut index = 0;
	while index < members.len() {
		let mut group = GroupState::new();
		collect_member(members[index], &mut union, &mut group, top, &mut context);
		index += 1;
	}
	union.add_discriminant(top);
	match union.discriminant {
		Some(discriminant) => {
			context.discriminant = discriminant;
		}
		None => {
			panic!("union has no discriminant");
		}
	}
	context
}

/// Returns the discriminant and member-field offsets for the inline union at `field_index`.
pub const fn union_context(specs: &[Spec], field_index: u16) -> UnionContext {
	let mut top = Top::new();
	let mut index = 0u16;
	while (index as usize) < specs.len() {
		let spec = specs[index as usize];
		if index == field_index {
			return match spec {
				Spec::Union(members) => union_context_at(members, &mut top),
				_ => panic!("the field at this index is not a union"),
			};
		}
		field_size(spec, &mut top);
		index += 1;
	}
	panic!("field index is past the end of the struct");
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
