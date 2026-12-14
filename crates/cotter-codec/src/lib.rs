//! Cap'n Proto encoding for plain Rust types.
//!
//! `cotter-codec` uses `capnp` as the wire-format and arena crate, but the protocol is described by
//! Rust types rather than by `.capnp` files. `#[derive(Capnp)]` computes the capnp struct layout at
//! compile time — no C++ compiler, no build script — and generates the reader/builder plumbing and
//! the field codecs.
//!
//! The layout algorithm is a direct port of the one in Cap'n Proto's C++ compiler, because wire
//! compatibility with `capnpc` is a tested property, not an aspiration: `tests/round_trip.rs`
//! builds identical values through both code paths and compares the bytes, in both reading
//! directions.
//!
//! # Scope of this slice
//!
//! Supported: packed structs of scalars, `bool`, `String`, `Vec<u8>` (as a `Data` blob), lists of
//! scalars, text, structs and unit enums, nested structs, `Option<pointer>`, and unit enums as
//! fields, `Option<pointer>` as nullability, `Option<scalar>` as an inline `none`/`some` union,
//! and `Box<T>` for pointer-encoded recursive types. Inline unions are supported through
//! `#[cotter(union)]`: a payload enum's unit, single-field, and named-group variants are laid out
//! inside the containing struct, so the union costs no pointer and its wire bytes match an inline
//! capnp union.
//!
//! Ordinals are all-or-none: every field carries `#[cotter(ordinal = N)]`, or none does and
//! declaration order is used. An inline union field starts a contiguous block of ordinals whose
//! size is the enum's member count; pinned layouts are checked at compile time. A named variant's
//! fields may carry their own local ordinals under the same rule, and an inline union needs at
//! least two variants to be expressible as a capnp union.
//!
//! Not here yet: nested lists (`Vec<Vec<T>>`), because `capnp`'s public `ListReader` does not expose
//! pointer-list elements; and schema-text constants, which are emitted with the trait derive.
//! `List(UInt8)` is not expressible, because `Vec<u8>` is `Data`. Decoding always produces owned
//! values. The derived `Introspect` implementation is a placeholder required by `capnp`'s list
//! machinery; dynamic reflection is not supported.
//!
//! ```
//! use cotter_codec::{from_bytes, to_bytes, Capnp};
//!
//! #[derive(Capnp, PartialEq, Debug)]
//! struct Greeting {
//!     name: String,
//!     count: u32,
//! }
//!
//! let value = Greeting { name: "cotter".to_owned(), count: 3 };
//! let bytes = to_bytes(&value).expect("encode");
//! let decoded: Greeting = from_bytes(&bytes).expect("decode");
//! assert_eq!(decoded, value);
//! ```

pub use capnp;
pub use cotter_codec_derive::Capnp;

/// Prototype layout for inline unions and groups. Not a stable API.
#[doc(hidden)]
pub mod union_layout;

use capnp::{
	Result,
	message::Reader,
	private::layout::{PointerBuilder, PointerReader, StructBuilder, StructReader, StructSize},
	serialize::OwnedSegments,
	traits::{FromPointerBuilder, FromPointerReader},
};

use crate::union_layout::{FieldPlacement, Spec, option_spec};

/// How a field occupies the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wire {
	/// Occupies no space. A union member can be `Void`.
	Void,
	/// A data-section field, with `lg` the base-2 logarithm of its size in bits.
	Data(u8),
	/// A pointer-section field.
	Pointer,
}

/// The result of laying out a struct's fields.
pub struct LayoutSpec<const N: usize> {
	/// Words in the data section.
	pub data_words: u16,
	/// Words in the pointer section.
	pub pointer_words: u16,
	/// Each field's offset, in units of the field's own size.
	pub offsets: [u32; N],
}

impl<const N: usize> LayoutSpec<N> {
	pub const fn struct_size(&self) -> StructSize {
		StructSize {
			data: self.data_words,
			pointers: self.pointer_words,
		}
	}
}

/// One set of padding holes, mirroring `StructLayout::HoleSet` from the Cap'n Proto compiler.
///
/// There is at most one hole of each power-of-two size between 1 bit and 32 bits, an invariant that
/// makes this tiny representation sufficient for any field sequence.
#[derive(Clone, Copy)]
pub(crate) struct Holes {
	/// Offset of each hole, in units of the hole's size; zero means no hole.
	offsets: [u32; 6],
}

impl Holes {
	pub(crate) const fn new() -> Self {
		Self {
			offsets: [0; 6],
		}
	}

	pub(crate) const fn try_allocate(&mut self, lg: u8) -> Option<u32> {
		if lg >= 6 {
			return None;
		}
		let index = lg as usize;
		if self.offsets[index] != 0 {
			let offset = self.offsets[index];
			self.offsets[index] = 0;
			Some(offset)
		} else {
			match self.try_allocate(lg + 1) {
				Some(next) => {
					let offset = next * 2;
					self.offsets[index] = offset + 1;
					Some(offset)
				}
				None => None,
			}
		}
	}

	pub(crate) const fn add_holes_at_end(&mut self, lg: u8, offset: u32) {
		self.add_holes_at_end_with_limit(lg, offset, 6);
	}

	// `u32::div_ceil` is not const on the supported toolchain.
	#[allow(clippy::manual_div_ceil)]
	pub(crate) const fn add_holes_at_end_with_limit(
		&mut self,
		mut lg: u8,
		mut offset: u32,
		limit: u8,
	) {
		while lg < limit {
			self.offsets[lg as usize] = offset;
			lg += 1;
			offset = (offset + 1) / 2;
		}
	}

	/// Combines a value at `old_offset` with the holes after it, expanding it by `factors`.
	pub(crate) const fn try_expand(&mut self, old_lg: u8, old_offset: u32, factors: u8) -> bool {
		if factors == 0 {
			return true;
		}
		if old_lg >= 6 {
			return false;
		}
		if self.offsets[old_lg as usize] != old_offset + 1 {
			return false;
		}
		if self.try_expand(old_lg + 1, old_offset >> 1, factors - 1) {
			self.offsets[old_lg as usize] = 0;
			true
		} else {
			false
		}
	}

	pub(crate) const fn smallest_at_least(&self, size: u8) -> Option<u8> {
		let mut lg = size;
		while lg < 6 {
			if self.offsets[lg as usize] != 0 {
				return Some(lg);
			}
			lg += 1;
		}
		None
	}
}

/// One struct's data and pointer sections while fields are being placed.
pub(crate) struct Top {
	data_words: u16,
	pointer_words: u16,
	holes: Holes,
}

impl Top {
	pub(crate) const fn new() -> Self {
		Self {
			data_words: 0,
			pointer_words: 0,
			holes: Holes::new(),
		}
	}

	pub(crate) const fn add_data(&mut self, lg: u8) -> u32 {
		match self.holes.try_allocate(lg) {
			Some(offset) => offset,
			None => {
				let offset = (self.data_words as u32) << (6 - lg);
				self.data_words += 1;
				self.holes.add_holes_at_end(lg, offset + 1);
				offset
			}
		}
	}

	pub(crate) const fn add_pointer(&mut self) -> u32 {
		let offset = self.pointer_words as u32;
		self.pointer_words += 1;
		offset
	}

	pub(crate) const fn try_expand_data(&mut self, old_lg: u8, old_offset: u32, factors: u8) -> bool {
		self.holes.try_expand(old_lg, old_offset, factors)
	}

	pub(crate) const fn struct_size(&self) -> StructSize {
		StructSize {
			data: self.data_words,
			pointers: self.pointer_words,
		}
	}
}

/// Lays out fields, in ordinal order, exactly as the Cap'n Proto compiler would.
pub const fn layout<const N: usize>(fields: [Wire; N]) -> LayoutSpec<N> {
	let mut top = Top::new();
	let mut offsets = [0u32; N];
	let mut index = 0;
	while index < N {
		offsets[index] = match fields[index] {
			Wire::Void => 0,
			Wire::Pointer => top.add_pointer(),
			Wire::Data(lg) => top.add_data(lg),
		};
		index += 1;
	}
	LayoutSpec {
		data_words: top.data_words,
		pointer_words: top.pointer_words,
		offsets,
	}
}

/// A type that can occupy one field of a capnp struct.
pub trait Field: Sized {
	const WIRE: Wire;

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()>;
	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self>;
}

/// A field type that is always represented by a pointer, which is what makes `Option<T>` mean
/// "null is `None`" rather than needing a discriminant.
pub trait PointerValue: Field {}

/// A type that can be the element of a `Vec<T>` field.
///
/// Most implementations encode a capnp list. `u8` is the exception: `Vec<u8>` is encoded as a
/// capnp `Data` blob, because that is the natural wire type for bytes. `List(UInt8)` is therefore
/// not expressible through this type; a separate wrapper would be needed if it ever is.
pub trait VecElement: Sized {
	fn encode_vec(values: &[Self], pointer: PointerBuilder<'_>) -> Result<()>;
	fn decode_vec(pointer: &PointerReader<'_>) -> Result<Vec<Self>>;
}

/// An `Option<T>` field: nullability for pointer types, an inline `none`/`some` union for scalar
/// types.
pub trait OptionalField: Sized {
	const SPEC: Spec;
	/// The ordinals this field occupies in its parent: 1 for a pointer, 2 for an inline union.
	const ORDINAL_COUNT: u16;

	fn encode_optional(
		&self,
		builder: &mut StructBuilder<'_>,
		placement: &FieldPlacement,
	) -> Result<()>;

	fn decode_optional(reader: &StructReader<'_>, placement: &FieldPlacement) -> Result<Self>;
}

impl<T: Field> OptionalField for Option<T> {
	const SPEC: Spec = option_spec(T::WIRE);
	const ORDINAL_COUNT: u16 = match T::WIRE {
		Wire::Pointer => 1,
		Wire::Void | Wire::Data(_) => 2,
	};

	fn encode_optional(
		&self,
		builder: &mut StructBuilder<'_>,
		placement: &FieldPlacement,
	) -> Result<()> {
		match Self::SPEC {
			Spec::Pointer => match placement {
				FieldPlacement::Offset(offset) => match self {
					Some(value) => T::encode(value, builder, *offset),
					None => {
						builder.reborrow().get_pointer_field(*offset as usize).clear();
						Ok(())
					}
				},
				_ => Err(capnp::Error::failed("a pointer Option needs a pointer placement".to_owned())),
			},
			Spec::Union(_) => match placement {
				FieldPlacement::Union(context) => match self {
					Some(value) => {
						builder.set_data_field::<u16>(context.discriminant as usize, 1);
						T::encode(value, builder, context.offsets[1])
					}
					None => {
						builder.set_data_field::<u16>(context.discriminant as usize, 0);
						Ok(())
					}
				},
				_ => Err(capnp::Error::failed("a scalar Option needs a union placement".to_owned())),
			},
			_ => Err(capnp::Error::failed("unsupported Option layout".to_owned())),
		}
	}

	fn decode_optional(reader: &StructReader<'_>, placement: &FieldPlacement) -> Result<Self> {
		match Self::SPEC {
			Spec::Pointer => match placement {
				FieldPlacement::Offset(offset) => {
					if reader.is_pointer_field_null(*offset as usize) {
						Ok(None)
					} else {
						Ok(Some(T::decode(reader, *offset)?))
					}
				}
				_ => Err(capnp::Error::failed("a pointer Option needs a pointer placement".to_owned())),
			},
			Spec::Union(_) => match placement {
				FieldPlacement::Union(context) => {
					match reader.get_data_field::<u16>(context.discriminant as usize) {
						0 => Ok(None),
						1 => Ok(Some(T::decode(reader, context.offsets[1])?)),
						other => Err(capnp::Error::failed(format!("unknown Option discriminant {other}",))),
					}
				}
				_ => Err(capnp::Error::failed("a scalar Option needs a union placement".to_owned())),
			},
			_ => Err(capnp::Error::failed("unsupported Option layout".to_owned())),
		}
	}
}

/// A type that can be the root of a capnp message.
pub trait Codec: Sized + Send + 'static {
	const STRUCT_SIZE: StructSize;

	/// The generated builder type, so a message root can be initialized without naming it.
	type Init<'a>: FromPointerBuilder<'a> + Into<StructBuilder<'a>>;

	fn encode_into(&self, builder: &mut StructBuilder<'_>) -> Result<()>;
	fn decode_from(reader: StructReader<'_>) -> Result<Self>;

	fn decode_root(reader: &Reader<OwnedSegments>) -> Result<Self>;
}

/// Encodes a value as one capnp message.
pub fn to_bytes<T: Codec>(value: &T) -> Result<Vec<u8>> {
	let mut message = capnp::message::Builder::new_default();
	{
		let init: T::Init<'_> = message.init_root();
		let mut builder: StructBuilder<'_> = init.into();
		value.encode_into(&mut builder)?;
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message)?;
	Ok(bytes)
}

/// Decodes a value from one capnp message.
pub fn from_bytes<T: Codec>(bytes: &[u8]) -> Result<T> {
	let mut slice = bytes;
	let reader = capnp::serialize::read_message(&mut slice, Default::default())?;
	T::decode_root(&reader)
}

impl Field for bool {
	const WIRE: Wire = Wire::Data(0);

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
		builder.set_bool_field(offset as usize, *self);
		Ok(())
	}

	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
		Ok(reader.get_bool_field(offset as usize))
	}
}

macro_rules! data_field {
	($ty:ty, $lg:expr) => {
		impl Field for $ty {
			const WIRE: Wire = Wire::Data($lg);

			fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
				builder.set_data_field::<$ty>(offset as usize, *self);
				Ok(())
			}

			fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
				Ok(reader.get_data_field::<$ty>(offset as usize))
			}
		}
	};
}

data_field!(u8, 3);
data_field!(i8, 3);
data_field!(u16, 4);
data_field!(i16, 4);
data_field!(u32, 5);
data_field!(i32, 5);
data_field!(f32, 5);
data_field!(u64, 6);
data_field!(i64, 6);
data_field!(f64, 6);

impl Field for String {
	const WIRE: Wire = Wire::Pointer;

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
		builder.reborrow().get_pointer_field(offset as usize).set_text(self.as_str().into());
		Ok(())
	}

	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
		let text = reader.get_pointer_field(offset as usize).get_text(None)?;
		Ok(text.to_str().map_err(|error| capnp::Error::failed(error.to_string()))?.to_owned())
	}
}

impl PointerValue for String {}

impl<T: PointerValue> Field for Option<T> {
	const WIRE: Wire = Wire::Pointer;

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
		match self {
			Some(value) => T::encode(value, builder, offset),
			None => {
				builder.reborrow().get_pointer_field(offset as usize).clear();
				Ok(())
			}
		}
	}

	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
		if reader.is_pointer_field_null(offset as usize) {
			Ok(None)
		} else {
			Ok(Some(T::decode(reader, offset)?))
		}
	}
}

impl<T: VecElement> Field for Vec<T> {
	const WIRE: Wire = Wire::Pointer;

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
		T::encode_vec(self, builder.reborrow().get_pointer_field(offset as usize))
	}

	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
		T::decode_vec(&reader.get_pointer_field(offset as usize))
	}
}

impl<T: VecElement> PointerValue for Vec<T> {}

impl<T: PointerValue> Field for Box<T> {
	const WIRE: Wire = Wire::Pointer;

	fn encode(&self, builder: &mut StructBuilder<'_>, offset: u32) -> Result<()> {
		T::encode(self.as_ref(), builder, offset)
	}

	fn decode(reader: &StructReader<'_>, offset: u32) -> Result<Self> {
		Ok(Box::new(T::decode(reader, offset)?))
	}
}

impl<T: PointerValue> PointerValue for Box<T> {}

macro_rules! primitive_list_element {
	($ty:ty) => {
		impl VecElement for $ty {
			fn encode_vec(values: &[Self], pointer: PointerBuilder<'_>) -> Result<()> {
				let mut list: capnp::primitive_list::Builder<'_, $ty> =
					FromPointerBuilder::init_pointer(pointer, values.len() as u32);
				for (index, value) in values.iter().enumerate() {
					list.set(index as u32, *value);
				}
				Ok(())
			}

			fn decode_vec(pointer: &PointerReader<'_>) -> Result<Vec<Self>> {
				let list: capnp::primitive_list::Reader<'_, $ty> =
					FromPointerReader::get_from_pointer(pointer, None)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					values.push(list.get(index));
				}
				Ok(values)
			}
		}
	};
}

impl VecElement for u8 {
	fn encode_vec(values: &[Self], mut pointer: PointerBuilder<'_>) -> Result<()> {
		pointer.set_data(values);
		Ok(())
	}

	fn decode_vec(pointer: &PointerReader<'_>) -> Result<Vec<Self>> {
		Ok(pointer.get_data(None)?.to_vec())
	}
}

primitive_list_element!(bool);
primitive_list_element!(i8);
primitive_list_element!(u16);
primitive_list_element!(i16);
primitive_list_element!(u32);
primitive_list_element!(i32);
primitive_list_element!(f32);
primitive_list_element!(u64);
primitive_list_element!(i64);
primitive_list_element!(f64);

impl VecElement for String {
	fn encode_vec(values: &[Self], pointer: PointerBuilder<'_>) -> Result<()> {
		let mut list: capnp::text_list::Builder<'_> =
			FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			list.set(index as u32, capnp::text::Reader::from(value.as_str()));
		}
		Ok(())
	}

	fn decode_vec(pointer: &PointerReader<'_>) -> Result<Vec<Self>> {
		let list: capnp::text_list::Reader<'_> = FromPointerReader::get_from_pointer(pointer, None)?;
		let mut values = Vec::with_capacity(list.len() as usize);
		for index in 0..list.len() {
			values.push(
				list
					.get(index)?
					.to_str()
					.map_err(|error| capnp::Error::failed(error.to_string()))?
					.to_owned(),
			);
		}
		Ok(values)
	}
}

#[cfg(test)]
mod tests {
	use super::{Wire, layout};

	#[test]
	fn data_offsets_are_not_limited_to_16_bits() {
		// A legal capnp struct can have 65,535 data words; a byte-or-smaller field after the
		// first 64 KiB therefore has an offset beyond `u16::MAX`.
		let mut bytes = [Wire::Data(6); 8193];
		bytes[8192] = Wire::Data(3);
		let spec = layout(bytes);
		assert_eq!(spec.data_words, 8193);
		assert_eq!(spec.offsets[8192], 65_536);

		let mut bits = [Wire::Data(6); 8193];
		bits[8192] = Wire::Data(0);
		let spec = layout(bits);
		assert_eq!(spec.offsets[8192], 524_288);
	}
}
