//! Cap'n Proto encoding for plain Rust types.
//!
//! `cotter-codec` uses `capnp` as the wire-format and arena crate, but the protocol is described by
//! Rust types rather than by `.capnp` files. `#[derive(Codec)]` computes the capnp struct layout at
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
//! scalars, text, structs and unit enums, nested structs, `Option<pointer>` as nullability,
//! `Option<scalar>` as an inline `none`/`some` union, and `Box<T>` for pointer-encoded recursive
//! types. Nested options are rejected when written directly; an alias to `Option<Option<T>>`
//! cannot be detected, and both layers share one slot, so `Some(None)` would decode as `None`.
//! Use a newtype when two nullable layers are needed. Inline unions are supported through
//! `#[cotter(union)]`: a payload enum's unit, single-field, and named-group variants are laid out
//! inside the containing struct, so the union costs no pointer and its wire bytes match an inline
//! capnp union.
//!
//! Inline unions nest recursively: a named or single-field variant may carry another inline union
//! field marked `#[cotter(union)]`, and scalar `Option<T>` fields work inside variants as well
//! (a pointer `Option` remains an ordinary nullable member). Layout matches `capnpc` for nested
//! unions, including pinned local ordinals, up to the fixed nesting and context-node limits
//! enforced at compile time.
//!
//! Ordinals are all-or-none: every field carries `#[cotter(ordinal = N)]`, or none does and
//! declaration order is used. An inline union field starts a contiguous block of ordinals whose
//! size is its member-field span (which grows with nested unions and scalar options); pinned
//! layouts are checked at compile time. A named variant's fields may carry their own local
//! ordinals under the same rule, and an inline union needs at least two variants to be
//! expressible as a capnp union.
//!
//! A message may carry opaque handles, which is how `cotter-rpc` represents capabilities. An
//! encoded field asks [`Handles`] for a handle and writes it as a plain `u64`; decoding asks it to
//! resolve one. [`to_bytes_with`] and [`from_bytes_with`] take that context through
//! [`EncodeStruct`]/[`DecodeStruct`], so nested structs, options, lists, and unions keep it. The
//! plain [`to_bytes`]/[`from_bytes`] use [`NoHandles`] and reject any capability. Encoding is a
//! scope: the context can withdraw what it granted when a message fails to encode.
//!
//! Lists nest: `Vec<Vec<T>>` encodes a `List(List(T))`, and `Vec<Vec<u8>>` encodes a `List(Data)`.
//! Schema-text emission is not provided: the generated Rust types carry the layout directly.
//! `List(UInt8)` is not expressible, because `Vec<u8>` is `Data`. Decoding always produces owned
//! values. The derived `Introspect` implementation is a placeholder required by `capnp`'s list
//! machinery; dynamic reflection is not supported.
//!
//! Generated code resolves its runtime crate from the consuming manifest. If `cotter` or
//! `cotter-rpc` appears in the manifest, even under `[dev-dependencies]`, it wins resolution and
//! must therefore be a normal dependency; `cotter-codec` is used only when neither runtime is
//! present. A dev-dependency-only runtime resolves for tests but does not exist for the library
//! target.
//!
//! ```
//! use cotter_codec::{from_bytes, to_bytes, Codec};
//!
//! #[derive(Codec, PartialEq, Debug)]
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

extern crate self as cotter_codec;

pub use cotter_codec_derive::Codec;

/// The error type for encoding and decoding wire values.
pub type Error = capnp::Error;
/// The result type for encoding and decoding wire values.
pub type Result<T> = core::result::Result<T, Error>;

/// Implementation plumbing used by generated code. Not a stable API.
#[doc(hidden)]
pub mod __private {
	pub use crate::{
		DecodeStruct, EncodeStruct, Field, PointerValue, VecElement, fingerprint, pipeline,
		union_layout,
	};
	pub use capnp;
}

/// Internal view and path vocabulary used by generated promise-pipelining code.
#[doc(hidden)]
pub mod pipeline;

/// Structural fingerprints for wire types and interfaces.
///
/// A fingerprint is an FNV-1a 64 hash over a structural graph. Rust type and field names are not
/// hashed. Recursion is handled by visit indices: a type already met in the walk contributes a
/// back-reference, so recursive messages have a finite, deterministic fingerprint.
#[doc(hidden)]
pub mod fingerprint {
	use std::{any::TypeId, collections::HashMap};

	/// FNV-1a 64 offset basis.
	pub const SEED: u64 = 0xcbf2_9ce4_8422_2325;
	const PRIME: u64 = 0x0000_0100_0000_01b3;

	pub const TAG_BOOL: u64 = 1;
	pub const TAG_U8: u64 = 2;
	pub const TAG_I8: u64 = 3;
	pub const TAG_U16: u64 = 4;
	pub const TAG_I16: u64 = 5;
	pub const TAG_U32: u64 = 6;
	pub const TAG_I32: u64 = 7;
	pub const TAG_U64: u64 = 8;
	pub const TAG_I64: u64 = 9;
	pub const TAG_F32: u64 = 10;
	pub const TAG_F64: u64 = 11;
	pub const TAG_TEXT: u64 = 12;
	pub const TAG_BYTES: u64 = 13;
	pub const TAG_LIST: u64 = 14;
	pub const TAG_STRUCT: u64 = 15;
	pub const TAG_ENUM: u64 = 16;
	pub const TAG_UNION: u64 = 17;
	pub const TAG_OPTION: u64 = 18;
	pub const TAG_UNIT_VARIANT: u64 = 19;
	pub const TAG_TUPLE_VARIANT: u64 = 20;
	pub const TAG_GROUP_VARIANT: u64 = 21;
	pub const TAG_INTERFACE: u64 = 22;
	pub const TAG_BOX: u64 = 23;
	pub const TAG_BACKREF: u64 = 24;
	/// A stream item shape in an interface fingerprint.
	pub const TAG_STREAM: u64 = 25;
	pub const TAG_NULLABLE: u64 = 0;
	pub const TAG_INLINE: u64 = 1;

	const fn byte(hash: u64, byte: u8) -> u64 {
		(hash ^ byte as u64).wrapping_mul(PRIME)
	}

	const fn word(hash: u64, word: u64) -> u64 {
		let mut hash = hash;
		let mut shift = 0;
		while shift < 64 {
			hash = byte(hash, (word >> shift) as u8);
			shift += 8;
		}
		hash
	}

	/// The state of one fingerprint walk.
	///
	/// `indices` assigns each visited type a small ordinal in traversal order. A repeated type mixes
	/// its ordinal as a back-reference instead of recursing; the `TypeId` itself is never hashed, so
	/// the result is platform-independent for a fixed traversal order.
	#[derive(Default)]
	pub struct Fingerprinter {
		hash: u64,
		indices: HashMap<TypeId, u32>,
	}

	impl Fingerprinter {
		pub fn new() -> Self {
			Self {
				hash: SEED,
				indices: HashMap::new(),
			}
		}

		pub fn finish(self) -> u64 {
			self.hash
		}

		/// Mixes one structural tag or ordinal.
		pub fn mix(&mut self, value: u64) {
			self.hash = word(self.hash, value);
		}

		/// Mixes raw bytes, used for interface names.
		pub fn mix_str(&mut self, text: &str) {
			for &value in text.as_bytes() {
				self.hash = byte(self.hash, value);
			}
		}

		/// Enters a type. Returns `false` after mixing a back-reference when the type was already
		/// visited, so callers must not walk its fields again.
		pub fn enter(&mut self, id: TypeId) -> bool {
			if let Some(&index) = self.indices.get(&id) {
				self.mix(TAG_BACKREF);
				self.mix(index as u64);
				false
			} else {
				let index = self.indices.len() as u32;
				self.indices.insert(id, index);
				true
			}
		}
	}

	/// The fingerprint of a type's field shape.
	pub fn field<T: crate::Field>() -> u64 {
		let mut state = Fingerprinter::new();
		T::fingerprint(&mut state);
		state.finish()
	}

	/// The fingerprint of a struct's root shape.
	pub fn codec<T: crate::Codec>() -> u64 {
		let mut state = Fingerprinter::new();
		T::fingerprint(&mut state);
		state.finish()
	}

	/// The fingerprint of a union's shape.
	pub fn union<T: crate::union_layout::UnionField>() -> u64 {
		let mut state = Fingerprinter::new();
		T::fingerprint(&mut state);
		state.finish()
	}
}

/// Compile-time layout vocabulary shared with the derive.
///
/// This is public because generated code names it, not because it is a stable extension point.
#[doc(hidden)]
pub mod union_layout;

use std::{
	any::{Any, TypeId},
	ops::{Deref, DerefMut},
};

use capnp::{
	message::Reader,
	private::layout::{PointerBuilder, PointerReader, StructBuilder, StructReader, StructSize},
	serialize::OwnedSegments,
	traits::{FromPointerBuilder, FromPointerReader},
};

use crate::union_layout::{FieldPlacement, Spec, option_spec};

/// Allocates and resolves the wire handles that capability values encode as.
///
/// The codec does not know what a capability is: [`put`](Handles::put) receives an opaque value and
/// returns the `u64` handle that represents it in this message, and [`take`](Handles::take) returns
/// the opaque value a handle denotes. `cotter-rpc` implements this over a connection's export and
/// import tables. The plain [`to_bytes`]/[`from_bytes`] functions use [`NoHandles`], which rejects
/// every capability.
pub trait Handles: Send + Sync {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> Result<u64>;
	fn take(&self, handle: u64, expect: TypeId) -> Result<Box<dyn Any + Send + Sync>>;

	/// Called before a message is encoded, so an implementation can track what it grants.
	fn begin_encode(&self) {}

	/// Called after a message is encoded successfully; anything granted is now the peer's.
	fn commit_encode(&self) {}

	/// Called when encoding fails or panics; anything granted in this scope must be withdrawn.
	fn rollback_encode(&self) {}

	/// Called when the context refuses to encode a value, such as a capability it cannot forward.
	fn refuse(&self) {}

	/// Takes whether the most recent encode was refused by the context.
	fn take_refusal(&self) -> bool {
		false
	}

	/// Called after a message is decoded successfully and its capability imports belong to the
	/// application, downgrading any temporary bounded cleanup.
	#[doc(hidden)]
	fn handoff_imports(&self) {}
}

/// A [`Handles`] for messages that cannot carry capabilities.
pub struct NoHandles;

impl Handles for NoHandles {
	fn put(&self, _value: &(dyn Any + Send + Sync)) -> Result<u64> {
		Err(capnp::Error::failed("capabilities are not supported in this message".to_owned()))
	}

	fn take(&self, _handle: u64, _expect: TypeId) -> Result<Box<dyn Any + Send + Sync>> {
		Err(capnp::Error::failed("capabilities are not supported in this message".to_owned()))
	}
}

/// A struct builder plus the capability context its fields may need.
///
/// Dereferences to the capnp builder, so field code that only touches ordinary values is unchanged.
#[doc(hidden)]
pub struct EncodeStruct<'a> {
	inner: StructBuilder<'a>,
	handles: &'a dyn Handles,
}

impl<'a> EncodeStruct<'a> {
	pub fn new(inner: StructBuilder<'a>, handles: &'a dyn Handles) -> Self {
		Self {
			inner,
			handles,
		}
	}

	/// Wraps a nested builder with the same capability context.
	pub fn child<'b>(&'b self, inner: StructBuilder<'b>) -> EncodeStruct<'b> {
		EncodeStruct {
			inner,
			handles: self.handles,
		}
	}

	pub fn handles(&self) -> &'a dyn Handles {
		self.handles
	}
}

impl<'a> Deref for EncodeStruct<'a> {
	type Target = StructBuilder<'a>;

	fn deref(&self) -> &Self::Target {
		&self.inner
	}
}

impl<'a> DerefMut for EncodeStruct<'a> {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.inner
	}
}

/// A struct reader plus the capability context its fields may need.
#[doc(hidden)]
pub struct DecodeStruct<'a> {
	inner: StructReader<'a>,
	handles: &'a dyn Handles,
}

impl<'a> DecodeStruct<'a> {
	pub fn new(inner: StructReader<'a>, handles: &'a dyn Handles) -> Self {
		Self {
			inner,
			handles,
		}
	}

	/// Wraps a nested reader with the same capability context.
	pub fn child<'b>(&'b self, inner: StructReader<'b>) -> DecodeStruct<'b> {
		DecodeStruct {
			inner,
			handles: self.handles,
		}
	}

	pub fn handles(&self) -> &'a dyn Handles {
		self.handles
	}
}

impl<'a> Deref for DecodeStruct<'a> {
	type Target = StructReader<'a>;

	fn deref(&self) -> &Self::Target {
		&self.inner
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

/// A type that can occupy one field of a wire struct.
#[doc(hidden)]
pub trait Field: Sized + 'static {
	/// The field's wire layout: data, pointer, or the inline union an `Option<scalar>` needs.
	#[doc(hidden)]
	const SPEC: Spec;

	/// The ordinals this field occupies in its parent: 1 normally, 2 for an inline union.
	#[doc(hidden)]
	const ORDINAL_COUNT: u16 = 1;

	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()>;
	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self>;

	/// Mixes this field's structural wire shape into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut fingerprint::Fingerprinter);
}

/// A field type that is always represented by a pointer, which is what makes `Option<T>` mean
/// "null is `None`" rather than needing a discriminant.
#[doc(hidden)]
pub trait PointerValue: Field {}

/// A type that can be the element of a `Vec<T>` field.
///
/// Most implementations encode a capnp list. `u8` is the exception: `Vec<u8>` is encoded as a
/// capnp `Data` blob, because that is the natural wire type for bytes. `List(UInt8)` is therefore
/// not expressible through this type; a separate wrapper would be needed if it ever is.
///
/// `Vec<T>` itself is an element type, so lists nest to any depth: `Vec<Vec<T>>` is a pointer list
/// whose elements are the inner lists (or `Data`, for `Vec<Vec<u8>>`).
#[doc(hidden)]
pub trait VecElement: Sized + 'static {
	/// Whether `Vec<Self>` is encoded as `Data` rather than a list of `Self`.
	#[doc(hidden)]
	const IS_DATA: bool = false;

	fn encode_vec(values: &[Self], pointer: PointerBuilder<'_>, handles: &dyn Handles) -> Result<()>;
	fn decode_vec(pointer: &PointerReader<'_>, handles: &dyn Handles) -> Result<Vec<Self>>;

	/// Mixes one list element's structural wire shape into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut fingerprint::Fingerprinter);
}

/// Bridges a capnp pointer-list element back to a plain [`PointerReader`].
struct PointerElementReader<'a>(PointerReader<'a>);

impl<'a> FromPointerReader<'a> for PointerElementReader<'a> {
	fn get_from_pointer(
		reader: &PointerReader<'a>,
		_default: Option<&'a [capnp::Word]>,
	) -> Result<Self> {
		Ok(Self(*reader))
	}
}

/// Bridges a capnp pointer-list element back to a plain [`PointerBuilder`].
struct PointerElementBuilder<'a>(PointerBuilder<'a>);

impl<'a> FromPointerBuilder<'a> for PointerElementBuilder<'a> {
	fn init_pointer(builder: PointerBuilder<'a>, _size: u32) -> Self {
		Self(builder)
	}

	fn get_from_pointer(
		builder: PointerBuilder<'a>,
		_default: Option<&'a [capnp::Word]>,
	) -> Result<Self> {
		Ok(Self(builder))
	}
}

/// Zeroes a field's storage so an inactive union member is not left behind when the caller reuses
/// a builder.
fn clear_field<T: Field>(builder: &mut EncodeStruct<'_>, offset: u32) -> Result<()> {
	match T::SPEC {
		Spec::Void => Ok(()),
		Spec::Data(0) => {
			builder.set_bool_field(offset as usize, false);
			Ok(())
		}
		Spec::Data(3) => {
			builder.set_data_field::<u8>(offset as usize, 0);
			Ok(())
		}
		Spec::Data(4) => {
			builder.set_data_field::<u16>(offset as usize, 0);
			Ok(())
		}
		Spec::Data(5) => {
			builder.set_data_field::<u32>(offset as usize, 0);
			Ok(())
		}
		Spec::Data(6) => {
			builder.set_data_field::<u64>(offset as usize, 0);
			Ok(())
		}
		Spec::Pointer => {
			builder.reborrow().get_pointer_field(offset as usize).clear();
			Ok(())
		}
		Spec::Data(_) => Err(capnp::Error::failed("unsupported field width".to_owned())),
		Spec::Group(_) | Spec::Union(_) => {
			Err(capnp::Error::failed("nested unions are not supported".to_owned()))
		}
	}
}

impl<T: Field> Field for Option<T> {
	const SPEC: Spec = option_spec(T::SPEC);
	const ORDINAL_COUNT: u16 = match Self::SPEC {
		Spec::Pointer => 1,
		_ => 2,
	};
	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
		match Self::SPEC {
			Spec::Pointer => {
				let offset = placement.as_offset()?;
				match self {
					Some(value) => T::encode(value, builder, &FieldPlacement::Offset(offset)),
					None => clear_field::<T>(builder, offset),
				}
			}
			Spec::Union(_) => match placement {
				FieldPlacement::Union(context) => match self {
					Some(value) => {
						builder.set_data_field::<u16>(context.discriminant as usize, 1);
						T::encode(value, builder, &FieldPlacement::Offset(context.offsets[1]))
					}
					None => {
						builder.set_data_field::<u16>(context.discriminant as usize, 0);
						clear_field::<T>(builder, context.offsets[1])
					}
				},
				_ => Err(capnp::Error::failed("a scalar Option needs a union placement".to_owned())),
			},
			_ => Err(capnp::Error::failed("unsupported Option layout".to_owned())),
		}
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
		match Self::SPEC {
			Spec::Pointer => {
				let offset = placement.as_offset()?;
				if reader.is_pointer_field_null(offset as usize) {
					Ok(None)
				} else {
					Ok(Some(T::decode(reader, &FieldPlacement::Offset(offset))?))
				}
			}
			Spec::Union(_) => match placement {
				FieldPlacement::Union(context) => {
					match reader.get_data_field::<u16>(context.discriminant as usize) {
						0 => Ok(None),
						1 => Ok(Some(T::decode(reader, &FieldPlacement::Offset(context.offsets[1]))?)),
						other => Err(capnp::Error::failed(format!("unknown Option discriminant {other}"))),
					}
				}
				_ => Err(capnp::Error::failed("a scalar Option needs a union placement".to_owned())),
			},
			_ => Err(capnp::Error::failed("unsupported Option layout".to_owned())),
		}
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		state.mix(fingerprint::TAG_OPTION);
		state.mix(match T::SPEC {
			Spec::Pointer => fingerprint::TAG_NULLABLE,
			_ => fingerprint::TAG_INLINE,
		});
		T::fingerprint(state);
	}
}

/// A type that can be the root of a wire message.
///
/// Implemented by `#[derive(Codec)]`; the hidden items are generated plumbing.
pub trait Codec: Sized + Send + 'static {
	#[doc(hidden)]
	const STRUCT_SIZE: StructSize;

	/// The generated builder type, so a message root can be initialized without naming it.
	#[doc(hidden)]
	type Init<'a>: FromPointerBuilder<'a> + Into<StructBuilder<'a>>;

	/// Writes over the target struct. Like `capnpc`, this does not canonicalize the message:
	/// inactive union members and padding keep whatever bytes the builder already held.
	#[doc(hidden)]
	fn encode_into(&self, builder: &mut EncodeStruct<'_>) -> Result<()>;
	#[doc(hidden)]
	fn decode_from(reader: DecodeStruct<'_>) -> Result<Self>;

	#[doc(hidden)]
	fn decode_root(reader: &Reader<OwnedSegments>, handles: &dyn Handles) -> Result<Self>;

	/// Mixes this struct's structural wire shape into a fingerprint walk.
	#[doc(hidden)]
	fn fingerprint(state: &mut fingerprint::Fingerprinter);
}

/// Encodes a value as one wire message.
///
/// Capabilities are rejected; use [`to_bytes_with`] when the message can carry them.
pub fn to_bytes<T: Codec>(value: &T) -> Result<Vec<u8>> {
	to_bytes_with(value, &NoHandles)
}

/// Encodes a value as one wire message, resolving capabilities through `handles`.
///
/// The encode is a scope: [`Handles::begin_encode`] runs first, and a failure or panic calls
/// [`Handles::rollback_encode`] so granted references are withdrawn.
pub fn to_bytes_with<T: Codec>(value: &T, handles: &dyn Handles) -> Result<Vec<u8>> {
	handles.begin_encode();
	let scope = EncodeScope {
		handles,
		active: true,
	};
	match encode_message(value, handles) {
		Ok(bytes) => {
			scope.commit();
			Ok(bytes)
		}
		Err(error) => Err(error),
	}
}

/// Rolls back granted capabilities unless the encode commits.
struct EncodeScope<'a> {
	handles: &'a dyn Handles,
	active: bool,
}

impl EncodeScope<'_> {
	fn commit(mut self) {
		self.handles.commit_encode();
		self.active = false;
	}
}

impl Drop for EncodeScope<'_> {
	fn drop(&mut self) {
		if self.active {
			self.handles.rollback_encode();
		}
	}
}

fn encode_message<T: Codec>(value: &T, handles: &dyn Handles) -> Result<Vec<u8>> {
	let mut message = capnp::message::Builder::new_default();
	{
		let init: T::Init<'_> = message.init_root();
		let builder: StructBuilder<'_> = init.into();
		let mut builder = EncodeStruct::new(builder, handles);
		value.encode_into(&mut builder)?;
	}
	let mut bytes = Vec::new();
	capnp::serialize::write_message(&mut bytes, &message)?;
	Ok(bytes)
}

/// Decodes a value from one wire message.
///
/// Capabilities are rejected; use [`from_bytes_with`] when the message can carry them.
pub fn from_bytes<T: Codec>(bytes: &[u8]) -> Result<T> {
	from_bytes_with(bytes, &NoHandles)
}

/// Decodes a value from one wire message, resolving capabilities through `handles`.
pub fn from_bytes_with<T: Codec>(bytes: &[u8], handles: &dyn Handles) -> Result<T> {
	let mut slice = bytes;
	let reader = capnp::serialize::read_message(&mut slice, Default::default())?;
	T::decode_root(&reader, handles)
}

impl Field for bool {
	const SPEC: Spec = Spec::Data(0);

	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
		let offset = placement.as_offset()?;
		builder.set_bool_field(offset as usize, *self);
		Ok(())
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
		Ok(reader.get_bool_field(placement.as_offset()? as usize))
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		state.mix(fingerprint::TAG_BOOL);
	}
}

macro_rules! data_field {
	($ty:ty, $lg:expr, $tag:expr) => {
		impl Field for $ty {
			const SPEC: Spec = Spec::Data($lg);

			fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
				let offset = placement.as_offset()?;
				builder.set_data_field::<$ty>(offset as usize, *self);
				Ok(())
			}

			fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
				Ok(reader.get_data_field::<$ty>(placement.as_offset()? as usize))
			}

			fn fingerprint(state: &mut fingerprint::Fingerprinter) {
				state.mix($tag);
			}
		}
	};
}

data_field!(u8, 3, fingerprint::TAG_U8);
data_field!(i8, 3, fingerprint::TAG_I8);
data_field!(u16, 4, fingerprint::TAG_U16);
data_field!(i16, 4, fingerprint::TAG_I16);
data_field!(u32, 5, fingerprint::TAG_U32);
data_field!(i32, 5, fingerprint::TAG_I32);
data_field!(f32, 5, fingerprint::TAG_F32);
data_field!(u64, 6, fingerprint::TAG_U64);
data_field!(i64, 6, fingerprint::TAG_I64);
data_field!(f64, 6, fingerprint::TAG_F64);

impl Field for String {
	const SPEC: Spec = Spec::Pointer;

	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
		let offset = placement.as_offset()?;
		builder.reborrow().get_pointer_field(offset as usize).set_text(self.as_str().into());
		Ok(())
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
		let offset = placement.as_offset()?;
		let text = reader.get_pointer_field(offset as usize).get_text(None)?;
		Ok(text.to_str().map_err(|error| capnp::Error::failed(error.to_string()))?.to_owned())
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		state.mix(fingerprint::TAG_TEXT);
	}
}

impl PointerValue for String {}

impl<T: VecElement> Field for Vec<T> {
	const SPEC: Spec = Spec::Pointer;

	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
		let handles = builder.handles();
		let offset = placement.as_offset()?;
		T::encode_vec(self, builder.reborrow().get_pointer_field(offset as usize), handles)
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
		T::decode_vec(&reader.get_pointer_field(placement.as_offset()? as usize), reader.handles())
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		if T::IS_DATA {
			state.mix(fingerprint::TAG_BYTES);
		} else {
			state.mix(fingerprint::TAG_LIST);
			T::fingerprint(state);
		}
	}
}

impl<T: VecElement> PointerValue for Vec<T> {}

impl<T: VecElement> VecElement for Vec<T> {
	fn encode_vec(values: &[Self], pointer: PointerBuilder<'_>, handles: &dyn Handles) -> Result<()> {
		let mut list: capnp::any_pointer_list::Builder<'_> =
			FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			let element = list.reborrow().get(index as u32);
			let PointerElementBuilder(inner) = element.get_as::<PointerElementBuilder<'_>>()?;
			T::encode_vec(value, inner, handles)?;
		}
		Ok(())
	}

	fn decode_vec(pointer: &PointerReader<'_>, handles: &dyn Handles) -> Result<Vec<Self>> {
		let list: capnp::any_pointer_list::Reader<'_> =
			FromPointerReader::get_from_pointer(pointer, None)?;
		let mut values = Vec::with_capacity(list.len() as usize);
		for index in 0..list.len() {
			let element = list.get(index);
			let PointerElementReader(inner) = element.get_as::<PointerElementReader<'_>>()?;
			values.push(T::decode_vec(&inner, handles)?);
		}
		Ok(values)
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		<Vec<T> as Field>::fingerprint(state);
	}
}

impl<T: PointerValue> Field for Box<T> {
	const SPEC: Spec = Spec::Pointer;

	fn encode(&self, builder: &mut EncodeStruct<'_>, placement: &FieldPlacement) -> Result<()> {
		let offset = placement.as_offset()?;
		T::encode(self.as_ref(), builder, &FieldPlacement::Offset(offset))
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> Result<Self> {
		let offset = placement.as_offset()?;
		Ok(Box::new(T::decode(reader, &FieldPlacement::Offset(offset))?))
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		state.mix(fingerprint::TAG_BOX);
		T::fingerprint(state);
	}
}

impl<T: PointerValue> PointerValue for Box<T> {}

macro_rules! primitive_list_element {
	($ty:ty) => {
		impl VecElement for $ty {
			fn encode_vec(
				values: &[Self],
				pointer: PointerBuilder<'_>,
				_handles: &dyn Handles,
			) -> Result<()> {
				let mut list: capnp::primitive_list::Builder<'_, $ty> =
					FromPointerBuilder::init_pointer(pointer, values.len() as u32);
				for (index, value) in values.iter().enumerate() {
					list.set(index as u32, *value);
				}
				Ok(())
			}

			fn decode_vec(pointer: &PointerReader<'_>, _handles: &dyn Handles) -> Result<Vec<Self>> {
				let list: capnp::primitive_list::Reader<'_, $ty> =
					FromPointerReader::get_from_pointer(pointer, None)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					values.push(list.get(index));
				}
				Ok(values)
			}

			fn fingerprint(state: &mut fingerprint::Fingerprinter) {
				<$ty as Field>::fingerprint(state);
			}
		}
	};
}

impl VecElement for u8 {
	const IS_DATA: bool = true;

	fn encode_vec(
		values: &[Self],
		mut pointer: PointerBuilder<'_>,
		_handles: &dyn Handles,
	) -> Result<()> {
		pointer.set_data(values);
		Ok(())
	}

	fn decode_vec(pointer: &PointerReader<'_>, _handles: &dyn Handles) -> Result<Vec<Self>> {
		Ok(pointer.get_data(None)?.to_vec())
	}

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		state.mix(fingerprint::TAG_BYTES);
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
	fn encode_vec(
		values: &[Self],
		pointer: PointerBuilder<'_>,
		_handles: &dyn Handles,
	) -> Result<()> {
		let mut list: capnp::text_list::Builder<'_> =
			FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			list.set(index as u32, capnp::text::Reader::from(value.as_str()));
		}
		Ok(())
	}

	fn decode_vec(pointer: &PointerReader<'_>, _handles: &dyn Handles) -> Result<Vec<Self>> {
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

	fn fingerprint(state: &mut fingerprint::Fingerprinter) {
		<String as Field>::fingerprint(state);
	}
}
