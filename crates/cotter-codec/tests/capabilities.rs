//! Capability fields thread the encode/decode context through nested positions.

use std::{
	any::{Any, TypeId},
	sync::{
		Mutex,
		atomic::{AtomicUsize, Ordering},
	},
};

use cotter_codec::{
	__private::pipeline::{
		NoPipeline, Pipeline, PipelineContext, PromisePath, PromisePathError, PromisedOp,
	},
	Codec, DecodeStruct, EncodeStruct, Field, Handles,
	fingerprint::{Fingerprinter, TAG_U64},
	from_bytes_with, to_bytes, to_bytes_with,
	union_layout::{FieldPlacement, Spec},
};

/// An opaque capability stand-in: it encodes as a `u64` handle resolved by [`Handles`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Handle(u64);

impl Field for Handle {
	const SPEC: Spec = Spec::Data(6);

	fn encode(
		&self,
		builder: &mut EncodeStruct<'_>,
		placement: &FieldPlacement,
	) -> capnp::Result<()> {
		let handle = builder.handles().put(self)?;
		builder.set_data_field::<u64>(placement.as_offset()? as usize, handle);
		Ok(())
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> capnp::Result<Self> {
		let raw = reader.get_data_field::<u64>(placement.as_offset()? as usize);
		let value = reader.handles().take(raw, TypeId::of::<Self>())?;
		let value = value
			.downcast::<Self>()
			.map_err(|_| capnp::Error::failed("handle type mismatch".to_owned()))?;
		Ok(*value)
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_U64);
	}
}

impl cotter_codec::VecElement for Handle {
	fn encode_vec(
		values: &[Self],
		pointer: cotter_codec::__private::capnp::private::layout::PointerBuilder<'_>,
		handles: &dyn Handles,
	) -> capnp::Result<()> {
		let mut list: capnp::primitive_list::Builder<'_, u64> =
			capnp::traits::FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			list.set(index as u32, handles.put(value)?);
		}
		Ok(())
	}

	fn decode_vec(
		pointer: &cotter_codec::__private::capnp::private::layout::PointerReader<'_>,
		handles: &dyn Handles,
	) -> capnp::Result<Vec<Self>> {
		let list: capnp::primitive_list::Reader<'_, u64> =
			capnp::traits::FromPointerReader::get_from_pointer(pointer, None)?;
		let mut values = Vec::with_capacity(list.len() as usize);
		for index in 0..list.len() {
			let raw = list.get(index);
			let value = handles.take(raw, TypeId::of::<Self>())?;
			let value = value
				.downcast::<Self>()
				.map_err(|_| capnp::Error::failed("handle type mismatch".to_owned()))?;
			values.push(*value);
		}
		Ok(values)
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_U64);
	}
}

struct Fails;

impl Field for Fails {
	const SPEC: Spec = Spec::Data(6);

	fn encode(
		&self,
		_builder: &mut EncodeStruct<'_>,
		_placement: &FieldPlacement,
	) -> capnp::Result<()> {
		Err(capnp::Error::failed("deliberate encode failure".to_owned()))
	}

	fn decode(_reader: &DecodeStruct<'_>, _placement: &FieldPlacement) -> capnp::Result<Self> {
		Err(capnp::Error::failed("deliberate decode failure".to_owned()))
	}

	fn fingerprint(_state: &mut Fingerprinter) {}
}

impl Pipeline for Handle {
	type View = NoPipeline;

	fn pipeline(_context: &PipelineContext) -> Self::View {
		NoPipeline
	}
}

impl PromisePath for Handle {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		if path.is_empty() {
			Ok(None)
		} else {
			Err(PromisePathError::InvalidPath)
		}
	}
}

impl Pipeline for Fails {
	type View = NoPipeline;

	fn pipeline(_context: &PipelineContext) -> Self::View {
		NoPipeline
	}
}

impl PromisePath for Fails {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		if path.is_empty() {
			Ok(None)
		} else {
			Err(PromisePathError::InvalidPath)
		}
	}
}

#[derive(Codec)]
struct Broken {
	handle: Handle,
	fails: Fails,
}

#[derive(Codec, Clone, Copy, Debug, PartialEq)]
struct Inner {
	handle: Handle,
	value: u32,
}

#[derive(Codec, Clone, Debug, PartialEq)]
struct Outer {
	handle: Handle,
	inner: Inner,
	list: Vec<Handle>,
	nested: Vec<Vec<Handle>>,
	maybe: Option<Inner>,
}

/// A stand-in connection table that assigns each handle its own value.
#[derive(Default)]
struct Table {
	puts: AtomicUsize,
	takes: AtomicUsize,
	rollbacks: AtomicUsize,
	scopes: Mutex<Vec<Vec<u64>>>,
}

impl Table {
	fn puts(&self) -> usize {
		self.puts.load(Ordering::SeqCst)
	}

	fn takes(&self) -> usize {
		self.takes.load(Ordering::SeqCst)
	}

	fn rollbacks(&self) -> usize {
		self.rollbacks.load(Ordering::SeqCst)
	}
}

impl Handles for Table {
	fn put(&self, value: &(dyn Any + Send + Sync)) -> capnp::Result<u64> {
		let Some(handle) = value.downcast_ref::<Handle>() else {
			return Err(capnp::Error::failed("expected a Handle".to_owned()));
		};
		self.puts.fetch_add(1, Ordering::SeqCst);
		if let Some(frame) = self.scopes.lock().unwrap().last_mut() {
			frame.push(handle.0);
		}
		Ok(handle.0)
	}

	fn take(&self, handle: u64, expect: TypeId) -> capnp::Result<Box<dyn Any + Send + Sync>> {
		if expect != TypeId::of::<Handle>() {
			return Err(capnp::Error::failed("expected a Handle".to_owned()));
		}
		self.takes.fetch_add(1, Ordering::SeqCst);
		Ok(Box::new(Handle(handle)))
	}

	fn begin_encode(&self) {
		self.scopes.lock().unwrap().push(Vec::new());
	}

	fn commit_encode(&self) {
		self.scopes.lock().unwrap().pop();
	}

	fn rollback_encode(&self) {
		let granted = self.scopes.lock().unwrap().pop().unwrap_or_default();
		self.rollbacks.fetch_add(granted.len(), Ordering::SeqCst);
	}
}

fn sample() -> Outer {
	Outer {
		handle: Handle(1),
		inner: Inner {
			handle: Handle(2),
			value: 7,
		},
		list: vec![Handle(3), Handle(4)],
		nested: vec![vec![Handle(6)], vec![]],
		maybe: Some(Inner {
			handle: Handle(5),
			value: 9,
		}),
	}
}

#[test]
fn capabilities_thread_through_structs_options_and_lists() {
	let table = Table::default();
	let value = sample();
	let bytes = to_bytes_with(&value, &table).expect("encode");
	assert_eq!(table.puts(), 6, "every capability field must reach the context");
	let decoded: Outer = from_bytes_with(&bytes, &table).expect("decode");
	assert_eq!(decoded, value);
	assert_eq!(table.takes(), 6, "every capability field must reach the context");
	assert_eq!(table.rollbacks(), 0, "a successful encode commits its grants");
}

#[test]
fn a_failed_encode_rolls_back_granted_handles() {
	let table = Table::default();
	let value = Broken {
		handle: Handle(7),
		fails: Fails,
	};
	let error = to_bytes_with(&value, &table).expect_err("the second field fails");
	assert!(error.to_string().contains("deliberate"), "{error}");
	assert_eq!(table.puts(), 1);
	assert_eq!(table.rollbacks(), 1, "the granted handle must be withdrawn");
}

#[test]
fn a_missing_capability_is_skipped() {
	let table = Table::default();
	let value = Outer {
		maybe: None,
		..sample()
	};
	let bytes = to_bytes_with(&value, &table).expect("encode");
	assert_eq!(table.puts(), 5);
	let decoded: Outer = from_bytes_with(&bytes, &table).expect("decode");
	assert_eq!(decoded, value);
	assert_eq!(table.takes(), 5);
}

#[test]
fn a_context_free_message_rejects_capabilities() {
	let value = sample();
	let error = to_bytes(&value).expect_err("capabilities need a context");
	assert!(error.to_string().contains("capabilities"), "{error}");
}
