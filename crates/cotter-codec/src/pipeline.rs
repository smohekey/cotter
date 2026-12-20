//! Internal pipeline views and promised-answer path operations.
//!
//! `#[derive(Codec)]` generates a typed `Pipeline` view for every wire type and a
//! `PromisePath` resolver used by the RPC server to find a capability inside a returned
//! value. The API is plumbing for generated code, not a stable extension point.

use std::{
	any::Any,
	fmt,
	marker::PhantomData,
	ops::Deref,
	sync::{Arc, OnceLock},
};

/// What a promised-answer path step selects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, cotter_codec_derive::Codec)]
pub enum PromisedOpKind {
	/// Select a struct field or a named/tuple variant field.
	Field,
	/// Select an enum variant.
	Variant,
	/// Select a list element.
	Index,
}

/// One step through a returned value towards a capability.
#[derive(Clone, Copy, Debug, PartialEq, Eq, cotter_codec_derive::Codec)]
pub struct PromisedOp {
	pub kind: PromisedOpKind,
	pub value: u64,
}

impl PromisedOp {
	pub const fn field(value: u32) -> Self {
		Self {
			kind: PromisedOpKind::Field,
			value: value as u64,
		}
	}

	pub const fn variant(value: u32) -> Self {
		Self {
			kind: PromisedOpKind::Variant,
			value: value as u64,
		}
	}

	pub const fn index(value: u64) -> Self {
		Self {
			kind: PromisedOpKind::Index,
			value,
		}
	}
}

/// Why a promised-answer path cannot be resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromisePathError {
	InvalidPath,
	IndexOutOfBounds,
	MissingValue,
	NotCapability,
}

impl fmt::Display for PromisePathError {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str(match self {
			Self::InvalidPath => "invalid promised-answer path",
			Self::IndexOutOfBounds => "promised-answer list index is out of bounds",
			Self::MissingValue => "promised-answer path is absent",
			Self::NotCapability => "promised-answer path does not name a capability",
		})
	}
}

impl std::error::Error for PromisePathError {}

/// A client-side builder for a path relative to a pending call result.
#[derive(Clone)]
pub struct PipelineContext {
	inner: Arc<dyn Any + Send + Sync>,
	path: Vec<PromisedOp>,
}

impl PipelineContext {
	pub fn new(inner: Arc<dyn Any + Send + Sync>) -> Self {
		Self {
			inner,
			path: Vec::new(),
		}
	}

	pub fn with_op(&self, op: PromisedOp) -> Self {
		let mut path = self.path.clone();
		path.push(op);
		Self {
			inner: self.inner.clone(),
			path,
		}
	}

	pub fn path(&self) -> &[PromisedOp] {
		&self.path
	}

	pub fn downcast<T: Any + Send + Sync>(&self) -> Option<&T> {
		self.inner.downcast_ref::<T>()
	}
}

/// A zero-sized view for fields that cannot name a capability path.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoPipeline;

/// Builds the typed pipeline view of a value that may contain capabilities.
pub trait Pipeline: Sized + 'static {
	type View;

	fn pipeline(context: &PipelineContext) -> Self::View;
}

/// Resolves a promised-answer path inside a server-side result value.
pub trait PromisePath: Sized + 'static {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError>;
}

/// A promise view of a list; `.at(index)` selects a promising element path.
pub struct PromisedList<T> {
	context: PipelineContext,
	_marker: PhantomData<fn() -> T>,
}

impl<T: Pipeline> PromisedList<T> {
	pub fn at(&self, index: u64) -> T::View {
		T::pipeline(&self.context.with_op(PromisedOp::index(index)))
	}
}

macro_rules! no_pipeline {
	($($ty:ty),* $(,)?) => {
		$(
			impl Pipeline for $ty {
				type View = NoPipeline;

				fn pipeline(_context: &PipelineContext) -> Self::View {
					NoPipeline
				}
			}

			impl PromisePath for $ty {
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
		)*
	};
}

no_pipeline!((), bool, u8, u16, u32, u64, i8, i16, i32, i64, f32, f64, String);

impl<T: Pipeline> Pipeline for Vec<T> {
	type View = PromisedList<T>;

	fn pipeline(context: &PipelineContext) -> Self::View {
		PromisedList {
			context: context.clone(),
			_marker: PhantomData,
		}
	}
}

impl<T: PromisePath> PromisePath for Vec<T> {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		let Some((first, rest)) = path.split_first() else {
			return Ok(None);
		};
		if first.kind != PromisedOpKind::Index {
			return Err(PromisePathError::InvalidPath);
		}
		let index = usize::try_from(first.value).map_err(|_| PromisePathError::IndexOutOfBounds)?;
		let value = self.get(index).ok_or(PromisePathError::IndexOutOfBounds)?;
		value.resolve_promise(rest)
	}
}

impl<T: Pipeline> Pipeline for Option<T> {
	type View = Option<T::View>;

	fn pipeline(context: &PipelineContext) -> Self::View {
		Some(T::pipeline(&context.with_op(PromisedOp::variant(1))))
	}
}

impl<T: PromisePath> PromisePath for Option<T> {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		let Some((first, rest)) = path.split_first() else {
			return Ok(None);
		};
		if first.kind != PromisedOpKind::Variant || first.value != 1 {
			return Err(PromisePathError::InvalidPath);
		}
		let Some(value) = self.as_ref() else {
			return Err(PromisePathError::MissingValue);
		};
		value.resolve_promise(rest)
	}
}

/// A lazily built pipeline view for a boxed value.
///
/// The laziness breaks recursion for recursive wire types such as linked lists.
pub struct BoxPipeline<T: Pipeline> {
	context: PipelineContext,
	view: OnceLock<Box<T::View>>,
	_marker: PhantomData<fn() -> T>,
}

impl<T: Pipeline> Deref for BoxPipeline<T> {
	type Target = T::View;

	fn deref(&self) -> &Self::Target {
		self.view.get_or_init(|| Box::new(T::pipeline(&self.context))).as_ref()
	}
}

impl<T: Pipeline> Pipeline for Box<T> {
	type View = BoxPipeline<T>;

	fn pipeline(context: &PipelineContext) -> Self::View {
		BoxPipeline {
			context: context.clone(),
			view: OnceLock::new(),
			_marker: PhantomData,
		}
	}
}

impl<T: PromisePath> PromisePath for Box<T> {
	fn resolve_promise(
		&self,
		path: &[PromisedOp],
	) -> Result<Option<Box<dyn Any + Send + Sync>>, PromisePathError> {
		(**self).resolve_promise(path)
	}
}
