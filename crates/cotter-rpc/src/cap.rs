//! Capability values carried in ordinary message fields.

use std::{any::TypeId, fmt, marker::PhantomData, sync::Arc};

use cotter_codec::{
	__private::capnp,
	DecodeStruct, EncodeStruct, Field, Handles, VecElement,
	fingerprint::{Fingerprinter, TAG_INTERFACE},
	union_layout::{FieldPlacement, Spec},
};

use crate::{Object, Proxy};

/// The interface a capability value stands for.
///
/// The `#[rpc]` derive implements this for every generated client type. A capability field mixes
/// this interface's identity and method count rather than its structural id, so a self-referential
/// interface (one whose method returns `Cap<SelfClient>`) does not recurse into its own fingerprint
/// and deadlock. The per-call interface id still guards the capability's shape when it is called.
pub trait CapInterface {
	/// The structural fingerprint of the interface.
	#[doc(hidden)]
	fn cap_interface_id() -> u64;
}

/// A capability value inside a message.
///
/// A local value exports its object when the message is encoded, granting the peer one reference.
/// An imported value can be called and passed around locally, but encoding it back to the peer is
/// refused with [`FaultKind::ReExportUnsupported`](crate::FaultKind::ReExportUnsupported) in this
/// version.
///
/// The value owns the reference: [`client`](Self::client) borrows a proxy, and cloning that proxy
/// does not keep the capability alive. Dropping the last value sends `Release` best effort; when
/// the write queue is saturated the release is skipped and the peer keeps the object until the
/// connection closes.
pub struct Cap<T> {
	inner: CapInner,
	_marker: PhantomData<fn() -> T>,
}

/// The non-generic part of a capability value, which is what the connection tables see.
#[derive(Clone)]
pub(crate) enum CapInner {
	Local(Arc<Object>),
	Remote(Arc<RemoteCap>),
}

impl fmt::Debug for CapInner {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Local(object) => formatter.debug_tuple("Local").field(&Arc::as_ptr(object)).finish(),
			Self::Remote(remote) => formatter.debug_tuple("Remote").field(remote).finish(),
		}
	}
}

/// An imported capability: a client for the peer's object plus the reference it holds on it.
pub(crate) struct RemoteCap {
	proxy: Proxy,
	release: Option<Arc<dyn ReleaseOnDrop>>,
}

impl RemoteCap {
	pub(crate) fn new(proxy: Proxy, release: Option<Arc<dyn ReleaseOnDrop>>) -> Self {
		Self {
			proxy,
			release,
		}
	}

	pub(crate) fn proxy(&self) -> &Proxy {
		&self.proxy
	}
}

impl fmt::Debug for RemoteCap {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.debug_tuple("RemoteCap").field(&self.proxy).finish()
	}
}

impl Drop for RemoteCap {
	fn drop(&mut self) {
		if let Some(release) = self.release.take() {
			release.release();
		}
	}
}

/// Releases the peer's reference when the last value referring to an imported capability drops.
pub(crate) trait ReleaseOnDrop: Send + Sync {
	fn release(&self);
}

impl<T> Cap<T> {
	/// Wraps a local object; encoding exports it.
	pub fn local(object: Arc<Object>) -> Self {
		Self {
			inner: CapInner::Local(object),
			_marker: PhantomData,
		}
	}

	/// The client for a remote capability, or `None` for a local one.
	pub fn client(&self) -> Option<&Proxy> {
		match &self.inner {
			CapInner::Remote(remote) => Some(remote.proxy()),
			CapInner::Local(_) => None,
		}
	}

	pub(crate) fn from_inner(inner: CapInner) -> Self {
		Self {
			inner,
			_marker: PhantomData,
		}
	}
}

impl<T> Clone for Cap<T> {
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
			_marker: PhantomData,
		}
	}
}

impl<T> fmt::Debug for Cap<T> {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match &self.inner {
			CapInner::Local(_) => formatter.write_str("Cap::local"),
			CapInner::Remote(remote) => formatter.debug_tuple("Cap::remote").field(remote).finish(),
		}
	}
}

impl<T: CapInterface + 'static> Field for Cap<T> {
	const SPEC: Spec = Spec::Data(6);

	fn encode(
		&self,
		builder: &mut EncodeStruct<'_>,
		placement: &FieldPlacement,
	) -> cotter_codec::Result<()> {
		let handle = builder.handles().put(&self.inner)?;
		builder.set_data_field::<u64>(placement.as_offset()? as usize, handle);
		Ok(())
	}

	fn decode(reader: &DecodeStruct<'_>, placement: &FieldPlacement) -> cotter_codec::Result<Self> {
		let raw = reader.get_data_field::<u64>(placement.as_offset()? as usize);
		let value = reader.handles().take(raw, TypeId::of::<CapInner>())?;
		let inner = value.downcast::<CapInner>().map_err(|_| {
			cotter_codec::Error::failed("capability handle has the wrong type".to_owned())
		})?;
		Ok(Self::from_inner(*inner))
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_INTERFACE);
		state.mix(T::cap_interface_id());
	}
}

impl<T: CapInterface + 'static> VecElement for Cap<T> {
	fn encode_vec(
		values: &[Self],
		pointer: capnp::private::layout::PointerBuilder<'_>,
		handles: &dyn Handles,
	) -> cotter_codec::Result<()> {
		let mut list: capnp::primitive_list::Builder<'_, u64> =
			capnp::traits::FromPointerBuilder::init_pointer(pointer, values.len() as u32);
		for (index, value) in values.iter().enumerate() {
			list.set(index as u32, handles.put(&value.inner)?);
		}
		Ok(())
	}

	fn decode_vec(
		pointer: &capnp::private::layout::PointerReader<'_>,
		handles: &dyn Handles,
	) -> cotter_codec::Result<Vec<Self>> {
		let list: capnp::primitive_list::Reader<'_, u64> =
			capnp::traits::FromPointerReader::get_from_pointer(pointer, None)?;
		let mut values = Vec::with_capacity(list.len() as usize);
		for index in 0..list.len() {
			let raw = list.get(index);
			let value = handles.take(raw, TypeId::of::<CapInner>())?;
			let inner = value.downcast::<CapInner>().map_err(|_| {
				cotter_codec::Error::failed("capability handle has the wrong type".to_owned())
			})?;
			values.push(Self::from_inner(*inner));
		}
		Ok(values)
	}

	fn fingerprint(state: &mut Fingerprinter) {
		state.mix(TAG_INTERFACE);
		state.mix(T::cap_interface_id());
	}
}
