//! A local object assembled from one or more interface parts.

use std::sync::Arc;

use crate::{Fault, Part};

/// An object that answers calls for a set of interfaces.
///
/// The handle is the identifier a connection exports this object under. Phase 2 only routes local
/// calls; the wire core owns handle allocation.
pub struct Object {
	handle: u64,
	parts: Vec<Arc<dyn Part>>,
}

impl Object {
	pub fn new(handle: u64) -> Self {
		Self {
			handle,
			parts: Vec::new(),
		}
	}

	pub fn handle(&self) -> u64 {
		self.handle
	}

	/// Adds or replaces the part for its interface.
	pub fn with(self, part: Arc<dyn Part>) -> Self {
		self.with_parts([part])
	}

	/// Adds or replaces parts, keyed by interface. A repeated interface (for example from a
	/// diamond-shaped supertrait graph) keeps the last part.
	pub fn with_parts(mut self, parts: impl IntoIterator<Item = Arc<dyn Part>>) -> Self {
		for part in parts {
			let interface = part.interface();
			if let Some(existing) = self.parts.iter_mut().find(|part| part.interface() == interface) {
				*existing = part;
			} else {
				self.parts.push(part);
			}
		}
		self
	}

	pub fn interfaces(&self) -> impl Iterator<Item = u64> + '_ {
		self.parts.iter().map(|part| part.interface())
	}

	/// Whether the method opts out of cancellation. Unknown interfaces are not detached.
	pub fn detached(&self, interface: u64, method: u16) -> bool {
		self
			.parts
			.iter()
			.find(|part| part.interface() == interface)
			.is_some_and(|part| part.detached(method))
	}

	/// Dispatches one call. Returns `UnknownInterface` when no part answers the interface.
	///
	/// A connection dispatches calls in concurrent tasks. If the connection fails, those tasks are
	/// aborted; handlers can be cancelled after side effects.
	pub async fn dispatch(
		&self,
		interface: u64,
		method: u16,
		params: &[u8],
	) -> Result<Vec<u8>, Fault> {
		let Some(part) = self.parts.iter().find(|part| part.interface() == interface) else {
			return Err(Fault::unknown_interface(interface));
		};
		part.dispatch(method, params).await
	}
}
