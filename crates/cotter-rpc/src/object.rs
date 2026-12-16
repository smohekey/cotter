//! A local object assembled from one or more interface parts.

use std::sync::Arc;

use crate::{Fault, Handles, Part, Reply};

/// An object that answers calls for a set of interfaces.
///
/// A connection owns the handle it exports this object under; local calls need none.
#[derive(Default)]
pub struct Object {
	parts: Vec<Arc<dyn Part>>,
}

impl Object {
	pub fn new() -> Self {
		Self::default()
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
	/// aborted; handlers can be cancelled after side effects. `handles` is the capability context
	/// the part uses to decode parameters and encode results.
	pub async fn dispatch(
		&self,
		interface: u64,
		method: u16,
		params: &[u8],
		handles: &dyn Handles,
	) -> Result<Reply, Fault> {
		let Some(part) = self.parts.iter().find(|part| part.interface() == interface) else {
			return Err(Fault::unknown_interface(interface));
		};
		part.dispatch(method, params, handles).await
	}
}
