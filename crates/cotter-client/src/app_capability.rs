use std::future::Future;

use capnp::{Error, capability::FromClientHook};
use cotter_proto::cotter_capnp::backplane;

/// Recovers the application's root capability in its own generated type.
///
/// The wire carries that capability untyped, because cotter must not know the application's
/// protocol. This trait is the single place cotter casts it, so application code never writes a
/// cast of its own and the generated types stay unparameterised.
pub trait AppCapability {
	/// Calls `backplane.app()` and casts the result to `T`.
	///
	/// The cast always succeeds; calling a method the far side does not implement fails at that
	/// call, not here.
	fn app<T: FromClientHook>(&self) -> impl Future<Output = Result<T, Error>>;
}

impl AppCapability for backplane::Client {
	async fn app<T: FromClientHook>(&self) -> Result<T, Error> {
		let response = self.app_request().send().promise.await?;
		response.get()?.get_capability().get_as_capability()
	}
}
