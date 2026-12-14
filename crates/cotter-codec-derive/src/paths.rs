//! Resolves the runtime crate path in the consuming crate.
//!
//! A protocol crate may depend on `cotter-codec` directly, or on the `cotter`/`cotter-rpc`
//! runtimes, which re-export the codec under `__private`. The runtime's re-export wins so the
//! generated code and the RPC runtime always agree on one codec crate version.

use std::str::FromStr;

use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::TokenStream;

// `FoundCrate::Itself` resolves to the canonical crate name. That works in integration and doc
// tests but not inside the defining crate's library target. `cotter-rpc` is the one runtime that
// uses the derive in its own library, and its `Itself` branch below uses the direct codec
// dependency; `cotter` and `cotter-codec` do not use the derive inside their libraries.
pub fn codec() -> TokenStream {
	let path = match crate_name("cotter") {
		Ok(FoundCrate::Name(name)) => hidden(&name),
		// Inside the facade: its own integration tests can name the crate, but the library target
		// should not use generated code it does not need.
		Ok(FoundCrate::Itself) => "::cotter::__private::cotter_codec".to_owned(),
		Err(_) => match crate_name("cotter-rpc") {
			Ok(FoundCrate::Name(name)) => hidden(&name),
			// Inside `cotter-rpc`, the codec is a direct dependency and the runtime crate cannot
			// name itself from its own library target.
			Ok(FoundCrate::Itself) => "::cotter_codec".to_owned(),
			Err(_) => match crate_name("cotter-codec") {
				Ok(FoundCrate::Name(name)) => format!("::{name}"),
				Ok(FoundCrate::Itself) | Err(_) => "::cotter_codec".to_owned(),
			},
		},
	};
	TokenStream::from_str(&path).expect("a resolved crate path")
}

fn hidden(name: &str) -> String {
	format!("::{name}::__private::cotter_codec")
}
