//! Resolves the runtime crate paths in the consuming crate.
//!
//! A protocol crate may depend on `cotter-rpc`, or on the `cotter` facade. The runtime is chosen
//! first, then the codec comes from that runtime's hidden re-export, so both sides of the
//! generated code agree on one codec crate version. The runtime crate must be a normal
//! dependency; a dev-dependency is still visible to `proc-macro-crate` and would resolve for the
//! library target too.

use std::str::FromStr;

use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::TokenStream;
use quote::quote;

// `FoundCrate::Itself` resolves to the canonical crate name. That works in integration and doc
// tests but not inside the runtime crate's own library target; no runtime crate uses `#[rpc]`
// internally.
pub fn rpc() -> TokenStream {
	let path = if let Ok(found) = crate_name("cotter") {
		facade(found)
	} else if let Ok(found) = crate_name("cotter-rpc") {
		direct(found, "cotter_rpc")
	} else {
		"::cotter_rpc".to_owned()
	};
	TokenStream::from_str(&path).expect("a resolved crate path")
}

pub fn codec_path(rpc: &TokenStream) -> TokenStream {
	quote! { #rpc::__private::cotter_codec }
}

fn name(found: FoundCrate, fallback: &str) -> String {
	match found {
		FoundCrate::Itself => fallback.to_owned(),
		FoundCrate::Name(name) => name,
	}
}

fn direct(found: FoundCrate, fallback: &str) -> String {
	format!("::{}", name(found, fallback))
}

fn facade(found: FoundCrate) -> String {
	format!("::{}::rpc", name(found, "cotter"))
}
