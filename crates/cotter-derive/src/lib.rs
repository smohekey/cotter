//! Derives for the `cotter` application face.
//!
//! `#[cotter::application(rpc = crate::Root)]` is placed on an
//! `impl Application for App` block and generates the bridge from the application type
//! to its root `#[rpc]` interface: the root client type, the structural fingerprint, root object
//! construction, and the endpoint name.
//!
//! The `rpc` path must include the module path to the trait (for example `crate::api::Root`, not
//! an imported or aliased `Root`), because the derive resolves the generated client type and
//! object extension as siblings of that path.

use convert_case::{Case, Casing};
use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
	Error, Ident, ItemFn, ItemImpl, LitStr, Path, ext::IdentExt, parse_macro_input, parse_quote,
};

/// Connects an `Application` implementation to its root `#[rpc]` trait.
///
/// ```ignore
/// #[cotter::application(rpc = crate::Root)]
/// impl Application for MyApp { ... }
/// ```
///
/// `rpc` must be a full path to the trait, including its module (for example `crate::api::Root`),
/// not an imported or aliased single name: the derive resolves the generated `RootClient` type
/// and object extension alongside that path. An optional `name = "..."` overrides the application
/// name used to derive the default local address (by default the package name).
#[proc_macro_attribute]
pub fn application(args: TokenStream, input: TokenStream) -> TokenStream {
	let mut rpc: Option<Path> = None;
	let mut name: Option<LitStr> = None;
	let parser = syn::meta::parser(|meta| {
		if meta.path.is_ident("rpc") {
			if rpc.is_some() {
				return Err(meta.error("duplicate `rpc` argument"));
			}
			rpc = Some(meta.value()?.parse()?);
			Ok(())
		} else if meta.path.is_ident("name") {
			if name.is_some() {
				return Err(meta.error("duplicate `name` argument"));
			}
			name = Some(meta.value()?.parse()?);
			Ok(())
		} else {
			Err(
				meta.error("unsupported `application` argument; expected `rpc = Root` or `name = \"...\"`"),
			)
		}
	});
	if let Err(error) = syn::parse::Parser::parse(parser, args) {
		return error.to_compile_error().into();
	}
	let Some(rpc) = rpc else {
		return Error::new(proc_macro2::Span::call_site(), "`#[application]` requires `rpc = Root`")
			.to_compile_error()
			.into();
	};

	let item = parse_macro_input!(input as ItemImpl);
	match expand(rpc, name, item) {
		Ok(tokens) => tokens.into(),
		Err(error) => error.to_compile_error().into(),
	}
}

fn expand(rpc: Path, name: Option<LitStr>, item: ItemImpl) -> syn::Result<TokenStream2> {
	let Some((trait_path, _)) = &item.trait_ else {
		return Err(Error::new_spanned(
			&item,
			"`#[application]` belongs on an `impl Application for MyApp` block",
		));
	};
	let Some(trait_last) = trait_path.segments.last() else {
		return Err(Error::new_spanned(trait_path, "expected `Application`"));
	};
	if trait_last.ident.unraw() != "Application" {
		return Err(Error::new_spanned(
			trait_path,
			"`#[application]` belongs on an `impl Application for MyApp` block",
		));
	}
	if item.unsafety.is_some() || item.modifiers.require_empty().is_err() {
		return Err(Error::new_spanned(&item, "`#[application]` supports plain trait impls only"));
	}

	if rpc.segments.len() < 2 {
		return Err(Error::new_spanned(
			&rpc,
			"`rpc` must be a full path to the root trait (for example `crate::api::Root`); an \
			 imported or aliased single name cannot resolve the generated client type alongside \
			 the trait",
		));
	}
	let Some(root_last) = rpc.segments.last() else {
		return Err(Error::new_spanned(&rpc, "the `rpc` path must name a trait"));
	};
	let root_ident = root_last.ident.unraw();
	let plain = root_ident.to_string();
	let client_ident: Ident = format_ident!("{}Client", plain);
	let object_ext_ident: Ident = format_ident!("__Cotter{}ObjectExt", plain);
	let implements_shared = format_ident!("implements_{}_shared", plain.to_case(Case::Snake));

	let mut client_path = rpc.clone();
	client_path.segments.last_mut().expect("checked above").ident = client_ident;
	let mut object_ext_path = rpc.clone();
	object_ext_path.segments.last_mut().expect("checked above").ident = object_ext_ident;

	let cotter = cotter_path();

	let name_literal = name.unwrap_or_else(|| {
		LitStr::new(
			&std::env::var("CARGO_PKG_NAME").unwrap_or_else(|_| "cotter-app".to_owned()),
			proc_macro2::Span::call_site(),
		)
	});

	let self_ty = &item.self_ty;
	let generics = &item.generics;
	let (impl_generics, _, where_clause) = generics.split_for_impl();
	let where_clause = where_clause.map(|clause| quote!(#clause));

	Ok(quote! {
		#item

		impl #impl_generics #cotter::ApplicationRpc for #self_ty #where_clause {
			type Client = #client_path;

			fn fingerprint() -> u64 {
				<#self_ty as #rpc>::interface_id()
			}

			fn new_client(proxy: #cotter::rpc::Proxy) -> Self::Client {
				proxy.into()
			}

			fn root_object(
				app: ::std::sync::Arc<Self>,
			) -> ::std::sync::Arc<#cotter::rpc::Object> {
				::std::sync::Arc::new(
					<#cotter::rpc::Object as #object_ext_path>::#implements_shared(
						#cotter::rpc::Object::new(),
						app,
					)
				)
			}

			fn name() -> &'static str {
				#name_literal
			}
		}
	})
}

/// Runs an async entry point on the process main thread using Cotter's entry runtime.
///
/// The runtime starts no scheduler workers. An application's daemon initialization can
/// therefore prepare thread-affine state before Cotter creates the daemon worker runtime.
/// When the entry future returns or panics, Cotter waits up to one second for runtime teardown
/// on a separate thread before returning the result or resuming the panic.
#[proc_macro_attribute]
pub fn main(args: TokenStream, input: TokenStream) -> TokenStream {
	let mut function = parse_macro_input!(input as ItemFn);
	if !args.is_empty() {
		return Error::new_spanned(&function.sig, "#[cotter::main] takes no arguments")
			.to_compile_error()
			.into();
	}
	let sig = &mut function.sig;
	if sig.ident != "main"
		|| sig.asyncness.is_none()
		|| !sig.inputs.is_empty()
		|| !sig.generics.params.is_empty()
	{
		return Error::new_spanned(sig, "#[cotter::main] requires an async fn main()")
			.to_compile_error()
			.into();
	}
	let async_signature = sig.clone();
	let entry_name = &async_signature.ident;
	sig.asyncness = None;
	let cotter = cotter_path();
	let body = function.block;
	function.block = Box::new(parse_quote!({
		#async_signature #body
		#cotter::__private::entry(#entry_name())
	}));
	quote!(#function).into()
}

fn cotter_path() -> Path {
	match proc_macro_crate::crate_name("cotter") {
		Ok(proc_macro_crate::FoundCrate::Itself) => parse_quote!(::cotter),
		Ok(proc_macro_crate::FoundCrate::Name(name)) => {
			let ident = Ident::new(&name, proc_macro2::Span::call_site());
			parse_quote!(::#ident)
		}
		Err(_) => parse_quote!(::cotter),
	}
}

#[cfg(test)]
mod tests {
	use super::expand;
	use syn::{ItemImpl, Path, parse_str};

	fn expand_with(rpc: &str) -> syn::Result<proc_macro2::TokenStream> {
		let rpc: Path = parse_str(rpc).expect("valid path");
		let item: ItemImpl = parse_str("impl cotter::Application for App {}").expect("impl");
		expand(rpc, None, item)
	}

	#[test]
	fn a_single_segment_rpc_path_is_rejected_with_a_clear_message() {
		let error = expand_with("Root").unwrap_err().to_string();
		assert!(error.contains("full path"), "{error}");
		assert!(error.contains("imported or aliased"), "{error}");
	}

	#[test]
	fn non_plain_application_impls_are_rejected() {
		for source in [
			"unsafe impl cotter::Application for App {}",
			"default impl cotter::Application for App {}",
			"impl !cotter::Application for App {}",
		] {
			let item = parse_str(source).expect("parse impl");
			let error = expand(syn::parse_quote!(crate::Root), None, item).unwrap_err();
			assert_eq!(error.to_string(), "`#[application]` supports plain trait impls only");
		}
	}

	#[test]
	fn a_qualified_rpc_path_expands() {
		let tokens = expand_with("crate::Root").expect("qualified path expands").to_string();
		assert!(tokens.contains("ApplicationRpc"), "{tokens}");
	}
}
