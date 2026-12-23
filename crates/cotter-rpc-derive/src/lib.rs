//! Derives for `cotter-rpc`.
//!
//! `#[rpc]` rewrites a trait into one whose methods return `Send` futures, then generates the
//! params/results wire structs, the client proxy impl, the object-safe dispatch part, the object
//! builder, and the structural interface fingerprint.
//!
//! Generated paths are resolved from the consuming manifest. `cotter` or `cotter-rpc` must be a
//! normal dependency; if either appears only under `[dev-dependencies]`, it still wins resolution
//! for the library target and will be missing there.

use std::collections::BTreeSet;

mod paths;

use convert_case::{Case, Casing};
use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{
	Attribute, Error, FnArg, GenericArgument, Ident, ItemTrait, LitInt, LitStr, Pat, Path,
	ReceiverKind, Result, ReturnType, Safety, Token, TraitItem, TraitItemFn, Type, TypeParamBound,
	ext::IdentExt, parse_macro_input, parse_quote,
};

/// Derives `cotter_rpc::Error` for an application error enum.
///
/// Exactly one variant is marked `#[cotter(protocol)]` and carries a `Fault`; every other variant
/// is an application error whose payload is encoded with the codec. Variant ordinals are
/// declaration order.
///
/// The enum also implements [`std::fmt::Display`] and [`std::error::Error`]. Application
/// variants use the enum's `Debug` formatting. The protocol variant displays its `Fault`
/// and exposes it as the error source. Derive or implement `Debug` on the enum, or add
/// `#[cotter(no_std_error)]` to omit both standard trait implementations.
#[proc_macro_derive(Error, attributes(cotter))]
pub fn derive_error(input: TokenStream) -> TokenStream {
	let input = parse_macro_input!(input as syn::DeriveInput);
	match expand_error(input) {
		Ok(tokens) => tokens.into(),
		Err(error) => error.to_compile_error().into(),
	}
}

/// Marks a trait as an RPC interface.
///
/// The wire identity defaults to the trait's crate-qualified Rust path. To keep an existing daemon
/// compatible across a move or rename, pin the original path, for example
/// `#[rpc(wire_id = "example_app::service::Service")]`. Use the original `module_path!()` value
/// followed by `::` and the original trait name without an `r#` prefix. Pin the original identities
/// of renamed or moved traits used as capability types, too. Method ordinals and payload schemas
/// must still agree.
///
/// Methods must be `async fn(&self, ...) -> Result<T, E>` where `E: cotter::rpc::Error`. Method
/// ordinals default to declaration order and may be pinned with `#[cotter(ordinal = N)]`.
/// `#[cotter(detached)]` opts a handler out of per-call cancellation. `#[cotter(stream)]` marks a
/// method that returns `Result<Stream<T, E>, E>`; it cannot be combined with
/// `#[cotter(detached)]`.
///
/// Supertraits must be other `#[rpc]` traits, or the markers `Send`, `Sync`, and `Unpin`; other
/// supertraits are not supported because the macro cannot distinguish them from RPC interfaces.
/// `#[cfg]` is not supported on the trait or its methods.
#[proc_macro_attribute]
pub fn rpc(args: TokenStream, input: TokenStream) -> TokenStream {
	let item = parse_macro_input!(input as ItemTrait);
	match parse_wire_id(args.into()).and_then(|wire_id| expand(item, wire_id)) {
		Ok(tokens) => tokens.into(),
		Err(error) => error.to_compile_error().into(),
	}
}

fn parse_wire_id(args: TokenStream2) -> Result<Option<LitStr>> {
	let mut wire_id = None;
	let parser = syn::meta::parser(|meta| {
		if !meta.path.is_ident("wire_id") {
			return Err(meta.error("unsupported `rpc` argument; expected `wire_id = \"...\"`"));
		}
		if wire_id.is_some() {
			return Err(meta.error("duplicate `wire_id` argument"));
		}
		let value: LitStr = meta.value()?.parse()?;
		if value.value().is_empty() {
			return Err(Error::new_spanned(value, "`wire_id` must be a nonempty string"));
		}
		wire_id = Some(value);
		Ok(())
	});
	syn::parse::Parser::parse2(parser, args)?;
	Ok(wire_id)
}

struct RpcMethod {
	ident: Ident,
	ordinal: u16,
	detached: bool,
	attrs: Vec<Attribute>,
	signature: syn::Signature,
	args: Vec<(Ident, Type)>,
	return_type: Type,
	value: Type,
	error: Type,
	stream_item: Option<Type>,
	pinned: bool,
}

fn expand(item: ItemTrait, wire_id: Option<LitStr>) -> Result<TokenStream2> {
	let rpc = paths::rpc();
	let codec = paths::codec_path(&rpc);
	if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
		return Err(Error::new_spanned(
			&item.generics,
			"RPC traits cannot be generic: the interface fingerprint is fixed",
		));
	}
	if item.modifiers.auto_token.is_some() || item.unsafety.is_some() {
		return Err(Error::new_spanned(&item.ident, "RPC traits cannot be auto or unsafe traits"));
	}
	reject_cfg(&item.attrs)?;

	let mut methods = Vec::new();
	let mut saw_ordinal = false;
	let mut saw_unpinned = false;
	for method in item.items.iter() {
		match method {
			TraitItem::Fn(function) => {
				let parsed = parse_method(function)?;
				if parsed.pinned {
					saw_ordinal = true;
				} else {
					saw_unpinned = true;
				}
				methods.push(parsed);
			}
			TraitItem::Const(constant) => {
				return Err(Error::new_spanned(constant, "RPC traits cannot declare associated constants"));
			}
			TraitItem::Type(ty) => {
				return Err(Error::new_spanned(ty, "RPC traits cannot declare associated types"));
			}
			TraitItem::Macro(item) => {
				return Err(Error::new_spanned(item, "RPC traits cannot declare macros"));
			}
			_ => {
				return Err(Error::new_spanned(method, "unsupported trait item"));
			}
		}
	}
	if saw_ordinal && saw_unpinned {
		return Err(Error::new_spanned(
			&item.ident,
			"method ordinals are all-or-none: pin every method with `#[cotter(ordinal = N)]` or none",
		));
	}
	if !saw_ordinal {
		for (position, method) in methods.iter_mut().enumerate() {
			method.ordinal = position as u16;
		}
	}
	let mut seen = BTreeSet::new();
	for method in &methods {
		if !seen.insert(method.ordinal) {
			return Err(Error::new_spanned(&method.ident, "duplicate method ordinal"));
		}
	}
	for expected in 0..methods.len() as u16 {
		if !seen.contains(&expected) {
			return Err(Error::new_spanned(
				&item.ident,
				"method ordinals must be sequential with no holes, starting at 0",
			));
		}
	}

	let ident = &item.ident;
	let plain_ident = ident.unraw();
	let snake = snake_case(ident);
	let client_alias = format_ident!("{}Client", plain_ident);

	let mut wire_structs = Vec::new();
	let mut proxy_methods = Vec::new();
	let mut client_methods = Vec::new();
	let mut dispatch_arms = Vec::new();
	let mut method_metadata = Vec::new();
	let mut interface_entries = Vec::new();
	let mut error_types: Vec<Type> = Vec::new();
	let mut seen_errors = BTreeSet::new();
	let mut detached_ordinals = Vec::new();

	for method in methods.iter() {
		let method_ident = &method.ident;
		let attrs = &method.attrs;
		let method_upper = method_ident.unraw().to_string().to_uppercase();
		let ordinal = method.ordinal;
		let detached = method.detached;
		if method.detached {
			detached_ordinals.push(ordinal);
		}
		let args = &method.args;
		let arg_idents: Vec<&Ident> = args.iter().map(|(ident, _)| ident).collect();
		let arg_types: Vec<&Type> = args.iter().map(|(_, ty)| ty).collect();
		let value = &method.value;
		let error = &method.error;
		let stream_item = method.stream_item.as_ref();

		let params_ident = format_ident!("Cotter{}{}Params", plain_ident, pascal(method_ident));
		let results_ident = format_ident!("Cotter{}{}Results", plain_ident, pascal(method_ident));

		wire_structs.push(quote! {
			#[doc(hidden)]
			#[derive(#codec::Codec)]
			struct #params_ident {
				#(#arg_idents: #arg_types),*
			}
		});
		if stream_item.is_none() {
			if is_unit(value) {
				wire_structs.push(quote! {
					#[doc(hidden)]
					#[derive(#codec::Codec)]
					struct #results_ident {}
				});
			} else {
				wire_structs.push(quote! {
					#[doc(hidden)]
					#[derive(#codec::Codec)]
					struct #results_ident {
						value: #value,
					}
				});
			}
		}

		let params_value = quote! { #params_ident { #(#arg_idents),* } };
		let proxy_signature = &method.signature;
		if let Some(item) = stream_item {
			proxy_methods.push(quote! {
				#proxy_signature {
					<#client_alias as ::core::convert::From<#rpc::Proxy>>::from(::core::clone::Clone::clone(self))
						.#method_ident(#(#arg_idents),*)
						.await
				}
			});
			let mut client_signature = method.signature.clone();
			client_signature.asyncness = None;
			let return_type = &method.return_type;
			client_signature.output = parse_quote!(
				-> impl ::core::future::Future<Output = #return_type> + ::core::marker::Send + use<>
			);
			client_methods.push(quote! {
				#(#attrs)* pub #client_signature {
					let params = #params_value;
					let proxy = ::core::clone::Clone::clone(&self.0);
					async move {
						proxy.stream::<#item, #error>(
							<#rpc::Proxy as #ident>::interface_id(),
							#ordinal,
							::std::boxed::Box::new(move |handles: &dyn #codec::Handles| {
								#codec::to_bytes_with(&params, handles)
							}),
						).await
					}
				}
			});
			dispatch_arms.push(quote! {
				#ordinal => {
					let params: #params_ident = #codec::from_bytes_with(params, handles)
						.map_err(|error| #rpc::Fault::decode_error(error.to_string()))?;
					handles.handoff_imports();
					match <T as #ident>::#method_ident(&*self.inner, #(params.#arg_idents),*).await {
						::std::result::Result::Ok(stream) => {
							stream.into_reply().map(#rpc::Reply::Stream)
						}
						::std::result::Result::Err(error) => {
							::std::result::Result::Err(#rpc::encode_error(error))
						}
					}
				}
			});
		} else {
			proxy_methods.push(quote! {
				#proxy_signature {
					<#client_alias as ::core::convert::From<#rpc::Proxy>>::from(::core::clone::Clone::clone(self))
						.#method_ident(#(#arg_idents),*)
						.await
				}
			});
			let mut client_signature = method.signature.clone();
			client_signature.asyncness = None;
			client_signature.output = parse_quote!(-> #rpc::RemoteFuture<#value, #error>);
			let client_result = if is_unit(value) {
				quote! { ::std::result::Result::Ok(()) }
			} else {
				quote! { ::std::result::Result::Ok(results.value) }
			};
			client_methods.push(quote! {
				#(#attrs)* pub #client_signature {
					let params = #params_value;
					self.0.call_future(
						<#rpc::Proxy as #ident>::interface_id(),
						#ordinal,
						#detached,
						::std::boxed::Box::new(move |handles: &dyn #codec::Handles| {
							#codec::to_bytes_with(&params, handles)
						}),
						::std::boxed::Box::new(move |reply: #rpc::CallReply| {
							let results: #results_ident = #codec::from_bytes_with::<#results_ident>(
								reply.bytes(),
								reply.handles(),
							)
							.map_err(|error| #rpc::decode_error::<#error>(
								#rpc::Fault::decode_error(error.to_string())
							))?;
							#client_result
						}),
					)
				}
			});
			let dispatch_ok = if is_unit(value) {
				quote! {
					let _ = value;
					let results = #results_ident {};
					#codec::to_bytes_with(&results, handles)
						.map(#rpc::Reply::Value)
						.map_err(|error| #rpc::encode_fault(handles, error))
				}
			} else {
				quote! {
					let results = #results_ident { value };
					let bytes = #codec::to_bytes_with(&results, handles)
						.map_err(|error| #rpc::encode_fault(handles, error))?;
					let value = results.value;
					::std::result::Result::Ok(#rpc::Reply::Promised(
						#rpc::PromisedReply::new(bytes, value)
					))
				}
			};
			dispatch_arms.push(quote! {
				#ordinal => {
					let params: #params_ident = #codec::from_bytes_with(params, handles)
						.map_err(|error| #rpc::Fault::decode_error(error.to_string()))?;
					handles.handoff_imports();
					match <T as #ident>::#method_ident(&*self.inner, #(params.#arg_idents),*).await {
						::std::result::Result::Ok(value) => {
							#dispatch_ok
						}
						::std::result::Result::Err(error) => {
							::std::result::Result::Err(#rpc::encode_error(error))
						}
					}
				}
			});
		}

		let method_const = format_ident!("__COTTER_METHOD_{}", method_upper);
		let detached_const = format_ident!("__COTTER_DETACHED_{}", method_upper);
		method_metadata.push(quote! {
			#[doc(hidden)]
			const #method_const: u16 = #ordinal;
			#[doc(hidden)]
			const #detached_const: bool = #detached;
		});

		interface_entries.push((
			ordinal,
			params_ident,
			results_ident,
			stream_item.cloned(),
			error.clone(),
		));

		let key = quote!(#error).to_string();
		if seen_errors.insert(key) {
			error_types.push(error.clone());
		}
	}

	sort_by_ordinal(&mut interface_entries, |entry| entry.0);
	debug_assert!(interface_entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
	let interface_walks = interface_entries.iter().map(|(ordinal, params, results, item, error)| {
		let results_fingerprint = match item {
			Some(item) => quote! {
				state.mix(#codec::__private::fingerprint::TAG_STREAM);
				<#item as #codec::__private::Field>::fingerprint(&mut state);
			},
			None => quote! {
				<#results as #codec::Codec>::fingerprint(&mut state);
			},
		};
		quote! {
			state.mix(#ordinal as u64);
			<#params as #codec::Codec>::fingerprint(&mut state);
			#results_fingerprint
			<#error as #rpc::Error>::fingerprint(&mut state);
		}
	});
	let method_count = methods.len();
	let error_bounds: Vec<_> =
		error_types.iter().map(|error| quote! { #error: #rpc::Error }).collect();

	let trait_methods = methods.iter().map(|method| {
		let attrs = &method.attrs;
		let mut signature = method.signature.clone();
		signature.asyncness = None;
		let return_type = &method.return_type;
		let output: ReturnType =
			parse_quote!(-> impl ::core::future::Future<Output = #return_type> + ::core::marker::Send);
		signature.output = output;
		quote! { #(#attrs)* #signature; }
	});
	let metadata = &method_metadata;
	let wire_identity = match wire_id {
		Some(wire_id) => quote! { #wire_id },
		None => {
			let interface_name = plain_ident.to_string();
			quote! { ::core::concat!(::core::module_path!(), "::", #interface_name) }
		}
	};
	let fingerprint_prefix = quote! {
		let mut state = #rpc::fingerprint::Fingerprinter::new();
		state.mix(#rpc::fingerprint::TAG_INTERFACE);
		state.mix_str(#wire_identity);
		state.mix(#method_count as u64);
	};
	let interface_id = quote! {
		{
			static ID: ::std::sync::OnceLock<u64> = ::std::sync::OnceLock::new();
			*ID.get_or_init(|| {
				#fingerprint_prefix
				#(#interface_walks)*
				state.finish()
			})
		}
	};

	let attrs = &item.attrs;
	let vis = &item.vis;
	let unsafety = &item.unsafety;
	let colon = &item.colon_token;
	let supertraits = &item.supertraits;
	let trait_output = quote! {
		#(#attrs)*
		#vis #unsafety trait #ident #colon #supertraits {
			#[doc(hidden)]
			fn interface_id() -> u64 #interface_id
			#(#metadata)*
			#(#trait_methods)*
		}
	};

	let part_ident = format_ident!("__Cotter{}Part", plain_ident);
	let service_ident = format_ident!("__Cotter{}Service", plain_ident);
	let register_ident = format_ident!("__Cotter{}Register", plain_ident);
	let object_ext_ident = format_ident!("__Cotter{}ObjectExt", plain_ident);
	let implements_ident = format_ident!("implements_{}", snake);
	let implements_shared_ident = format_ident!("implements_{}_shared", snake);

	let (super_parts, super_service_bounds, super_clients) = supertrait_registers(&item)?;
	let super_client_conversions = super_clients.iter().map(|super_client| {
		quote! {
			impl ::core::convert::From<&#client_alias> for #super_client {
				fn from(client: &#client_alias) -> Self {
					<Self as ::core::convert::From<#rpc::Proxy>>::from(
						::core::clone::Clone::clone(#rpc::CapClient::proxy(client)),
					)
				}
			}

			impl ::core::convert::From<#client_alias> for #super_client {
				fn from(client: #client_alias) -> Self {
					<Self as ::core::convert::From<#rpc::Proxy>>::from(
						::core::clone::Clone::clone(#rpc::CapClient::proxy(&client)),
					)
				}
			}
		}
	});

	let output = quote! {
		#trait_output

		#(#wire_structs)*

		impl #ident for #rpc::Proxy
		where
			#(#error_bounds,)*
		{
			#(#proxy_methods)*
		}

		#[doc(hidden)]
		struct #part_ident<T> {
			inner: ::std::sync::Arc<T>,
		}

		impl<T> #rpc::Part for #part_ident<T>
		where
			T: #ident + ::core::marker::Send + ::core::marker::Sync + 'static,
			#(#error_bounds,)*
		{
			fn interface(&self) -> u64 {
				<T as #ident>::interface_id()
			}

			fn detached(&self, method: u16) -> bool {
				match method {
					#(#detached_ordinals => true,)*
					_ => false,
				}
			}

			fn dispatch<'a>(
				&'a self,
				method: u16,
				params: &'a [u8],
				handles: &'a dyn #rpc::Handles,
			) -> #rpc::BoxFuture<'a, ::core::result::Result<#rpc::Reply, #rpc::Fault>> {
				::std::boxed::Box::pin(async move {
					match method {
						#(#dispatch_arms)*
						_ => ::std::result::Result::Err(
							#rpc::Fault::unknown_method(<T as #ident>::interface_id(), method)
						),
					}
				})
			}
		}

		#[doc(hidden)]
		pub trait #service_ident: #ident + ::core::marker::Send + ::core::marker::Sync + 'static {}

		impl<T> #service_ident for T
		where
			T: #ident + ::core::marker::Send + ::core::marker::Sync + 'static,
			#(#super_service_bounds,)*
			#(#error_bounds,)*
		{}

		#[doc(hidden)]
		pub trait #register_ident: ::core::marker::Send + ::core::marker::Sync + 'static {
			fn parts(self: ::std::sync::Arc<Self>) -> ::std::vec::Vec<::std::sync::Arc<dyn #rpc::Part>>;
		}

		impl<T> #register_ident for T
		where
			T: #service_ident,
		{
			fn parts(self: ::std::sync::Arc<Self>) -> ::std::vec::Vec<::std::sync::Arc<dyn #rpc::Part>> {
				let mut parts: ::std::vec::Vec<::std::sync::Arc<dyn #rpc::Part>> =
					::std::vec::Vec::new();
				#(#super_parts)*
				parts.push(::std::sync::Arc::new(#part_ident { inner: self }));
				parts
			}
		}

		#[doc(hidden)]
		pub trait #object_ext_ident {
			fn #implements_ident<T>(self, service: T) -> Self
			where
				T: #service_ident;

			fn #implements_shared_ident<T>(self, service: ::std::sync::Arc<T>) -> Self
			where
				T: #service_ident;
		}

		impl #object_ext_ident for #rpc::Object {
			fn #implements_ident<T>(self, service: T) -> Self
			where
				T: #service_ident,
			{
				self.with_parts(<T as #register_ident>::parts(::std::sync::Arc::new(service)))
			}

			fn #implements_shared_ident<T>(self, service: ::std::sync::Arc<T>) -> Self
			where
				T: #service_ident,
			{
				self.with_parts(<T as #register_ident>::parts(service))
			}
		}

		/// The client for one interface.
		#[derive(::core::clone::Clone)]
		pub struct #client_alias(#rpc::Proxy);

		impl #client_alias {
			#(#client_methods)*
		}

		impl ::core::convert::From<#rpc::Proxy> for #client_alias {
			fn from(proxy: #rpc::Proxy) -> Self {
				Self(proxy)
			}
		}

		#(#super_client_conversions)*

		impl #rpc::CapClient for #client_alias {
			fn from_proxy(proxy: #rpc::Proxy) -> Self {
				Self(proxy)
			}

			fn proxy(&self) -> &#rpc::Proxy {
				&self.0
			}
		}

		impl ::core::ops::Deref for #client_alias {
			type Target = #rpc::Proxy;

			fn deref(&self) -> &Self::Target {
				&self.0
			}
		}

		impl #rpc::CapInterface for #client_alias {
			fn cap_interface_id() -> u64 {
				// A capability field mixes the identity and method count to avoid recursing into
				// its own fingerprint when an interface returns a capability of itself.
				static ID: ::std::sync::OnceLock<u64> = ::std::sync::OnceLock::new();
				*ID.get_or_init(|| {
					#fingerprint_prefix
					state.finish()
				})
			}
		}
	};

	Ok(output)
}

fn sort_by_ordinal<T>(entries: &mut [T], ordinal: impl Fn(&T) -> u16) {
	entries.sort_by_key(|entry| ordinal(entry));
}

fn reject_cfg(attrs: &[Attribute]) -> Result<()> {
	for attribute in attrs {
		if attribute.path().is_ident("cfg") || attribute.path().is_ident("cfg_attr") {
			return Err(Error::new_spanned(
				attribute,
				"`#[cfg]` is not supported on RPC traits or methods: cfg the module or the use site",
			));
		}
	}
	Ok(())
}

fn parse_method(function: &TraitItemFn) -> Result<RpcMethod> {
	reject_cfg(&function.attrs)?;
	if function.default.is_some() {
		return Err(Error::new_spanned(
			function,
			"RPC methods are declarations; implement them on the service",
		));
	}
	if function.sig.asyncness.is_none() {
		return Err(Error::new_spanned(&function.sig, "RPC methods must be `async fn`"));
	}
	if !function.sig.generics.params.is_empty() || function.sig.generics.where_clause.is_some() {
		return Err(Error::new_spanned(&function.sig.generics, "RPC methods cannot be generic"));
	}
	if function.sig.constness.is_some()
		|| !matches!(function.sig.safety, Safety::Default)
		|| function.sig.abi.is_some()
		|| function.sig.variadic.is_some()
	{
		return Err(Error::new_spanned(
			&function.sig,
			"RPC methods must be plain `async fn(&self, ...)`",
		));
	}

	let mut inputs = function.sig.inputs.iter();
	let Some(FnArg::Receiver(receiver)) = inputs.next() else {
		return Err(Error::new_spanned(
			&function.sig,
			"RPC methods take `&self` as their first parameter",
		));
	};
	if !matches!(receiver.kind, ReceiverKind::Reference(_, _, None)) {
		return Err(Error::new_spanned(
			receiver,
			"RPC methods take `&self`, not an owned or mutable receiver",
		));
	}

	let mut args = Vec::new();
	for arg in inputs {
		let FnArg::Typed(pat_type) = arg else {
			return Err(Error::new_spanned(arg, "unexpected receiver"));
		};
		let Pat::Ident(pattern) = &*pat_type.pat else {
			return Err(Error::new_spanned(&pat_type.pat, "RPC parameters must be plain identifiers"));
		};
		args.push((pattern.ident.clone(), (*pat_type.ty).clone()));
	}

	let ReturnType::Type(_, return_type) = &function.sig.output else {
		return Err(Error::new_spanned(&function.sig.output, "RPC methods must return `Result<T, E>`"));
	};
	let (value, error) = parse_result(return_type)?;

	let mut ordinal = None;
	let mut detached = false;
	let mut detached_attr = None;
	let mut stream_attr = None;
	let mut attrs = Vec::new();
	for attribute in &function.attrs {
		if attribute.path().is_ident("stream") {
			return Err(Error::new_spanned(attribute, "use `#[cotter(stream)]` instead of `#[stream]`"));
		}
		if attribute.path().is_ident("detached") {
			return Err(Error::new_spanned(
				attribute,
				"use `#[cotter(detached)]` instead of `#[detached]`",
			));
		}
		if attribute.path().is_ident("cotter") {
			attribute.parse_nested_meta(|meta| {
				if meta.path.is_ident("ordinal") {
					if ordinal.is_some() {
						return Err(meta.error("duplicate `ordinal` method attribute"));
					}
					let value: LitInt = meta.value()?.parse()?;
					ordinal = Some(value.base10_parse::<u16>()?);
					Ok(())
				} else if meta.path.is_ident("detached") {
					if !meta.input.is_empty() && !meta.input.peek(Token![,]) {
						return Err(meta.error("`detached` takes no arguments"));
					}
					if detached {
						return Err(meta.error("duplicate `detached` method attribute"));
					}
					detached = true;
					detached_attr = Some(attribute.clone());
					Ok(())
				} else if meta.path.is_ident("stream") {
					if !meta.input.is_empty() && !meta.input.peek(Token![,]) {
						return Err(meta.error("`stream` takes no arguments"));
					}
					if stream_attr.is_some() {
						return Err(meta.error("duplicate `stream` method attribute"));
					}
					stream_attr = Some(attribute.clone());
					Ok(())
				} else {
					Err(meta.error("unsupported `cotter` attribute on an RPC method"))
				}
			})?;
			continue;
		}
		attrs.push(attribute.clone());
	}
	if detached {
		if let Some(attribute) = &stream_attr {
			let attribute = detached_attr.as_ref().unwrap_or(attribute);
			return Err(Error::new_spanned(
				attribute,
				"`#[cotter(stream)]` methods cannot also be `#[cotter(detached)]`",
			));
		}
	}
	let stream_item = match &stream_attr {
		Some(_) => Some(parse_stream_item(&value, &error)?),
		None => None,
	};

	let pinned = ordinal.is_some();
	let ordinal = ordinal.unwrap_or(0);
	Ok(RpcMethod {
		ident: function.sig.ident.clone(),
		ordinal,
		detached,
		attrs,
		signature: function.sig.clone(),
		args,
		return_type: (**return_type).clone(),
		value,
		error,
		stream_item,
		pinned,
	})
}

fn parse_stream_item(value: &Type, method_error: &Type) -> Result<Type> {
	let Type::Path(path) = value else {
		return Err(Error::new_spanned(
			value,
			"a `#[cotter(stream)]` method must return `Result<Stream<T, E>, E>`",
		));
	};
	let Some(segment) = path.path.segments.last() else {
		return Err(Error::new_spanned(
			value,
			"a `#[cotter(stream)]` method must return `Result<Stream<T, E>, E>`",
		));
	};
	if segment.ident != "Stream" {
		return Err(Error::new_spanned(
			value,
			"a `#[cotter(stream)]` method must return `Result<Stream<T, E>, E>`",
		));
	}
	let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments else {
		return Err(Error::new_spanned(value, "`Stream` needs two type arguments"));
	};
	let mut arguments = arguments.args.iter();
	let (Some(GenericArgument::Type(item)), Some(GenericArgument::Type(stream_error))) =
		(arguments.next(), arguments.next())
	else {
		return Err(Error::new_spanned(value, "`Stream` needs two type arguments"));
	};
	if arguments.next().is_some() {
		return Err(Error::new_spanned(value, "`Stream` needs two type arguments"));
	}
	if quote!(#stream_error).to_string() != quote!(#method_error).to_string() {
		return Err(Error::new_spanned(
			value,
			"the stream error type must match the method error type: `Result<Stream<T, E>, E>`",
		));
	}
	Ok(item.clone())
}

fn parse_result(ty: &Type) -> Result<(Type, Type)> {
	let Type::Path(path) = ty else {
		return Err(Error::new_spanned(ty, "RPC methods must return `Result<T, E>`"));
	};
	let Some(segment) = path.path.segments.last() else {
		return Err(Error::new_spanned(ty, "RPC methods must return `Result<T, E>`"));
	};
	if segment.ident != "Result" {
		return Err(Error::new_spanned(ty, "RPC methods must return `Result<T, E>`"));
	}
	let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments else {
		return Err(Error::new_spanned(ty, "`Result` needs two type arguments"));
	};
	let mut types = arguments.args.iter().filter_map(|argument| match argument {
		GenericArgument::Type(ty) => Some(ty.clone()),
		_ => None,
	});
	let (Some(value), Some(error)) = (types.next(), types.next()) else {
		return Err(Error::new_spanned(ty, "`Result` needs two type arguments"));
	};
	if types.next().is_some() {
		return Err(Error::new_spanned(ty, "`Result` needs two type arguments"));
	}
	Ok((value, error))
}

fn is_unit(ty: &Type) -> bool {
	matches!(ty, Type::Tuple(tuple) if tuple.elems.is_empty())
}

fn pascal(ident: &Ident) -> String {
	ident.unraw().to_string().to_case(Case::Pascal)
}

fn snake_case(ident: &Ident) -> String {
	ident.unraw().to_string().to_case(Case::Snake)
}

/// Adds the parts of every RPC supertrait, ignoring marker supertraits such as `Send`.
///
/// Returns the registration calls and the service-marker bounds the blanket service impl needs so
/// a supertrait's error bounds do not have to be repeated here.
fn supertrait_registers(
	item: &ItemTrait,
) -> Result<(Vec<TokenStream2>, Vec<TokenStream2>, Vec<Path>)> {
	let mut registers = Vec::new();
	let mut bounds = Vec::new();
	let mut clients = Vec::new();
	for bound in &item.supertraits {
		let TypeParamBound::Trait(bound) = bound else {
			continue;
		};
		let Some(last) = bound.path.segments.last() else {
			continue;
		};
		if matches!(last.ident.to_string().as_str(), "Send" | "Sync" | "Unpin") {
			continue;
		}
		if !matches!(last.arguments, syn::PathArguments::None) {
			return Err(Error::new_spanned(
				&bound.path,
				"supertraits of an RPC trait cannot take generic arguments",
			));
		}
		let mut register: Path = bound.path.clone();
		if let Some(last) = register.segments.last_mut() {
			last.ident = format_ident!("__Cotter{}Register", last.ident.unraw());
		}
		let mut service: Path = bound.path.clone();
		if let Some(last) = service.segments.last_mut() {
			last.ident = format_ident!("__Cotter{}Service", last.ident.unraw());
		}
		let mut client: Path = bound.path.clone();
		if let Some(last) = client.segments.last_mut() {
			last.ident = format_ident!("{}Client", last.ident.unraw());
		}
		registers.push(quote! {
			parts.extend(<T as #register>::parts(self.clone()));
		});
		bounds.push(quote! { T: #service });
		clients.push(client);
	}
	Ok((registers, bounds, clients))
}

enum ErrorShape {
	Unit,
	Single(Box<Type>),
	Named(Vec<(Ident, Type)>),
}

fn expand_error(input: syn::DeriveInput) -> Result<TokenStream2> {
	let rpc = paths::rpc();
	let codec = paths::codec_path(&rpc);
	if !input.generics.params.is_empty() {
		return Err(Error::new_spanned(
			&input.generics,
			"error enums cannot be generic: the payload is part of the protocol",
		));
	}
	let syn::Data::Enum(data) = &input.data else {
		return Err(Error::new_spanned(&input, "`#[derive(Error)]` applies to enums"));
	};

	let mut no_std_error = false;
	for attribute in input.attrs.iter().filter(|attr| attr.path().is_ident("cotter")) {
		let options = attribute
			.parse_args_with(syn::punctuated::Punctuated::<syn::Meta, Token![,]>::parse_terminated)?;
		for option in options.into_iter().filter(|option| option.path().is_ident("no_std_error")) {
			if !matches!(option, syn::Meta::Path(_)) {
				return Err(Error::new_spanned(option, "`no_std_error` takes no arguments"));
			}
			if no_std_error {
				return Err(Error::new_spanned(option, "duplicate `no_std_error` attribute"));
			}
			no_std_error = true;
		}
	}

	let mut app: Vec<(Ident, ErrorShape)> = Vec::new();
	let mut protocol: Option<(Ident, ErrorShape)> = None;
	for variant in &data.variants {
		if variant.discriminant.is_some() {
			return Err(Error::new_spanned(
				variant,
				"error variants take their ordinals from declaration order",
			));
		}
		let mut is_protocol = false;
		for attribute in &variant.attrs {
			if !attribute.path().is_ident("cotter") {
				continue;
			}
			attribute.parse_nested_meta(|meta| {
				if meta.path.is_ident("protocol") {
					is_protocol = true;
					Ok(())
				} else {
					Err(meta.error("only `protocol` is supported on an error variant"))
				}
			})?;
		}
		let shape = error_shape(&variant.fields)?;
		if is_protocol {
			if protocol.is_some() {
				return Err(Error::new_spanned(
					variant,
					"exactly one error variant may be marked `#[cotter(protocol)]`",
				));
			}
			let shape = match shape {
				ErrorShape::Single(ty) => ErrorShape::Single(ty),
				ErrorShape::Named(fields) if fields.len() == 1 => ErrorShape::Named(fields),
				_ => {
					return Err(Error::new_spanned(
						variant,
						"the protocol variant carries exactly one `Fault`",
					));
				}
			};
			protocol = Some((variant.ident.clone(), shape));
		} else {
			app.push((variant.ident.clone(), shape));
		}
	}
	let Some((protocol_ident, protocol_shape)) = protocol else {
		return Err(Error::new_spanned(
			data.enum_token,
			"an error enum needs one `#[cotter(protocol)]` variant carrying a `Fault`",
		));
	};
	if app.is_empty() {
		return Err(Error::new_spanned(
			data.enum_token,
			"an error enum needs at least one application variant",
		));
	}

	let name = &input.ident;
	let wire = format_ident!("Cotter{}Wire", name.unraw());
	let payload = format_ident!("Cotter{}Payload", name.unraw());

	let mut wire_variants = Vec::new();
	let mut encode_arms = Vec::new();
	let mut decode_arms = Vec::new();
	for (ident, shape) in &app {
		let message = ident.to_string();
		match shape {
			ErrorShape::Unit => {
				wire_variants.push(quote! { #ident });
				encode_arms.push(quote! {
					Self::#ident => {
						let payload = #payload { value: #wire::#ident };
						match #codec::to_bytes(&payload) {
							::std::result::Result::Ok(bytes) => {
								out.application(#message, bytes);
							}
							::std::result::Result::Err(error) => {
								out.protocol(&#rpc::Fault::internal(error.to_string()));
							}
						}
					}
				});
				decode_arms.push(quote! {
					#wire::#ident => ::std::result::Result::Ok(Self::#ident)
				});
			}
			ErrorShape::Single(ty) => {
				wire_variants.push(quote! { #ident(#ty) });
				encode_arms.push(quote! {
					Self::#ident(value) => {
						let payload = #payload {
							value: #wire::#ident(value),
						};
						match #codec::to_bytes(&payload) {
							::std::result::Result::Ok(bytes) => {
								out.application(#message, bytes);
							}
							::std::result::Result::Err(error) => {
								out.protocol(&#rpc::Fault::internal(error.to_string()));
							}
						}
					}
				});
				decode_arms.push(quote! {
					#wire::#ident(value) => ::std::result::Result::Ok(Self::#ident(value))
				});
			}
			ErrorShape::Named(fields) => {
				let idents: Vec<&Ident> = fields.iter().map(|(ident, _)| ident).collect();
				let types: Vec<&Type> = fields.iter().map(|(_, ty)| ty).collect();
				wire_variants.push(quote! { #ident { #(#idents: #types),* } });
				encode_arms.push(quote! {
					Self::#ident { #(#idents),* } => {
						let payload = #payload {
							value: #wire::#ident { #(#idents),* },
						};
						match #codec::to_bytes(&payload) {
							::std::result::Result::Ok(bytes) => {
								out.application(#message, bytes);
							}
							::std::result::Result::Err(error) => {
								out.protocol(&#rpc::Fault::internal(error.to_string()));
							}
						}
					}
				});
				decode_arms.push(quote! {
					#wire::#ident { #(#idents),* } => {
						::std::result::Result::Ok(Self::#ident { #(#idents),* })
					}
				});
			}
		}
	}

	let reserved = app.len() < 2;
	if reserved {
		wire_variants.push(quote! { #[doc(hidden)] __COTTER_RESERVED });
	}
	let reserved_arm = reserved.then(|| {
		quote! { #wire::__COTTER_RESERVED => ::std::result::Result::Err(#rpc::Fault::undecodable(reader.app.to_vec())) }
	});

	let protocol_variant = match &protocol_shape {
		ErrorShape::Single(_) => quote! { Self::#protocol_ident(fault) },
		ErrorShape::Named(fields) if fields.len() == 1 => {
			let field = &fields[0].0;
			quote! { Self::#protocol_ident { #field: fault } }
		}
		_ => unreachable!("the protocol shape was validated"),
	};
	let standard_error = (!no_std_error).then(|| {
		quote! {
			impl ::std::fmt::Display for #name {
				fn fmt(&self, __cotter_formatter: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
					match self {
						#protocol_variant => ::std::fmt::Display::fmt(fault, __cotter_formatter),
						_ => ::std::fmt::Debug::fmt(self, __cotter_formatter),
					}
				}
			}

			impl ::std::error::Error for #name {
				fn source(&self) -> ::std::option::Option<&(dyn ::std::error::Error + 'static)> {
					match self {
						#protocol_variant => ::std::option::Option::Some(fault),
						_ => ::std::option::Option::None,
					}
				}
			}
		}
	});

	Ok(quote! {
		#[doc(hidden)]
		#[derive(#codec::Codec)]
		enum #wire {
			#(#wire_variants),*
		}

		#[doc(hidden)]
		#[derive(#codec::Codec)]
		struct #payload {
			#[cotter(union)]
			value: #wire,
		}

		impl #rpc::Error for #name {
			fn fingerprint(state: &mut #rpc::fingerprint::Fingerprinter) {
				<#payload as #codec::Codec>::fingerprint(state);
			}

			fn encode(self, out: &mut #rpc::ErrorEncoder) {
				match self {
					#protocol_variant => out.protocol(&fault),
					#(#encode_arms),*
				}
			}

			fn decode(
				reader: &#rpc::ErrorReader<'_>,
			) -> ::std::result::Result<Self, #rpc::Fault> {
				if reader.kind != #rpc::FaultKind::Application {
					return ::std::result::Result::Err(
						#rpc::Fault::undecodable(reader.app.to_vec())
					);
				}
				let payload: #payload = #codec::from_bytes(reader.app)
					.map_err(|_| #rpc::Fault::undecodable(reader.app.to_vec()))?;
				match payload.value {
					#(#decode_arms,)*
					#reserved_arm
				}
			}

			fn from_protocol(fault: #rpc::Fault) -> Self {
				#protocol_variant
			}
		}

		#standard_error
	})
}

fn error_shape(fields: &syn::Fields) -> Result<ErrorShape> {
	match fields {
		syn::Fields::Unit => Ok(ErrorShape::Unit),
		syn::Fields::Unnamed(fields) if fields.unnamed.is_empty() => Ok(ErrorShape::Unit),
		syn::Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
			reject_field_attrs(&fields.unnamed[0])?;
			Ok(ErrorShape::Single(Box::new(fields.unnamed[0].ty.clone())))
		}
		syn::Fields::Unnamed(_) => Err(Error::new_spanned(
			fields,
			"error variants take one unnamed field; use a named variant for more",
		)),
		syn::Fields::Named(fields) => {
			let mut named = Vec::with_capacity(fields.named.len());
			for field in &fields.named {
				reject_field_attrs(field)?;
				named.push((
					field.ident.clone().expect("named fields always have identifiers"),
					field.ty.clone(),
				));
			}
			Ok(ErrorShape::Named(named))
		}
	}
}

fn reject_field_attrs(field: &syn::Field) -> Result<()> {
	for attribute in &field.attrs {
		if attribute.path().is_ident("cotter") {
			return Err(Error::new_spanned(
				attribute,
				"error payload fields use declaration order; `#[cotter(...)]` is not supported on them",
			));
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::{expand, expand_error, parse_wire_id};
	use quote::quote;
	use syn::{DeriveInput, ItemTrait, parse_str};

	fn error(source: &str) -> String {
		let item = parse_str::<ItemTrait>(source).expect("parse trait");
		match expand(item, None) {
			Ok(_) => panic!("expected the derive to reject the input"),
			Err(error) => error.to_string(),
		}
	}

	#[test]
	fn rpc_wire_id_is_optional_and_preserves_the_literal_value() {
		assert!(parse_wire_id(quote!()).expect("parse empty arguments").is_none());
		let identity = parse_wire_id(quote!(wire_id = "example::Service v1",))
			.expect("parse RPC arguments")
			.expect("wire identity");
		assert_eq!(identity.value(), "example::Service v1");
	}

	#[test]
	fn invalid_rpc_wire_id_arguments_are_rejected() {
		for (args, expected) in [
			(quote!(wire_id = ""), "nonempty string"),
			(quote!(wire_id = 42), "expected string literal"),
			(quote!(wire_id), "expected `=`"),
			(quote!(wire_id = "a", wire_id = "b"), "duplicate `wire_id`"),
			(quote!(name = "a"), "unsupported `rpc` argument"),
		] {
			let Err(error) = parse_wire_id(args) else {
				panic!("expected the parser to reject the RPC argument");
			};
			assert!(error.to_string().contains(expected), "{error}");
		}
	}

	#[test]
	fn cfg_on_a_trait_is_rejected() {
		let message = error("#[cfg(any())] trait T { async fn f(&self) -> Result<(), E>; }");
		assert!(message.contains("cfg"), "{message}");
	}

	#[test]
	fn cfg_on_a_method_is_rejected() {
		let message = error("trait T { #[cfg(any())] async fn f(&self) -> Result<(), E>; }");
		assert!(message.contains("cfg"), "{message}");
	}

	#[test]
	fn auto_and_unsafe_traits_are_rejected() {
		for source in ["auto trait T {}", "unsafe trait T {}"] {
			assert_eq!(error(source), "RPC traits cannot be auto or unsafe traits");
		}
	}

	#[test]
	fn unsafe_methods_are_rejected() {
		let message = error("trait T { async unsafe fn f(&self) -> Result<(), E>; }");
		assert_eq!(message, "RPC methods must be plain `async fn(&self, ...)`");
	}

	#[test]
	fn methods_require_a_shared_shorthand_receiver() {
		for receiver in ["self", "&mut self", "self: &Self"] {
			let message = error(&format!("trait T {{ async fn f({receiver}) -> Result<(), E>; }}"));
			assert_eq!(message, "RPC methods take `&self`, not an owned or mutable receiver");
		}

		for receiver in ["&self", "&'static self"] {
			let method =
				parse_str(&format!("async fn f({receiver}) -> Result<(), E>;")).expect("parse method");
			super::parse_method(&method).expect("accept shared shorthand receiver");
		}
	}

	#[test]
	fn method_entries_sort_by_ordinal() {
		let mut entries = [(1u16, 'b'), (0, 'a'), (2, 'c')];
		super::sort_by_ordinal(&mut entries, |entry| entry.0);
		assert_eq!(entries.map(|entry| entry.1), ['a', 'b', 'c']);
	}

	#[test]
	fn error_field_attributes_are_rejected() {
		let input = parse_str::<DeriveInput>(
			"enum E { A { #[cotter(ordinal = 1)] x: u32 }, #[cotter(protocol)] P(Fault) }",
		)
		.expect("parse enum");
		match expand_error(input) {
			Ok(_) => panic!("expected the derive to reject the field attribute"),
			Err(error) => assert!(error.to_string().contains("declaration order"), "{error}"),
		}
	}

	#[test]
	fn capability_fields_expand() {
		let item =
			parse_str::<ItemTrait>("trait T { async fn open(&self) -> Result<Cap<SessionClient>, E>; }")
				.expect("parse trait");
		expand(item, None).expect("capability results are supported");
	}

	#[test]
	fn underscored_method_names_are_pascal_cased() {
		let item = parse_str::<ItemTrait>("trait T { async fn call_slow(&self) -> Result<(), E>; }")
			.expect("parse trait");
		let tokens = expand(item, None).expect("expand").to_string();
		assert!(tokens.contains("CotterTCallSlowParams"), "{tokens}");
		assert!(tokens.contains("CotterTCallSlowResults"), "{tokens}");
	}

	#[test]
	fn raw_identifiers_expand() {
		let item = parse_str::<ItemTrait>(
			"trait r#Type { async fn r#type(&self, r#value: u32) -> Result<(), E>; }",
		)
		.expect("parse trait");
		expand(item, None).expect("expand raw identifiers");
	}

	#[test]
	fn stream_methods_expand_without_a_results_struct() {
		let item = parse_str::<ItemTrait>(
			"trait T { #[cotter(stream)] async fn watch(&self, limit: u32) -> Result<Stream<u32, E>, E>; }",
		)
		.expect("parse trait");
		let tokens = expand(item, None).expect("stream methods expand").to_string();
		assert!(tokens.contains("Reply :: Stream"), "{tokens}");
		assert!(tokens.contains("proxy . stream :: < u32 , E >"), "{tokens}");
		assert!(tokens.contains("TClient"), "{tokens}");
		assert!(tokens.contains("TAG_STREAM"), "{tokens}");
		assert!(!tokens.contains("CotterTWatchResults"), "{tokens}");
	}

	#[test]
	fn stream_methods_require_a_stream_result() {
		let message = error("trait T { #[cotter(stream)] async fn watch(&self) -> Result<u32, E>; }");
		assert!(message.contains("Result<Stream<T, E>, E>"), "{message}");
	}

	#[test]
	fn stream_methods_need_two_stream_arguments() {
		let message =
			error("trait T { #[cotter(stream)] async fn watch(&self) -> Result<Stream<u32>, E>; }");
		assert!(message.contains("two type arguments"), "{message}");
	}

	#[test]
	fn stream_and_detached_are_rejected() {
		let message = error(
			"trait T { #[cotter(stream)] #[cotter(detached)] async fn watch(&self) -> Result<Stream<u32, E>, E>; }",
		);
		assert!(message.contains("cannot also be `#[cotter(detached)]`"), "{message}");
	}

	#[test]
	fn stream_error_must_match_the_method_error() {
		let message = error(
			"trait T { #[cotter(stream)] async fn watch(&self) -> Result<Stream<u32, Other>, E>; }",
		);
		assert!(message.contains("stream error type must match"), "{message}");
	}

	#[test]
	fn stream_takes_no_arguments() {
		let message = error(
			"trait T { #[cotter(stream(foo))] async fn watch(&self) -> Result<Stream<u32, E>, E>; }",
		);
		assert!(message.contains("takes no arguments"), "{message}");
	}

	#[test]
	fn bare_helper_attributes_are_rejected() {
		let message =
			error("trait T { #[stream] async fn watch(&self) -> Result<Stream<u32, E>, E>; }");
		assert!(message.contains("#[cotter(stream)]"), "{message}");
		let message = error("trait T { #[detached] async fn f(&self) -> Result<(), E>; }");
		assert!(message.contains("#[cotter(detached)]"), "{message}");
	}

	#[test]
	fn helper_attributes_do_not_pin_the_ordinal() {
		let item = parse_str::<ItemTrait>(
			"trait T { #[cotter(stream)] async fn watch(&self) -> Result<Stream<u32, E>, E>; async fn f(&self) -> Result<(), E>; }",
		)
		.expect("parse trait");
		expand(item, None).expect("helper attributes alone do not pin ordinals");
	}

	#[test]
	fn combined_helper_attributes_expand() {
		let item = parse_str::<ItemTrait>(
			"trait T { #[cotter(detached, ordinal = 0)] async fn f(&self) -> Result<(), E>; }",
		)
		.expect("parse trait");
		expand(item, None).expect("combined helper attributes expand");
		let item = parse_str::<ItemTrait>(
			"trait T { #[cotter(stream, ordinal = 0)] async fn watch(&self) -> Result<Stream<u32, E>, E>; }",
		)
		.expect("parse trait");
		expand(item, None).expect("combined stream attributes expand");
	}

	#[test]
	fn duplicate_helper_attributes_are_rejected() {
		let message = error(
			"trait T { #[cotter(detached)] #[cotter(detached)] async fn f(&self) -> Result<(), E>; }",
		);
		assert!(message.contains("duplicate `detached`"), "{message}");
		let message = error(
			"trait T { #[cotter(stream)] #[cotter(stream)] async fn watch(&self) -> Result<Stream<u32, E>, E>; }",
		);
		assert!(message.contains("duplicate `stream`"), "{message}");
	}
}
