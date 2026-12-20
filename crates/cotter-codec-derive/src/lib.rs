//! `#[derive(Codec)]` for `cotter-codec`.
//!
//! The derive computes nothing at run time: it emits a const layout (using the same algorithm as
//! the Cap'n Proto compiler), the field codecs, and the small reader/builder plumbing that lets
//! `capnp`'s message and list machinery use the type.
//!
//! Generated paths are resolved from the consuming manifest. `cotter` or `cotter-rpc` wins
//! resolution whenever either appears, even as a dev-dependency, and must be a normal dependency;
//! `cotter-codec` is used only when neither runtime is present. A dev-dependency-only entry
//! resolves for tests but is missing from the library target.

use std::collections::{BTreeMap, BTreeSet};

mod paths;

use convert_case::{Case, Casing};
use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{DeriveInput, Error, Fields, Ident, LitInt, Result, Type, ext::IdentExt};

#[proc_macro_derive(Codec, attributes(cotter))]
pub fn derive_codec(input: TokenStream) -> TokenStream {
	let input = syn::parse_macro_input!(input as DeriveInput);
	match expand(input) {
		Ok(tokens) => tokens.into(),
		Err(error) => error.to_compile_error().into(),
	}
}

fn expand(input: DeriveInput) -> Result<TokenStream2> {
	if !input.generics.params.is_empty() {
		return Err(Error::new_spanned(
			&input.generics,
			"wire types cannot be generic: the layout is part of the protocol",
		));
	}

	match &input.data {
		syn::Data::Struct(data) => expand_struct(&input, data),
		syn::Data::Enum(data) => expand_enum(&input, data),
		syn::Data::Union(data) => Err(Error::new_spanned(
			data.union_token,
			"Rust unions cannot be encoded; use an enum for alternatives",
		)),
	}
}

struct Spec {
	ident: Ident,
	ty: Type,
	ordinal: u32,
	union: bool,
}

fn field_type_span(ty: &Type, union: bool) -> TokenStream2 {
	let codec = paths::codec();
	if union {
		quote! {
			<#ty as #codec::__private::union_layout::UnionField>::ORDINAL_COUNT as u32
		}
	} else {
		quote! {
			<#ty as #codec::__private::Field>::ORDINAL_COUNT as u32
		}
	}
}

fn field_span(spec: &Spec) -> TokenStream2 {
	field_type_span(&spec.ty, spec.union)
}

/// The `T` in `Option<T>`, when the type is written that way.
fn option_inner(ty: &Type) -> Option<&Type> {
	let Type::Path(path) = ty else {
		return None;
	};
	let segment = path.path.segments.last()?;
	if segment.ident != "Option" {
		return None;
	}
	let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments else {
		return None;
	};
	let mut types = arguments.args.iter().filter_map(|argument| match argument {
		syn::GenericArgument::Type(ty) => Some(ty),
		_ => None,
	});
	let inner = types.next()?;
	if types.next().is_some() {
		return None;
	}
	Some(inner)
}

/// `Option<Option<T>>` has no wire representation: both layers would use the same pointer or
/// union slot, so `Some(None)` would decode as `None`.
fn is_nested_option(ty: &Type) -> bool {
	option_inner(ty).and_then(option_inner).is_some()
}

struct FieldAttrs {
	ordinal: Option<u32>,
	union: bool,
}

fn field_attr(attributes: &[syn::Attribute]) -> Result<FieldAttrs> {
	let mut ordinal = None;
	let mut union = false;
	for attribute in attributes {
		if !attribute.path().is_ident("cotter") {
			continue;
		}
		attribute.parse_nested_meta(|meta| {
			if meta.path.is_ident("ordinal") {
				let value: LitInt = meta.value()?.parse()?;
				ordinal = Some(value.base10_parse()?);
				Ok(())
			} else if meta.path.is_ident("union") {
				union = true;
				Ok(())
			} else {
				Err(meta.error("unsupported `cotter` attribute"))
			}
		})?;
	}
	Ok(FieldAttrs {
		ordinal,
		union,
	})
}

fn expand_struct(input: &DeriveInput, data: &syn::DataStruct) -> Result<TokenStream2> {
	let codec = paths::codec();
	let fields = match &data.fields {
		Fields::Named(fields) => &fields.named,
		_ => {
			return Err(Error::new_spanned(&data.fields, "wire structs must have named fields"));
		}
	};

	let mut attributes = Vec::with_capacity(fields.len());
	for field in fields.iter() {
		attributes.push(field_attr(&field.attrs)?);
	}
	let pinned = attributes.iter().filter(|attribute| attribute.ordinal.is_some()).count();
	let ordinals_pinned = pinned != 0;
	if pinned != 0 && pinned != attributes.len() {
		return Err(Error::new_spanned(
			&input.ident,
			"wire ordinals are all-or-none: give every field a `#[cotter(ordinal = N)]` or none of them",
		));
	}

	let mut specs = Vec::with_capacity(fields.len());
	for (position, field) in fields.iter().enumerate() {
		if is_nested_option(&field.ty) {
			return Err(Error::new_spanned(
				&field.ty,
				"options do not nest: `Option<Option<T>>` has no wire representation",
			));
		}
		specs.push(Spec {
			ident: field.ident.clone().expect("named fields always have identifiers"),
			ty: field.ty.clone(),
			ordinal: attributes[position].ordinal.unwrap_or(position as u32),
			union: attributes[position].union,
		});
	}

	let name = &input.ident;
	let reader = format_ident!("__Cotter{}Reader", name);
	let builder = format_ident!("__Cotter{}Builder", name);
	let upper = name.to_string().to_uppercase();

	let fingerprint_name = format_ident!("__cotter_fingerprint_{}", name.unraw());

	let (setup, encode, decode, struct_size) = {
		let pinned = attributes.iter().any(|attribute| attribute.ordinal.is_some());
		let mut order: Vec<usize> = (0..specs.len()).collect();
		if pinned {
			let mut seen = BTreeSet::new();
			for spec in &specs {
				if !seen.insert(spec.ordinal) {
					return Err(Error::new_spanned(
						&spec.ident,
						"duplicate ordinal: ordinals must be unique",
					));
				}
			}
			order.sort_by_key(|&index| specs[index].ordinal);
		}
		let mut positions = vec![0usize; specs.len()];
		for (position, &declaration) in order.iter().enumerate() {
			positions[declaration] = position;
		}

		let mut ordinal_asserts = Vec::new();
		if pinned {
			let first = &specs[order[0]];
			let first_ordinal = first.ordinal;
			let first_ident = &first.ident;
			let first_message =
				format!("wire ordinals must start at 0: `{first_ident}` has ordinal {first_ordinal}");
			ordinal_asserts.push(quote! {
				const _: () = assert!(#first_ordinal == 0, #first_message);
			});
			for pair in order.windows(2) {
				let previous = &specs[pair[0]];
				let next = &specs[pair[1]];
				let previous_ordinal = previous.ordinal;
				let next_ordinal = next.ordinal;
				let previous_ident = &previous.ident;
				let next_ident = &next.ident;
				let span = field_span(previous);
				let message = format!(
					"wire ordinals must form a contiguous block: `{next_ident}` has ordinal \
					 {next_ordinal}, but `{previous_ident}` (ordinal {previous_ordinal}) does not \
					 end directly before it",
				);
				ordinal_asserts.push(quote! {
					const _: () = assert!(
						#next_ordinal == #previous_ordinal + #span,
						#message,
					);
				});
			}
		}

		let ordinal_name = format_ident!("__COTTER_ORDINALS_{}", upper);
		let ordinal_count = if pinned {
			let last = &specs[*order.last().expect("a union struct has fields")];
			let last_ordinal = last.ordinal;
			let last_span = field_span(last);
			quote! { #last_ordinal + #last_span }
		} else if specs.is_empty() {
			quote! { 0u32 }
		} else {
			let parts: Vec<_> = specs.iter().map(field_span).collect();
			quote! { #(#parts)+* }
		};

		let specs_name = format_ident!("__COTTER_SPECS_{}", upper);
		let spec_items = order.iter().map(|&index| {
			let spec = &specs[index];
			let ty = &spec.ty;
			if spec.union {
				quote! {
					#codec::__private::union_layout::Spec::Union(
						<#ty as #codec::__private::union_layout::UnionField>::SPEC,
					)
				}
			} else {
				quote! {
					<#ty as #codec::__private::Field>::SPEC
				}
			}
		});
		let fingerprint_items = order.iter().map(|&index| {
			let spec = &specs[index];
			let ty = &spec.ty;
			let ordinal = spec.ordinal;
			let fingerprint = if spec.union {
				quote! { <#ty as #codec::__private::union_layout::UnionField>::fingerprint(state) }
			} else {
				quote! { <#ty as #codec::__private::Field>::fingerprint(state) }
			};
			quote! {
				state.mix(#ordinal as u64);
				#fingerprint;
			}
		});
		let mut setup = quote! {
			#[allow(non_snake_case)]
			fn #fingerprint_name(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				if !state.enter(::std::any::TypeId::of::<#name>()) {
					return;
				}
				state.mix(#codec::__private::fingerprint::TAG_STRUCT);
				#(#fingerprint_items)*
			}
			const #specs_name: &[#codec::__private::union_layout::Spec] = &[#(#spec_items),*];
			#[allow(dead_code)]
			const #ordinal_name: u32 = #ordinal_count;
			#(#ordinal_asserts)*
		};
		let mut encode = Vec::with_capacity(specs.len());
		let mut decode = Vec::with_capacity(specs.len());

		for (index, spec) in specs.iter().enumerate() {
			let ident = &spec.ident;
			let ty = &spec.ty;
			let position = positions[index];
			if spec.union {
				setup.extend(quote! {
					const _: () = assert!(
						<#ty as #codec::__private::union_layout::UnionField>::ORDINAL_COUNT >= 2,
						"an inline union needs at least two members",
					);
				});
				let context = format_ident!("__COTTER_CONTEXT_{}_{}", upper, index);
				setup.extend(quote! {
					const #context: #codec::__private::union_layout::UnionContext =
						#codec::__private::union_layout::union_context(#specs_name, #position as u16);
				});
				encode.push(quote! {
					<#ty as #codec::__private::union_layout::UnionField>::encode_union(
						&self.#ident,
						builder,
						&#context,
						0,
					)?;
				});
				decode.push(quote! {
					#ident: <#ty as #codec::__private::union_layout::UnionField>::decode_union(
						&reader,
						&#context,
						0,
					)?
				});
			} else {
				let placement = format_ident!("__COTTER_PLACEMENT_{}_{}", upper, index);
				setup.extend(quote! {
					const #placement: #codec::__private::union_layout::FieldPlacement =
						#codec::__private::union_layout::field_placement(#specs_name, #position as u16);
				});
				encode.push(quote! {
					<#ty as #codec::__private::Field>::encode(
						&self.#ident,
						builder,
						&#placement,
					)?;
				});
				decode.push(quote! {
					#ident: <#ty as #codec::__private::Field>::decode(
						&reader,
						&#placement,
					)?
				});
			}
		}

		let struct_size = quote! {
			#codec::__private::union_layout::struct_size(#specs_name)
		};
		(setup, encode, decode, struct_size)
	};

	let pipeline = pipeline_struct(name, fields, &specs, ordinals_pinned, &codec);
	let tokens = quote! {
		#setup

		impl #codec::Codec for #name {
			const STRUCT_SIZE: #codec::__private::capnp::private::layout::StructSize =
				#struct_size;
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			type Init<'a> = #builder<'a>;

			fn encode_into(
				&self,
				builder: &mut #codec::__private::EncodeStruct<'_>,
			) -> #codec::Result<()> {
				#(#encode)*
				Ok(())
			}

			fn decode_from(
				reader: #codec::__private::DecodeStruct<'_>,
			) -> #codec::Result<Self> {
				Ok(Self { #(#decode,)* })
			}

			fn decode_root(
				reader: &#codec::__private::capnp::message::Reader<
					#codec::__private::capnp::serialize::OwnedSegments,
				>,
				handles: &dyn #codec::Handles,
			) -> #codec::Result<Self> {
				let root = reader.get_root::<#reader<'_>>()?;
				Self::decode_from(#codec::__private::DecodeStruct::new(
					#codec::__private::capnp::traits::IntoInternalStructReader::into_internal_struct_reader(root),
					handles,
				))
			}
		}

		impl #codec::__private::Field for #name {
			const SPEC: #codec::__private::union_layout::Spec =
				#codec::__private::union_layout::Spec::Pointer;
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode(
				&self,
				builder: &mut #codec::__private::EncodeStruct<'_>,
				placement: &#codec::__private::union_layout::FieldPlacement,
			) -> #codec::Result<()> {
				let offset = placement.as_offset()?;
				let handles = builder.handles();
				let inner = builder
					.reborrow()
					.get_pointer_field(offset as usize)
					.init_struct(<Self as #codec::Codec>::STRUCT_SIZE);
				let mut child = #codec::__private::EncodeStruct::new(inner, handles);
				<Self as #codec::Codec>::encode_into(self, &mut child)
			}

			fn decode(
				reader: &#codec::__private::DecodeStruct<'_>,
				placement: &#codec::__private::union_layout::FieldPlacement,
			) -> #codec::Result<Self> {
				let offset = placement.as_offset()?;
				let inner = reader.get_pointer_field(offset as usize).get_struct(None)?;
				<Self as #codec::Codec>::decode_from(reader.child(inner))
			}
		}

		impl #codec::__private::PointerValue for #name {}

		impl #codec::__private::VecElement for #name {
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode_vec(
				values: &[Self],
				pointer: #codec::__private::capnp::private::layout::PointerBuilder<'_>,
				handles: &dyn #codec::Handles,
			) -> #codec::Result<()> {
				let mut list: #codec::__private::capnp::struct_list::Builder<'_, Self> =
					#codec::__private::capnp::traits::FromPointerBuilder::init_pointer(
						pointer,
						values.len() as u32,
					);
				for (index, value) in values.iter().enumerate() {
					let element = list.reborrow().get(index as u32);
					let inner: #codec::__private::capnp::private::layout::StructBuilder<'_> =
						element.into();
					let mut element = #codec::__private::EncodeStruct::new(inner, handles);
					<Self as #codec::Codec>::encode_into(value, &mut element)?;
				}
				Ok(())
			}

			fn decode_vec(
				pointer: &#codec::__private::capnp::private::layout::PointerReader<'_>,
				handles: &dyn #codec::Handles,
			) -> #codec::Result<Vec<Self>> {
				let list: #codec::__private::capnp::struct_list::Reader<'_, Self> =
					#codec::__private::capnp::traits::FromPointerReader::get_from_pointer(
						pointer,
						None,
					)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					let inner =
						#codec::__private::capnp::traits::IntoInternalStructReader::into_internal_struct_reader(
							list.get(index),
						);
					values.push(<Self as #codec::Codec>::decode_from(
						#codec::__private::DecodeStruct::new(inner, handles),
					)?);
				}
				Ok(values)
			}
		}

		#[doc(hidden)]
		pub struct #reader<'a>(
			#codec::__private::capnp::private::layout::StructReader<'a>,
		);

		#[doc(hidden)]
		pub struct #builder<'a>(
			#codec::__private::capnp::private::layout::StructBuilder<'a>,
		);

		impl<'a> ::core::convert::From<
			#codec::__private::capnp::private::layout::StructReader<'a>,
		> for #reader<'a> {
			fn from(
				reader: #codec::__private::capnp::private::layout::StructReader<'a>,
			) -> Self {
				Self(reader)
			}
		}

		impl<'a> ::core::convert::From<
			#codec::__private::capnp::private::layout::StructBuilder<'a>,
		> for #builder<'a> {
			fn from(
				builder: #codec::__private::capnp::private::layout::StructBuilder<'a>,
			) -> Self {
				Self(builder)
			}
		}

		impl<'a> ::core::convert::From<#builder<'a>>
			for #codec::__private::capnp::private::layout::StructBuilder<'a>
		{
			fn from(builder: #builder<'a>) -> Self {
				builder.0
			}
		}

		impl<'a> #codec::__private::capnp::traits::HasStructSize for #builder<'a> {
			const STRUCT_SIZE: #codec::__private::capnp::private::layout::StructSize =
				<#name as #codec::Codec>::STRUCT_SIZE;
		}

		impl<'a> #codec::__private::capnp::traits::IntoInternalStructReader<'a>
			for #reader<'a>
		{
			fn into_internal_struct_reader(
				self,
			) -> #codec::__private::capnp::private::layout::StructReader<'a> {
				self.0
			}
		}

		impl<'a> #codec::__private::capnp::traits::FromPointerReader<'a> for #reader<'a> {
			fn get_from_pointer(
				reader: &#codec::__private::capnp::private::layout::PointerReader<'a>,
				default: ::core::option::Option<&'a [#codec::__private::capnp::Word]>,
			) -> #codec::Result<Self> {
				Ok(Self(reader.get_struct(default)?))
			}
		}

		impl<'a> #codec::__private::capnp::traits::FromPointerBuilder<'a> for #builder<'a> {
			fn init_pointer(
				builder: #codec::__private::capnp::private::layout::PointerBuilder<'a>,
				_size: u32,
			) -> Self {
				Self(builder.init_struct(<#name as #codec::Codec>::STRUCT_SIZE))
			}

			fn get_from_pointer(
				builder: #codec::__private::capnp::private::layout::PointerBuilder<'a>,
				default: ::core::option::Option<&'a [#codec::__private::capnp::Word]>,
			) -> #codec::Result<Self> {
				Ok(Self(builder.get_struct(
					<#name as #codec::Codec>::STRUCT_SIZE,
					default,
				)?))
			}
		}

		impl<'a> #codec::__private::capnp::traits::SetterInput<#name> for #reader<'a> {
			fn set_pointer_builder(
				mut pointer: #codec::__private::capnp::private::layout::PointerBuilder<'_>,
				value: Self,
				canonicalize: bool,
			) -> #codec::Result<()> {
				pointer.set_struct(&value.0, canonicalize)
			}
		}

		impl #codec::__private::capnp::introspect::Introspect for #name {
			fn introspect() -> #codec::__private::capnp::introspect::Type {
				#codec::__private::capnp::introspect::TypeVariant::Void.into()
			}
		}

		impl #codec::__private::capnp::traits::OwnedStruct for #name {
			type Reader<'a> = #reader<'a>;
			type Builder<'a> = #builder<'a>;
		}

		impl #codec::__private::capnp::traits::Owned for #name {
			type Reader<'a> = #reader<'a>;
			type Builder<'a> = #builder<'a>;
		}

		#pipeline
	};

	Ok(tokens)
}

fn expand_enum(input: &DeriveInput, data: &syn::DataEnum) -> Result<TokenStream2> {
	let codec = paths::codec();
	if data.variants.iter().any(|variant| !matches!(variant.fields, Fields::Unit)) {
		return expand_payload_enum(input, data);
	}

	let mut explicit = Vec::with_capacity(data.variants.len());
	for variant in data.variants.iter() {
		if !matches!(variant.fields, Fields::Unit) {
			return Err(Error::new_spanned(
				&variant.fields,
				"wire enums must have unit variants; payload enums are not supported yet",
			));
		}
		if variant.discriminant.is_some() {
			return Err(Error::new_spanned(
				variant,
				"wire enums take their discriminants from the `#[cotter(ordinal = N)]` attribute",
			));
		}
		explicit.push(ordinal(&variant.attrs)?);
	}
	let pinned = explicit.iter().filter(|ordinal| ordinal.is_some()).count();
	if pinned != 0 && pinned != explicit.len() {
		return Err(Error::new_spanned(
			data.enum_token,
			"wire ordinals are all-or-none: give every variant a `#[cotter(ordinal = N)]` or none of them",
		));
	}

	let mut specs = Vec::with_capacity(data.variants.len());
	for (position, variant) in data.variants.iter().enumerate() {
		specs.push(Spec {
			ident: variant.ident.clone(),
			ty: syn::parse_quote!(()),
			ordinal: explicit[position].unwrap_or(position as u32),
			union: false,
		});
	}
	check_ordinals(&specs)?;

	let name = &input.ident;

	let encode_arms = specs.iter().map(|spec| {
		let ident = &spec.ident;
		let ordinal = spec.ordinal as u16;
		quote! { #name::#ident => #ordinal }
	});

	let decode_arms: Vec<_> = specs
		.iter()
		.map(|spec| {
			let ident = &spec.ident;
			let ordinal = spec.ordinal as u16;
			quote! { #ordinal => Ok(#name::#ident) }
		})
		.collect();

	let list_encode_arms = specs.iter().map(|spec| {
		let ident = &spec.ident;
		let ordinal = spec.ordinal as u16;
		quote! { #name::#ident => #ordinal }
	});

	let list_decode_arms: Vec<_> = specs
		.iter()
		.map(|spec| {
			let ident = &spec.ident;
			let ordinal = spec.ordinal as u16;
			quote! { #ordinal => #name::#ident }
		})
		.collect();

	let mut union_specs: Vec<&Spec> = specs.iter().collect();
	union_specs.sort_by_key(|spec| spec.ordinal);
	let union_spec_items = union_specs.iter().map(|_| {
		quote! { #codec::__private::union_layout::Spec::Void }
	});
	let union_disc_arms = union_specs.iter().map(|spec| {
		let ident = &spec.ident;
		let ordinal = spec.ordinal as u16;
		quote! { #name::#ident => #ordinal }
	});
	let union_decode_arms: Vec<_> = union_specs
		.iter()
		.map(|spec| {
			let ident = &spec.ident;
			let ordinal = spec.ordinal as u16;
			quote! { #ordinal => Ok(#name::#ident) }
		})
		.collect();
	let union_ordinal_count = specs.len() as u16;
	let fingerprint_name = format_ident!("__cotter_fingerprint_{}", name.unraw());
	let fingerprint_items = union_specs.iter().map(|spec| {
		let ordinal = spec.ordinal;
		quote! { state.mix(#ordinal as u64); }
	});

	let tokens = quote! {
		#[allow(non_snake_case)]
		fn #fingerprint_name(state: &mut #codec::__private::fingerprint::Fingerprinter) {
			state.mix(#codec::__private::fingerprint::TAG_ENUM);
			#(#fingerprint_items)*
		}

		impl #codec::__private::Field for #name {
			const SPEC: #codec::__private::union_layout::Spec =
				#codec::__private::union_layout::Spec::Data(4);
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode(
				&self,
				builder: &mut #codec::__private::EncodeStruct<'_>,
				placement: &#codec::__private::union_layout::FieldPlacement,
			) -> #codec::Result<()> {
				let offset = placement.as_offset()?;
				let value: u16 = match self {
					#(#encode_arms,)*
				};
				builder.set_data_field::<u16>(offset as usize, value);
				Ok(())
			}

			fn decode(
				reader: &#codec::__private::DecodeStruct<'_>,
				placement: &#codec::__private::union_layout::FieldPlacement,
			) -> #codec::Result<Self> {
				let offset = placement.as_offset()?;
				match reader.get_data_field::<u16>(offset as usize) {
					#(#decode_arms,)*
					other => Err(#codec::Error::failed(
						::std::format!(
							"unknown {} value {}",
							::std::stringify!(#name),
							other,
						),
					)),
				}
			}
		}

		impl #codec::__private::VecElement for #name {
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode_vec(
				values: &[Self],
				pointer: #codec::__private::capnp::private::layout::PointerBuilder<'_>,
				handles: &dyn #codec::Handles,
			) -> #codec::Result<()> {
				let mut list: #codec::__private::capnp::primitive_list::Builder<'_, u16> =
					#codec::__private::capnp::traits::FromPointerBuilder::init_pointer(
						pointer,
						values.len() as u32,
					);
				for (index, value) in values.iter().enumerate() {
					let raw: u16 = match value {
						#(#list_encode_arms,)*
					};
					list.set(index as u32, raw);
				}
				Ok(())
			}

			fn decode_vec(
				pointer: &#codec::__private::capnp::private::layout::PointerReader<'_>,
				handles: &dyn #codec::Handles,
			) -> #codec::Result<Vec<Self>> {
				let list: #codec::__private::capnp::primitive_list::Reader<'_, u16> =
					#codec::__private::capnp::traits::FromPointerReader::get_from_pointer(
						pointer,
						None,
					)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					let raw = list.get(index);
					let value = match raw {
						#(#list_decode_arms,)*
						other => {
							return Err(#codec::Error::failed(
								::std::format!(
									"unknown {} value {}",
									::std::stringify!(#name),
									other,
								),
							));
						}
					};
					values.push(value);
				}
				Ok(values)
			}
		}
	};

	let union_tokens = quote! {
		impl #codec::__private::union_layout::UnionField for #name {
			const SPEC: &'static [#codec::__private::union_layout::Spec] =
				&[#(#union_spec_items),*];
			const ORDINAL_COUNT: u16 = #union_ordinal_count;
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode_union(
				&self,
				builder: &mut #codec::__private::EncodeStruct<'_>,
				context: &#codec::__private::union_layout::UnionContext,
				node: u16,
			) -> #codec::Result<()> {
				let value: u16 = match self {
					#(#union_disc_arms,)*
				};
				builder.set_data_field::<u16>(context.node(node).discriminant as usize, value);
				Ok(())
			}

			fn decode_union(
				reader: &#codec::__private::DecodeStruct<'_>,
				context: &#codec::__private::union_layout::UnionContext,
				node: u16,
			) -> #codec::Result<Self> {
				match reader.get_data_field::<u16>(context.node(node).discriminant as usize) {
					#(#union_decode_arms,)*
					other => Err(#codec::Error::failed(
						::std::format!(
							"unknown {} value {}",
							::std::stringify!(#name),
							other,
						),
					)),
				}
			}
		}
	};

	let pipeline = pipeline_unit_enum(name, &codec);
	Ok(quote! { #tokens #union_tokens #pipeline })
}

fn expand_payload_enum(input: &DeriveInput, data: &syn::DataEnum) -> Result<TokenStream2> {
	let codec = paths::codec();
	if data.variants.len() < 2 {
		return Err(Error::new_spanned(data.enum_token, "an inline union needs at least two variants"));
	}

	let mut ordinals = Vec::with_capacity(data.variants.len());
	for variant in data.variants.iter() {
		if variant.discriminant.is_some() {
			return Err(Error::new_spanned(
				variant,
				"wire enums take their discriminants from the `#[cotter(ordinal = N)]` attribute",
			));
		}
		match &variant.fields {
			Fields::Unit => {}
			Fields::Unnamed(fields) if fields.unnamed.len() <= 1 => {}
			Fields::Unnamed(fields) => {
				return Err(Error::new_spanned(
					fields,
					"tuple variants need at most one field; use a named variant for more",
				));
			}
			Fields::Named(_) => {}
		}
		ordinals.push(ordinal(&variant.attrs)?);
	}

	let pinned = ordinals.iter().filter(|ordinal| ordinal.is_some()).count();
	if pinned != 0 && pinned != ordinals.len() {
		return Err(Error::new_spanned(
			data.enum_token,
			"wire ordinals are all-or-none: give every variant a `#[cotter(ordinal = N)]` or none of them",
		));
	}

	let mut variants: Vec<(Ident, &Fields, u32)> = data
		.variants
		.iter()
		.enumerate()
		.map(|(position, variant)| {
			(variant.ident.clone(), &variant.fields, ordinals[position].unwrap_or(position as u32))
		})
		.collect();

	let mut seen = BTreeSet::new();
	for (ident, _, ordinal) in &variants {
		if !seen.insert(*ordinal) {
			return Err(Error::new_spanned(ident, "duplicate ordinal: ordinals must be unique"));
		}
	}
	for expected in 0..variants.len() as u32 {
		if !seen.contains(&expected) {
			return Err(Error::new_spanned(
				data.enum_token,
				"ordinals must be sequential with no holes, starting at 0",
			));
		}
	}
	variants.sort_by_key(|(_, _, ordinal)| *ordinal);

	let name = &input.ident;
	let mut spec_items = Vec::with_capacity(variants.len());
	let mut disc_arms = Vec::with_capacity(variants.len());
	let mut encode_arms = Vec::with_capacity(variants.len());
	let mut decode_arms = Vec::with_capacity(variants.len());
	let mut field_asserts = Vec::new();
	let mut variant_fingerprints = Vec::with_capacity(variants.len());
	let mut next_slot: u16 = 0;
	let mut ordinal_total = quote! { 0u32 };

	for (index, (ident, fields, ordinal)) in variants.iter().enumerate() {
		let discriminant = index as u16;
		match fields {
			Fields::Unit => {
				spec_items.push(quote! { #codec::__private::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident => #discriminant });
				encode_arms.push(quote! { #name::#ident => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident) });
				variant_fingerprints.push(quote! {
					state.mix(#codec::__private::fingerprint::TAG_UNIT_VARIANT);
					state.mix(#ordinal as u64);
				});
				ordinal_total = quote! { #ordinal_total + 1u32 };
			}
			Fields::Unnamed(fields) if fields.unnamed.is_empty() => {
				spec_items.push(quote! { #codec::__private::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident() => #discriminant });
				encode_arms.push(quote! { #name::#ident() => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident()) });
				variant_fingerprints.push(quote! {
					state.mix(#codec::__private::fingerprint::TAG_UNIT_VARIANT);
					state.mix(#ordinal as u64);
				});
				ordinal_total = quote! { #ordinal_total + 1u32 };
			}
			Fields::Unnamed(fields) => {
				let field_attributes = field_attr(&fields.unnamed[0].attrs)?;
				if field_attributes.ordinal.is_some() {
					return Err(Error::new_spanned(
						&fields.unnamed[0],
						"put `#[cotter(...)]` on the variant, not on its single field",
					));
				}
				let ty = &fields.unnamed[0].ty;
				if is_nested_option(ty) {
					return Err(Error::new_spanned(
						ty,
						"options do not nest: `Option<Option<T>>` has no wire representation",
					));
				}
				let is_union = field_attributes.union;
				let span = field_type_span(ty, is_union);
				let slot = next_slot;
				next_slot += 1;
				if is_union {
					field_asserts.push(quote! {
						const _: () = assert!(
							<#ty as #codec::__private::union_layout::UnionField>::ORDINAL_COUNT >= 2,
							"a nested inline union needs at least two members",
						);
					});
					spec_items.push(quote! {
						#codec::__private::union_layout::Spec::Union(
							<#ty as #codec::__private::union_layout::UnionField>::SPEC,
						)
					});
					variant_fingerprints.push(quote! {
						state.mix(#codec::__private::fingerprint::TAG_TUPLE_VARIANT);
						state.mix(#ordinal as u64);
						<#ty as #codec::__private::union_layout::UnionField>::fingerprint(state);
					});
					encode_arms.push(quote! {
						#name::#ident(value) => {
							let child = context.child_node(node, #slot);
							<#ty as #codec::__private::union_layout::UnionField>::encode_union(
								value,
								builder,
								context,
								child,
							)?;
						}
					});
					decode_arms.push(quote! {
						#discriminant => Ok(#name::#ident(
							<#ty as #codec::__private::union_layout::UnionField>::decode_union(
								&reader,
								context,
								context.child_node(node, #slot),
							)?,
						))
					});
				} else {
					spec_items.push(quote! { <#ty as #codec::__private::Field>::SPEC });
					variant_fingerprints.push(quote! {
						state.mix(#codec::__private::fingerprint::TAG_TUPLE_VARIANT);
						state.mix(#ordinal as u64);
						<#ty as #codec::__private::Field>::fingerprint(state);
					});
					encode_arms.push(quote! {
						#name::#ident(value) => {
							let placement = context.field_placement(node, #slot);
							<#ty as #codec::__private::Field>::encode(value, builder, &placement)?;
						}
					});
					decode_arms.push(quote! {
						#discriminant => Ok(#name::#ident(
							<#ty as #codec::__private::Field>::decode(
								&reader,
								&context.field_placement(node, #slot),
							)?,
						))
					});
				}
				disc_arms.push(quote! { #name::#ident(..) => #discriminant });
				ordinal_total = quote! { #ordinal_total + (#span) };
			}
			Fields::Named(fields) if fields.named.is_empty() => {
				spec_items.push(quote! { #codec::__private::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident {} => #discriminant });
				encode_arms.push(quote! { #name::#ident {} => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident {}) });
				variant_fingerprints.push(quote! {
					state.mix(#codec::__private::fingerprint::TAG_UNIT_VARIANT);
					state.mix(#ordinal as u64);
				});
				ordinal_total = quote! { #ordinal_total + 1u32 };
			}
			Fields::Named(fields) => {
				let start_slot = next_slot;
				let mut field_attributes = Vec::with_capacity(fields.named.len());
				for field in fields.named.iter() {
					if is_nested_option(&field.ty) {
						return Err(Error::new_spanned(
							&field.ty,
							"options do not nest: `Option<Option<T>>` has no wire representation",
						));
					}
					field_attributes.push(field_attr(&field.attrs)?);
				}
				let field_pinned =
					field_attributes.iter().filter(|attribute| attribute.ordinal.is_some()).count();
				if field_pinned != 0 && field_pinned != field_attributes.len() {
					return Err(Error::new_spanned(
						fields,
						"wire ordinals on a named variant's fields are all-or-none",
					));
				}

				let ordered_fields: Vec<(usize, TokenStream2)> = if field_pinned != 0 {
					let mut ordered: Vec<(usize, u32)> = fields
						.named
						.iter()
						.enumerate()
						.map(|(position, _)| {
							(position, field_attributes[position].ordinal.unwrap_or(position as u32))
						})
						.collect();
					let mut seen = BTreeSet::new();
					for (position, ordinal) in &ordered {
						if !seen.insert(*ordinal) {
							return Err(Error::new_spanned(
								&fields.named[*position],
								"duplicate ordinal on a named variant's fields",
							));
						}
					}
					ordered.sort_by_key(|(_, ordinal)| *ordinal);
					let first_position = ordered[0].0;
					let first_ordinal = ordered[0].1;
					let first_ident = fields.named[first_position]
						.ident
						.as_ref()
						.expect("named fields always have identifiers");
					let first_message = format!(
						"named variant field ordinals must start at 0: `{first_ident}` has ordinal {first_ordinal}"
					);
					field_asserts.push(quote! {
						const _: () = assert!(#first_ordinal == 0, #first_message);
					});
					for pair in ordered.windows(2) {
						let previous_position = pair[0].0;
						let previous_ordinal = pair[0].1;
						let next_position = pair[1].0;
						let next_ordinal = pair[1].1;
						let previous_ty = &fields.named[previous_position].ty;
						let next_ident = fields.named[next_position]
							.ident
							.as_ref()
							.expect("named fields always have identifiers");
						let previous_ident = fields.named[previous_position]
							.ident
							.as_ref()
							.expect("named fields always have identifiers");
						let previous_span =
							field_type_span(previous_ty, field_attributes[previous_position].union);
						let message = format!(
							"named variant field ordinals must form a contiguous block: `{next_ident}` has ordinal {next_ordinal}, but `{previous_ident}` (ordinal {previous_ordinal}) does not end directly before it"
						);
						field_asserts.push(quote! {
							const _: () = assert!(
								#next_ordinal == #previous_ordinal + (#previous_span),
								#message,
							);
						});
					}
					ordered
						.into_iter()
						.map(|(position, ordinal)| (position, quote! { #ordinal as u32 }))
						.collect()
				} else {
					let mut current_ordinal = quote! { 0u32 };
					let mut ordered = Vec::with_capacity(fields.named.len());
					for (position, field) in fields.named.iter().enumerate() {
						ordered.push((position, current_ordinal.clone()));
						let span = field_type_span(&field.ty, field_attributes[position].union);
						current_ordinal = quote! { #current_ordinal + (#span) };
					}
					ordered
				};

				let field_fingerprints = ordered_fields.iter().map(|(position, local)| {
					let ty = &fields.named[*position].ty;
					let is_union = field_attributes[*position].union;
					let field_fingerprint = if is_union {
						quote! { <#ty as #codec::__private::union_layout::UnionField>::fingerprint(state); }
					} else {
						quote! { <#ty as #codec::__private::Field>::fingerprint(state); }
					};
					quote! {
						state.mix((#local) as u64);
						#field_fingerprint
					}
				});
				variant_fingerprints.push(quote! {
					state.mix(#codec::__private::fingerprint::TAG_GROUP_VARIANT);
					state.mix(#ordinal as u64);
					#(#field_fingerprints)*
				});

				let inner_specs = ordered_fields.iter().map(|(position, _)| {
					let ty = &fields.named[*position].ty;
					if field_attributes[*position].union {
						field_asserts.push(quote! {
							const _: () = assert!(
								<#ty as #codec::__private::union_layout::UnionField>::ORDINAL_COUNT >= 2,
								"a nested inline union needs at least two members",
							);
						});
						quote! {
							#codec::__private::union_layout::Spec::Union(
								<#ty as #codec::__private::union_layout::UnionField>::SPEC,
							)
						}
					} else {
						quote! { <#ty as #codec::__private::Field>::SPEC }
					}
				});
				spec_items.push(quote! {
					#codec::__private::union_layout::Spec::Group(&[#(#inner_specs),*])
				});

				let field_idents: Vec<Ident> = fields
					.named
					.iter()
					.map(|field| field.ident.clone().expect("named fields always have identifiers"))
					.collect();
				let ordered_idents: Vec<Ident> = ordered_fields
					.iter()
					.map(|(position, _)| fields.named[*position].ident.clone().expect("named field ident"))
					.collect();
				let field_encodes = ordered_fields.iter().enumerate().map(|(inner, (position, _))| {
					let ty = &fields.named[*position].ty;
					let field_ident = &ordered_idents[inner];
					let slot = start_slot + inner as u16;
					if field_attributes[*position].union {
						quote! {
							let child = context.child_node(node, #slot);
							<#ty as #codec::__private::union_layout::UnionField>::encode_union(
								#field_ident,
								builder,
								context,
								child,
							)?;
						}
					} else {
						quote! {
							let placement = context.field_placement(node, #slot);
							<#ty as #codec::__private::Field>::encode(#field_ident, builder, &placement)?;
						}
					}
				});
				let field_decodes = ordered_fields.iter().enumerate().map(|(inner, (position, _))| {
					let ty = &fields.named[*position].ty;
					let field_ident = &ordered_idents[inner];
					let slot = start_slot + inner as u16;
					if field_attributes[*position].union {
						quote! {
							#field_ident: <#ty as #codec::__private::union_layout::UnionField>::decode_union(
								&reader,
								context,
								context.child_node(node, #slot),
							)?
						}
					} else {
						quote! {
							#field_ident: <#ty as #codec::__private::Field>::decode(
								&reader,
								&context.field_placement(node, #slot),
							)?
						}
					}
				});
				let mut variant_span = quote! { 0u32 };
				for (position, _) in &ordered_fields {
					let span =
						field_type_span(&fields.named[*position].ty, field_attributes[*position].union);
					variant_span = quote! { #variant_span + (#span) };
				}
				ordinal_total = quote! { #ordinal_total + (#variant_span) };

				disc_arms.push(quote! { #name::#ident { .. } => #discriminant });
				encode_arms.push(quote! {
					#name::#ident { #(#field_idents),* } => {
						#(#field_encodes)*
					}
				});
				decode_arms.push(quote! {
					#discriminant => Ok(#name::#ident {
						#(#field_decodes,)*
					})
				});
				next_slot += fields.named.len() as u16;
			}
		}
	}

	let fingerprint_name = format_ident!("__cotter_fingerprint_{}", name.unraw());
	let tokens = quote! {
		#(#field_asserts)*

		#[allow(non_snake_case)]
		fn #fingerprint_name(state: &mut #codec::__private::fingerprint::Fingerprinter) {
			state.mix(#codec::__private::fingerprint::TAG_UNION);
			#(#variant_fingerprints)*
		}

		impl #codec::__private::union_layout::UnionField for #name {
			const SPEC: &'static [#codec::__private::union_layout::Spec] =
				&[#(#spec_items),*];
			const ORDINAL_COUNT: u16 = (#ordinal_total) as u16;
			fn fingerprint(state: &mut #codec::__private::fingerprint::Fingerprinter) {
				#fingerprint_name(state);
			}

			fn encode_union(
				&self,
				builder: &mut #codec::__private::EncodeStruct<'_>,
				context: &#codec::__private::union_layout::UnionContext,
				node: u16,
			) -> #codec::Result<()> {
				let discriminant: u16 = match self {
					#(#disc_arms,)*
				};
				let discriminant_offset = context.node(node).discriminant as usize;
				builder.set_data_field::<u16>(discriminant_offset, discriminant);
				match self {
					#(#encode_arms,)*
				}
				Ok(())
			}

			fn decode_union(
				reader: &#codec::__private::DecodeStruct<'_>,
				context: &#codec::__private::union_layout::UnionContext,
				node: u16,
			) -> #codec::Result<Self> {
				match reader.get_data_field::<u16>(context.node(node).discriminant as usize) {
					#(#decode_arms,)*
					other => Err(#codec::Error::failed(
						::std::format!(
							"unknown {} discriminant {}",
							::std::stringify!(#name),
							other,
						),
					)),
				}
			}
		}
	};

	let pipeline = pipeline_payload_enum(name, &variants, &codec)?;
	Ok(quote! { #tokens #pipeline })
}

fn pipeline_struct(
	name: &Ident,
	fields: &syn::punctuated::Punctuated<syn::Field, syn::token::Comma>,
	specs: &[Spec],
	pinned: bool,
	codec: &TokenStream2,
) -> TokenStream2 {
	let pipeline_ident = format_ident!("__Cotter{}Pipeline", name);
	let field_idents: Vec<_> = fields
		.iter()
		.map(|field| field.ident.clone().expect("named fields always have identifiers"))
		.collect();
	let field_types: Vec<_> = fields.iter().map(|field| field.ty.clone()).collect();
	let field_vis: Vec<_> = fields.iter().map(|field| field.vis.clone()).collect();
	let field_ordinals: Vec<TokenStream2> = if pinned {
		specs
			.iter()
			.map(|spec| {
				let ordinal = spec.ordinal;
				quote! { #ordinal as u32 }
			})
			.collect()
	} else {
		let mut current = quote! { 0u32 };
		let mut ordinals = Vec::with_capacity(specs.len());
		for spec in specs {
			ordinals.push(current.clone());
			let span = field_span(spec);
			current = quote! { #current + (#span) };
		}
		ordinals
	};
	let view_fields =
		field_idents.iter().zip(&field_types).zip(&field_vis).map(|((ident, ty), vis)| {
			quote! { #vis #ident: <#ty as #codec::__private::pipeline::Pipeline>::View }
		});
	let pipeline_fields =
		field_idents.iter().zip(&field_types).zip(&field_ordinals).map(|((ident, ty), ordinal)| {
			quote! {
				#ident: <#ty as #codec::__private::pipeline::Pipeline>::pipeline(
					&context.with_op(#codec::__private::pipeline::PromisedOp::field(#ordinal)),
				)
			}
		});
	let resolve_arms =
		field_idents.iter().zip(&field_types).zip(&field_ordinals).map(|((ident, ty), ordinal)| {
			quote! {
				if (first.value as u32) == (#ordinal) {
					return <#ty as #codec::__private::pipeline::PromisePath>::resolve_promise(
						&self.#ident,
						rest,
					);
				}
			}
		});
	quote! {
		#[doc(hidden)]
		pub struct #pipeline_ident {
			#(#view_fields),*
		}

		impl #codec::__private::pipeline::Pipeline for #name {
			type View = #pipeline_ident;

			fn pipeline(
				context: &#codec::__private::pipeline::PipelineContext,
			) -> Self::View {
				#pipeline_ident {
					#(#pipeline_fields),*
				}
			}
		}

		impl #codec::__private::pipeline::PromisePath for #name {
			fn resolve_promise(
				&self,
				path: &[#codec::__private::pipeline::PromisedOp],
			) -> ::core::result::Result<
				::core::option::Option<::std::boxed::Box<dyn ::std::any::Any + Send + Sync>>,
				#codec::__private::pipeline::PromisePathError,
			> {
				let Some((first, rest)) = path.split_first() else {
					return ::core::result::Result::Ok(::core::option::Option::None);
				};
				if first.kind != #codec::__private::pipeline::PromisedOpKind::Field {
					return ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					);
				}
				#(#resolve_arms)*
				::core::result::Result::Err(
					#codec::__private::pipeline::PromisePathError::InvalidPath,
				)
			}
		}
	}
}

fn pipeline_unit_enum(name: &Ident, codec: &TokenStream2) -> TokenStream2 {
	quote! {
		impl #codec::__private::pipeline::Pipeline for #name {
			type View = #codec::__private::pipeline::NoPipeline;

			fn pipeline(
				_context: &#codec::__private::pipeline::PipelineContext,
			) -> Self::View {
				#codec::__private::pipeline::NoPipeline
			}
		}

		impl #codec::__private::pipeline::PromisePath for #name {
			fn resolve_promise(
				&self,
				_path: &[#codec::__private::pipeline::PromisedOp],
			) -> ::core::result::Result<
				::core::option::Option<::std::boxed::Box<dyn ::std::any::Any + Send + Sync>>,
				#codec::__private::pipeline::PromisePathError,
			> {
				::core::result::Result::Err(
					#codec::__private::pipeline::PromisePathError::NotCapability,
				)
			}
		}
	}
}

fn pipeline_payload_enum(
	name: &Ident,
	variants: &[(Ident, &Fields, u32)],
	codec: &TokenStream2,
) -> Result<TokenStream2> {
	let pipeline_ident = format_ident!("__Cotter{}Pipeline", name);
	let enum_name = name.unraw().to_string();
	let enum_len = enum_name.chars().count();
	let mut methods = Vec::new();
	let mut variant_structs = Vec::new();
	let mut resolve_arms = Vec::new();
	let mut accessor_names: BTreeMap<String, &Ident> = BTreeMap::new();

	for (ident, fields, ordinal) in variants.iter() {
		let discriminant = *ordinal;
		let snake = ident.unraw().to_string().to_case(Case::Snake);
		let generates_accessor = match fields {
			Fields::Unit => false,
			Fields::Unnamed(fields) => !fields.unnamed.is_empty(),
			Fields::Named(fields) => !fields.named.is_empty(),
		};
		if generates_accessor {
			if let Some(previous) = accessor_names.insert(snake.clone(), ident) {
				return Err(Error::new_spanned(
					ident,
					format!(
						"enum variants `{}` and `{}` both generate pipeline accessor `{}`; rename one variant",
						previous.unraw(),
						ident.unraw(),
						snake,
					),
				));
			}
		}
		match fields {
			Fields::Unit => {
				resolve_arms.push(quote! {
					(#name::#ident, #discriminant) => ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					)
				});
			}
			Fields::Unnamed(fields) if fields.unnamed.is_empty() => {
				resolve_arms.push(quote! {
					(#name::#ident(), #discriminant) => ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					)
				});
			}
			Fields::Unnamed(fields) => {
				let ty = &fields.unnamed[0].ty;
				let method = pipeline_accessor_ident(ident, &snake)?;
				methods.push(quote! {
					pub fn #method(&self) -> <#ty as #codec::__private::pipeline::Pipeline>::View {
						<#ty as #codec::__private::pipeline::Pipeline>::pipeline(
							&self.context.with_op(
								#codec::__private::pipeline::PromisedOp::variant(#discriminant),
							),
						)
					}
				});
				resolve_arms.push(quote! {
					(#name::#ident(value), #discriminant) => {
						<#ty as #codec::__private::pipeline::PromisePath>::resolve_promise(value, rest)
					}
				});
			}
			Fields::Named(fields) if fields.named.is_empty() => {
				resolve_arms.push(quote! {
					(#name::#ident {}, #discriminant) => ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					)
				});
			}
			Fields::Named(fields) => {
				let method = pipeline_accessor_ident(ident, &snake)?;
				let variant_name = ident.unraw().to_string();
				let variant_len = variant_name.chars().count();
				let variant_ident = format_ident!(
					"__Cotter{}e{}V{}_{}_{}VariantFields",
					enum_len,
					enum_name,
					discriminant,
					variant_len,
					variant_name,
				);
				let field_idents: Vec<_> = fields
					.named
					.iter()
					.map(|field| field.ident.clone().expect("named fields always have identifiers"))
					.collect();
				let field_types: Vec<_> = fields.named.iter().map(|field| field.ty.clone()).collect();
				let field_attributes: Vec<_> =
					fields.named.iter().map(|field| field_attr(&field.attrs)).collect::<Result<Vec<_>>>()?;
				let field_pinned = field_attributes.iter().any(|attribute| attribute.ordinal.is_some());
				let field_ordinals: Vec<TokenStream2> = if field_pinned {
					field_attributes
						.iter()
						.enumerate()
						.map(|(position, attribute)| {
							let ordinal = attribute.ordinal.unwrap_or(position as u32);
							quote! { #ordinal as u32 }
						})
						.collect()
				} else {
					let mut current_ordinal = quote! { 0u32 };
					let mut ordinals = Vec::with_capacity(fields.named.len());
					for (position, field) in fields.named.iter().enumerate() {
						ordinals.push(current_ordinal.clone());
						let span = field_type_span(&field.ty, field_attributes[position].union);
						current_ordinal = quote! { #current_ordinal + (#span) };
					}
					ordinals
				};
				let view_fields = field_idents.iter().zip(&field_types).map(|(ident, ty)| {
					quote! { pub #ident: <#ty as #codec::__private::pipeline::Pipeline>::View }
				});
				let view_fields_init = field_idents.iter().zip(&field_types).zip(&field_ordinals).map(
					|((ident, ty), ordinal)| {
						quote! {
							#ident: <#ty as #codec::__private::pipeline::Pipeline>::pipeline(
								&context.with_op(
									#codec::__private::pipeline::PromisedOp::field(#ordinal),
								),
							)
						}
					},
				);
				variant_structs.push(quote! {
					#[doc(hidden)]
					pub struct #variant_ident {
						#(#view_fields),*
					}
				});
				methods.push(quote! {
					pub fn #method(&self) -> #variant_ident {
						let context = self.context.with_op(
							#codec::__private::pipeline::PromisedOp::variant(#discriminant),
						);
						#variant_ident {
							#(#view_fields_init),*
						}
					}
				});
				let field_bindings: Vec<_> =
					(0..field_idents.len()).map(|index| format_ident!("__cotter_field_{}", index)).collect();
				let field_arms = field_bindings.iter().zip(&field_types).zip(&field_ordinals).map(
					|((binding, ty), ordinal)| {
						quote! {
							if (__cotter_next.value as u32) == (#ordinal) {
								return <#ty as #codec::__private::pipeline::PromisePath>::resolve_promise(
									#binding,
									__cotter_rest,
								);
							}
						}
					},
				);
				let bindings = field_idents
					.iter()
					.zip(&field_bindings)
					.map(|(field, binding)| quote! { #field: #binding });
				resolve_arms.push(quote! {
					(#name::#ident { #(#bindings),* }, #discriminant) => {
						let Some((__cotter_next, __cotter_rest)) = rest.split_first() else {
							return ::core::result::Result::Err(
								#codec::__private::pipeline::PromisePathError::InvalidPath,
							);
						};
						if __cotter_next.kind != #codec::__private::pipeline::PromisedOpKind::Field {
							return ::core::result::Result::Err(
								#codec::__private::pipeline::PromisePathError::InvalidPath,
							);
						}
						#(#field_arms)*
						::core::result::Result::Err(
							#codec::__private::pipeline::PromisePathError::InvalidPath,
						)
					}
				});
			}
		}
	}

	Ok(quote! {
		#[doc(hidden)]
		pub struct #pipeline_ident {
			context: #codec::__private::pipeline::PipelineContext,
		}

		impl #pipeline_ident {
			#(#methods)*
		}

		#(#variant_structs)*

		impl #codec::__private::pipeline::Pipeline for #name {
			type View = #pipeline_ident;

			fn pipeline(
				context: &#codec::__private::pipeline::PipelineContext,
			) -> Self::View {
				#pipeline_ident {
					context: context.clone(),
				}
			}
		}

		impl #codec::__private::pipeline::PromisePath for #name {
			fn resolve_promise(
				&self,
				path: &[#codec::__private::pipeline::PromisedOp],
			) -> ::core::result::Result<
				::core::option::Option<::std::boxed::Box<dyn ::std::any::Any + Send + Sync>>,
				#codec::__private::pipeline::PromisePathError,
			> {
				let Some((first, rest)) = path.split_first() else {
					return ::core::result::Result::Ok(::core::option::Option::None);
				};
				if first.kind != #codec::__private::pipeline::PromisedOpKind::Variant {
					return ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					);
				}
				match (self, first.value as u32) {
					#(#resolve_arms,)*
					_ => ::core::result::Result::Err(
						#codec::__private::pipeline::PromisePathError::InvalidPath,
					),
				}
			}
		}
	})
}
fn pipeline_accessor_ident(variant: &Ident, snake: &str) -> Result<Ident> {
	// Keywords and reserved words need a raw identifier, and some (`self`, `super`,
	// `crate`, `Self`) cannot be raw. Keep the list explicit because `syn::parse_str::<Ident>`
	// accepts keywords that Rust 2024 rejects as method names.
	let keyword = matches!(
		snake,
		"as"
			| "async"
			| "await"
			| "break"
			| "const"
			| "continue"
			| "crate"
			| "dyn"
			| "else"
			| "enum"
			| "extern"
			| "false"
			| "fn"
			| "for"
			| "gen"
			| "if"
			| "impl"
			| "in"
			| "let"
			| "loop"
			| "match"
			| "mod"
			| "move"
			| "mut"
			| "pub"
			| "ref"
			| "return"
			| "self"
			| "Self"
			| "static"
			| "struct"
			| "super"
			| "trait"
			| "true"
			| "try"
			| "type"
			| "unsafe"
			| "use"
			| "where"
			| "while"
			| "abstract"
			| "become"
			| "box"
			| "do"
			| "final"
			| "macro"
			| "override"
			| "priv"
			| "typeof"
			| "unsized"
			| "virtual"
			| "yield"
	);
	if !keyword {
		if let Ok(ident) = syn::parse_str::<Ident>(snake) {
			return Ok(ident);
		}
	}
	if matches!(snake, "self" | "Self" | "super" | "crate") {
		return Err(invalid_accessor_error(variant, snake));
	}
	match syn::parse_str::<Ident>(&format!("r#{snake}")) {
		Ok(ident) => Ok(ident),
		Err(_) => Err(invalid_accessor_error(variant, snake)),
	}
}

fn invalid_accessor_error(variant: &Ident, snake: &str) -> Error {
	Error::new_spanned(
		variant,
		format!(
			"enum variant `{}` generates invalid pipeline accessor `{snake}`; rename the variant",
			variant.unraw(),
		),
	)
}

fn check_ordinals(specs: &[Spec]) -> Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		if !seen.insert(spec.ordinal) {
			return Err(Error::new_spanned(&spec.ident, "duplicate ordinal: ordinals must be unique"));
		}
	}
	for expected in 0..specs.len() as u32 {
		if seen.contains(&expected) {
			continue;
		}

		// The declaration that skipped the missing ordinal is the one carrying the next ordinal.
		let offender =
			specs.iter().filter(|spec| spec.ordinal > expected).min_by_key(|spec| spec.ordinal);
		let message = match offender {
			Some(spec) => format!(
				"ordinals must be sequential with no holes, starting at 0: ordinal {expected} is missing before `{}` (ordinal {})",
				spec.ident, spec.ordinal,
			),
			None => format!(
				"ordinals must be sequential with no holes, starting at 0: ordinal {expected} is missing",
			),
		};
		let span = offender.map_or(&specs[0].ident, |spec| &spec.ident);
		return Err(Error::new_spanned(span, message));
	}
	Ok(())
}

fn ordinal(attributes: &[syn::Attribute]) -> Result<Option<u32>> {
	let mut ordinal = None;
	for attribute in attributes {
		if !attribute.path().is_ident("cotter") {
			continue;
		}
		attribute.parse_nested_meta(|meta| {
			if meta.path.is_ident("ordinal") {
				let value: LitInt = meta.value()?.parse()?;
				ordinal = Some(value.base10_parse()?);
				Ok(())
			} else {
				Err(meta.error("unsupported `cotter` attribute"))
			}
		})?;
	}
	Ok(ordinal)
}

#[cfg(test)]
mod tests {
	use super::expand;

	use syn::{DeriveInput, parse_str};

	fn error(source: &str) -> String {
		let input = parse_str::<DeriveInput>(source).expect("parse input");
		match expand(input) {
			Ok(_) => panic!("expected the derive to reject the input"),
			Err(error) => error.to_string(),
		}
	}

	#[test]
	fn mixed_ordinals_are_rejected_for_structs() {
		let message = error("struct Mixed { a: u8, #[cotter(ordinal = 1)] b: u8 }");
		assert!(message.contains("all-or-none"), "{message}");
	}

	#[test]
	fn mixed_ordinals_are_rejected_for_enums() {
		let message = error("enum Mixed { A, #[cotter(ordinal = 1)] B }");
		assert!(message.contains("all-or-none"), "{message}");
	}

	#[test]
	fn duplicate_ordinals_are_rejected() {
		let message =
			error("struct Duplicate { #[cotter(ordinal = 0)] a: u8, #[cotter(ordinal = 0)] b: u8 }");
		assert!(message.contains("duplicate ordinal"), "{message}");
	}

	#[test]
	fn a_hole_names_the_field_that_skipped_the_ordinal() {
		let input = parse_str::<DeriveInput>(
			"struct Hole { #[cotter(ordinal = 0)] a: u8, #[cotter(ordinal = 2)] b: u8 }",
		)
		.expect("parse input");
		let tokens = expand(input).expect("expand").to_string();
		assert!(tokens.contains("must form a contiguous block"), "{tokens}");
		assert!(tokens.contains("`b`"), "{tokens}");
	}

	#[test]
	fn a_union_needs_at_least_two_variants() {
		let message = error("enum One { A(u8) }");
		assert!(message.contains("at least two variants"), "{message}");
	}

	#[test]
	fn named_variant_field_ordinals_must_be_contiguous() {
		let input = parse_str::<DeriveInput>(
			"enum Payload { A, B { #[cotter(ordinal = 0)] x: u8, #[cotter(ordinal = 2)] y: u8 } }",
		)
		.expect("parse input");
		let tokens = expand(input).expect("expand").to_string();
		assert!(tokens.contains("must form a contiguous block"), "{tokens}");
		assert!(tokens.contains("`y`"), "{tokens}");
	}

	#[test]
	fn named_variant_field_ordinals_are_all_or_none() {
		let message = error("enum Payload { A, B { x: u8, #[cotter(ordinal = 1)] y: u8 } }");
		assert!(message.contains("all-or-none"), "{message}");
	}

	#[test]
	fn cotter_attributes_belong_on_the_variant() {
		let message = error("enum Payload { A(#[cotter(ordinal = 1)] u8), B }");
		assert!(message.contains("on the variant"), "{message}");
	}

	#[test]
	fn named_variant_fields_accept_nested_unions() {
		let input = parse_str::<DeriveInput>("enum Payload { A, B { #[cotter(union)] x: u8 } }")
			.expect("parse input");
		let tokens = expand(input).expect("expand").to_string();
		assert!(tokens.contains("UnionField"), "{tokens}");
	}

	#[test]
	fn tuple_variant_fields_accept_nested_unions() {
		let input =
			parse_str::<DeriveInput>("enum Payload { A(#[cotter(union)] u8), B }").expect("parse input");
		let tokens = expand(input).expect("expand").to_string();
		assert!(tokens.contains("UnionField"), "{tokens}");
	}

	#[test]
	fn payload_enums_use_all_or_none_ordinals() {
		let message = error("enum Payload { A, #[cotter(ordinal = 1)] B(u8) }");
		assert!(message.contains("all-or-none"), "{message}");
	}

	#[test]
	fn multi_field_tuple_variants_are_rejected() {
		let message = error("enum Payload { A(u8, u8), B }");
		assert!(message.contains("at most one field"), "{message}");
	}

	#[test]
	fn pinned_and_unpinned_layouts_are_accepted() {
		for source in [
			"struct Plain { a: u8, b: u16 }",
			"struct Pinned { #[cotter(ordinal = 1)] a: u8, #[cotter(ordinal = 0)] b: u16 }",
			"enum PlainEnum { A, B }",
		] {
			let input = parse_str::<DeriveInput>(source).expect("parse input");
			assert!(expand(input).is_ok(), "{source}");
		}
	}
}
