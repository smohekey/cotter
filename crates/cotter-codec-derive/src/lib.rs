//! `#[derive(Capnp)]` for `cotter-codec`.
//!
//! The derive computes nothing at run time: it emits a const layout (using the same algorithm as
//! the Cap'n Proto compiler), the field codecs, and the small reader/builder plumbing that lets
//! `capnp`'s message and list machinery use the type.

use std::collections::BTreeSet;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote};
use syn::{DeriveInput, Error, Fields, Ident, LitInt, Result, Type};

#[proc_macro_derive(Capnp, attributes(cotter))]
pub fn derive_capnp(input: TokenStream) -> TokenStream {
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
	optional: bool,
}

fn is_option(ty: &Type) -> bool {
	let Type::Path(path) = ty else {
		return false;
	};
	let Some(segment) = path.path.segments.last() else {
		return false;
	};
	if segment.ident != "Option" {
		return false;
	}
	matches!(
		&segment.arguments,
		syn::PathArguments::AngleBracketed(arguments) if arguments.args.len() == 1
	)
}

fn field_span(spec: &Spec) -> TokenStream2 {
	let ty = &spec.ty;
	if spec.union {
		quote! {
			<#ty as ::cotter_codec::union_layout::UnionField>::ORDINAL_COUNT as u32
		}
	} else if spec.optional {
		quote! {
			<#ty as ::cotter_codec::OptionalField>::ORDINAL_COUNT as u32
		}
	} else {
		quote! { 1u32 }
	}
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
	if pinned != 0 && pinned != attributes.len() {
		return Err(Error::new_spanned(
			&input.ident,
			"wire ordinals are all-or-none: give every field a `#[cotter(ordinal = N)]` or none of them",
		));
	}

	let mut specs = Vec::with_capacity(fields.len());
	for (position, field) in fields.iter().enumerate() {
		specs.push(Spec {
			ident: field.ident.clone().expect("named fields always have identifiers"),
			ty: field.ty.clone(),
			ordinal: attributes[position].ordinal.unwrap_or(position as u32),
			union: attributes[position].union,
			optional: !attributes[position].union && is_option(&field.ty),
		});
	}

	let name = &input.ident;
	let reader = format_ident!("__Cotter{}Reader", name);
	let builder = format_ident!("__Cotter{}Builder", name);
	let upper = name.to_string().to_uppercase();

	let (setup, encode, decode, struct_size) = if specs.iter().any(|spec| spec.union || spec.optional)
	{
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
			let first_ordinal = specs[order[0]].ordinal;
			ordinal_asserts.push(quote! {
				const _: () = assert!(
					#first_ordinal == 0,
					"wire ordinals must start at 0",
				);
			});
			for pair in order.windows(2) {
				let previous = &specs[pair[0]];
				let next = &specs[pair[1]];
				let previous_ordinal = previous.ordinal;
				let next_ordinal = next.ordinal;
				let span = field_span(previous);
				ordinal_asserts.push(quote! {
					const _: () = assert!(
						#next_ordinal == #previous_ordinal + #span,
						"wire ordinals must form a contiguous block, including inline union members",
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
					::cotter_codec::union_layout::Spec::Union(
						<#ty as ::cotter_codec::union_layout::UnionField>::SPEC,
					)
				}
			} else if spec.optional {
				quote! {
					<#ty as ::cotter_codec::OptionalField>::SPEC
				}
			} else {
				quote! {
					::cotter_codec::union_layout::Spec::from_wire(
						<#ty as ::cotter_codec::Field>::WIRE,
					)
				}
			}
		});
		let mut setup = quote! {
			const #specs_name: &[::cotter_codec::union_layout::Spec] = &[#(#spec_items),*];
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
						<#ty as ::cotter_codec::union_layout::UnionField>::ORDINAL_COUNT >= 2,
						"an inline union needs at least two members",
					);
				});
				let context = format_ident!("__COTTER_CONTEXT_{}_{}", upper, index);
				setup.extend(quote! {
					const #context: ::cotter_codec::union_layout::UnionContext =
						::cotter_codec::union_layout::union_context(#specs_name, #position as u16);
				});
				encode.push(quote! {
					<#ty as ::cotter_codec::union_layout::UnionField>::encode_union(
						&self.#ident,
						builder,
						&#context,
					)?;
				});
				decode.push(quote! {
					#ident: <#ty as ::cotter_codec::union_layout::UnionField>::decode_union(
						&reader,
						&#context,
					)?
				});
			} else if spec.optional {
				let placement = format_ident!("__COTTER_PLACEMENT_{}_{}", upper, index);
				setup.extend(quote! {
					const #placement: ::cotter_codec::union_layout::FieldPlacement =
						::cotter_codec::union_layout::field_placement(#specs_name, #position as u16);
				});
				encode.push(quote! {
					<#ty as ::cotter_codec::OptionalField>::encode_optional(
						&self.#ident,
						builder,
						&#placement,
					)?;
				});
				decode.push(quote! {
					#ident: <#ty as ::cotter_codec::OptionalField>::decode_optional(
						&reader,
						&#placement,
					)?
				});
			} else {
				let offset = format_ident!("__COTTER_OFFSET_{}_{}", upper, index);
				setup.extend(quote! {
					const #offset: u32 = ::cotter_codec::union_layout::offset_of(
						#specs_name,
						&[#position as u16],
					);
				});
				encode.push(quote! {
					<#ty as ::cotter_codec::Field>::encode(&self.#ident, builder, #offset)?;
				});
				decode.push(quote! {
					#ident: <#ty as ::cotter_codec::Field>::decode(&reader, #offset)?
				});
			}
		}

		let struct_size = quote! {
			::cotter_codec::union_layout::struct_size(#specs_name)
		};
		(setup, encode, decode, struct_size)
	} else {
		check_ordinals(&specs)?;

		let count = specs.len();
		let ordered: Vec<&Spec> = {
			let mut ordered: Vec<&Spec> = specs.iter().collect();
			ordered.sort_by_key(|spec| spec.ordinal);
			ordered
		};

		let layout_name = format_ident!("__COTTER_LAYOUT_{}", upper);
		let wire = ordered.iter().map(|spec| {
			let ty = &spec.ty;
			quote! { <#ty as ::cotter_codec::Field>::WIRE }
		});
		let encode: Vec<_> = specs
			.iter()
			.map(|spec| {
				let ident = &spec.ident;
				let ty = &spec.ty;
				let ordinal = spec.ordinal as usize;
				quote! {
					<#ty as ::cotter_codec::Field>::encode(
						&self.#ident,
						builder,
						#layout_name.offsets[#ordinal],
					)?;
				}
			})
			.collect();
		let decode: Vec<_> = specs
			.iter()
			.map(|spec| {
				let ident = &spec.ident;
				let ty = &spec.ty;
				let ordinal = spec.ordinal as usize;
				quote! {
					#ident: <#ty as ::cotter_codec::Field>::decode(
						&reader,
						#layout_name.offsets[#ordinal],
					)?
				}
			})
			.collect();
		let ordinal_name = format_ident!("__COTTER_ORDINALS_{}", upper);
		let setup = quote! {
			const #layout_name: ::cotter_codec::LayoutSpec<#count> =
				::cotter_codec::layout([#(#wire),*]);
			#[allow(dead_code)]
			const #ordinal_name: u32 = #count as u32;
		};
		let struct_size = quote! { #layout_name.struct_size() };
		(setup, encode, decode, struct_size)
	};

	let tokens = quote! {
		#setup

		impl ::cotter_codec::Codec for #name {
			const STRUCT_SIZE: ::cotter_codec::capnp::private::layout::StructSize =
				#struct_size;

			type Init<'a> = #builder<'a>;

			fn encode_into(
				&self,
				builder: &mut ::cotter_codec::capnp::private::layout::StructBuilder<'_>,
			) -> ::cotter_codec::capnp::Result<()> {
				#(#encode)*
				Ok(())
			}

			fn decode_from(
				reader: ::cotter_codec::capnp::private::layout::StructReader<'_>,
			) -> ::cotter_codec::capnp::Result<Self> {
				Ok(Self { #(#decode,)* })
			}

			fn decode_root(
				reader: &::cotter_codec::capnp::message::Reader<
					::cotter_codec::capnp::serialize::OwnedSegments,
				>,
			) -> ::cotter_codec::capnp::Result<Self> {
				let root = reader.get_root::<#reader<'_>>()?;
				Self::decode_from(
					::cotter_codec::capnp::traits::IntoInternalStructReader::into_internal_struct_reader(root),
				)
			}
		}

		impl ::cotter_codec::Field for #name {
			const WIRE: ::cotter_codec::Wire = ::cotter_codec::Wire::Pointer;

			fn encode(
				&self,
				builder: &mut ::cotter_codec::capnp::private::layout::StructBuilder<'_>,
				offset: u32,
			) -> ::cotter_codec::capnp::Result<()> {
				let mut builder = builder
					.reborrow()
					.get_pointer_field(offset as usize)
					.init_struct(<Self as ::cotter_codec::Codec>::STRUCT_SIZE);
				<Self as ::cotter_codec::Codec>::encode_into(self, &mut builder)
			}

			fn decode(
				reader: &::cotter_codec::capnp::private::layout::StructReader<'_>,
				offset: u32,
			) -> ::cotter_codec::capnp::Result<Self> {
				let reader = reader.get_pointer_field(offset as usize).get_struct(None)?;
				<Self as ::cotter_codec::Codec>::decode_from(reader)
			}
		}

		impl ::cotter_codec::PointerValue for #name {}

		impl ::cotter_codec::VecElement for #name {
			fn encode_vec(
				values: &[Self],
				pointer: ::cotter_codec::capnp::private::layout::PointerBuilder<'_>,
			) -> ::cotter_codec::capnp::Result<()> {
				let mut list: ::cotter_codec::capnp::struct_list::Builder<'_, Self> =
					::cotter_codec::capnp::traits::FromPointerBuilder::init_pointer(
						pointer,
						values.len() as u32,
					);
				for (index, value) in values.iter().enumerate() {
					let element = list.reborrow().get(index as u32);
					let mut element: ::cotter_codec::capnp::private::layout::StructBuilder<'_> =
						element.into();
					<Self as ::cotter_codec::Codec>::encode_into(value, &mut element)?;
				}
				Ok(())
			}

			fn decode_vec(
				pointer: &::cotter_codec::capnp::private::layout::PointerReader<'_>,
			) -> ::cotter_codec::capnp::Result<Vec<Self>> {
				let list: ::cotter_codec::capnp::struct_list::Reader<'_, Self> =
					::cotter_codec::capnp::traits::FromPointerReader::get_from_pointer(
						pointer,
						None,
					)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					let reader =
						::cotter_codec::capnp::traits::IntoInternalStructReader::into_internal_struct_reader(
							list.get(index),
						);
					values.push(<Self as ::cotter_codec::Codec>::decode_from(reader)?);
				}
				Ok(values)
			}
		}

		#[doc(hidden)]
		pub struct #reader<'a>(
			::cotter_codec::capnp::private::layout::StructReader<'a>,
		);

		#[doc(hidden)]
		pub struct #builder<'a>(
			::cotter_codec::capnp::private::layout::StructBuilder<'a>,
		);

		impl<'a> ::core::convert::From<
			::cotter_codec::capnp::private::layout::StructReader<'a>,
		> for #reader<'a> {
			fn from(
				reader: ::cotter_codec::capnp::private::layout::StructReader<'a>,
			) -> Self {
				Self(reader)
			}
		}

		impl<'a> ::core::convert::From<
			::cotter_codec::capnp::private::layout::StructBuilder<'a>,
		> for #builder<'a> {
			fn from(
				builder: ::cotter_codec::capnp::private::layout::StructBuilder<'a>,
			) -> Self {
				Self(builder)
			}
		}

		impl<'a> ::core::convert::From<#builder<'a>>
			for ::cotter_codec::capnp::private::layout::StructBuilder<'a>
		{
			fn from(builder: #builder<'a>) -> Self {
				builder.0
			}
		}

		impl<'a> ::cotter_codec::capnp::traits::HasStructSize for #builder<'a> {
			const STRUCT_SIZE: ::cotter_codec::capnp::private::layout::StructSize =
				<#name as ::cotter_codec::Codec>::STRUCT_SIZE;
		}

		impl<'a> ::cotter_codec::capnp::traits::IntoInternalStructReader<'a>
			for #reader<'a>
		{
			fn into_internal_struct_reader(
				self,
			) -> ::cotter_codec::capnp::private::layout::StructReader<'a> {
				self.0
			}
		}

		impl<'a> ::cotter_codec::capnp::traits::FromPointerReader<'a> for #reader<'a> {
			fn get_from_pointer(
				reader: &::cotter_codec::capnp::private::layout::PointerReader<'a>,
				default: ::core::option::Option<&'a [::cotter_codec::capnp::Word]>,
			) -> ::cotter_codec::capnp::Result<Self> {
				Ok(Self(reader.get_struct(default)?))
			}
		}

		impl<'a> ::cotter_codec::capnp::traits::FromPointerBuilder<'a> for #builder<'a> {
			fn init_pointer(
				builder: ::cotter_codec::capnp::private::layout::PointerBuilder<'a>,
				_size: u32,
			) -> Self {
				Self(builder.init_struct(<#name as ::cotter_codec::Codec>::STRUCT_SIZE))
			}

			fn get_from_pointer(
				builder: ::cotter_codec::capnp::private::layout::PointerBuilder<'a>,
				default: ::core::option::Option<&'a [::cotter_codec::capnp::Word]>,
			) -> ::cotter_codec::capnp::Result<Self> {
				Ok(Self(builder.get_struct(
					<#name as ::cotter_codec::Codec>::STRUCT_SIZE,
					default,
				)?))
			}
		}

		impl<'a> ::cotter_codec::capnp::traits::SetterInput<#name> for #reader<'a> {
			fn set_pointer_builder(
				mut pointer: ::cotter_codec::capnp::private::layout::PointerBuilder<'_>,
				value: Self,
				canonicalize: bool,
			) -> ::cotter_codec::capnp::Result<()> {
				pointer.set_struct(&value.0, canonicalize)
			}
		}

		impl ::cotter_codec::capnp::introspect::Introspect for #name {
			fn introspect() -> ::cotter_codec::capnp::introspect::Type {
				::cotter_codec::capnp::introspect::TypeVariant::Void.into()
			}
		}

		impl ::cotter_codec::capnp::traits::OwnedStruct for #name {
			type Reader<'a> = #reader<'a>;
			type Builder<'a> = #builder<'a>;
		}

		impl ::cotter_codec::capnp::traits::Owned for #name {
			type Reader<'a> = #reader<'a>;
			type Builder<'a> = #builder<'a>;
		}
	};

	Ok(tokens)
}

fn expand_enum(input: &DeriveInput, data: &syn::DataEnum) -> Result<TokenStream2> {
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
			optional: false,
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
		quote! { ::cotter_codec::union_layout::Spec::Void }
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

	let tokens = quote! {
		impl ::cotter_codec::Field for #name {
			const WIRE: ::cotter_codec::Wire = ::cotter_codec::Wire::Data(4);

			fn encode(
				&self,
				builder: &mut ::cotter_codec::capnp::private::layout::StructBuilder<'_>,
				offset: u32,
			) -> ::cotter_codec::capnp::Result<()> {
				let value: u16 = match self {
					#(#encode_arms,)*
				};
				builder.set_data_field::<u16>(offset as usize, value);
				Ok(())
			}

			fn decode(
				reader: &::cotter_codec::capnp::private::layout::StructReader<'_>,
				offset: u32,
			) -> ::cotter_codec::capnp::Result<Self> {
				match reader.get_data_field::<u16>(offset as usize) {
					#(#decode_arms,)*
					other => Err(::cotter_codec::capnp::Error::failed(
						::std::format!(
							"unknown {} value {}",
							::std::stringify!(#name),
							other,
						),
					)),
				}
			}
		}

		impl ::cotter_codec::VecElement for #name {
			fn encode_vec(
				values: &[Self],
				pointer: ::cotter_codec::capnp::private::layout::PointerBuilder<'_>,
			) -> ::cotter_codec::capnp::Result<()> {
				let mut list: ::cotter_codec::capnp::primitive_list::Builder<'_, u16> =
					::cotter_codec::capnp::traits::FromPointerBuilder::init_pointer(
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
				pointer: &::cotter_codec::capnp::private::layout::PointerReader<'_>,
			) -> ::cotter_codec::capnp::Result<Vec<Self>> {
				let list: ::cotter_codec::capnp::primitive_list::Reader<'_, u16> =
					::cotter_codec::capnp::traits::FromPointerReader::get_from_pointer(
						pointer,
						None,
					)?;
				let mut values = Vec::with_capacity(list.len() as usize);
				for index in 0..list.len() {
					let raw = list.get(index);
					let value = match raw {
						#(#list_decode_arms,)*
						other => {
							return Err(::cotter_codec::capnp::Error::failed(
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
		impl ::cotter_codec::union_layout::UnionField for #name {
			const SPEC: &'static [::cotter_codec::union_layout::Spec] =
				&[#(#union_spec_items),*];
			const ORDINAL_COUNT: u16 = #union_ordinal_count;

			fn encode_union(
				&self,
				builder: &mut ::cotter_codec::capnp::private::layout::StructBuilder<'_>,
				context: &::cotter_codec::union_layout::UnionContext,
			) -> ::cotter_codec::capnp::Result<()> {
				let value: u16 = match self {
					#(#union_disc_arms,)*
				};
				builder.set_data_field::<u16>(context.discriminant as usize, value);
				Ok(())
			}

			fn decode_union(
				reader: &::cotter_codec::capnp::private::layout::StructReader<'_>,
				context: &::cotter_codec::union_layout::UnionContext,
			) -> ::cotter_codec::capnp::Result<Self> {
				match reader.get_data_field::<u16>(context.discriminant as usize) {
					#(#union_decode_arms,)*
					other => Err(::cotter_codec::capnp::Error::failed(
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

	Ok(quote! { #tokens #union_tokens })
}

fn expand_payload_enum(input: &DeriveInput, data: &syn::DataEnum) -> Result<TokenStream2> {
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
	let mut next_offset = 0usize;

	for (index, (ident, fields, _)) in variants.iter().enumerate() {
		let discriminant = index as u16;
		match fields {
			Fields::Unit => {
				spec_items.push(quote! { ::cotter_codec::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident => #discriminant });
				encode_arms.push(quote! { #name::#ident => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident) });
				next_offset += 1;
			}
			Fields::Unnamed(fields) if fields.unnamed.is_empty() => {
				spec_items.push(quote! { ::cotter_codec::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident() => #discriminant });
				encode_arms.push(quote! { #name::#ident() => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident()) });
				next_offset += 1;
			}
			Fields::Unnamed(fields) => {
				let field_attributes = field_attr(&fields.unnamed[0].attrs)?;
				if field_attributes.ordinal.is_some() || field_attributes.union {
					return Err(Error::new_spanned(
						&fields.unnamed[0],
						"put `#[cotter(...)]` on the variant, not on its single field",
					));
				}
				let ty = &fields.unnamed[0].ty;
				let start = next_offset;
				spec_items.push(quote! {
					::cotter_codec::union_layout::Spec::from_wire(
						<#ty as ::cotter_codec::Field>::WIRE,
					)
				});
				disc_arms.push(quote! { #name::#ident(..) => #discriminant });
				encode_arms.push(quote! {
					#name::#ident(value) => {
						<#ty as ::cotter_codec::Field>::encode(
							value,
							builder,
							context.offsets[#start],
						)?;
					}
				});
				decode_arms.push(quote! {
					#discriminant => Ok(#name::#ident(
						<#ty as ::cotter_codec::Field>::decode(
							&reader,
							context.offsets[#start],
						)?,
					))
				});
				next_offset += 1;
			}
			Fields::Named(fields) if fields.named.is_empty() => {
				spec_items.push(quote! { ::cotter_codec::union_layout::Spec::Void });
				disc_arms.push(quote! { #name::#ident {} => #discriminant });
				encode_arms.push(quote! { #name::#ident {} => {} });
				decode_arms.push(quote! { #discriminant => Ok(#name::#ident {}) });
				next_offset += 1;
			}
			Fields::Named(fields) => {
				let start = next_offset;

				let mut field_attributes = Vec::with_capacity(fields.named.len());
				for field in fields.named.iter() {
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
				if field_attributes.iter().any(|attribute| attribute.union) {
					return Err(Error::new_spanned(
						fields,
						"inline unions cannot be nested inside a named variant",
					));
				}

				let mut ordered_fields: Vec<(usize, u32)> = fields
					.named
					.iter()
					.enumerate()
					.map(|(position, _)| {
						(position, field_attributes[position].ordinal.unwrap_or(position as u32))
					})
					.collect();
				let mut seen = BTreeSet::new();
				for (position, ordinal) in &ordered_fields {
					if !seen.insert(*ordinal) {
						return Err(Error::new_spanned(
							&fields.named[*position],
							"duplicate ordinal on a named variant's fields",
						));
					}
				}
				for expected in 0..ordered_fields.len() as u32 {
					if !seen.contains(&expected) {
						return Err(Error::new_spanned(
							fields,
							"ordinals on a named variant's fields must be sequential with no holes",
						));
					}
				}
				ordered_fields.sort_by_key(|(_, ordinal)| *ordinal);

				let inner_specs = ordered_fields.iter().map(|(position, _)| {
					let ty = &fields.named[*position].ty;
					quote! {
						::cotter_codec::union_layout::Spec::from_wire(
							<#ty as ::cotter_codec::Field>::WIRE,
						)
					}
				});
				spec_items.push(quote! {
					::cotter_codec::union_layout::Spec::Group(&[#(#inner_specs),*])
				});

				let field_idents: Vec<Ident> = ordered_fields
					.iter()
					.map(|(position, _)| {
						fields.named[*position].ident.clone().expect("named fields always have identifiers")
					})
					.collect();
				let field_encodes = ordered_fields.iter().enumerate().map(|(inner, (position, _))| {
					let ty = &fields.named[*position].ty;
					let field_ident = &field_idents[inner];
					let offset = start + inner;
					quote! {
						<#ty as ::cotter_codec::Field>::encode(
							#field_ident,
							builder,
							context.offsets[#offset],
						)?;
					}
				});
				let field_decodes = ordered_fields.iter().enumerate().map(|(inner, (position, _))| {
					let ty = &fields.named[*position].ty;
					let field_ident = &field_idents[inner];
					let offset = start + inner;
					quote! {
						#field_ident: <#ty as ::cotter_codec::Field>::decode(
							&reader,
							context.offsets[#offset],
						)?
					}
				});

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
				next_offset += fields.named.len();
			}
		}
	}

	let ordinal_count = next_offset as u16;
	let tokens = quote! {
		impl ::cotter_codec::union_layout::UnionField for #name {
			const SPEC: &'static [::cotter_codec::union_layout::Spec] =
				&[#(#spec_items),*];
			const ORDINAL_COUNT: u16 = #ordinal_count;

			fn encode_union(
				&self,
				builder: &mut ::cotter_codec::capnp::private::layout::StructBuilder<'_>,
				context: &::cotter_codec::union_layout::UnionContext,
			) -> ::cotter_codec::capnp::Result<()> {
				let discriminant: u16 = match self {
					#(#disc_arms,)*
				};
				builder.set_data_field::<u16>(context.discriminant as usize, discriminant);
				match self {
					#(#encode_arms,)*
				}
				Ok(())
			}

			fn decode_union(
				reader: &::cotter_codec::capnp::private::layout::StructReader<'_>,
				context: &::cotter_codec::union_layout::UnionContext,
			) -> ::cotter_codec::capnp::Result<Self> {
				match reader.get_data_field::<u16>(context.discriminant as usize) {
					#(#decode_arms,)*
					other => Err(::cotter_codec::capnp::Error::failed(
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

	Ok(tokens)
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
		let message =
			error("struct Hole { #[cotter(ordinal = 0)] a: u8, #[cotter(ordinal = 2)] b: u8 }");
		assert!(message.contains("ordinal 1 is missing"), "{message}");
		assert!(message.contains("`b`"), "{message}");
	}

	#[test]
	fn a_union_needs_at_least_two_variants() {
		let message = error("enum One { A(u8) }");
		assert!(message.contains("at least two variants"), "{message}");
	}

	#[test]
	fn named_variant_field_ordinals_must_be_contiguous() {
		let message =
			error("enum Payload { A, B { #[cotter(ordinal = 0)] x: u8, #[cotter(ordinal = 2)] y: u8 } }");
		assert!(message.contains("sequential"), "{message}");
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
	fn named_variant_fields_cannot_be_nested_unions() {
		let message = error("enum Payload { A, B { #[cotter(union)] x: u8 } }");
		assert!(message.contains("cannot be nested"), "{message}");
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
