//! Derive macros and the `#[module]` entry attribute for `funga-stroma`.
mod krate;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{format_ident, quote, quote_spanned};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::Visit;
use syn::{
    Attribute, Data, DeriveInput, Expr, ExprMethodCall, Fields, GenericArgument, Ident, ItemFn, LitBool, LitInt,
    LitStr, PathArguments, Token, Type, parse_macro_input,
};

/// What a macro gives back, with our crate called by the name that the caller gave it.
fn named(ts: TokenStream) -> TokenStream {
    krate::at_callers_name(ts.into()).into()
}

// Codec derive

fn gen_shape_fp_expr(input: &DeriveInput) -> syn::Result<TokenStream2> {
    match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Unit => Ok(quote! {
                ::funga_stroma::fp_finish(::funga_stroma::fp_mix_str(::funga_stroma::fp_mix_str(::funga_stroma::FP_OFFSET, "stroma:type:v1"), "struct:unit"))
            }),
            Fields::Unnamed(fields) => {
                let len = fields.unnamed.len() as u64;
                let mixes: Vec<TokenStream2> = fields
                    .unnamed
                    .iter()
                    .map(|f| {
                        let ty = &f.ty;
                        quote! { __h = ::funga_stroma::fp_mix_u64(__h, <#ty as ::funga_stroma::Codec>::SHAPE_FP); }
                    })
                    .collect();
                Ok(quote! {{
                    let mut __h = ::funga_stroma::fp_mix_str(::funga_stroma::FP_OFFSET, "stroma:type:v1");
                    __h = ::funga_stroma::fp_mix_str(__h, "struct:tuple");
                    __h = ::funga_stroma::fp_mix_u64(__h, #len);
                    #( #mixes )*
                    ::funga_stroma::fp_finish(__h)
                }})
            }
            Fields::Named(fields) => {
                let len = fields.named.len() as u64;
                let mut mixes = Vec::with_capacity(fields.named.len());
                for f in &fields.named {
                    let fname = f
                        .ident
                        .as_ref()
                        .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?
                        .to_string();
                    let ty = &f.ty;
                    mixes.push(quote! {
                        __h = ::funga_stroma::fp_mix_str(__h, #fname);
                        __h = ::funga_stroma::fp_mix_u64(__h, <#ty as ::funga_stroma::Codec>::SHAPE_FP);
                    });
                }
                Ok(quote! {{
                    let mut __h = ::funga_stroma::fp_mix_str(::funga_stroma::FP_OFFSET, "stroma:type:v1");
                    __h = ::funga_stroma::fp_mix_str(__h, "struct:named");
                    __h = ::funga_stroma::fp_mix_u64(__h, #len);
                    #( #mixes )*
                    ::funga_stroma::fp_finish(__h)
                }})
            }
        },
        Data::Enum(de) => {
            let nvars = de.variants.len() as u64;
            let mut vmixes = Vec::with_capacity(de.variants.len());
            for (idx, var) in de.variants.iter().enumerate() {
                let tag = idx as u64;
                let vname = var.ident.to_string();
                match &var.fields {
                    Fields::Unit => {
                        vmixes.push(quote! {
                            __h = ::funga_stroma::fp_mix_u64(__h, #tag);
                            __h = ::funga_stroma::fp_mix_str(__h, #vname);
                            __h = ::funga_stroma::fp_mix_str(__h, "unit");
                        });
                    }
                    Fields::Unnamed(fields) => {
                        let flen = fields.unnamed.len() as u64;
                        let fmixes: Vec<TokenStream2> = fields
                            .unnamed
                            .iter()
                            .map(|f| {
                                let ty = &f.ty;
                                quote! { __h = ::funga_stroma::fp_mix_u64(__h, <#ty as ::funga_stroma::Codec>::SHAPE_FP); }
                            })
                            .collect();
                        vmixes.push(quote! {
                            __h = ::funga_stroma::fp_mix_u64(__h, #tag);
                            __h = ::funga_stroma::fp_mix_str(__h, #vname);
                            __h = ::funga_stroma::fp_mix_str(__h, "tuple");
                            __h = ::funga_stroma::fp_mix_u64(__h, #flen);
                            #( #fmixes )*
                        });
                    }
                    Fields::Named(fields) => {
                        let flen = fields.named.len() as u64;
                        let mut fmixes = Vec::with_capacity(fields.named.len());
                        for f in &fields.named {
                            let fname = f
                                .ident
                                .as_ref()
                                .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?
                                .to_string();
                            let ty = &f.ty;
                            fmixes.push(quote! {
                                __h = ::funga_stroma::fp_mix_str(__h, #fname);
                                __h = ::funga_stroma::fp_mix_u64(__h, <#ty as ::funga_stroma::Codec>::SHAPE_FP);
                            });
                        }
                        vmixes.push(quote! {
                            __h = ::funga_stroma::fp_mix_u64(__h, #tag);
                            __h = ::funga_stroma::fp_mix_str(__h, #vname);
                            __h = ::funga_stroma::fp_mix_str(__h, "named");
                            __h = ::funga_stroma::fp_mix_u64(__h, #flen);
                            #( #fmixes )*
                        });
                    }
                }
            }
            Ok(quote! {{
                let mut __h = ::funga_stroma::fp_mix_str(::funga_stroma::FP_OFFSET, "stroma:type:v1");
                __h = ::funga_stroma::fp_mix_str(__h, "enum");
                __h = ::funga_stroma::fp_mix_u64(__h, #nvars);
                #( #vmixes )*
                ::funga_stroma::fp_finish(__h)
            }})
        }
        Data::Union(_) => Err(syn::Error::new(input.span(), "Codec cannot be derived for unions")),
    }
}

fn gen_sort_encode_impl(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let (_, ty_generics, _) = input.generics.split_for_impl();
    let mut generics_with_bounds = input.generics.clone();
    for param in generics_with_bounds.type_params_mut() {
        param.bounds.push(syn::parse_quote!(::funga_stroma::SortEncode));
    }
    let (impl_g, _, where_g) = generics_with_bounds.split_for_impl();

    let body = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Unit => quote! {},
            Fields::Unnamed(fields) => {
                let idxs: Vec<syn::Index> = (0..fields.unnamed.len()).map(syn::Index::from).collect();
                quote! { #( ::funga_stroma::SortEncode::encode_sort(&self.#idxs, out); )* }
            }
            Fields::Named(fields) => {
                let names: Vec<&Ident> = fields
                    .named
                    .iter()
                    .map(|f| {
                        f.ident
                            .as_ref()
                            .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))
                    })
                    .collect::<syn::Result<_>>()?;
                quote! { #( ::funga_stroma::SortEncode::encode_sort(&self.#names, out); )* }
            }
        },
        Data::Enum(de) => {
            if de.variants.len() > 255 {
                return Err(syn::Error::new(
                    input.span(),
                    "Key derive supports at most 255 enum variants",
                ));
            }
            let mut arms = Vec::new();
            for (idx, var) in de.variants.iter().enumerate() {
                let tag = idx as u8;
                let vident = &var.ident;
                match &var.fields {
                    Fields::Unit => {
                        arms.push(quote! { Self::#vident => { ::funga_stroma::SortEncode::encode_sort(&#tag, out); } });
                    }
                    Fields::Unnamed(fields) => {
                        let bindings: Vec<Ident> = (0..fields.unnamed.len()).map(|i| format_ident!("__f{i}")).collect();
                        arms.push(quote! {
                            Self::#vident( #( #bindings ),* ) => {
                                ::funga_stroma::SortEncode::encode_sort(&#tag, out);
                                #( ::funga_stroma::SortEncode::encode_sort(#bindings, out); )*
                            }
                        });
                    }
                    Fields::Named(fields) => {
                        let names: Vec<&Ident> = fields
                            .named
                            .iter()
                            .map(|f| {
                                f.ident
                                    .as_ref()
                                    .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))
                            })
                            .collect::<syn::Result<_>>()?;
                        arms.push(quote! {
                            Self::#vident { #( #names ),* } => {
                                ::funga_stroma::SortEncode::encode_sort(&#tag, out);
                                #( ::funga_stroma::SortEncode::encode_sort(#names, out); )*
                            }
                        });
                    }
                }
            }
            quote! { match self { #( #arms )* } }
        }
        Data::Union(_) => {
            return Err(syn::Error::new(input.span(), "Key cannot be derived for unions"));
        }
    };

    Ok(quote! {
        impl #impl_g ::funga_stroma::SortEncode for #ident #ty_generics #where_g {
            fn encode_sort(&self, out: &mut ::std::vec::Vec<u8>) {
                #body
            }
        }
    })
}

fn gen_sort_decode_impl(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let (_, ty_generics, _) = input.generics.split_for_impl();
    let mut generics_with_bounds = input.generics.clone();
    for param in generics_with_bounds.type_params_mut() {
        param.bounds.push(syn::parse_quote!(::funga_stroma::SortDecode));
    }
    let (impl_g, _, where_g) = generics_with_bounds.split_for_impl();

    let body = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Unit => quote! { ::core::result::Result::Ok(Self) },
            Fields::Unnamed(fields) => {
                let decs: Vec<TokenStream2> = fields
                    .unnamed
                    .iter()
                    .map(|f| {
                        let ty = &f.ty;
                        quote! { <#ty as ::funga_stroma::SortDecode>::decode_sort(r)? }
                    })
                    .collect();
                quote! { ::core::result::Result::Ok(Self( #( #decs ),* )) }
            }
            Fields::Named(fields) => {
                let decs: Vec<TokenStream2> = fields
                    .named
                    .iter()
                    .map(|f| {
                        let name = f
                            .ident
                            .as_ref()
                            .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?;
                        let ty = &f.ty;
                        Ok(quote! { #name: <#ty as ::funga_stroma::SortDecode>::decode_sort(r)? })
                    })
                    .collect::<syn::Result<_>>()?;
                quote! { ::core::result::Result::Ok(Self { #( #decs ),* }) }
            }
        },
        Data::Enum(de) => {
            if de.variants.len() > 255 {
                return Err(syn::Error::new(
                    input.span(),
                    "Key derive supports at most 255 enum variants",
                ));
            }
            let mut arms = Vec::new();
            for (idx, var) in de.variants.iter().enumerate() {
                let tag = idx as u8;
                let vident = &var.ident;
                match &var.fields {
                    Fields::Unit => {
                        arms.push(quote! { #tag => ::core::result::Result::Ok(Self::#vident), });
                    }
                    Fields::Unnamed(fields) => {
                        let decs: Vec<TokenStream2> = fields
                            .unnamed
                            .iter()
                            .map(|f| {
                                let ty = &f.ty;
                                quote! { <#ty as ::funga_stroma::SortDecode>::decode_sort(r)? }
                            })
                            .collect();
                        arms.push(quote! {
                            #tag => ::core::result::Result::Ok(Self::#vident( #( #decs ),* )),
                        });
                    }
                    Fields::Named(fields) => {
                        let decs: Vec<TokenStream2> = fields
                            .named
                            .iter()
                            .map(|f| {
                                let name = f
                                    .ident
                                    .as_ref()
                                    .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?;
                                let ty = &f.ty;
                                Ok(quote! { #name: <#ty as ::funga_stroma::SortDecode>::decode_sort(r)? })
                            })
                            .collect::<syn::Result<_>>()?;
                        arms.push(quote! {
                            #tag => ::core::result::Result::Ok(Self::#vident { #( #decs ),* }),
                        });
                    }
                }
            }
            let ty_name = ident.to_string();
            quote! {
                let __tag = <u8 as ::funga_stroma::SortDecode>::decode_sort(r)?;
                match __tag {
                    #( #arms )*
                    __other => ::core::result::Result::Err(::funga_stroma::DecodeError(
                        ::std::format!("invalid sort-encoded {} variant tag {}", #ty_name, __other)
                    )),
                }
            }
        }
        Data::Union(_) => {
            return Err(syn::Error::new(input.span(), "Key cannot be derived for unions"));
        }
    };

    Ok(quote! {
        impl #impl_g ::funga_stroma::SortDecode for #ident #ty_generics #where_g {
            fn decode_sort(r: &mut ::funga_stroma::Reader<'_>) -> ::core::result::Result<Self, ::funga_stroma::DecodeError> {
                #body
            }
        }
    })
}

// The outer message still satisfies the runtime's Codec bound. A moved field has no
// wire representation, so measure ordinary fields and reject every byte crossing.
fn moved_message(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let arm = |variant: TokenStream2, fields: &Fields| {
        let mut patterns = Vec::new();
        let mut sizes = Vec::new();
        for (i, f) in fields.iter().enumerate() {
            let var = format_ident!("__field_{i}");
            let binding = if is_moved(f) {
                quote!(_)
            } else {
                sizes.push(quote!(.checked_add(::funga_stroma::Codec::encoded_len(#var)?)?));
                quote!(#var)
            };
            patterns.push(if let Some(name) = &f.ident {
                quote!(#name: #binding)
            } else {
                binding
            });
        }
        let pattern = match fields {
            Fields::Named(_) => quote!({#(#patterns),*}),
            Fields::Unnamed(_) => quote!((#(#patterns),*)),
            Fields::Unit => quote!(),
        };
        quote!(#variant #pattern => Some(::core::mem::size_of::<Self>() #(#sizes)*))
    };
    let arms = match &input.data {
        Data::Enum(data) => data
            .variants
            .iter()
            .map(|v| {
                let name = &v.ident;
                arm(quote!(Self::#name), &v.fields)
            })
            .collect::<Vec<_>>(),
        Data::Struct(data) => vec![arm(quote!(Self), &data.fields)],
        Data::Union(_) => return Err(syn::Error::new(input.span(), "a union cannot carry moved fields")),
    };
    Ok(quote! {
        impl #impl_g ::funga_stroma::Codec for #ident #ty_g #where_g {
            const MOVED: bool = true;
            const SHAPE_FP:u64 = ::funga_stroma::fp_tag(concat!("native:moved:",module_path!(),"::",stringify!(#ident)));
            fn message_size(&self)->::core::option::Option<usize> {match self {#(#arms),*}}
            fn encode(&self,_:&mut ::std::vec::Vec<u8>) {}
            fn decode(_:&mut ::funga_stroma::Reader<'_>)->::core::result::Result<Self,::funga_stroma::DecodeError> {
                Err(::funga_stroma::DecodeError("a moved message has no wire representation".into()))
            }
        }
    })
}

fn gen_codec_impl(input: &DeriveInput) -> syn::Result<TokenStream2> {
    if collect_fields(input).into_iter().any(is_moved) {
        return moved_message(input);
    }
    let ident = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    // Add `Codec` bounds on all type parameters
    let mut generics_with_bounds = input.generics.clone();
    for param in generics_with_bounds.type_params_mut() {
        param.bounds.push(syn::parse_quote!(::funga_stroma::Codec));
    }
    let (impl_g, _, where_g) = generics_with_bounds.split_for_impl();
    let _ = (impl_generics, where_clause);
    let shape_fp_expr = gen_shape_fp_expr(input)?;

    let (enc_body, len_body, bnd_body, dec_body) = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Unit => (
                quote! {},
                quote! { ::core::option::Option::Some(0usize) },
                quote! { let _ = out; ::core::result::Result::Ok(true) },
                quote! { ::core::result::Result::Ok(Self) },
            ),
            Fields::Unnamed(fields) => {
                let idxs: Vec<syn::Index> = (0..fields.unnamed.len()).map(syn::Index::from).collect();
                let decs = idxs.iter().map(|_| quote! { ::funga_stroma::Codec::decode(r)? });
                let len_expr = if idxs.is_empty() {
                    quote! { ::core::option::Option::Some(0usize) }
                } else {
                    quote! {
                        let mut __total: usize = 0usize;
                        #( __total = __total.checked_add(::funga_stroma::Codec::encoded_len(&self.#idxs)?)?; )*
                        ::core::option::Option::Some(__total)
                    }
                };
                let bnd_expr = if idxs.is_empty() {
                    quote! { let _ = out; ::core::result::Result::Ok(true) }
                } else {
                    quote! {
                        #(
                            if !::funga_stroma::Codec::encode_bounded(&self.#idxs, out)? {
                                return ::core::result::Result::Ok(false);
                            }
                        )*
                        ::core::result::Result::Ok(true)
                    }
                };
                (
                    quote! { #( ::funga_stroma::Codec::encode(&self.#idxs, out); )* },
                    len_expr,
                    bnd_expr,
                    quote! { ::core::result::Result::Ok(Self( #( #decs ),* )) },
                )
            }
            Fields::Named(fields) => {
                let names: Vec<&Ident> = fields
                    .named
                    .iter()
                    .map(|f| {
                        f.ident
                            .as_ref()
                            .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))
                    })
                    .collect::<syn::Result<_>>()?;
                let len_expr = if names.is_empty() {
                    quote! { ::core::option::Option::Some(0usize) }
                } else {
                    quote! {
                        let mut __total: usize = 0usize;
                        #( __total = __total.checked_add(::funga_stroma::Codec::encoded_len(&self.#names)?)?; )*
                        ::core::option::Option::Some(__total)
                    }
                };
                let bnd_expr = if names.is_empty() {
                    quote! { let _ = out; ::core::result::Result::Ok(true) }
                } else {
                    quote! {
                        #(
                            if !::funga_stroma::Codec::encode_bounded(&self.#names, out)? {
                                return ::core::result::Result::Ok(false);
                            }
                        )*
                        ::core::result::Result::Ok(true)
                    }
                };
                (
                    quote! { #( ::funga_stroma::Codec::encode(&self.#names, out); )* },
                    len_expr,
                    bnd_expr,
                    quote! {
                        ::core::result::Result::Ok(Self {
                            #( #names: ::funga_stroma::Codec::decode(r)?, )*
                        })
                    },
                )
            }
        },
        Data::Enum(de) => {
            if de.variants.len() > 255 {
                return Err(syn::Error::new(
                    input.span(),
                    "Codec derive supports at most 255 enum variants",
                ));
            }
            let mut enc_arms = Vec::new();
            let mut len_arms = Vec::new();
            let mut bnd_arms = Vec::new();
            let mut dec_arms = Vec::new();
            for (idx, var) in de.variants.iter().enumerate() {
                let tag = idx as u8;
                let vident = &var.ident;
                match &var.fields {
                    Fields::Unit => {
                        enc_arms.push(quote! {
                            Self::#vident => { ::funga_stroma::Codec::encode(&#tag, out); }
                        });
                        len_arms.push(quote! {
                            Self::#vident => ::core::option::Option::Some(1usize),
                        });
                        bnd_arms.push(quote! {
                            Self::#vident => {
                                out.write_u8(#tag)?;
                                ::core::result::Result::Ok(true)
                            }
                        });
                        dec_arms.push(quote! {
                            #tag => ::core::result::Result::Ok(Self::#vident)
                        });
                    }
                    Fields::Unnamed(fields) => {
                        let bindings: Vec<Ident> = (0..fields.unnamed.len()).map(|i| format_ident!("__f{i}")).collect();
                        let decs = bindings.iter().map(|_| quote! { ::funga_stroma::Codec::decode(r)? });
                        enc_arms.push(quote! {
                            Self::#vident( #( #bindings ),* ) => {
                                ::funga_stroma::Codec::encode(&#tag, out);
                                #( ::funga_stroma::Codec::encode(#bindings, out); )*
                            }
                        });
                        let vlen = if bindings.is_empty() {
                            quote! { ::core::option::Option::Some(1usize) }
                        } else {
                            quote! {
                                let mut __total: usize = 1usize;
                                #( __total = __total.checked_add(::funga_stroma::Codec::encoded_len(#bindings)?)?; )*
                                ::core::option::Option::Some(__total)
                            }
                        };
                        len_arms.push(quote! {
                            Self::#vident( #( #bindings ),* ) => { #vlen }
                        });
                        bnd_arms.push(quote! {
                            Self::#vident( #( #bindings ),* ) => {
                                out.write_u8(#tag)?;
                                #(
                                    if !::funga_stroma::Codec::encode_bounded(#bindings, out)? {
                                        return ::core::result::Result::Ok(false);
                                    }
                                )*
                                ::core::result::Result::Ok(true)
                            }
                        });
                        dec_arms.push(quote! {
                            #tag => ::core::result::Result::Ok(Self::#vident( #( #decs ),* ))
                        });
                    }
                    Fields::Named(fields) => {
                        let names: Vec<&Ident> = fields
                            .named
                            .iter()
                            .map(|f| {
                                f.ident
                                    .as_ref()
                                    .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))
                            })
                            .collect::<syn::Result<_>>()?;
                        enc_arms.push(quote! {
                            Self::#vident { #( #names ),* } => {
                                ::funga_stroma::Codec::encode(&#tag, out);
                                #( ::funga_stroma::Codec::encode(#names, out); )*
                            }
                        });
                        let vlen = if names.is_empty() {
                            quote! { ::core::option::Option::Some(1usize) }
                        } else {
                            quote! {
                                let mut __total: usize = 1usize;
                                #( __total = __total.checked_add(::funga_stroma::Codec::encoded_len(#names)?)?; )*
                                ::core::option::Option::Some(__total)
                            }
                        };
                        len_arms.push(quote! {
                            Self::#vident { #( #names ),* } => { #vlen }
                        });
                        bnd_arms.push(quote! {
                            Self::#vident { #( #names ),* } => {
                                out.write_u8(#tag)?;
                                #(
                                    if !::funga_stroma::Codec::encode_bounded(#names, out)? {
                                        return ::core::result::Result::Ok(false);
                                    }
                                )*
                                ::core::result::Result::Ok(true)
                            }
                        });
                        dec_arms.push(quote! {
                            #tag => ::core::result::Result::Ok(Self::#vident {
                                #( #names: ::funga_stroma::Codec::decode(r)?, )*
                            })
                        });
                    }
                }
            }
            let type_name = ident.to_string();
            (
                quote! { match self { #( #enc_arms )* } },
                quote! { match self { #( #len_arms )* } },
                quote! { match self { #( #bnd_arms )* } },
                quote! {
                    let __tag = <u8 as ::funga_stroma::Codec>::decode(r)?;
                    match __tag {
                        #( #dec_arms, )*
                        __other => ::core::result::Result::Err(::funga_stroma::DecodeError(
                            ::std::format!("unknown {} variant tag {}", #type_name, __other)
                        )),
                    }
                },
            )
        }
        Data::Union(_) => {
            return Err(syn::Error::new(input.span(), "Codec cannot be derived for unions"));
        }
    };

    Ok(quote! {
        impl #impl_g ::funga_stroma::Codec for #ident #ty_generics #where_g {
            const SHAPE_FP: u64 = #shape_fp_expr;
            fn encode(&self, out: &mut ::std::vec::Vec<u8>) {
                #enc_body
            }
            fn encoded_len(&self) -> ::core::option::Option<usize> {
                #len_body
            }
            fn encode_bounded(&self, out: &mut ::funga_stroma::BoundedEncoder) -> ::core::result::Result<bool, ::funga_stroma::CallError> {
                #bnd_body
            }
            fn decode(r: &mut ::funga_stroma::Reader<'_>) -> ::core::result::Result<Self, ::funga_stroma::DecodeError> {
                #dec_body
            }
        }
    })
}

fn collect_fields(input: &DeriveInput) -> Vec<&syn::Field> {
    match &input.data {
        Data::Struct(ds) => ds.fields.iter().collect(),
        Data::Enum(de) => de.variants.iter().flat_map(|v| v.fields.iter()).collect(),
        Data::Union(_) => Vec::new(),
    }
}

fn collect_field_types(input: &DeriveInput) -> Vec<&Type> {
    collect_fields(input).into_iter().map(|f| &f.ty).collect()
}

/// `#[moved]` on a field of a message: a value that only means something as long as it is moved, not written out.
fn is_moved(field: &syn::Field) -> bool {
    field.attrs.iter().any(|a| a.path().is_ident("moved"))
}

fn type_contains_handle(ty: &Type) -> bool {
    match ty {
        Type::Path(tp) => {
            if let Some(last) = tp.path.segments.last() {
                let name = last.ident.to_string();
                if matches!(
                    name.as_str(),
                    "To" | "ToFamily"
                        | "Read"
                        | "StateSlot"
                        | "Emit"
                        | "EventRead"
                        | "ActorRef"
                        | "PluginHandle"
                        | "FamilyHandle"
                        | "FamilyRead"
                        | "FamilySlot"
                        | "LogSlot"
                        | "LogRead"
                        | "ViewHandle"
                        | "Watch"
                        | "WatchFamily"
                        | "OptWatch"
                        | "OptWatchFamily"
                        | "Window"
                        | "OptWindow"
                        | "WindowDep"
                        | "OptWindowDep"
                        | "WindowHandle"
                        | "GrantedInstances"
                        | "GrantedInstancesDep"
                        | "GrantedInstancesHandle"
                        | "Dep"
                        | "Opt"
                        | "In"
                        | "Batch"
                        | "Local"
                        | "Ctx"
                        | "Config"
                ) {
                    return true;
                }
            }
            for seg in &tp.path.segments {
                if let PathArguments::AngleBracketed(ab) = &seg.arguments {
                    for arg in &ab.args {
                        if let GenericArgument::Type(inner) = arg
                            && type_contains_handle(inner)
                        {
                            return true;
                        }
                    }
                }
            }
            false
        }
        Type::Tuple(tt) => tt.elems.iter().any(type_contains_handle),
        Type::Array(ta) => type_contains_handle(&ta.elem),
        Type::Slice(ts) => type_contains_handle(&ts.elem),
        Type::Reference(tr) => type_contains_handle(&tr.elem),
        Type::Paren(tp) => type_contains_handle(&tp.elem),
        Type::Group(tg) => type_contains_handle(&tg.elem),
        _ => false,
    }
}

fn has_handle_field(input: &DeriveInput) -> bool {
    collect_field_types(input).into_iter().any(type_contains_handle)
}

/// The marker of the type itself, and the check that each field has its own: `StateData`, or `MovedData` for a field that is
/// `#[moved]`. With one of those the type can be moved in a message as well, and is no data for a state.
fn gen_state_data_impl(input: &DeriveInput, check_fields: bool) -> TokenStream2 {
    let marker = if collect_fields(input).into_iter().any(is_moved) {
        quote!(MovedData)
    } else {
        quote!(StateData)
    };
    let ident = &input.ident;
    let (_, ty_generics, _) = input.generics.split_for_impl();
    let mut generics_sd = input.generics.clone();
    if collect_fields(input).into_iter().any(is_moved) {
        for f in collect_fields(input) {
            let ty = &f.ty;
            let bound = if is_moved(f) {
                quote!(MovedData)
            } else {
                quote!(StateData)
            };
            if !input.generics.params.is_empty() {
                generics_sd
                    .make_where_clause()
                    .predicates
                    .push(syn::parse_quote!(#ty: ::funga_stroma::#bound));
            }
        }
    } else {
        for param in generics_sd.type_params_mut() {
            param.bounds.push(syn::parse_quote!(::funga_stroma::StateData));
        }
    }
    let (impl_g, _, where_g) = generics_sd.split_for_impl();
    let check_block = if check_fields {
        let checks: Vec<TokenStream2> = collect_fields(input)
            .into_iter()
            .map(|f| {
                let ty = &f.ty;
                if is_moved(f) {
                    quote_spanned! { ty.span() => __stroma_assert_moved_data::<#ty>(); }
                } else {
                    quote_spanned! { ty.span() => __stroma_assert_state_data::<#ty>(); }
                }
            })
            .collect();
        // Only where it is needed: it would be named in the errors about states otherwise.
        let assert_moved = collect_fields(input).into_iter().any(is_moved).then(|| {
            quote! {
                fn __stroma_assert_moved_data<__T: ::funga_stroma::MovedData>() {}
            }
        });
        quote! {
            const _: () = {
                #[allow(dead_code)]
                fn __stroma_assert_state_data<__T: ::funga_stroma::StateData>() {}
                #assert_moved
                #[allow(dead_code)]
                fn __stroma_check_state_fields #impl_g () #where_g {
                    #( #checks )*
                }
            };
        }
    } else {
        quote! {}
    };
    quote! {
        impl #impl_g ::funga_stroma::#marker for #ident #ty_generics #where_g {}
        #check_block
    }
}

#[proc_macro_derive(Codec, attributes(moved))]
pub fn derive_codec(input: TokenStream) -> TokenStream {
    named(derive_codec_here(input))
}

fn derive_codec_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let sd = gen_state_data_impl(&input, true);
    if has_handle_field(&input) {
        return sd.into();
    }
    match gen_codec_impl(&input) {
        Ok(ts) => quote! { #sd #ts }.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Derive a typed slot key (also derives `Codec` if `#[key(manual_codec)]` is not set).
#[proc_macro_derive(Key, attributes(key))]
pub fn derive_key(input: TokenStream) -> TokenStream {
    named(derive_key_here(input))
}

fn derive_key_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let mut manual_codec = false;
    for attr in &input.attrs {
        if attr.path().is_ident("key") {
            let _ = attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("manual_codec") {
                    manual_codec = true;
                }
                Ok(())
            });
        }
    }
    // Always check every field of a Key is plain `StateData` (never handles), even with `manual_codec`.
    let sd_impl = gen_state_data_impl(&input, true);
    if has_handle_field(&input) {
        return sd_impl.into();
    }
    let codec_impl = if manual_codec {
        quote! {}
    } else {
        match gen_codec_impl(&input) {
            Ok(ts) => ts,
            Err(e) => return e.to_compile_error().into(),
        }
    };
    let sort_impl = if manual_codec {
        quote! {}
    } else {
        let enc = match gen_sort_encode_impl(&input) {
            Ok(ts) => ts,
            Err(e) => return e.to_compile_error().into(),
        };
        let dec = match gen_sort_decode_impl(&input) {
            Ok(ts) => ts,
            Err(e) => return e.to_compile_error().into(),
        };
        quote! { #enc #dec }
    };
    let ident = &input.ident;
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let key_type_impl = if manual_codec {
        quote! {
            impl #impl_g ::funga_stroma::KeyType for #ident #ty_g #where_g {
                fn encode_key(&self) -> ::std::vec::Vec<u8> {
                    ::funga_stroma::Codec::to_bytes(self)
                }
                fn decode_key(b: &[u8]) -> ::core::result::Result<Self, ::funga_stroma::DecodeError> {
                    ::funga_stroma::Codec::from_bytes(b)
                }
            }
        }
    } else {
        let mut generics_key = input.generics.clone();
        for param in generics_key.type_params_mut() {
            param.bounds.push(syn::parse_quote!(::funga_stroma::KeyType));
            param.bounds.push(syn::parse_quote!(::funga_stroma::SortEncode));
            param.bounds.push(syn::parse_quote!(::funga_stroma::SortDecode));
        }
        let (k_impl_g, _, k_where_g) = generics_key.split_for_impl();
        quote! {
            impl #k_impl_g ::funga_stroma::KeyType for #ident #ty_g #k_where_g {
                const KEY_FP: u64 = <Self as ::funga_stroma::Codec>::SHAPE_FP;
                fn encode_key(&self) -> ::std::vec::Vec<u8> {
                    ::funga_stroma::SortEncode::to_sort_bytes(self)
                }
                fn encode_sort_key(&self) -> ::std::vec::Vec<u8> {
                    ::funga_stroma::SortEncode::to_sort_bytes(self)
                }
                fn decode_key(b: &[u8]) -> ::core::result::Result<Self, ::funga_stroma::DecodeError> {
                    <Self as ::funga_stroma::SortDecode>::from_sort_bytes(b)
                }
            }
        }
    };
    quote! {
        #sd_impl
        #codec_impl
        #sort_impl
        #key_type_impl
    }
    .into()
}

// Kind attrs helper

#[derive(Default)]
struct KindAttrs {
    name: Option<LitStr>,
    key: Option<Type>,
    reply: Option<Type>,
    backing: Option<Ident>,
    queue: Option<syn::Expr>,
    manual_codec: bool,
}

fn parse_kind_attrs(attrs: &[Attribute], attr_name: &str) -> syn::Result<KindAttrs> {
    let mut out = KindAttrs::default();
    for attr in attrs {
        if !attr.path().is_ident(attr_name) && !attr.path().is_ident("kind") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                out.name = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("key") {
                out.key = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("reply") {
                out.reply = Some(meta.value()?.parse()?);
            } else if attr_name == "message" && meta.path.is_ident("queue") {
                out.queue = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("backing") {
                out.backing = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("manual_codec") {
                out.manual_codec = true;
            } else {
                return Err(meta.error(format!(
                    "unknown attribute in #[{attr_name}(...)]; supported: name, key, reply, backing, manual_codec"
                )));
            }
            Ok(())
        })?;
    }
    Ok(out)
}

fn kind_name_expr(ident: &Ident, name: &Option<LitStr>) -> TokenStream2 {
    match name {
        Some(lit) => quote! { #lit },
        None => {
            let s = ident.to_string();
            quote! { ::core::concat!(::core::module_path!(), "::", #s, "@1") }
        }
    }
}

// State derive

#[proc_macro_derive(State, attributes(state, kind, moved))]
pub fn derive_state(input: TokenStream) -> TokenStream {
    named(derive_state_here(input))
}

fn derive_state_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_state(&input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand_state(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let attrs = parse_kind_attrs(&input.attrs, "state")?;
    if let Some(f) = collect_fields(input).into_iter().find(|f| is_moved(f)) {
        return Err(syn::Error::new(
            f.span(),
            "a state cannot hold what can only be moved: it is written out and read back for every handler. Keep the value beside the \
             state, in the plugin's configuration, and a number for it in the state",
        ));
    }
    let ident = &input.ident;
    let name_expr = kind_name_expr(ident, &attrs.name);
    let key_ty: Type = attrs.key.unwrap_or_else(|| syn::parse_quote!(::funga_stroma::Key));
    let backing_ty: TokenStream2 = match attrs.backing {
        None => quote! { ::funga_stroma::SnapshotBacking },
        Some(id) if id == "Snapshot" => quote! { ::funga_stroma::SnapshotBacking },
        Some(id) if id == "Shared" => quote! { ::funga_stroma::SharedBacking },
        Some(id) => {
            return Err(syn::Error::new(
                id.span(),
                "expected `backing = Snapshot` or `backing = Shared`",
            ));
        }
    };
    // Check every field of a State is plain `StateData` (never handles), even with `manual_codec`.
    // Emit `StateData` first, and if a handle is visibly present (directly or inside containers), emit
    // only the `StateData` check so the user gets the data-marker error alone without `Codec` noise.
    let sd_impl = gen_state_data_impl(input, true);
    if has_handle_field(input) {
        return Ok(sd_impl);
    }
    let codec_impl = if attrs.manual_codec {
        quote! {}
    } else {
        gen_codec_impl(input)?
    };
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let fp_item = if attrs.manual_codec {
        quote! {}
    } else {
        quote! {
            const KIND_FP: u64 = ::funga_stroma::fp_kind(
                "state",
                <#key_ty as ::funga_stroma::KeyType>::KEY_FP,
                <Self as ::funga_stroma::Codec>::SHAPE_FP,
                0,
            );
        }
    };
    Ok(quote! {
        #sd_impl
        #codec_impl
        impl #impl_g ::funga_stroma::Kind for #ident #ty_g #where_g {
            const NAME: &'static str = #name_expr;
            #fp_item
            const PAYLOAD_TYPE: &'static str = ::core::stringify!(#ident);
            const KEY_TYPE: &'static str = ::core::stringify!(#key_ty);
            type Key = #key_ty;
            type Shape = ::funga_stroma::StateShape;
        }
        impl #impl_g ::funga_stroma::StateKind for #ident #ty_g #where_g {
            type Backing = #backing_ty;
            fn same_as(&self, other: &Self) -> ::core::option::Option<bool> {
                #[allow(unused_imports)]
                use ::funga_stroma::__same::{WithEq as _, WithoutEq as _};
                (&::funga_stroma::__same::Pair(self, other)).same()
            }
            fn copied(&self) -> ::core::option::Option<Self> {
                #[allow(unused_imports)]
                use ::funga_stroma::__same::{WithClone as _, WithoutClone as _};
                (&::funga_stroma::__same::One(self)).copied()
            }
        }
        impl #impl_g ::funga_stroma::StateOut for #ident #ty_g #where_g {}
    })
}

// Message derive

#[proc_macro_derive(Message, attributes(message, kind, moved))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    named(derive_message_here(input))
}

fn derive_message_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_message(&input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand_message(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let attrs = parse_kind_attrs(&input.attrs, "message")?;
    let ident = &input.ident;
    let name_expr = kind_name_expr(ident, &attrs.name);
    let key_ty: Type = attrs.key.unwrap_or_else(|| syn::parse_quote!(::funga_stroma::Key));
    let reply_ty: Type = attrs.reply.unwrap_or_else(|| syn::parse_quote!(()));
    let queue = attrs.queue.map(|q| quote! { const QUEUE: ::funga_stroma::Queue = #q; });
    // Check every field of a Message is plain `StateData` before conferring `StateData`
    // (prevents smuggling handles into `State` via a `Message`-derived field).
    let sd_impl = if attrs.manual_codec {
        quote! {}
    } else {
        gen_state_data_impl(input, true)
    };
    if !attrs.manual_codec && has_handle_field(input) {
        return Ok(sd_impl);
    }
    let codec_impl = if attrs.manual_codec {
        quote! {}
    } else {
        gen_codec_impl(input)?
    };
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let fp_item = if attrs.manual_codec {
        quote! {}
    } else {
        quote! {
            const KIND_FP: u64 = ::funga_stroma::fp_kind(
                "request",
                <#key_ty as ::funga_stroma::KeyType>::KEY_FP,
                <Self as ::funga_stroma::Codec>::SHAPE_FP,
                <#reply_ty as ::funga_stroma::Codec>::SHAPE_FP,
            );
        }
    };
    Ok(quote! {
        #sd_impl
        #codec_impl
        impl #impl_g ::funga_stroma::Kind for #ident #ty_g #where_g {
            const NAME: &'static str = #name_expr;
            #fp_item
            const PAYLOAD_TYPE: &'static str = ::core::stringify!(#ident);
            const KEY_TYPE: &'static str = ::core::stringify!(#key_ty);
            const REPLY_TYPE: &'static str = ::core::stringify!(#reply_ty);
            type Key = #key_ty;
            type Shape = ::funga_stroma::RequestShape;
        }
        impl #impl_g ::funga_stroma::RequestKind for #ident #ty_g #where_g {
            type Reply = #reply_ty;
            #queue
        }
        impl #impl_g ::funga_stroma::InKind for #ident #ty_g #where_g {
            const IS_EVENT: bool = false;
        }
    })
}

// Event derive

#[proc_macro_derive(Event, attributes(event, kind))]
pub fn derive_event(input: TokenStream) -> TokenStream {
    named(derive_event_here(input))
}

fn derive_event_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_event(&input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand_event(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let attrs = parse_kind_attrs(&input.attrs, "event")?;
    let ident = &input.ident;
    let name_expr = kind_name_expr(ident, &attrs.name);
    let key_ty: Type = attrs.key.unwrap_or_else(|| syn::parse_quote!(::funga_stroma::Key));
    // Check every field of an Event is plain `StateData` before conferring `StateData`
    // (prevents smuggling handles into `State` via an `Event`-derived field).
    let sd_impl = if attrs.manual_codec {
        quote! {}
    } else {
        gen_state_data_impl(input, true)
    };
    if !attrs.manual_codec && has_handle_field(input) {
        return Ok(sd_impl);
    }
    let codec_impl = if attrs.manual_codec {
        quote! {}
    } else {
        gen_codec_impl(input)?
    };
    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let fp_item = if attrs.manual_codec {
        quote! {}
    } else {
        quote! {
            const KIND_FP: u64 = ::funga_stroma::fp_kind(
                "event",
                <#key_ty as ::funga_stroma::KeyType>::KEY_FP,
                <Self as ::funga_stroma::Codec>::SHAPE_FP,
                0,
            );
        }
    };
    Ok(quote! {
        #sd_impl
        #codec_impl
        impl #impl_g ::funga_stroma::Kind for #ident #ty_g #where_g {
            const NAME: &'static str = #name_expr;
            #fp_item
            const PAYLOAD_TYPE: &'static str = ::core::stringify!(#ident);
            const KEY_TYPE: &'static str = ::core::stringify!(#key_ty);
            type Key = #key_ty;
            type Shape = ::funga_stroma::EventShape;
        }
        impl #impl_g ::funga_stroma::EventKind for #ident #ty_g #where_g {}
        impl #impl_g ::funga_stroma::InKind for #ident #ty_g #where_g {
            const IS_EVENT: bool = true;
        }
    })
}

// Face derive

struct FaceStructAttrs {
    open: bool,
    default_key: Option<LitStr>,
}

struct FaceFieldAttrs {
    sub: Option<LitStr>,
    fixed_key: Option<LitStr>,
    open: bool,
    optional: bool,
}

fn parse_face_struct_attrs(attrs: &[Attribute]) -> syn::Result<FaceStructAttrs> {
    let mut out = FaceStructAttrs {
        open: false,
        default_key: None,
    };
    for attr in attrs {
        if !attr.path().is_ident("face") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("open") {
                out.open = true;
            } else if meta.path.is_ident("default_key") {
                out.default_key = Some(meta.value()?.parse()?);
            } else {
                return Err(
                    meta.error("unknown #[face(...)] struct attribute; expected `open` or `default_key = \"...\"`")
                );
            }
            Ok(())
        })?;
    }
    Ok(out)
}

fn parse_face_field_attrs(attrs: &[Attribute]) -> syn::Result<FaceFieldAttrs> {
    let mut out = FaceFieldAttrs {
        sub: None,
        fixed_key: None,
        open: false,
        optional: false,
    };
    for attr in attrs {
        if !attr.path().is_ident("face") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("sub") {
                out.sub = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("key") {
                out.fixed_key = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("open") {
                out.open = true;
            } else if meta.path.is_ident("optional") {
                out.optional = true;
            } else {
                return Err(
                    meta.error("unknown #[face(...)] field attribute; expected `sub`, `key`, `open`, or `optional`")
                );
            }
            Ok(())
        })?;
    }
    Ok(out)
}

#[proc_macro_derive(Face, attributes(face))]
pub fn derive_face(input: TokenStream) -> TokenStream {
    named(derive_face_here(input))
}

fn derive_face_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_face(&input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand_face(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let sattrs = parse_face_struct_attrs(&input.attrs)?;
    let ident = &input.ident;
    let fields = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Named(n) => &n.named,
            _ => {
                return Err(syn::Error::new(
                    input.span(),
                    "#[derive(Face)] requires a struct with named fields",
                ));
            }
        },
        _ => {
            return Err(syn::Error::new(
                input.span(),
                "#[derive(Face)] can only be derived on structs",
            ));
        }
    };

    let mut need_entries = Vec::new();
    let mut export_entries = Vec::new();
    let mut import_inits = Vec::new();
    let mut export_stmts = Vec::new();

    for f in fields {
        let fname = f
            .ident
            .as_ref()
            .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?;
        let fty = &f.ty;
        let fattrs = parse_face_field_attrs(&f.attrs)?;
        let is_open = sattrs.open || fattrs.open;
        let is_optional = fattrs.optional;
        let is_required = !fattrs.optional;

        let key_expr = if let Some(fixed) = &fattrs.fixed_key {
            quote! { ::funga_stroma::Key::from(#fixed) }
        } else if let Some(sub) = &fattrs.sub {
            quote! { key.child(#sub) }
        } else {
            quote! { key.clone() }
        };

        need_entries.push(quote! {
            ::funga_stroma::decl::NeedDecl {
                kind: <#fty as ::funga_stroma::FaceField>::KIND,
                shape: <#fty as ::funga_stroma::FaceField>::SHAPE,
                dir: <#fty as ::funga_stroma::FaceField>::IMPORT_DIR,
                required: #is_required,
                fp: <#fty as ::funga_stroma::FaceField>::SHAPE_FP,
                payload_type: <#fty as ::funga_stroma::FaceField>::PAYLOAD_TYPE,
                key_type: <#fty as ::funga_stroma::FaceField>::KEY_TYPE,
                reply_type: <#fty as ::funga_stroma::FaceField>::REPLY_TYPE,
                pattern: "",
                ceiling: ::core::option::Option::None,
            }
        });

        export_entries.push(quote! {
            ::funga_stroma::decl::ExportDecl {
                kind: <#fty as ::funga_stroma::FaceField>::KIND,
                shape: <#fty as ::funga_stroma::FaceField>::SHAPE,
                key_is_unit: <#fty as ::funga_stroma::FaceField>::KEY_IS_UNIT,
                open: #is_open,
                named_by_module: false,
                dynamic: false,
                optional: #is_optional,
                fp: <#fty as ::funga_stroma::FaceField>::SHAPE_FP,
                payload_type: <#fty as ::funga_stroma::FaceField>::PAYLOAD_TYPE,
                key_type: <#fty as ::funga_stroma::FaceField>::KEY_TYPE,
                reply_type: <#fty as ::funga_stroma::FaceField>::REPLY_TYPE,
            }
        });

        import_inits.push(quote! {
            #fname: <#fty as ::funga_stroma::FaceField>::import_field(s, &#key_expr)
        });

        export_stmts.push(quote! {
            <#fty as ::funga_stroma::FaceField>::export_field(&self.#fname, s, &#key_expr);
        });
    }

    let default_key_body = match &sattrs.default_key {
        Some(k) => quote! { ::funga_stroma::Key::from(#k) },
        None => quote! { ::funga_stroma::Key::unit() },
    };

    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_g ::funga_stroma::Face for #ident #ty_g #where_g {
            const NEEDS: &'static [::funga_stroma::decl::NeedDecl] = &[
                #( #need_entries, )*
            ];
            const EXPORTS: &'static [::funga_stroma::decl::ExportDecl] = &[
                #( #export_entries, )*
            ];
            fn default_key() -> ::funga_stroma::Key {
                #default_key_body
            }
            fn from_import(s: &mut ::funga_stroma::Setup, key: &::funga_stroma::Key) -> Self {
                Self {
                    #( #import_inits, )*
                }
            }
            fn export_into(&self, s: &mut ::funga_stroma::Setup, key: &::funga_stroma::Key) {
                #( #export_stmts )*
            }
        }
    })
}

// Inputs derive

fn fold_bundle_mode_tree(types: &[&Type]) -> TokenStream2 {
    match types {
        [] => quote! { ::funga_stroma::params::Passive },
        [t] => quote_spanned! { t.span() => <#t as ::funga_stroma::BundleField>::FieldMode },
        _ => {
            let mid = types.len() / 2;
            let (left, right) = types.split_at(mid);
            let l = fold_bundle_mode_tree(left);
            let r = fold_bundle_mode_tree(right);
            quote! { <#l as ::funga_stroma::params::CombineBundleMode<#r>>::Out }
        }
    }
}

/// Derive a named-field input bundle (`#[derive(Inputs)]`) whose fields are `Watch<S>`, `Dep<S>`,
/// `Opt<S>`, `Read<S>`, `To<M>`, `Emit<E>` (or nested `Inputs` bundles), wired by field name via
/// the generated `<Name>Wiring` struct with no parameter-count cap.
#[proc_macro_derive(Inputs)]
pub fn derive_inputs(input: TokenStream) -> TokenStream {
    named(derive_inputs_here(input))
}

fn derive_inputs_here(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_inputs(&input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand_inputs(input: &DeriveInput) -> syn::Result<TokenStream2> {
    let ident = &input.ident;
    let vis = &input.vis;
    let wiring_ident = format_ident!("{ident}Wiring");
    let state_ident = format_ident!("__STROMA{ident}State");

    let fields = match &input.data {
        Data::Struct(ds) => match &ds.fields {
            Fields::Named(n) => &n.named,
            _ => {
                return Err(syn::Error::new(
                    input.span(),
                    "#[derive(Inputs)] requires a struct with named fields",
                ));
            }
        },
        _ => {
            return Err(syn::Error::new(
                input.span(),
                "#[derive(Inputs)] can only be derived on structs",
            ));
        }
    };

    if fields.is_empty() {
        return Err(syn::Error::new(
            input.span(),
            "#[derive(Inputs)] requires at least one named input field",
        ));
    }

    let mut fnames: Vec<&Ident> = Vec::with_capacity(fields.len());
    let mut ftys: Vec<&Type> = Vec::with_capacity(fields.len());
    for f in fields {
        let name = f
            .ident
            .as_ref()
            .ok_or_else(|| syn::Error::new(f.span(), "expected named field"))?;
        fnames.push(name);
        ftys.push(&f.ty);
    }

    let folded_mode = fold_bundle_mode_tree(&ftys);

    let wiring_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                #vis #n: <#ty as ::funga_stroma::BundleField>::FieldWiring
            }
        })
        .collect();

    let state_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                #n: <#ty as ::funga_stroma::Param>::State
            }
        })
        .collect();

    let init_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                #n: <#ty as ::funga_stroma::Param>::init(<#ty as ::funga_stroma::BundleField>::field_to_wiring(w.#n), metas)
            }
        })
        .collect();

    let ready_checks: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                && <#ty as ::funga_stroma::Param>::is_ready(&st.#n, staged)
            }
        })
        .collect();

    let deliver_arms: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                {
                    let __cnt = <#ty as ::funga_stroma::Param>::META_COUNT;
                    if local_idx >= __base && local_idx < __base + __cnt {
                        <#ty as ::funga_stroma::Param>::deliver_bytes(&mut st.#n, local_idx - __base, ver, bytes);
                        return;
                    }
                    __base += __cnt;
                }
            }
        })
        .collect();

    let fetch_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                #n: <#ty as ::funga_stroma::Param>::fetch(&mut st.#n, input, staged)?
            }
        })
        .collect();

    let reset_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                <#ty as ::funga_stroma::Param>::reset(&mut st.#n);
            }
        })
        .collect();

    let register_native_fields: Vec<TokenStream2> = fnames
        .iter()
        .zip(ftys.iter())
        .map(|(n, ty)| {
            quote_spanned! { ty.span() =>
                <#ty as ::funga_stroma::Param>::register_native(&st.#n, reg);
            }
        })
        .collect();

    let meta_counts: Vec<TokenStream2> = ftys
        .iter()
        .map(|ty| quote_spanned! { ty.span() => + <#ty as ::funga_stroma::Param>::META_COUNT })
        .collect();
    let reads_state: Vec<TokenStream2> = ftys
        .iter()
        .map(|ty| quote_spanned! { ty.span() => || <#ty as ::funga_stroma::Param>::READS_STATE })
        .collect();

    let (impl_g, ty_g, where_g) = input.generics.split_for_impl();
    let generics_decl = &input.generics;
    let copy_where = match where_g {
        Some(w) => {
            let preds = &w.predicates;
            quote! { where #preds, #( #ftys: ::funga_stroma::BundleField, )* }
        }
        None => quote! { where #( #ftys: ::funga_stroma::BundleField, )* },
    };

    Ok(quote! {
        /// By-name wiring struct generated by `#[derive(Inputs)]`.
        #vis struct #wiring_ident #generics_decl #where_g {
            #( #wiring_fields, )*
        }

        impl #impl_g ::core::marker::Copy for #wiring_ident #ty_g #copy_where {}
        impl #impl_g ::core::clone::Clone for #wiring_ident #ty_g #copy_where {
            fn clone(&self) -> Self {
                *self
            }
        }

        #[doc(hidden)]
        #vis struct #state_ident #generics_decl #where_g {
            #( #state_fields, )*
        }

        impl #impl_g ::funga_stroma::Param for #ident #ty_g #copy_where {
            type Mode = #folded_mode;
            type LocalTag = ::funga_stroma::NotLocal;
            type Wiring = #wiring_ident #ty_g;
            type State = #state_ident #ty_g;
            const META_COUNT: u32 = 0u32 #( #meta_counts )*;
            const READS_STATE: bool = false #( #reads_state )*;

            fn init(w: Self::Wiring, metas: &mut ::std::vec::Vec<::funga_stroma::ParamMeta>) -> Self::State {
                #state_ident {
                    #( #init_fields, )*
                }
            }

            fn is_ready(st: &Self::State, staged: &dyn ::funga_stroma::params::StagedLookup) -> bool {
                true #( #ready_checks )*
            }

            fn deliver_bytes(st: &mut Self::State, local_idx: u32, ver: u64, bytes: &[u8]) {
                let mut __base: u32 = 0;
                #( #deliver_arms )*
                let _ = (__base, local_idx, ver, bytes);
            }

            fn fetch(
                st: &mut Self::State,
                input: &mut ::funga_stroma::params::RunInput,
                staged: &dyn ::funga_stroma::params::StagedLookup,
            ) -> ::core::result::Result<Self, ::funga_stroma::params::HandlerErr> {
                ::core::result::Result::Ok(Self {
                    #( #fetch_fields, )*
                })
            }

            fn reset(st: &mut Self::State) {
                #( #reset_fields )*
            }

            #[cfg(not(target_arch = "wasm32"))]
            fn register_native(st: &Self::State, reg: &mut ::funga_stroma::params::NativeParamReg) {
                #( #register_native_fields )*
            }
        }

        impl #impl_g ::funga_stroma::BundleField for #ident #ty_g #copy_where {
            type FieldMode = #folded_mode;
            type FieldWiring = #wiring_ident #ty_g;
            fn field_to_wiring(w: Self::FieldWiring) -> Self::Wiring {
                w
            }
        }

        impl #impl_g ::funga_stroma::ParamWire<#ident #ty_g> for #wiring_ident #ty_g #copy_where {
            fn into_param_wiring(self) -> #wiring_ident #ty_g {
                self
            }
        }
    })
}

// #[funga_stroma::module(...)]

enum NeedSpec {
    Typed {
        dir: &'static str,
        required: bool,
        is_service: bool,
        instance: Option<LitStr>,
        ty: Box<Type>,
        ceiling: Option<(u32, u64)>,
    },
    BuiltinService {
        kind: &'static str,
        required: bool,
        ceiling: Option<(u32, u64)>,
    },
}

struct ModuleArgs {
    name: LitStr,
    version: Option<LitStr>,
    description: Option<LitStr>,
    memory_soft: Option<u64>,
    memory_strict: bool,
    exports: Vec<Type>,
    export_open: Vec<Type>,
    export_named: Vec<Type>,
    export_named_open: Vec<Type>,
    export_dynamic: Vec<Type>,
    export_dynamic_open: Vec<Type>,
    export_optional: Vec<Type>,
    export_optional_open: Vec<Type>,
    export_named_optional: Vec<Type>,
    export_dynamic_optional: Vec<Type>,
    export_faces: Vec<Type>,
    import_faces: Vec<Type>,
    needs: Vec<NeedSpec>,
    stop: Option<Expr>,
}

fn validate_macro_pattern(lit: &LitStr) -> syn::Result<()> {
    let s = lit.value();
    if !s.contains('*') {
        return Ok(());
    }
    let Some(prefix) = s.strip_suffix('*') else {
        return Err(syn::Error::new(
            lit.span(),
            "multi-instance pattern must end with `*`, e.g. `\"room-*\"`",
        ));
    };
    if prefix.is_empty() || prefix.contains('*') || prefix.contains('/') {
        return Err(syn::Error::new(
            lit.span(),
            "multi-instance pattern must have a non-empty prefix before `*` with no `/` or extra `*`, e.g. `\"room-*\"`",
        ));
    }
    Ok(())
}

fn parse_ceiling_expr(input: ParseStream) -> syn::Result<(u32, u64)> {
    if input.peek(syn::token::Paren) {
        let inner;
        syn::parenthesized!(inner in input);
        let calls_lit: LitInt = inner.parse()?;
        let _: Token![,] = inner.parse()?;
        let period_lit: LitInt = inner.parse()?;
        let calls: u32 = calls_lit.base10_parse()?;
        let period_ns: u64 = period_lit.base10_parse()?;
        if calls == 0 || calls > 1024 || period_ns == 0 {
            return Err(syn::Error::new(
                calls_lit.span(),
                "ceiling max_calls must be in 1..=1024 and period_ns > 0",
            ));
        }
        return Ok((calls, period_ns));
    }
    let fn_ident: Ident = input.parse()?;
    let period_ns: u64 = match fn_ident.to_string().as_str() {
        "per_sec" => 1_000_000_000,
        "per_min" => 60_000_000_000,
        "per_hour" => 3_600_000_000_000,
        other => {
            return Err(syn::Error::new(
                fn_ident.span(),
                format!(
                    "unknown ceiling helper `{other}`; expected per_sec(N), per_min(N), per_hour(N), or (calls, period_ns)"
                ),
            ));
        }
    };
    let inner;
    syn::parenthesized!(inner in input);
    let calls_lit: LitInt = inner.parse()?;
    let calls: u32 = calls_lit.base10_parse()?;
    if calls == 0 || calls > 1024 {
        return Err(syn::Error::new(
            calls_lit.span(),
            "ceiling max_calls must be in 1..=1024",
        ));
    }
    Ok((calls, period_ns))
}

fn parse_opt_trailing_ceiling(inner: ParseStream) -> syn::Result<Option<(u32, u64)>> {
    if inner.is_empty() {
        return Ok(None);
    }
    let _: Token![,] = inner.parse()?;
    if inner.is_empty() {
        return Ok(None);
    }
    let kw: Ident = inner.parse()?;
    if kw != "ceiling" {
        return Err(syn::Error::new(
            kw.span(),
            format!("unknown need option `{kw}`; expected `ceiling = per_min(...)`"),
        ));
    }
    let _: Token![=] = inner.parse()?;
    let c = parse_ceiling_expr(inner)?;
    if inner.peek(Token![,]) {
        let _: Token![,] = inner.parse()?;
    }
    Ok(Some(c))
}

fn parse_service_parens_ceiling(inner: ParseStream) -> syn::Result<Option<(u32, u64)>> {
    if inner.is_empty() {
        return Ok(None);
    }
    let kw: Ident = inner.parse()?;
    if kw != "ceiling" {
        return Err(syn::Error::new(
            kw.span(),
            format!("unknown service option `{kw}`; expected `ceiling = per_min(...)`"),
        ));
    }
    let _: Token![=] = inner.parse()?;
    let c = parse_ceiling_expr(inner)?;
    if inner.peek(Token![,]) {
        let _: Token![,] = inner.parse()?;
    }
    Ok(Some(c))
}

fn parse_type_list(input: ParseStream) -> syn::Result<Vec<Type>> {
    let content;
    syn::bracketed!(content in input);
    let items: Punctuated<Type, Token![,]> = content.parse_terminated(Type::parse, Token![,])?;
    Ok(items.into_iter().collect())
}

fn parse_need_list(input: ParseStream) -> syn::Result<Vec<NeedSpec>> {
    let content;
    syn::bracketed!(content in input);
    let mut out = Vec::new();
    while !content.is_empty() {
        let dir_ident: Ident = content.parse()?;
        let ident_str = dir_ident.to_string();
        if matches!(ident_str.as_str(), "clock" | "opt_clock" | "random" | "opt_random") {
            let (kind, required) = match ident_str.as_str() {
                "clock" => ("core/Now@1", true),
                "opt_clock" => ("core/Now@1", false),
                "random" => ("core/RandomBytes@1", true),
                _ => ("core/RandomBytes@1", false),
            };
            let ceiling = if content.peek(syn::token::Paren) {
                let inner;
                syn::parenthesized!(inner in content);
                parse_service_parens_ceiling(&inner)?
            } else {
                None
            };
            out.push(NeedSpec::BuiltinService {
                kind,
                required,
                ceiling,
            });
            if content.peek(Token![,]) {
                let _: Token![,] = content.parse()?;
            }
            continue;
        }
        if !content.peek(syn::token::Paren) {
            return Err(syn::Error::new(
                dir_ident.span(),
                format!(
                    "unknown bare service need `{ident_str}`; expected clock, opt_clock, random, opt_random, or dir(Type)"
                ),
            ));
        }
        let inner;
        syn::parenthesized!(inner in content);
        let instance = if inner.peek(LitStr) {
            let inst: LitStr = inner.parse()?;
            validate_macro_pattern(&inst)?;
            let _: Token![,] = inner.parse()?;
            Some(inst)
        } else {
            None
        };
        let ty: Type = inner.parse()?;
        let ceiling = parse_opt_trailing_ceiling(&inner)?;
        let (dir, required, is_service) = match ident_str.as_str() {
            "read" => ("read", true, false),
            "sub" | "subscribe" => ("subscribe", true, false),
            "call" => ("call", true, false),
            "opt_read" => ("read", false, false),
            "opt_sub" => ("subscribe", false, false),
            "opt_call" => ("call", false, false),
            "service" => ("service", true, true),
            "opt_service" => ("service", false, true),
            other => {
                return Err(syn::Error::new(
                    dir_ident.span(),
                    format!(
                        "unknown need direction `{other}`; expected read/sub/call/service/opt_read/opt_sub/opt_call/opt_service or clock/opt_clock/random/opt_random"
                    ),
                ));
            }
        };
        out.push(NeedSpec::Typed {
            dir,
            required,
            is_service,
            instance,
            ty: Box::new(ty),
            ceiling,
        });
        if content.peek(Token![,]) {
            let _: Token![,] = content.parse()?;
        }
    }
    Ok(out)
}

impl Parse for ModuleArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut name: Option<LitStr> = None;
        let mut version: Option<LitStr> = None;
        let mut description: Option<LitStr> = None;
        let mut memory_soft = None;
        let mut memory_strict = false;
        let mut exports = Vec::new();
        let mut export_open = Vec::new();
        let mut export_named = Vec::new();
        let mut export_named_open = Vec::new();
        let mut export_dynamic = Vec::new();
        let mut export_dynamic_open = Vec::new();
        let mut export_optional = Vec::new();
        let mut export_optional_open = Vec::new();
        let mut export_named_optional = Vec::new();
        let mut export_dynamic_optional = Vec::new();
        let mut export_faces = Vec::new();
        let mut import_faces = Vec::new();
        let mut needs = Vec::new();
        let mut stop = None;

        // Allow shorthand `#[funga_stroma::module("my-mod")]` as first positional arg
        if input.peek(LitStr) {
            name = Some(input.parse()?);
            if input.peek(Token![,]) {
                let _: Token![,] = input.parse()?;
            }
        }

        while !input.is_empty() {
            let key: Ident = input.parse()?;
            if !input.peek(Token![=]) {
                let kstr = key.to_string();
                if matches!(kstr.as_str(), "clock" | "opt_clock" | "random" | "opt_random") {
                    let (kind, required) = match kstr.as_str() {
                        "clock" => ("core/Now@1", true),
                        "opt_clock" => ("core/Now@1", false),
                        "random" => ("core/RandomBytes@1", true),
                        _ => ("core/RandomBytes@1", false),
                    };
                    let ceiling = if input.peek(syn::token::Paren) {
                        let inner;
                        syn::parenthesized!(inner in input);
                        parse_service_parens_ceiling(&inner)?
                    } else {
                        None
                    };
                    needs.push(NeedSpec::BuiltinService {
                        kind,
                        required,
                        ceiling,
                    });
                } else if input.peek(syn::token::Paren) {
                    let inner;
                    syn::parenthesized!(inner in input);
                    let ty: Type = inner.parse()?;
                    let ceiling = parse_opt_trailing_ceiling(&inner)?;
                    let required = match kstr.as_str() {
                        "service" => true,
                        "opt_service" => false,
                        other => {
                            return Err(syn::Error::new(
                                key.span(),
                                format!(
                                    "unknown #[funga_stroma::module] item `{other}(...)`; expected service(T), opt_service(T), clock, opt_clock, random, or opt_random"
                                ),
                            ));
                        }
                    };
                    needs.push(NeedSpec::Typed {
                        dir: "service",
                        required,
                        is_service: true,
                        instance: None,
                        ty: Box::new(ty),
                        ceiling,
                    });
                } else {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "unknown #[funga_stroma::module] flag `{kstr}`; expected clock, opt_clock, random, opt_random, or key = ..."
                        ),
                    ));
                }
                if input.peek(Token![,]) {
                    let _: Token![,] = input.parse()?;
                }
                continue;
            }
            let _: Token![=] = input.parse()?;
            match key.to_string().as_str() {
                "name" => name = Some(input.parse()?),
                "version" => version = Some(input.parse()?),
                "description" | "desc" => {
                    let lit: LitStr = input.parse()?;
                    let v = lit.value();
                    if v.contains('\n') || v.contains('\r') {
                        return Err(syn::Error::new(
                            lit.span(),
                            "#[funga_stroma::module] description must be a single line (no newlines)",
                        ));
                    }
                    description = Some(lit);
                }
                "memory_soft" => {
                    let lit: LitInt = input.parse()?;
                    memory_soft = Some(lit.base10_parse()?);
                }
                "memory_strict" => {
                    let lit: LitBool = input.parse()?;
                    memory_strict = lit.value;
                }
                "exports" => exports.extend(parse_type_list(input)?),
                "export_open" => export_open.extend(parse_type_list(input)?),
                "export_named" => export_named.extend(parse_type_list(input)?),
                "export_named_open" => export_named_open.extend(parse_type_list(input)?),
                "export_dynamic" => export_dynamic.extend(parse_type_list(input)?),
                "export_dynamic_open" => export_dynamic_open.extend(parse_type_list(input)?),
                "export_optional" => export_optional.extend(parse_type_list(input)?),
                "export_optional_open" => export_optional_open.extend(parse_type_list(input)?),
                "export_named_optional" => export_named_optional.extend(parse_type_list(input)?),
                "export_dynamic_optional" => export_dynamic_optional.extend(parse_type_list(input)?),
                "export_faces" => export_faces.extend(parse_type_list(input)?),
                "import_faces" => import_faces.extend(parse_type_list(input)?),
                "needs" | "services" => needs.extend(parse_need_list(input)?),
                "stop" => stop = Some(input.parse()?),
                other => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "unknown #[funga_stroma::module] option `{other}`; expected name, version, description, memory_soft, memory_strict, exports, export_open, export_named, export_named_open, export_dynamic, export_dynamic_open, export_optional, export_optional_open, export_named_optional, export_dynamic_optional, export_faces, import_faces, needs, services, stop"
                        ),
                    ));
                }
            }
            if input.peek(Token![,]) {
                let _: Token![,] = input.parse()?;
            }
        }

        let name = name.ok_or_else(|| {
            syn::Error::new(
                input.span(),
                "#[funga_stroma::module] requires a module name, e.g. #[funga_stroma::module(\"my_mod\")]",
            )
        })?;
        Ok(ModuleArgs {
            name,
            version,
            description,
            memory_soft,
            memory_strict,
            exports,
            export_open,
            export_named,
            export_named_open,
            export_dynamic,
            export_dynamic_open,
            export_optional,
            export_optional_open,
            export_named_optional,
            export_dynamic_optional,
            export_faces,
            import_faces,
            needs,
            stop,
        })
    }
}

/// Discovers `s.import::<T>()` and `s.import_face::<T>(...)` calls in `entry`'s body
/// so a module does not have to repeat imported faces' needs in the header.
struct EntryImportVisitor {
    imported_faces: Vec<Type>,
}

impl<'ast> Visit<'ast> for EntryImportVisitor {
    fn visit_expr_method_call(&mut self, node: &'ast ExprMethodCall) {
        let m = node.method.to_string();
        if (m == "import" || m == "import_face")
            && let Some(tf) = &node.turbofish
        {
            for arg in &tf.args {
                if let GenericArgument::Type(ty) = arg {
                    self.imported_faces.push(ty.clone());
                }
            }
        }
        syn::visit::visit_expr_method_call(self, node);
    }
}

#[proc_macro_attribute]
pub fn module(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as ModuleArgs);
    let func = parse_macro_input!(item as ItemFn);
    match expand_module(args, func) {
        Ok(ts) => named(ts.into()),
        Err(e) => e.to_compile_error().into(),
    }
}

fn extract_first_doc_line(attrs: &[Attribute]) -> String {
    for attr in attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        if let syn::Meta::NameValue(nv) = &attr.meta
            && let Expr::Lit(el) = &nv.value
            && let syn::Lit::Str(ls) = &el.lit
        {
            let first = ls.value().lines().next().unwrap_or("").trim().to_string();
            if !first.is_empty() {
                return first;
            }
        }
    }
    String::new()
}

fn expand_module(args: ModuleArgs, func: ItemFn) -> syn::Result<TokenStream2> {
    let fn_ident = &func.sig.ident;
    let mod_name = &args.name;

    let mut vis = EntryImportVisitor {
        imported_faces: Vec::new(),
    };
    vis.visit_block(&func.block);

    let desc_val = match &args.description {
        Some(lit) => lit.value(),
        None => extract_first_doc_line(&func.attrs),
    };

    let mut header_prefix = format!(r#"{{"format":2,"module":"{}","entry":"entry""#, mod_name.value());
    if let Some(ms) = args.memory_soft {
        header_prefix.push_str(&format!(r#","memory_soft":{ms}"#));
    }
    if args.memory_strict {
        header_prefix.push_str(r#","memory_strict":true"#);
    }
    let ver_expr = match &args.version {
        Some(v) => quote! { #v },
        None => quote! { ::core::env!("CARGO_PKG_VERSION") },
    };

    let mut decl_statics = Vec::new();
    decl_statics.push(quote! {
        const _: () = {
            const L: usize = ::funga_stroma::decl::header_json_len(#header_prefix, #ver_expr, #desc_val, "}\n");
            #[used]
            #[unsafe(link_section = "stroma-decl")]
            static __STROMA_DECL_HEAD: [u8; L] = ::funga_stroma::decl::header_json::<L>(#header_prefix, #ver_expr, #desc_val, "}\n");
        };
    });

    for ty in &args.exports {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_decl_of::<#ty>(false, false);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_open {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_decl_of::<#ty>(true, false);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_OPEN: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_named {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_decl_of::<#ty>(false, true);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_NAMED: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_named_open {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_decl_of::<#ty>(true, true);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_NAMED_OPEN: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_dynamic {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_dynamic_decl_of::<#ty>();
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_DYN: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_dynamic_open {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_dynamic_open_decl_of::<#ty>();
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_DYN_OPEN: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_optional {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_optional_decl_of::<#ty>(false, false, false);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_OPT: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_optional_open {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_optional_decl_of::<#ty>(true, false, false);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_OPT_OPEN: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_named_optional {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_optional_decl_of::<#ty>(false, true, false);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_NAMED_OPT: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for ty in &args.export_dynamic_optional {
        decl_statics.push(quote! {
            const _: () = {
                const D: ::funga_stroma::decl::ExportDecl = ::funga_stroma::decl::export_optional_decl_of::<#ty>(false, false, true);
                const L: usize = ::funga_stroma::decl::export_json_len(&D);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_EXP_DYN_OPT: [u8; L] = ::funga_stroma::decl::export_json::<L>(&D);
            };
        });
    }
    for face_ty in &args.export_faces {
        decl_statics.push(quote! {
            const _: () = {
                const EXPS: &[::funga_stroma::decl::ExportDecl] = <#face_ty as ::funga_stroma::Face>::EXPORTS;
                const L: usize = ::funga_stroma::decl::exports_json_len(EXPS);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_FACE_EXPS: [u8; L] = ::funga_stroma::decl::exports_json::<L>(EXPS);
            };
        });
    }
    for need in &args.needs {
        match need {
            NeedSpec::BuiltinService {
                kind,
                required,
                ceiling,
            } => {
                let with_ceil = match ceiling {
                    Some((c, p)) => quote! { .with_ceiling(::funga_stroma::decl::DeclCeiling::new(#c, #p)) },
                    None => quote! {},
                };
                decl_statics.push(quote! {
                    const _: () = {
                        const N: ::funga_stroma::decl::NeedDecl = ::funga_stroma::decl::service_need_decl(#kind, #required) #with_ceil;
                        const L: usize = ::funga_stroma::decl::need_json_len(&N);
                        #[used]
                        #[unsafe(link_section = "stroma-decl")]
                        static __STROMA_NEED_SVC: [u8; L] = ::funga_stroma::decl::need_json::<L>(&N);
                    };
                });
            }
            NeedSpec::Typed {
                dir,
                required,
                is_service,
                instance,
                ty,
                ceiling,
            } => {
                let with_ceil = match ceiling {
                    Some((c, p)) => quote! { .with_ceiling(::funga_stroma::decl::DeclCeiling::new(#c, #p)) },
                    None => quote! {},
                };
                let decl_expr = if *is_service {
                    quote! { ::funga_stroma::decl::service_need_decl_of::<#ty>(#required) #with_ceil }
                } else {
                    quote! { ::funga_stroma::decl::need_decl_of::<#ty>(#dir, #required) #with_ceil }
                };
                if let Some(inst) = instance {
                    decl_statics.push(quote! {
                        const _: () = {
                            const N: ::funga_stroma::decl::NeedDecl = #decl_expr;
                            const L: usize = ::funga_stroma::decl::need_from_json_len(#inst, &N);
                            #[used]
                            #[unsafe(link_section = "stroma-decl")]
                            static __STROMA_NEED: [u8; L] = ::funga_stroma::decl::need_from_json::<L>(#inst, &N);
                        };
                    });
                } else {
                    decl_statics.push(quote! {
                        const _: () = {
                            const N: ::funga_stroma::decl::NeedDecl = #decl_expr;
                            const L: usize = ::funga_stroma::decl::need_json_len(&N);
                            #[used]
                            #[unsafe(link_section = "stroma-decl")]
                            static __STROMA_NEED: [u8; L] = ::funga_stroma::decl::need_json::<L>(&N);
                        };
                    });
                }
            }
        }
    }
    for face_ty in args.import_faces.iter().chain(vis.imported_faces.iter()) {
        decl_statics.push(quote! {
            const _: () = {
                const NEEDS: &[::funga_stroma::decl::NeedDecl] = <#face_ty as ::funga_stroma::Face>::NEEDS;
                const L: usize = ::funga_stroma::decl::needs_json_len(NEEDS);
                #[used]
                #[unsafe(link_section = "stroma-decl")]
                static __STROMA_FACE_NEEDS: [u8; L] = ::funga_stroma::decl::needs_json::<L>(NEEDS);
            };
        });
    }

    let mut opt_need_setup_stmts = Vec::new();
    for need in &args.needs {
        if let NeedSpec::Typed {
            required: false,
            is_service: false,
            instance,
            ty,
            ..
        } = need
        {
            if let Some(inst) = instance {
                opt_need_setup_stmts.push(quote! {
                    s.declare_optional_need_from::<#ty>(#inst);
                });
            } else {
                opt_need_setup_stmts.push(quote! {
                    s.declare_optional_need::<#ty>();
                });
            }
        }
    }
    for face_ty in args.import_faces.iter().chain(vis.imported_faces.iter()) {
        opt_need_setup_stmts.push(quote! {
            for __n in <#face_ty as ::funga_stroma::Face>::NEEDS {
                if !__n.required {
                    s.__mark_optional_need_str(__n.kind);
                }
            }
        });
    }

    let stop_expr = match &args.stop {
        Some(e) => quote! { ::core::option::Option::Some(#e) },
        None => quote! { ::core::option::Option::None },
    };

    // Suppress unused PathArguments warning if any
    let _ = PathArguments::None;

    Ok(quote! {
        #func

        #[cfg(not(target_arch = "wasm32"))]
        const _: fn(&mut ::funga_stroma::Setup) -> ::core::result::Result<(), ::funga_stroma::SetupError> = |s| {
            ::funga_stroma::EntryRet::into_entry_result(#fn_ident(s))
        };

        #[cfg(target_arch = "wasm32")]
        const _: () = {
            #( #decl_statics )*
        };

        #[cfg(target_arch = "wasm32")]
        #[unsafe(no_mangle)]
        pub fn __stroma_module_entry() {
            fn __stroma_entry_wrap(s: &mut ::funga_stroma::Setup) -> ::core::result::Result<(), ::funga_stroma::SetupError> {
                #( #opt_need_setup_stmts )*
                ::funga_stroma::EntryRet::into_entry_result(#fn_ident(s))
            }
            ::funga_stroma::__guest_set_entry(__stroma_entry_wrap, #stop_expr);
        }
    })
}
