//! The name under which the caller knows `funga-stroma`.
//!
//! The macros write `::funga_stroma::...`. A crate that depends on it under another name
//! (`stroma = { package = "funga-stroma", .. }`) has no such path, so every macro ends by putting
//! the caller's name in its place.

use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Group, Ident, Spacing, TokenStream, TokenTree};

const OURS: &str = "funga_stroma";

/// `ts` with every `::funga_stroma` turned into the name that the calling crate gave it.
pub fn at_callers_name(ts: TokenStream) -> TokenStream {
    match crate_name("funga-stroma") {
        Ok(FoundCrate::Name(name)) if name != OURS => rename(ts, &name),
        // The usual name, the crate itself (it calls itself by its own name), or a manifest that
        // cannot be read: then the compiler's message about the missing path is the clearest one.
        _ => ts,
    }
}

fn rename(ts: TokenStream, name: &str) -> TokenStream {
    let mut colons = 0;
    ts.into_iter()
        .map(|tt| {
            let after_path_start = colons == 2;
            colons = match &tt {
                TokenTree::Punct(p) if p.as_char() == ':' => {
                    if p.spacing() == Spacing::Joint {
                        1
                    } else {
                        colons + 1
                    }
                }
                _ => 0,
            };
            match tt {
                TokenTree::Ident(i) if after_path_start && i == OURS => Ident::new(name, i.span()).into(),
                TokenTree::Group(g) => {
                    let mut new = Group::new(g.delimiter(), rename(g.stream(), name));
                    new.set_span(g.span());
                    new.into()
                }
                other => other,
            }
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;
    use quote::quote;

    #[test]
    fn only_paths_that_begin_with_our_name_change() {
        let given = quote! { fn f(x: ::funga_stroma::Key) { a::<::funga_stroma::Codec>(funga_stroma, ::other::x) } };
        let wanted = quote! { fn f(x: ::st::Key) { a::<::st::Codec>(funga_stroma, ::other::x) } };
        assert_eq!(rename(given, "st").to_string(), wanted.to_string());
    }
}
