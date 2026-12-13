//! Derive an object-safe boundary from a native service trait.
//!
//! Concrete implementations and generic callers use the original trait. Only
//! callers with heterogeneous stores pay for a pinned, boxed future.

use proc_macro::TokenStream;
use proc_macro2::TokenStream as Tokens;
use quote::quote;
use syn::{
    Error, FnArg, Ident, ItemTrait, Pat, ReturnType, TraitItem, Type, parse_macro_input,
    parse_quote,
    visit_mut::{self, VisitMut},
};

/// Emit a named companion trait and its blanket implementation.
///
/// The input is a service with borrowed receivers and elided argument
/// lifetimes. An opaque return type must be a `Future + Send`. Plain
/// synchronous methods are forwarded without allocation. Defaults stay on the
/// native trait.
#[proc_macro_attribute]
pub fn erased(name: TokenStream, item: TokenStream) -> TokenStream {
    let name = parse_macro_input!(name as Ident);
    let input = parse_macro_input!(item as ItemTrait);
    derive_boundary(name, input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

// All borrows, including those inside Option, only need to last for the call.
struct CallLifetime;

impl VisitMut for CallLifetime {
    fn visit_type_reference_mut(&mut self, reference: &mut syn::TypeReference) {
        if reference.lifetime.is_none() {
            reference.lifetime = Some(parse_quote!('call));
        }
        visit_mut::visit_type_reference_mut(self, reference);
    }
}

fn derive_boundary(name: Ident, input: ItemTrait) -> syn::Result<Tokens> {
    let native = &input.ident;
    let visibility = &input.vis;
    let supertraits = &input.supertraits;
    let mut methods = Vec::new();
    let mut adapters = Vec::new();
    for item in &input.items {
        let TraitItem::Fn(method) = item else {
            return Err(Error::new_spanned(item, "service traits support methods only"));
        };
        let attrs = &method.attrs;
        let mut sig = method.sig.clone();
        let ident = sig.ident.clone();
        if !sig.generics.params.is_empty() || sig.asyncness.is_some() {
            return Err(Error::new_spanned(
                sig,
                "use a non-generic method returning impl Future + Send",
            ));
        }
        let boxed = if let ReturnType::Type(_, ty) = &mut sig.output
            && let Type::ImplTrait(opaque) = ty.as_ref()
        {
            let bounds = &opaque.bounds;
            *ty = parse_quote!(::std::pin::Pin<::std::boxed::Box<dyn #bounds + 'call>>);
            sig.generics.params.push(parse_quote!('call));
            true
        } else {
            false
        };
        let mut args = Vec::new();
        for arg in &mut sig.inputs {
            match arg {
                FnArg::Receiver(receiver) if receiver.reference.is_some() => {
                    if boxed {
                        *receiver = if receiver.mutability.is_some() {
                            parse_quote!(&'call mut self)
                        } else {
                            parse_quote!(&'call self)
                        };
                    }
                },
                FnArg::Typed(arg) => {
                    let Pat::Ident(binding) = arg.pat.as_ref() else {
                        return Err(Error::new_spanned(&arg.pat, "name each service argument"));
                    };
                    args.push(&binding.ident);
                    if boxed {
                        CallLifetime.visit_type_mut(&mut arg.ty);
                    }
                },
                _ => return Err(Error::new_spanned(arg, "expected a borrowed receiver")),
            }
        }
        let call = quote!(<Self as #native>::#ident(self, #(#args),*));
        let forward = if boxed { quote!(::std::boxed::Box::pin(#call)) } else { call };
        methods.push(quote!(#(#attrs)* #sig;));
        adapters.push(quote!(#sig { #forward }));
    }
    Ok(quote! {
        #input

        #[doc = concat!("Object-safe adapter for [`", stringify!(#native), "`].")]
        #visibility trait #name: #supertraits {
            #(#methods)*
        }
        impl<Implementation: #native + ?Sized> #name for Implementation {
            #(#adapters)*
        }
    })
}
