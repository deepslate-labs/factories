//! The `#[protocol]` attribute: turns a trait whose methods name messages into
//! an actor protocol - the trait itself (the zero-cost generic-bound surface,
//! blanket-impl'd over typed handles) plus a concrete erased handle that carries
//! a cached dispatcher table (the proof the messages bind).

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::parse::Parser;
use syn::spanned::Spanned;
use syn::{Attribute, FnArg, Ident, ItemTrait, Pat, ReturnType, TraitItem, Type};

use crate::util;

/// Whether the protocol's erased handle is `Send + Sync` (wraps an
/// `AnyActorHandle`) or thread-local (wraps an `AnyLocalActorHandle`).
#[derive(Copy, Clone, PartialEq)]
enum Locality {
    Shared,
    Local,
}

struct ProtocolMessage {
    attrs: Vec<Attribute>,
    cfgs: Vec<Attribute>,
    method: Ident,
    binding: Ident,
    message: Type,
}

impl ProtocolMessage {
    /// The complement of this message's gate - `#[cfg(not(all(...)))]` - for
    /// the generated items that stand in when the message is compiled out.
    fn not_cfg(&self) -> TokenStream {
        let predicates = self
            .cfgs
            .iter()
            .filter_map(|attr| match attr.meta.require_list() {
                Ok(list) => Some(&list.tokens),
                Err(error) => {
                    util::emit_syn_error(error);
                    None
                }
            });
        quote!(#[cfg(not(all(#(#predicates),*)))])
    }

    /// This message's gate as one predicate: `all(...)` over its `#[cfg]`s.
    fn gate(&self) -> TokenStream {
        let predicates = self
            .cfgs
            .iter()
            .filter_map(|attr| attr.meta.require_list().ok().map(|list| &list.tokens));
        quote!(all(#(#predicates),*))
    }

    /// The helper trait standing in for `MessageReceiver<M>` in bounds when
    /// the message is gated (see [`protocol`]).
    fn speaks_ident(&self, trait_ident: &Ident) -> Ident {
        format_ident!("__{}Speaks_{}", trait_ident, self.method)
    }
}

pub fn protocol(attrs: TokenStream, input: ItemTrait) -> TokenStream {
    let (locality, krate) = parse_attrs(&attrs);

    if !input.generics.params.is_empty() {
        proc_macro_error::emit_error!(
            input.generics.span(),
            "#[protocol] does not support generic traits"
        );
    }

    let messages = collect_messages(&input);

    let trait_ident = &input.ident;
    let vis = &input.vis;
    let handle_ident = format_ident!("{}Handle", trait_ident);
    let dispatchers_ident = format_ident!("__{}Dispatchers", trait_ident);

    // Everything the user wrote on the trait stays on the trait. A `#[cfg]` is
    // additionally applied to the handle and every impl, so the expansion
    // disappears as one unit when the trait does.
    let trait_attrs = &input.attrs;
    let cfg_attrs: Vec<&Attribute> = util::cfgs(&input.attrs).collect();

    // The effective supertraits: a shared protocol is `Send + Sync` (plus
    // whatever the user wrote), so both its impls must prove `Self: Send + Sync`.
    // We forward the bound verbatim into a `where Self: ...` clause rather than
    // inspecting it - no name detection.
    let user_supertraits = &input.supertraits;
    let supertraits = match locality {
        Locality::Shared if user_supertraits.is_empty() => {
            quote!(::core::marker::Send + ::core::marker::Sync)
        }
        Locality::Shared => {
            quote!(::core::marker::Send + ::core::marker::Sync + #user_supertraits)
        }
        Locality::Local => quote!(#user_supertraits),
    };
    // A bare predicate (no `where` keyword) appended into the typed impl's where
    // clause, so it discharges the trait's supertraits without nesting a clause.
    let self_pred = if supertraits.is_empty() {
        TokenStream::new()
    } else {
        quote!(Self: #supertraits,)
    };
    let supertrait_clause = if supertraits.is_empty() {
        TokenStream::new()
    } else {
        quote!(: #supertraits)
    };

    let handle = quote!(#krate::actor::handle);
    let actor = quote!(#krate::actor);
    let message = quote!(#krate::message::Message);

    // Per-message fragments. Trait declarations need the trailing `;`; the impls
    // carry a body instead. The return type is `MessageCall<impl Calling<…>>`
    // for shared protocols and `LocalMessageCall<impl LocalCalling<…>>` for
    // `local` ones (a `!Send` answer cannot promise the `Send` futures the
    // shared surface guarantees). It is a nested RPITIT, so each impl supplies
    // its own inner: the typed impl reuses `TypedActorHandle::call` /
    // `call_local` (unboxed, zero-cost), the erased impl wraps an `ErasedCall`.
    let trait_methods = messages.iter().map(|m| {
        let attrs = &m.attrs;
        let cfgs = &m.cfgs;
        let sig = method_signature(m, &handle, &message, locality);
        quote!(#(#attrs)* #(#cfgs)* #sig;)
    });
    let typed_methods = messages.iter().map(|m| {
        let cfgs = &m.cfgs;
        let sig = method_signature(m, &handle, &message, locality);
        let binding = &m.binding;
        // Reuse the typed handle's own call path - nothing erased, nothing boxed.
        let call = match locality {
            Locality::Shared => quote!(call),
            Locality::Local => quote!(call_local),
        };
        quote!(#(#cfgs)* #sig { self.#call(#binding) })
    });
    let handle_methods = messages.iter().map(|m| {
        let cfgs = &m.cfgs;
        let sig = method_signature(m, &handle, &message, locality);
        let binding = &m.binding;
        let slot = &m.method;
        let call_ty = match locality {
            Locality::Shared => quote!(#handle::MessageCall),
            Locality::Local => quote!(#handle::LocalMessageCall),
        };
        quote! {
            #(#cfgs)*
            #sig {
                // SAFETY: `dispatchers.#slot` was bound for this message on the
                //         actor behind `inner` when this handle was constructed.
                #call_ty::new(unsafe {
                    #actor::protocol::ErasedCall::new(&self.inner, self.dispatchers.#slot, #binding)
                })
            }
        }
    });

    // The bounds both impls demand: `MessageReceiver<M>` per message. Stable Rust
    // has no attributes on `where` predicates, so a gated message is bounded
    // through a helper trait instead, which *is* `MessageReceiver<M>` (as a
    // supertrait, so the impls still get the bound elaborated) under the gate
    // and an empty, always-implemented trait outside it.
    let handler_bounds = messages.iter().map(|m| {
        let msg = &m.message;
        if m.cfgs.is_empty() {
            quote!(#actor::MessageReceiver<#msg>)
        } else {
            let speaks = m.speaks_ident(trait_ident);
            quote!(#speaks)
        }
    });
    let handler_bounds_typed = handler_bounds.clone();
    let speaks_traits = messages.iter().filter(|m| !m.cfgs.is_empty()).map(|m| {
        let msg = &m.message;
        let cfgs = &m.cfgs;
        let not_cfg = m.not_cfg();
        let speaks = m.speaks_ident(trait_ident);
        quote! {
            #(#cfg_attrs)* #(#cfgs)*
            #[allow(non_camel_case_types)]
            trait #speaks: #actor::MessageReceiver<#msg> {}
            #(#cfg_attrs)* #(#cfgs)*
            impl<__T: #actor::MessageReceiver<#msg>> #speaks for __T {}

            #(#cfg_attrs)* #not_cfg
            #[allow(non_camel_case_types)]
            trait #speaks {}
            #(#cfg_attrs)* #not_cfg
            impl<__T> #speaks for __T {}
        }
    });

    // The cached dispatcher table - one slot per message, named after its
    // method (so a gated message is just a gated field), filled at construction.
    let dispatcher_slots = messages.iter().map(|m| {
        let cfgs = &m.cfgs;
        let slot = &m.method;
        quote!(#(#cfgs)* #slot: #actor::dispatch::ActorMessageDispatcher,)
    });
    let inner_ty = match locality {
        Locality::Shared => quote!(#handle::AnyActorHandle),
        Locality::Local => quote!(#handle::AnyLocalActorHandle),
    };

    // `From<H: DerivedHandle>`: infallible, accepts either a bare typed handle
    // or the derive's generated `…Handle` newtype. Table from each `M::DISPATCHER`.
    let actor_ty = quote!(<__H as #handle::DerivedHandle>::Actor);
    let from_dispatchers = messages.iter().map(|m| {
        let msg = &m.message;
        let cfgs = &m.cfgs;
        let slot = &m.method;
        quote!(#(#cfgs)* #slot: <#actor_ty as #actor::MessageReceiver<#msg>>::DISPATCHER.into_dispatcher(),)
    });
    let (erase, send_sync_bounds) = match locality {
        Locality::Shared => (
            quote!(erase_type),
            quote!(
                <#actor_ty as #actor::ActorEndpoint>::Channel: ::core::marker::Send + ::core::marker::Sync,
                <#actor_ty as #actor::ActorEndpoint>::Error: ::core::marker::Send + ::core::marker::Sync,
            ),
        ),
        Locality::Local => (quote!(erase_type_local), TokenStream::new()),
    };

    // `TryFrom<erased>`: registry-checked, table from `bind_dispatcher` per RTTI.
    let bind_lets = messages.iter().map(|m| {
        let msg = &m.message;
        let cfgs = &m.cfgs;
        let bound = format_ident!("__bound_{}", m.method);
        quote! {
            #(#cfgs)*
            let ::core::option::Option::Some(#bound) =
                #handle::ActorHandle::bind_dispatcher(&__any, <#msg as #message>::RTTI)
            else {
                return ::core::result::Result::Err(__any);
            };
        }
    });
    let bind_slots = messages.iter().map(|m| {
        let cfgs = &m.cfgs;
        let slot = &m.method;
        let bound = format_ident!("__bound_{}", m.method);
        quote!(#(#cfgs)* #slot: #bound,)
    });

    let handle_doc = format!(
        "Erased handle for the [`{trait_ident}`] protocol: any actor speaking it, \
         with the actor type erased but the message set guaranteed.\n\n\
         Build one infallibly from a typed handle (`From`/`.into()` - either a bare \
         [`TypedActorHandle`](::factories::actor::handle::TypedActorHandle) or the \
         derive's generated `…Handle`), or fallibly from an erased \
         [`AnyActorHandle`](::factories::actor::handle::AnyActorHandle) via `try_bind`."
    );

    let remote_endpoint = remote_endpoint(&input, &messages, locality, &krate);

    quote! {
        #(#trait_attrs)*
        #vis trait #trait_ident #supertrait_clause {
            #(#trait_methods)*
        }

        // Static, zero-cost surface: any typed handle whose actor handles every
        // protocol message. The `where Self: ...` discharges the supertraits.
        #(#cfg_attrs)*
        impl<__A> #trait_ident for #handle::TypedActorHandle<__A>
        where
            __A: #actor::ActorEndpoint #(+ #handler_bounds_typed)*,
            Self: ::core::marker::Sized,
            #self_pred
        {
            #(#typed_methods)*
        }

        #(#speaks_traits)*

        #(#cfg_attrs)*
        #[derive(::core::clone::Clone, ::core::marker::Copy, ::core::fmt::Debug)]
        struct #dispatchers_ident {
            #(#dispatcher_slots)*
        }

        #(#cfg_attrs)*
        #[doc = #handle_doc]
        #[derive(::core::clone::Clone, ::core::fmt::Debug)]
        #vis struct #handle_ident {
            inner: #inner_ty,
            dispatchers: #dispatchers_ident,
        }

        #(#cfg_attrs)*
        impl<__H> ::core::convert::From<__H> for #handle_ident
        where
            __H: #handle::DerivedHandle,
            #actor_ty: #actor::ActorEndpoint #(+ #handler_bounds)*,
            #send_sync_bounds
        {
            fn from(__handle: __H) -> Self {
                let __handle = #handle::DerivedHandle::into_typed_handle(__handle);
                Self {
                    dispatchers: #dispatchers_ident { #(#from_dispatchers)* },
                    inner: __handle.#erase(),
                }
            }
        }

        #(#cfg_attrs)*
        impl #handle_ident {
            /// Bind this protocol against an erased handle, verifying every
            /// protocol message resolves on the actor behind it. Returns the
            /// original handle unchanged on failure.
            ///
            /// (The fallible counterpart to the infallible `From`/`.into()` from a
            /// typed handle - it cannot be `TryFrom` because the blanket `From`
            /// above already occupies that conversion through the standard
            /// library's `From`/`TryFrom` bridge.)
            pub fn try_bind(__any: #inner_ty) -> ::core::result::Result<Self, #inner_ty> {
                #(#bind_lets)*
                ::core::result::Result::Ok(Self {
                    inner: __any,
                    dispatchers: #dispatchers_ident { #(#bind_slots)* },
                })
            }
        }

        #(#cfg_attrs)*
        impl #trait_ident for #handle_ident {
            #(#handle_methods)*
        }

        #remote_endpoint
    }
}

/// The most distinct `#[cfg]` gates a protocol's messages may carry for its
/// remote endpoint to be generated. The endpoint is declared once per
/// combination of gates, so the number of declarations doubles with each.
const MAX_REMOTE_GATES: usize = 4;

/// The protocol's remote endpoint, `<Trait>Remote`: declared through the
/// facade's `declare_remote_endpoint!` if its `remote` feature is enabled, and
/// an alias of [`Infallible`](core::convert::Infallible) otherwise.
///
/// `where` predicates take no attributes, so a gated message cannot be
/// switched inside one declaration. The endpoint is instead declared once for
/// every combination of the messages' gates, each under the `#[cfg]` that
/// selects it, with exactly the messages that combination compiles in.
fn remote_endpoint(
    input: &ItemTrait,
    messages: &[ProtocolMessage],
    locality: Locality,
    krate: &TokenStream,
) -> TokenStream {
    let trait_ident = &input.ident;
    let vis = &input.vis;
    let cfg_attrs: Vec<&Attribute> = util::cfgs(&input.attrs).collect();
    let remote_ident = format_ident!("{}Remote", trait_ident);
    let variant = match locality {
        Locality::Shared => quote!(shared),
        Locality::Local => quote!(local),
    };
    let doc = format!(
        "Remote endpoint of the [`{trait_ident}`] protocol: an actor reached through the \
         link `I`, receiving every message of the protocol."
    );

    // Each message type once, with its gate (`None` if always compiled in).
    let mut seen = Vec::<String>::new();
    let mut gates = Vec::<(String, TokenStream)>::new();
    let mut entries = Vec::<(&Type, Option<usize>)>::new();
    for message in messages {
        let ty = &message.message;
        let key = quote!(#ty).to_string();
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);

        let gate = (!message.cfgs.is_empty()).then(|| {
            let gate = message.gate();
            let key = gate.to_string();
            gates
                .iter()
                .position(|(known, _)| *known == key)
                .unwrap_or_else(|| {
                    gates.push((key, gate));
                    gates.len() - 1
                })
        });
        entries.push((ty, gate));
    }

    if gates.len() > MAX_REMOTE_GATES {
        let error = format!(
            "the remote endpoint of `{trait_ident}` supports at most {MAX_REMOTE_GATES} distinct \
             `#[cfg]` gates on its methods"
        );
        return quote! {
            #krate::cfg_remote! {
                #(#cfg_attrs)*
                ::core::compile_error!(#error);
            }
        };
    }

    let declarations = (0..1usize << gates.len()).map(|combination| {
        let enabled = |gate: usize| combination & (1 << gate) != 0;
        let selectors = gates.iter().enumerate().map(|(index, (_, gate))| {
            if enabled(index) {
                quote!(#gate)
            } else {
                quote!(not(#gate))
            }
        });
        let listed = entries
            .iter()
            .filter(|(_, gate)| gate.is_none_or(enabled))
            .map(|(ty, _)| ty);

        quote! {
            #(#cfg_attrs)*
            #[cfg(all(#(#selectors),*))]
            #krate::remote::declare_remote_endpoint!(
                #[doc = #doc]
                #vis #remote_ident, #variant, [#(#listed),*]
            );
        }
    });

    // Without the feature the name is still taken, so that enabling `remote`
    // anywhere in the dependency tree cannot introduce a name collision.
    let reserved_doc = format!(
        "Reserved for the remote endpoint of the [`{trait_ident}`] protocol, which is declared \
         under this name with the `remote` feature of `factories`."
    );

    quote! {
        #krate::cfg_remote! {
            #(#declarations)*
        }

        #krate::cfg_not_remote! {
            #(#cfg_attrs)*
            #[doc = #reserved_doc]
            #vis type #remote_ident = ::core::convert::Infallible;
        }
    }
}

/// Parse the attribute arguments: `local` (a thread-local handle) and/or
/// `crate = "..."` (the crate root the generated code refers back through),
/// in any order. Empty means a shared handle through the `factories` facade.
fn parse_attrs(attrs: &TokenStream) -> (Locality, TokenStream) {
    let mut locality = Locality::Shared;
    let mut crate_override = None;

    if !attrs.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("local") {
                locality = Locality::Local;
                Ok(())
            } else if meta.path.is_ident("crate") {
                crate_override = Some(meta.value()?.parse::<syn::LitStr>()?);
                Ok(())
            } else {
                Err(meta.error(
                    "unknown #[protocol] argument, expected `local` and/or `crate = \"...\"`",
                ))
            }
        });

        if let Err(error) = parser.parse2(attrs.clone()) {
            util::emit_syn_error(error);
        }
    }

    (locality, util::krate_path(crate_override.as_ref()))
}

/// Collect and validate the protocol's messages from the trait's methods.
fn collect_messages(input: &ItemTrait) -> Vec<ProtocolMessage> {
    let mut messages = Vec::new();

    for item in &input.items {
        let TraitItem::Fn(function) = item else {
            proc_macro_error::emit_error!(
                item.span(),
                "#[protocol] only supports method declarations"
            );
            continue;
        };

        let sig = &function.sig;

        if function.default.is_some() {
            proc_macro_error::emit_error!(
                sig.ident.span(),
                "#[protocol] methods cannot have a body"
            );
        }
        if !sig.generics.params.is_empty() {
            proc_macro_error::emit_error!(
                sig.generics.span(),
                "#[protocol] methods cannot be generic"
            );
        }
        if !matches!(sig.output, ReturnType::Default) {
            proc_macro_error::emit_error!(
                sig.output.span(),
                "#[protocol] methods take no return type: the answer is the message's own \
                 `Message::Answer`"
            );
        }

        // Must be `&self` plus exactly one message parameter.
        let Some(receiver) = sig.receiver() else {
            proc_macro_error::emit_error!(
                sig.ident.span(),
                "#[protocol] methods must take `&self`"
            );
            continue;
        };
        if receiver.reference.is_none() || receiver.mutability.is_some() {
            proc_macro_error::emit_error!(receiver.span(), "#[protocol] methods must take `&self`");
        }

        let params: Vec<&FnArg> = sig
            .inputs
            .iter()
            .filter(|a| matches!(a, FnArg::Typed(_)))
            .collect();
        let [FnArg::Typed(param)] = params.as_slice() else {
            proc_macro_error::emit_error!(
                sig.ident.span(),
                "#[protocol] methods take exactly one parameter: the message"
            );
            continue;
        };

        let binding = match param.pat.as_ref() {
            Pat::Ident(pat) if pat.subpat.is_none() => pat.ident.clone(),
            other => {
                proc_macro_error::emit_error!(
                    other.span(),
                    "#[protocol] message parameter must be a plain identifier"
                );
                Ident::new("__msg", Span::call_site())
            }
        };

        let (cfgs, attrs): (Vec<Attribute>, Vec<Attribute>) =
            function.attrs.iter().cloned().partition(util::is_cfg);

        messages.push(ProtocolMessage {
            attrs,
            cfgs,
            method: sig.ident.clone(),
            binding,
            message: (*param.ty).clone(),
        });
    }

    messages
}

/// The shared method signature, uniform across both impls:
/// `fn name(&self, binding: Msg) -> MessageCall<impl Calling<Output = …>>`
/// (shared protocols, `Send`-guaranteed futures) or the
/// `LocalMessageCall<impl LocalCalling<…>>` twin (`local` protocols, no `Send`
/// guarantee).
///
/// The nested `impl Calling` is a per-impl RPITIT, so the typed blanket impl
/// can return `TypedActorHandle::call`'s / `call_local`'s unboxed inner call
/// while the erased impl returns an `ErasedCall` - both matching this written
/// type.
fn method_signature(
    m: &ProtocolMessage,
    handle: &TokenStream,
    message: &TokenStream,
    locality: Locality,
) -> TokenStream {
    let method = &m.method;
    let binding = &m.binding;
    let msg = &m.message;
    let (call_ty, calling) = match locality {
        Locality::Shared => (quote!(#handle::MessageCall), quote!(#handle::Calling)),
        Locality::Local => (
            quote!(#handle::LocalMessageCall),
            quote!(#handle::LocalCalling),
        ),
    };
    quote! {
        fn #method(
            &self,
            #binding: #msg,
        ) -> #call_ty<
            impl #calling<
                Output = ::core::result::Result<
                    <#msg as #message>::Answer,
                    #handle::AskError,
                >,
            >,
        >
    }
}
