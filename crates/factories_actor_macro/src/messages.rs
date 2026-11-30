use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, format_ident, quote};
use syn::parse::Parser;
use syn::spanned::Spanned;
use syn::{
    Attribute, FnArg, Ident, ImplItem, ImplItemFn, ItemImpl, Meta, Pat, PathArguments, ReturnType,
    Type,
};

use crate::util;

/// What a single handler expands to: the additive message machinery, plus the
/// typed-handle method that forwards to it.
struct HandlerExpansion {
    /// Message declaration (if generated), `MessageHandler` impl, registration.
    items: TokenStream,
    /// The method added to the actor's typed handle.
    method: TokenStream,
}

/// Derive the typed-handle type from the impl's self type: `Customized` ->
/// `CustomizedHandle`, matching the name the derive generates. Returns `None`
/// (after emitting a diagnostic) for self types that are not a plain path.
fn handle_type(self_ty: &Type) -> Option<TokenStream> {
    let Type::Path(type_path) = self_ty else {
        proc_macro_error::emit_error!(
            self_ty.span(),
            "#[messages] needs a named type to derive the typed handle"
        );
        return None;
    };

    let mut path = type_path.path.clone();
    let last = path
        .segments
        .last_mut()
        .expect("a type path has at least one segment");
    last.ident = format_ident!("{}Handle", last.ident);
    last.arguments = PathArguments::None;

    Some(quote!(#path))
}

/// Parsed `#[handler(...)]` configuration.
#[derive(Default)]
struct HandlerConfig {
    /// Existing message type to decompose instead of generating a new one.
    message: Option<Type>,
    /// Answer type of a generated message whose handler answers manually -
    /// there is no return type to infer it from.
    answer: Option<Type>,
    /// `die_on_err`: a handler error fails the actor.
    die_on_err: Option<(DieMode, Span)>,
}

/// What happens to a `die_on_err` handler's error.
#[derive(Copy, Clone, PartialEq)]
enum DieMode {
    /// Bare `die_on_err`: the full result stays the answer, the error is
    /// *also* cloned into the actor's death.
    Forward,
    /// `die_on_err = consume`: the death consumes the error, the answer
    /// becomes the Ok part.
    Consume,
}

/// What a handler parameter receives.
///
/// Markers re-route dispatch machinery into the parameter; the macro never
/// inspects the parameter's *type* - the generated method call checks it.
#[allow(clippy::large_enum_variant)]
enum ParamBinding {
    /// Plain parameter: a message field (generated message) or the name of a
    /// field to decompose out of an existing message.
    Field(Ident, Type),
    /// `#[answer]`: the answer sender (`Option<AnswerSender<M>>`).
    Answer,
    /// `#[message]`: the whole message by value.
    Message,
    /// `#[envelope]`: the sealed message envelope, e.g. for forwarding.
    Envelope,
    /// `#[context]`: the actor's own runtime services (`ActorContext`).
    Context,
}

/// Parameter markers known to the macro; stripped from the re-emitted method.
const PARAM_MARKERS: &[&str] = &["answer", "message", "envelope", "context"];

pub fn messages(attrs: TokenStream, mut input: ItemImpl) -> TokenStream {
    // The only argument is the serde-style `crate = "..."` override, naming the
    // crate root the generated code refers back through (the `factories` facade
    // by default).
    let mut crate_override: Option<syn::LitStr> = None;
    if !attrs.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("crate") {
                crate_override = Some(meta.value()?.parse::<syn::LitStr>()?);
                Ok(())
            } else {
                Err(meta.error("#[messages] only accepts `crate = \"...\"`"))
            }
        });
        if let Err(error) = parser.parse2(attrs.clone()) {
            util::emit_syn_error(error);
        }
    }
    let krate = util::krate_path(crate_override.as_ref());

    // Strip the `#[handler]` markers first: this keeps the dummy output (used
    // in place of the real expansion when diagnostics are emitted) free of
    // unresolvable attributes, so the impl block and its methods survive
    // errors without cascading into the rest of the crate.
    //
    // `#[event_source]` methods are *consumed* (dropped from the re-emitted
    // block) rather than kept: they have no `self`, so they are no good as
    // inherent methods - the whole method becomes the generated
    // `ActorEventSource` impl. `#[handler]` methods stay, since the macro is
    // additive there.
    let mut handlers = Vec::new();
    let mut event_sources = Vec::new();
    let mut on_starts = Vec::new();
    let mut on_stops = Vec::new();
    input.items.retain_mut(|item| {
        match item {
            ImplItem::Fn(function) => {
                let mut is_event_source = false;
                let mut is_on_start = false;
                let mut is_on_stop = false;
                let mut hook_die_on_err = false;
                function.attrs.retain(|attr| {
                    if attr.path().is_ident("event_source") {
                        if !matches!(attr.meta, Meta::Path(_)) {
                            proc_macro_error::emit_error!(
                                attr.span(),
                                "#[event_source] takes no arguments"
                            );
                        }
                        is_event_source = true;
                        false
                    } else if attr.path().is_ident("on_start") {
                        is_on_start = true;
                        hook_die_on_err = parse_hook_die_on_err(attr, "on_start");
                        false
                    } else if attr.path().is_ident("on_stop") {
                        is_on_stop = true;
                        hook_die_on_err = parse_hook_die_on_err(attr, "on_stop");
                        false
                    } else {
                        true
                    }
                });

                let mut markers = Vec::new();
                function.attrs.retain(|attr| {
                    if attr.path().is_ident("handler") {
                        markers.push(attr.clone());
                        false
                    } else {
                        true
                    }
                });

                // Lifecycle hooks have no `self`-less or message machinery; like
                // `#[event_source]` they are *consumed* (re-emitted, renamed, plus
                // the routing trait impl) rather than kept as inherent methods.
                if is_on_start || is_on_stop {
                    if is_on_start && is_on_stop {
                        proc_macro_error::emit_error!(
                            function.sig.ident.span(),
                            "#[on_start] and #[on_stop] cannot be combined on one method"
                        );
                    }
                    if is_event_source || !markers.is_empty() {
                        proc_macro_error::emit_error!(
                            function.sig.ident.span(),
                            "#[on_start]/#[on_stop] cannot be combined with #[event_source]/#[handler]"
                        );
                    }
                    if is_on_start {
                        on_starts.push((function.clone(), hook_die_on_err));
                    } else {
                        on_stops.push((function.clone(), hook_die_on_err));
                    }
                    return false;
                }

                if is_event_source {
                    if !markers.is_empty() {
                        proc_macro_error::emit_error!(
                            function.sig.ident.span(),
                            "#[event_source] and #[handler] cannot be combined on one method"
                        );
                    }
                    event_sources.push(function.clone());
                    return false;
                }

                if !markers.is_empty() {
                    handlers.push((function.clone(), markers));

                    // The parameter markers belong to the macro - strip them
                    // from the re-emitted method too (rustc rejects unknown
                    // parameter attributes). The clone above keeps them for
                    // analysis.
                    for argument in &mut function.sig.inputs {
                        if let FnArg::Typed(argument) = argument {
                            argument.attrs.retain(|attr| {
                                !PARAM_MARKERS
                                    .iter()
                                    .any(|marker| attr.path().is_ident(marker))
                            });
                        }
                    }
                }

                true
            }
            ImplItem::Const(item) => {
                reject_misplaced_markers(&item.attrs);
                true
            }
            ImplItem::Type(item) => {
                reject_misplaced_markers(&item.attrs);
                true
            }
            ImplItem::Macro(item) => {
                reject_misplaced_markers(&item.attrs);
                true
            }
            // Verbatim/unknown items: the macro cannot see their attributes,
            // so a stray marker would be silently ignored - reject the item
            // instead.
            other => {
                proc_macro_error::emit_error!(
                    other.span(),
                    "#[messages] does not support this item, move it to a separate impl block"
                );
                true
            }
        }
    });

    proc_macro_error::set_dummy(input.to_token_stream());

    if let Some((_, trait_path, _)) = &input.trait_ {
        proc_macro_error::emit_error!(
            trait_path.span(),
            "#[messages] only supports inherent impls, not trait impls"
        );
    }

    if !input.generics.params.is_empty() {
        proc_macro_error::emit_error!(
            input.generics.span(),
            "#[messages] does not support generic impls"
        );
    }

    let self_ty = &input.self_ty;
    let mut generated = TokenStream::new();
    let mut methods = Vec::new();
    for (function, markers) in &handlers {
        if let Some(expansion) = expand_handler(self_ty, function, markers, &krate) {
            generated.extend(expansion.items);
            methods.push(expansion.method);
        }
    }

    // At most one event source per actor: a second `ActorEventSource` impl would
    // conflict anyway, but the clearer error points at the duplicate here.
    if let Some(extra) = event_sources.get(1) {
        proc_macro_error::emit_error!(
            extra.sig.ident.span(),
            "an actor can declare at most one #[event_source]"
        );
    }
    for function in &event_sources {
        if let Some(expansion) = expand_event_source(self_ty, function, &krate) {
            generated.extend(expansion);
        }
    }

    // At most one of each lifecycle hook (a second `OnStartHook`/`OnStopHook`
    // impl would conflict; this points at the duplicate).
    if let Some((extra, _)) = on_starts.get(1) {
        proc_macro_error::emit_error!(
            extra.sig.ident.span(),
            "an actor can declare at most one #[on_start]"
        );
    }
    for (function, die_on_err) in &on_starts {
        generated.extend(expand_lifecycle_hook(
            self_ty,
            function,
            Hook::Start,
            *die_on_err,
            &krate,
        ));
    }
    if let Some((extra, _)) = on_stops.get(1) {
        proc_macro_error::emit_error!(
            extra.sig.ident.span(),
            "an actor can declare at most one #[on_stop]"
        );
    }
    for (function, die_on_err) in &on_stops {
        generated.extend(expand_lifecycle_hook(
            self_ty,
            function,
            Hook::Stop,
            *die_on_err,
            &krate,
        ));
    }

    // The typed-handle methods forward to the generated messages. They live on
    // the derive's handle newtype and are gated behind `tokio-answer` (via the
    // library macro) because `MessageCall` is - feature-blind, like everything
    // else this macro emits.
    let typed_handle_methods = match handle_type(self_ty) {
        Some(handle_ty) if !methods.is_empty() => quote! {
            #krate::cfg_tokio_answer! {
                impl #handle_ty {
                    #(#methods)*
                }
            }
        },
        _ => TokenStream::new(),
    };

    // The impl block is re-emitted unchanged (markers stripped): handler
    // methods stay plain methods, the message machinery is purely additive.
    quote! {
        #input
        #generated
        #typed_handle_methods
    }
}

/// A method-only marker (`#[handler]` / `#[event_source]`) on a non-method
/// item: emit an error. The marker is left in place - the expansion is discarded
/// once diagnostics exist, so rustc's follow-up "cannot find attribute" noise is
/// acceptable.
fn reject_misplaced_markers(attrs: &[Attribute]) {
    for attr in attrs {
        if attr.path().is_ident("handler") {
            proc_macro_error::emit_error!(attr.span(), "#[handler] is only supported on methods");
        } else if attr.path().is_ident("event_source") {
            proc_macro_error::emit_error!(
                attr.span(),
                "#[event_source] is only supported on methods"
            );
        }
    }
}

/// Which lifecycle hook a `#[on_start]` / `#[on_stop]` method becomes.
#[derive(Copy, Clone)]
enum Hook {
    Start,
    Stop,
}

/// Expand an `#[on_start]` / `#[on_stop]` method into the hidden routing trait
/// impl the derive's `Actor::on_start` / `on_stop` forward to.
///
/// The method is re-emitted (renamed, so it cannot clash with the `Actor::on_start`
/// trait method) as an inherent method, and the routing impl forwards to it
/// through [`into_work`](::factories_actor::actor::work::into_work) - so the hook
/// body returns ordinary handler-style work (typically an `async fn` body) while
/// the loop receives the converter's erased work.
///
/// Required shapes (mirroring the `Actor` hooks):
/// - `#[on_start]`: `fn(&mut self, cx: ActorContext<Self>)`
/// - `#[on_stop]`: `fn(self, reason: StopReason<Self>, cx: ActorContext<Self>)`
///
/// `die_on_err` (`#[on_start(die_on_err)]`) lets the body return a `Result`-like:
/// an `Err` is routed to [`ActorContext::fail`] via `cx`, so the erased work stays
/// `()`-output. (For `on_start` a failure aborts startup; for `on_stop` it records
/// the error during shutdown.)
fn expand_lifecycle_hook(
    self_ty: &Type,
    function: &ImplItemFn,
    hook: Hook,
    die_on_err: bool,
    krate: &TokenStream,
) -> TokenStream {
    let signature = &function.sig;

    let Some(receiver) = signature.receiver() else {
        proc_macro_error::emit_error!(signature.ident.span(), "lifecycle hooks must take `self`");
        return TokenStream::new();
    };

    match hook {
        Hook::Start if receiver.reference.is_none() || receiver.mutability.is_none() => {
            proc_macro_error::emit_error!(receiver.span(), "#[on_start] must take `&mut self`");
            return TokenStream::new();
        }
        Hook::Stop if receiver.reference.is_some() => {
            proc_macro_error::emit_error!(
                receiver.span(),
                "#[on_stop] must take `self` by value (the actor is reclaimed from its lock)"
            );
            return TokenStream::new();
        }
        _ => {}
    }

    // Re-emit the method under a mangled name so it never clashes with the
    // `Actor::on_start` / `on_stop` trait methods it routes to.
    let mangled = format_ident!(
        "__factories_actor_{}",
        match hook {
            Hook::Start => "on_start_hook",
            Hook::Stop => "on_stop_hook",
        }
    );
    let mut renamed = function.clone();
    renamed.sig.ident = mangled.clone();

    let lifecycle = quote!(#krate::actor::lifecycle);
    let work = quote!(#krate::actor::work);
    let context = quote!(#krate::actor::ActorContext);
    let result = quote!(#krate::runtime::result::ResultLike);
    let converter = quote!(
        <<Self as #krate::actor::Actor>::RunLoop
            as #krate::actor::ActorRunLoop<Self>>::WorkConverter
    );

    // The call into the renamed inherent method, forwarding the hook's params.
    let call = match hook {
        Hook::Start => quote!(Self::#mangled(self, cx)),
        Hook::Stop => quote!(Self::#mangled(self, reason, cx)),
    };

    // The routing trait method body. `die_on_err` wraps the call so an `Err` is
    // sent to `cx.fail` and the erased work stays `()`-output; otherwise the
    // hook's work is erased directly.
    let forward = if die_on_err {
        quote! {
            #work::into_work::<#converter, _>(async move {
                if let ::core::result::Result::Err(__error) = #result::into_result(#call.await) {
                    cx.fail(::core::convert::Into::into(__error));
                }
            })
        }
    } else {
        quote!(#work::into_work::<#converter, _>(#call))
    };

    // A `#[cfg]` on the hook gates both impls as well, not just the method.
    let cfgs: Vec<&Attribute> = util::cfgs(&function.attrs).collect();

    match hook {
        Hook::Start => quote! {
            #(#cfgs)*
            impl #self_ty {
                #renamed
            }

            #(#cfgs)*
            impl #lifecycle::OnStartHook for #self_ty {
                fn __erased_on_start<'__hook>(
                    &'__hook mut self,
                    cx: #context<'__hook, Self>,
                ) -> #lifecycle::ErasedHookWork<'__hook, Self> {
                    #forward
                }
            }
        },
        Hook::Stop => quote! {
            #(#cfgs)*
            impl #self_ty {
                #renamed
            }

            #(#cfgs)*
            impl #lifecycle::OnStopHook for #self_ty {
                fn __erased_on_stop<'__hook>(
                    self,
                    reason: #lifecycle::StopReason<'__hook, Self>,
                    cx: #context<'__hook, Self>,
                ) -> #lifecycle::ErasedHookWork<'__hook, Self> {
                    #forward
                }
            }
        },
    }
}

/// Parse an `#[on_start(...)]` / `#[on_stop(...)]` attribute, returning whether
/// `die_on_err` was requested. The bare form takes no arguments; the only key is
/// `die_on_err`.
fn parse_hook_die_on_err(attr: &Attribute, hook: &str) -> bool {
    if matches!(attr.meta, Meta::Path(_)) {
        return false;
    }

    let mut die_on_err = false;
    let result = attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("die_on_err") {
            die_on_err = true;
            Ok(())
        } else {
            Err(meta.error(format!("unknown #[{hook}] key, expected `die_on_err`")))
        }
    });

    if let Err(error) = result {
        util::emit_syn_error(error);
    }

    die_on_err
}

/// Expand an `#[event_source]` method into an `ActorEventSource` impl.
///
/// The method *is* `ActorEventSource::next_event`, so it is re-emitted verbatim
/// (only renamed): the user writes that trait's exact signature - `async fn`,
/// `cx: EventContext<Self>`, `mailbox: &mut impl ActorMailbox` returning
/// `Option<DispatchedActorMessage>` - and a wrong shape surfaces as a normal
/// trait-mismatch error on their method. The validations here only sharpen the
/// diagnostics for the likely slips (a stray `self`, a missing `async`).
fn expand_event_source(
    self_ty: &Type,
    function: &ImplItemFn,
    krate: &TokenStream,
) -> Option<TokenStream> {
    let signature = &function.sig;

    if !signature.generics.params.is_empty() || signature.generics.where_clause.is_some() {
        proc_macro_error::emit_error!(
            signature.generics.span(),
            "#[event_source] cannot have explicit generics; the mailbox is `&mut impl ActorMailbox`"
        );
        return None;
    }

    if let Some(unsafety) = &signature.unsafety {
        proc_macro_error::emit_error!(unsafety.span(), "#[event_source] cannot be `unsafe`");
        return None;
    }

    if let Some(abi) = &signature.abi {
        proc_macro_error::emit_error!(abi.span(), "#[event_source] cannot be `extern`");
        return None;
    }

    if signature.asyncness.is_none() {
        proc_macro_error::emit_error!(signature.ident.span(), "#[event_source] must be `async`");
        return None;
    }

    // Stateless: an event source never borrows the actor directly - all access
    // goes through the event context, so the lock policy stays the driver's.
    if let Some(receiver) = signature.receiver() {
        proc_macro_error::emit_error!(
            receiver.span(),
            "#[event_source] takes no `self`: it is stateless and reaches the actor through \
             the event context"
        );
        return None;
    }

    // The method *is* `next_event`; re-emit it under that name.
    let mut next_event = function.clone();
    next_event.sig.ident = Ident::new("next_event", function.sig.ident.span());

    // A `#[cfg]` on the source gates the impl as well, not just the method.
    let cfgs = util::cfgs(&function.attrs);
    Some(quote! {
        #(#cfgs)*
        impl #krate::actor::event::ActorEventSource for #self_ty {
            #next_event
        }
    })
}

fn expand_handler(
    self_ty: &Type,
    function: &ImplItemFn,
    markers: &[Attribute],
    krate: &TokenStream,
) -> Option<HandlerExpansion> {
    // The generated dispatch body's own locals. Mixed-site hygiene keeps them
    // apart from the handler's parameters: a field named `answer` (or `guard`,
    // `ctx`, ...) stays the field - it can neither shadow nor be shadowed by
    // these.
    let local = |name: &str| Ident::new(name, Span::mixed_site());
    let guard_local = local("guard");
    let ctx_local = local("ctx");
    let answer_local = local("answer");
    let message_local = local("message");
    let envelope_local = local("envelope");
    let actor_context_local = local("actor_context");
    let result_local = local("result");
    let error_local = local("error");

    let mut config = HandlerConfig::default();
    for attr in markers {
        // Bare `#[handler]` has no keys to parse.
        if matches!(attr.meta, Meta::Path(_)) {
            continue;
        }

        let result = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("message") {
                util::set_value(&mut config.message, &meta)
            } else if meta.path.is_ident("answer") {
                util::set_value(&mut config.answer, &meta)
            } else if meta.path.is_ident("die_on_err") {
                let mode = if meta.input.peek(syn::Token![=]) {
                    let value: Ident = meta.value()?.parse()?;
                    if value == "consume" {
                        DieMode::Consume
                    } else {
                        return Err(syn::Error::new(
                            value.span(),
                            "unknown `die_on_err` mode, expected `consume`",
                        ));
                    }
                } else {
                    DieMode::Forward
                };

                if config.die_on_err.is_some() {
                    proc_macro_error::emit_error!(meta.path.span(), "duplicate key");
                } else {
                    config.die_on_err = Some((mode, meta.path.span()));
                }

                Ok(())
            } else {
                Err(meta.error("unknown key, expected one of `message`, `answer`, `die_on_err`"))
            }
        });

        if let Err(error) = result {
            util::emit_syn_error(error);
        }
    }

    let signature = &function.sig;

    // The handler's own attributes stay on the re-emitted method. Its docs are
    // copied onto the generated message (the message *is* the handler, seen
    // from outside), and a `#[cfg]` gates every generated piece along with it.
    let cfgs: Vec<&Attribute> = util::cfgs(&function.attrs).collect();
    let docs: Vec<&Attribute> = util::docs(&function.attrs).collect();

    if !signature.generics.params.is_empty() || signature.generics.where_clause.is_some() {
        proc_macro_error::emit_error!(signature.generics.span(), "handlers cannot be generic");
        return None;
    }

    if let Some(unsafety) = &signature.unsafety {
        proc_macro_error::emit_error!(unsafety.span(), "handlers cannot be `unsafe`");
        return None;
    }

    if let Some(abi) = &signature.abi {
        proc_macro_error::emit_error!(abi.span(), "handlers cannot be `extern`");
        return None;
    }

    // The receiver picks the access mode: `&self` runs under shared access,
    // `&mut self` under exclusive access. Whether the actor's lock strategy
    // actually supports the mode is checked by the generated impl's bounds.
    let Some(receiver) = signature.receiver() else {
        proc_macro_error::emit_error!(
            signature.ident.span(),
            "handlers must take `&self` or `&mut self`"
        );
        return None;
    };

    if receiver.reference.is_none() || receiver.colon_token.is_some() {
        proc_macro_error::emit_error!(receiver.span(), "handlers must take `&self` or `&mut self`");
        return None;
    }

    let exclusive = receiver.mutability.is_some();

    // Plain parameters become message fields (or select the fields to
    // decompose out of an existing message), so they must be plain
    // identifiers. Marked parameters receive a binding by position, their
    // patterns and types are entirely the method's business.
    let mut bindings = Vec::new();
    let mut answer_param: Option<Span> = None;
    let mut message_param: Option<Span> = None;
    let mut envelope_param: Option<Span> = None;
    let mut context_param: Option<Span> = None;

    for argument in signature.inputs.iter().skip(1) {
        let FnArg::Typed(argument) = argument else {
            continue;
        };

        let mut marker: Option<Span> = None;
        let mut binding = None;
        for attr in &argument.attrs {
            let marked = if attr.path().is_ident("answer") {
                ParamBinding::Answer
            } else if attr.path().is_ident("message") {
                ParamBinding::Message
            } else if attr.path().is_ident("envelope") {
                ParamBinding::Envelope
            } else if attr.path().is_ident("context") {
                ParamBinding::Context
            } else {
                proc_macro_error::emit_error!(
                    attr.span(),
                    "unknown parameter attribute, expected one of \
                     `#[answer]`, `#[message]`, `#[envelope]`, `#[context]`"
                );
                return None;
            };

            if !matches!(attr.meta, Meta::Path(_)) {
                proc_macro_error::emit_error!(attr.span(), "parameter markers take no arguments");
                return None;
            }

            if marker.is_some() {
                proc_macro_error::emit_error!(attr.span(), "only one marker per parameter");
                return None;
            }

            marker = Some(attr.span());
            binding = Some(marked);
        }

        match binding {
            Some(binding) => {
                let span = marker.expect("marker span recorded with the binding");
                let (slot, name) = match &binding {
                    ParamBinding::Answer => (&mut answer_param, "#[answer]"),
                    ParamBinding::Message => (&mut message_param, "#[message]"),
                    ParamBinding::Envelope => (&mut envelope_param, "#[envelope]"),
                    ParamBinding::Context => (&mut context_param, "#[context]"),
                    ParamBinding::Field(..) => unreachable!("markers never produce fields"),
                };

                if slot.is_some() {
                    proc_macro_error::emit_error!(span, "duplicate `{}` parameter", name);
                    return None;
                }

                *slot = Some(span);
                bindings.push(binding);
            }
            None => {
                let pattern = match argument.pat.as_ref() {
                    Pat::Ident(pattern) if pattern.subpat.is_none() => pattern,
                    other => {
                        proc_macro_error::emit_error!(
                            other.span(),
                            "handler parameters must be plain identifiers"
                        );
                        return None;
                    }
                };

                bindings.push(ParamBinding::Field(
                    pattern.ident.clone(),
                    (*argument.ty).clone(),
                ));
            }
        }
    }

    let fields: Vec<(&Ident, &Type)> = bindings
        .iter()
        .filter_map(|binding| match binding {
            ParamBinding::Field(ident, ty) => Some((ident, ty)),
            _ => None,
        })
        .collect();

    // A handler that takes the answer sender (directly, or sealed inside the
    // envelope) answers manually - the automatic answer is disabled.
    let manual_answer = answer_param.is_some() || envelope_param.is_some();

    if let Some(span) = envelope_param {
        // `#[context]` is fine alongside the envelope: it is not derived from
        // the message. Everything else is.
        let conflicting = bindings
            .iter()
            .any(|binding| !matches!(binding, ParamBinding::Envelope | ParamBinding::Context));

        if conflicting {
            proc_macro_error::emit_error!(
                span,
                "#[envelope] receives the sealed envelope, it cannot be combined with \
                 message-derived parameters"
            );
            return None;
        }
    }

    if let Some(span) = message_param
        && !fields.is_empty()
    {
        proc_macro_error::emit_error!(
            span,
            "#[message] receives the whole message, it cannot be combined with \
                 decomposed field parameters"
        );
        return None;
    }

    if manual_answer && !matches!(signature.output, ReturnType::Default) {
        proc_macro_error::emit_error!(
            signature.output.span(),
            "this handler answers manually (#[answer]/#[envelope]), remove the return type"
        );
        return None;
    }

    if let Some((_, span)) = config.die_on_err {
        if manual_answer {
            proc_macro_error::emit_error!(
                span,
                "`die_on_err` cannot be combined with manual answering \
                 (#[answer]/#[envelope]) - fail the actor through #[context] instead"
            );
            return None;
        }

        if matches!(signature.output, ReturnType::Default) {
            proc_macro_error::emit_error!(
                span,
                "`die_on_err` requires a handler with a result-like return type"
            );
            return None;
        }
    }

    if let Some(answer_override) = &config.answer {
        if config.message.is_some() {
            proc_macro_error::emit_error!(
                answer_override.span(),
                "`answer` cannot be combined with `message = ...`, the existing message \
                 fixes its own answer type"
            );
            return None;
        }

        if !manual_answer {
            proc_macro_error::emit_error!(
                answer_override.span(),
                "`answer` requires a manually answering handler \
                 (a parameter marked #[answer] or #[envelope])"
            );
            return None;
        }
    }

    // The answer type of a generated message: inferred from the return type,
    // or - for manually answering handlers - taken from the `answer` key. A
    // `die_on_err = consume` handler answers the Ok part of its result; the
    // `ResultLike` projection extracts it without syntactically parsing the
    // return type (which would break on aliases).
    let answer = if manual_answer {
        config
            .answer
            .as_ref()
            .map_or_else(|| quote!(()), ToTokens::to_token_stream)
    } else {
        match &signature.output {
            ReturnType::Default => quote!(()),
            ReturnType::Type(_, ty) => match config.die_on_err {
                Some((DieMode::Consume, _)) => {
                    quote!(<#ty as #krate::runtime::result::ResultLike>::Ok)
                }
                _ => ty.to_token_stream(),
            },
        }
    };

    let field_idents: Vec<&Ident> = fields.iter().map(|(ident, _)| *ident).collect();

    let (message_ty, message_decl, destructure) = match &config.message {
        Some(existing) => {
            // Decompose an existing message: parameter names select fields by
            // name, the rest pattern defers the field check to the type
            // checker - the macro never needs to see the message definition.
            let Type::Path(path) = existing else {
                proc_macro_error::emit_error!(existing.span(), "`message` must be a type path");
                return None;
            };

            let destructure = if field_idents.is_empty() {
                TokenStream::new()
            } else {
                quote! { let #path { #(#field_idents,)* .. } = #message_local; }
            };

            (existing.to_token_stream(), TokenStream::new(), destructure)
        }
        None => {
            let message_ident = message_type_name(&signature.ident)?;
            let vis = &function.vis;

            let declaration = if fields.is_empty() {
                quote! { #vis struct #message_ident; }
            } else {
                let struct_fields = fields.iter().map(|(ident, ty)| quote!(pub #ident: #ty));
                quote! { #vis struct #message_ident { #(#struct_fields,)* } }
            };

            let rtti_name = quote!(::core::stringify!(#message_ident));
            let message_impl =
                crate::message::implement_message(&message_ident, &answer, &rtti_name, krate);

            let destructure = if field_idents.is_empty() {
                TokenStream::new()
            } else {
                quote! { let #message_ident { #(#field_idents),* } = #message_local; }
            };

            (
                message_ident.to_token_stream(),
                quote! {
                    #(#cfgs)*
                    #(#docs)*
                    #declaration

                    #(#cfgs)*
                    #message_impl
                },
                destructure,
            )
        }
    };

    let access = if exclusive {
        quote!(#krate::runtime::lock::Exclusive)
    } else {
        quote!(#krate::runtime::lock::Shared)
    };

    let guard = if exclusive {
        quote!(mut #guard_local)
    } else {
        quote!(#guard_local)
    };

    let fn_ident = &signature.ident;
    let maybe_await = signature.asyncness.map(|_| quote!(.await));
    let arguments = bindings.iter().map(|binding| match binding {
        ParamBinding::Field(ident, _) => ident.to_token_stream(),
        ParamBinding::Answer => answer_local.to_token_stream(),
        ParamBinding::Message => message_local.to_token_stream(),
        ParamBinding::Envelope => envelope_local.to_token_stream(),
        ParamBinding::Context => actor_context_local.to_token_stream(),
    });
    let call = quote!(#guard_local.#fn_ident(#(#arguments),*)#maybe_await);

    // The actor context borrows the run loop's state, not the handler
    // context - grabbed before the handler context is decomposed.
    let context_prologue = if context_param.is_some() || config.die_on_err.is_some() {
        quote!(let #actor_context_local = #ctx_local.actor_context();)
    } else {
        TokenStream::new()
    };

    let body = if envelope_param.is_some() {
        // The envelope stays sealed: the message is never unwrapped, the
        // answer sender travels inside. It is passed as a `SendableEnvelope`
        // because `async fn` arguments are captured into the future's initial
        // state - a raw (`!Send`) envelope argument would fail thread-safe
        // dispatch demands even if consumed before the first await. The
        // conversion cannot fail today: channels verify sendability at the
        // boundary before an envelope ever reaches a handler.
        quote! {
            #context_prologue
            let (#guard, #envelope_local) = #ctx_local.into_parts_with_envelope();
            let #envelope_local = match #krate::message::envelope::SendableEnvelope::try_from_envelope(#envelope_local) {
                ::core::result::Result::Ok(#envelope_local) => #envelope_local,
                ::core::result::Result::Err(_) => ::core::unreachable!(
                    "#[envelope] handlers receive a SendableEnvelope, but the dispatched envelope is not sendable"
                ),
            };
            #call;
        }
    } else {
        let message_binding = if destructure.is_empty() && message_param.is_none() {
            quote!(_)
        } else {
            quote!(#message_local)
        };

        if manual_answer {
            quote! {
                #context_prologue
                let (#guard, #message_binding, #answer_local) = #ctx_local.into_parts();
                #destructure
                #call;
            }
        } else {
            let complete = match config.die_on_err {
                // The full result stays the answer; the error is *also*
                // cloned into the actor's death.
                Some((DieMode::Forward, _)) => quote! {
                    let #result_local = #call;
                    if let ::core::result::Result::Err(#error_local) =
                        #krate::runtime::result::ResultLike::as_result(&#result_local)
                    {
                        #actor_context_local.fail(::core::convert::Into::into(
                            ::core::clone::Clone::clone(#error_local),
                        ));
                    }
                    if let Some(#answer_local) = #answer_local {
                        let _ = #answer_local.send(#result_local);
                    }
                },
                // The death consumes the error; the answer is the Ok part.
                Some((DieMode::Consume, _)) => quote! {
                    match #krate::runtime::result::ResultLike::into_result(#call) {
                        ::core::result::Result::Ok(#result_local) => {
                            if let Some(#answer_local) = #answer_local {
                                let _ = #answer_local.send(#result_local);
                            }
                        }
                        ::core::result::Result::Err(#error_local) => {
                            #actor_context_local.fail(::core::convert::Into::into(#error_local));
                        }
                    }
                },
                None => quote! {
                    let #result_local = #call;
                    if let Some(#answer_local) = #answer_local {
                        let _ = #answer_local.send(#result_local);
                    }
                },
            };

            quote! {
                #context_prologue
                let (#guard, #message_binding, #answer_local) = #ctx_local.into_parts();
                #destructure
                #complete
            }
        }
    };

    // The handler body lives in a named `async fn ctx` producer (not inlined
    // into a closure-in-a-const), so spans and backtraces point at real code.
    // `implement_message_handler!` writes the `MessageHandler` impl + dispatcher
    // const around it; the async assumption lives here, per-handler - never on
    // `MessageHandler`/`IntoRunLoopWork`.
    let items = quote! {
        #message_decl

        #(#cfgs)*
        #krate::implement_message_handler! {
            impl MessageHandler<#message_ty> for #self_ty {
                type AccessMode = #access;

                async fn handle(#ctx_local) { #body }
            }
        }

        #(#cfgs)*
        #krate::cfg_dynamic_dispatch! {
            #krate::register_dynamic_handler!(#self_ty, #message_ty);
        }
    };

    // The typed-handle method forwarding to this message. Caller-facing inputs
    // are the field params (or the whole message for decomposition/`#[message]`);
    // markers (`#[answer]`/`#[envelope]`/`#[context]`) are handler-internal and
    // never surface here. The answer is uniformly the message's own answer type.
    let vis = &function.vis;
    let method_answer = quote! {
        ::core::result::Result<
            <#message_ty as #krate::message::Message>::Answer,
            #krate::actor::handle::AskError,
        >
    };

    let (method_args, construct): (Vec<TokenStream>, TokenStream) =
        if config.message.is_some() || message_param.is_some() {
            (vec![quote!(message: #message_ty)], quote!(message))
        } else if fields.is_empty() {
            (Vec::new(), quote!(#message_ty))
        } else {
            let args = fields
                .iter()
                .map(|(ident, ty)| quote!(#ident: #ty))
                .collect();
            let names = fields.iter().map(|(ident, _)| *ident);
            (args, quote!(#message_ty { #(#names),* }))
        };

    let method = quote! {
        #(#cfgs)*
        #vis fn #fn_ident(
            &self,
            #(#method_args),*
        ) -> #krate::actor::handle::MessageCall<
            impl #krate::actor::handle::Calling<Output = #method_answer> + use<'_>,
        > {
            self.call(#construct)
        }
    };

    Some(HandlerExpansion { items, method })
}

/// `do_something` -> `DoSomething`. The message type inherits the fn ident's
/// span, so e.g. name-collision errors point at the handler.
fn message_type_name(ident: &Ident) -> Option<Ident> {
    let snake = ident.to_string();
    let mut pascal = String::new();
    for segment in snake.trim_start_matches("r#").split('_') {
        let mut chars = segment.chars();
        if let Some(first) = chars.next() {
            pascal.extend(first.to_uppercase());
            pascal.push_str(chars.as_str());
        }
    }

    match syn::parse_str::<Ident>(&pascal) {
        Ok(mut message_ident) => {
            message_ident.set_span(ident.span());
            Some(message_ident)
        }
        Err(_) => {
            proc_macro_error::emit_error!(
                ident.span(),
                "cannot derive a message type name from `{}`, use #[handler(message = ...)]",
                ident
            );
            None
        }
    }
}
