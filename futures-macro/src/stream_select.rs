use proc_macro2::TokenStream;
use quote::{format_ident, quote, ToTokens};
use syn::{parse::Parser, punctuated::Punctuated, Expr, Index, Token};

/// The `stream_select!` macro.
pub(crate) fn stream_select(input: TokenStream) -> Result<TokenStream, syn::Error> {
    let args = Punctuated::<Expr, Token![,]>::parse_terminated.parse2(input)?;
    if args.len() < 2 {
        return Ok(quote! {
           compile_error!("stream select macro needs at least two arguments.")
        });
    }
    let generic_idents = (0..args.len()).map(|i| format_ident!("_{}", i)).collect::<Vec<_>>();
    let field_idents = (0..args.len()).map(|i| format_ident!("__{}", i)).collect::<Vec<_>>();
    let field_idents_2 = (0..args.len()).map(|i| format_ident!("___{}", i)).collect::<Vec<_>>();
    let field_indices = (0..args.len()).map(Index::from).collect::<Vec<_>>();
    let buffered_index = Index::from(args.len());
    let args = args.iter().map(|e| e.to_token_stream());

    Ok(quote! {
        {
            struct StreamSelect<ITEM, #(#generic_idents),*> (
                #(Option<#generic_idents>),*,
                ::std::collections::VecDeque<(usize, ITEM)>,
                Option<usize>,
            );

            impl<ITEM, #(#generic_idents),*> ::std::marker::Unpin for StreamSelect<ITEM, #(#generic_idents),*>
            where #(#generic_idents: ::std::marker::Unpin,)*
            {}

            enum StreamEnum<#(#generic_idents),*> {
                #(
                    #generic_idents(#generic_idents)
                ),*,
                None,
            }

            impl<#(#generic_idents),*> StreamEnum<#(#generic_idents),*> {
                fn index(&self) -> usize {
                    match self {
                        #(
                            Self::#generic_idents(_) => #field_indices,
                        )*
                        Self::None => panic!("StreamEnum::None has no index!"),
                    }
                }
            }

            impl<ITEM, #(#generic_idents),*> __futures_crate::stream::Stream for StreamEnum<#(#generic_idents),*>
            where #(#generic_idents: __futures_crate::stream::Stream<Item=ITEM> + ::std::marker::Unpin,)*
            {
                type Item = ITEM;

                fn poll_next(mut self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<Option<Self::Item>> {
                    match self.get_mut() {
                        #(
                            Self::#generic_idents(#generic_idents) => ::std::pin::Pin::new(#generic_idents).poll_next(cx)
                        ),*,
                        Self::None => panic!("StreamEnum::None should never be polled!"),
                    }
                }

                fn poll_progress(self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<()> {
                    match self.get_mut() {
                        #(
                            Self::#generic_idents(#generic_idents) => ::std::pin::Pin::new(#generic_idents).poll_progress(cx)
                        ),*,
                        Self::None => __futures_crate::task::Poll::Ready(()),
                    }
                }
            }

            impl<ITEM, #(#generic_idents),*> ::std::fmt::Debug for StreamSelect<ITEM, #(#generic_idents),*>
            where #(#generic_idents: ::std::fmt::Debug,)*
            {
                fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                    let mut tuple = f.debug_tuple("StreamSelect");
                    #(
                        tuple.field(&self.#field_indices);
                    )*
                    tuple.finish()
                }
            }

            impl<ITEM, #(#generic_idents),*> __futures_crate::stream::Stream for StreamSelect<ITEM, #(#generic_idents),*>
            where #(#generic_idents: __futures_crate::stream::Stream<Item=ITEM> + ::std::marker::Unpin,)*
            {
                type Item = ITEM;

                fn poll_next(self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<Option<Self::Item>> {
                    let Self(
                        #(ref mut #field_idents),*,
                        ref mut __buffered,
                        ref mut __just_yielded,
                    ) = self.get_mut();
                    *__just_yielded = None;
                    if let Some((index, item)) = __buffered.pop_front() {
                        *__just_yielded = Some(index);
                        return __futures_crate::task::Poll::Ready(Some(item));
                    }
                    #(
                        let mut #field_idents_2 = false;
                    )*
                    let mut any_pending = false;
                    let mut ready_item = None;
                    {
                        let mut stream_array = [#(#field_idents.as_mut().map(|f| StreamEnum::#generic_idents(f)).unwrap_or(StreamEnum::None)),*];
                        __futures_crate::async_await::shuffle(&mut stream_array);

                        for mut s in stream_array {
                            if let StreamEnum::None = s {
                                continue;
                            } else {
                                match __futures_crate::stream::Stream::poll_next(::std::pin::Pin::new(&mut s), cx) {
                                    __futures_crate::task::Poll::Ready(Some(item)) => {
                                        ready_item = Some((s.index(), item));
                                        break;
                                    },
                                    __futures_crate::task::Poll::Pending => {
                                        any_pending = true;
                                    },
                                    __futures_crate::task::Poll::Ready(None) => {
                                        match s {
                                            #(
                                                StreamEnum::#generic_idents(_) => { #field_idents_2 = true; }
                                            ),*,
                                            StreamEnum::None => panic!("StreamEnum::None should never be polled!"),
                                        }
                                    },
                                }
                            }
                        }
                    }
                    #(
                        if #field_idents_2 {
                            *#field_idents = None;
                        }
                    )*
                    if let Some((index, item)) = ready_item {
                        *__just_yielded = Some(index);
                        __futures_crate::task::Poll::Ready(Some(item))
                    } else if any_pending {
                        __futures_crate::task::Poll::Pending
                    } else {
                        __futures_crate::task::Poll::Ready(None)
                    }
                }

                fn poll_progress(self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<()> {
                    let Self(
                        #(ref mut #field_idents),*,
                        ref mut __buffered,
                        ref __just_yielded,
                    ) = self.get_mut();
                    #(
                        let mut #field_idents_2 = false;
                    )*
                    let mut progress = __futures_crate::task::Poll::Ready(());
                    {
                        let mut stream_array = [#(#field_idents.as_mut().map(|f| StreamEnum::#generic_idents(f)).unwrap_or(StreamEnum::None)),*];
                        __futures_crate::async_await::shuffle(&mut stream_array);

                        for mut s in stream_array {
                            if let StreamEnum::None = s {
                                continue;
                            }
                            let index = s.index();
                            let has_item = __buffered.iter().any(|(buffered_index, _)| *buffered_index == index);
                            if *__just_yielded == Some(index) || has_item {
                                if __futures_crate::stream::Stream::poll_progress(::std::pin::Pin::new(&mut s), cx).is_pending() {
                                    progress = __futures_crate::task::Poll::Pending;
                                }
                                continue;
                            }

                            match __futures_crate::stream::Stream::poll_next(::std::pin::Pin::new(&mut s), cx) {
                                __futures_crate::task::Poll::Ready(Some(item)) => {
                                    __buffered.push_back((index, item));
                                },
                                __futures_crate::task::Poll::Pending => {
                                    progress = __futures_crate::task::Poll::Pending;
                                },
                                __futures_crate::task::Poll::Ready(None) => {
                                    match s {
                                        #(
                                            StreamEnum::#generic_idents(_) => { #field_idents_2 = true; }
                                        ),*,
                                        StreamEnum::None => panic!("StreamEnum::None should never be polled!"),
                                    }
                                },
                            }
                        }
                    }
                    #(
                        if #field_idents_2 {
                            *#field_idents = None;
                        }
                    )*
                    progress
                }

                fn size_hint(&self) -> (usize, Option<usize>) {
                    let mut s = (0, Some(0));
                    #(
                        if let Some(new_hint) = self.#field_indices.as_ref().map(|s| s.size_hint()) {
                            s.0 += new_hint.0;
                            // We can change this out for `.zip` when the MSRV is 1.46.0 or higher.
                            s.1 = s.1.and_then(|a| new_hint.1.map(|b| a + b));
                        }
                    )*
                    s.0 = s.0.saturating_add(self.#buffered_index.len());
                    s.1 = s.1.and_then(|upper| upper.checked_add(self.#buffered_index.len()));
                    s
                }
            }

            StreamSelect(
                #(Some(#args)),*,
                ::std::collections::VecDeque::new(),
                None,
            )

        }
    })
}
