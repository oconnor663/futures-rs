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
    let args = args.iter().map(|e| e.to_token_stream());

    Ok(quote! {
        {
            #[derive(Debug)]
            struct StreamSelect<#(#generic_idents),*> (#(Option<#generic_idents>),*);

            enum StreamEnum<#(#generic_idents),*> {
                #(
                    #generic_idents(#generic_idents)
                ),*,
                None,
            }

            impl<ITEM, #(#generic_idents),*> ::core::async_iter::AsyncIterator for StreamEnum<#(#generic_idents),*>
            where #(#generic_idents: ::core::async_iter::AsyncIterator<Item=ITEM> + ::std::marker::Unpin,)*
            {
                type Item = ITEM;

                fn poll_next(mut self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> ::core::async_iter::PollNext<Self::Item> {
                    match self.get_mut() {
                        #(
                            Self::#generic_idents(#generic_idents) => ::std::pin::Pin::new(#generic_idents).poll_next(cx)
                        ),*,
                        Self::None => panic!("StreamEnum::None should never be polled!"),
                    }
                }

                fn poll_progress(mut self: ::std::pin::Pin<&mut Self>, _cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<()> {
                    // TODO(async_iterator): implement per-stream pending tracking and buffering.
                    // The full implementation must avoid calling a child stream's `poll_progress`
                    // after that child returned `Pending` from `poll_next`.
                    match self.get_mut() {
                        #(
                            Self::#generic_idents(_) => __futures_crate::task::Poll::Ready(())
                        ),*,
                        Self::None => __futures_crate::task::Poll::Ready(()),
                    }
                }
            }

            impl<ITEM, #(#generic_idents),*> ::core::async_iter::AsyncIterator for StreamSelect<#(#generic_idents),*>
            where #(#generic_idents: ::core::async_iter::AsyncIterator<Item=ITEM> + ::std::marker::Unpin,)*
            {
                type Item = ITEM;

                fn poll_next(mut self: ::std::pin::Pin<&mut Self>, cx: &mut __futures_crate::task::Context<'_>) -> ::core::async_iter::PollNext<Self::Item> {
                    let Self(#(ref mut #field_idents),*) = self.get_mut();
                    #(
                        let mut #field_idents_2 = false;
                    )*
                    let mut any_pending = false;
                    {
                        let mut stream_array = [#(#field_idents.as_mut().map(|f| StreamEnum::#generic_idents(f)).unwrap_or(StreamEnum::None)),*];
                        __futures_crate::async_await::shuffle(&mut stream_array);

                        for mut s in stream_array {
                            if let StreamEnum::None = s {
                                continue;
                            } else {
                                match ::core::async_iter::AsyncIterator::poll_next(::std::pin::Pin::new(&mut s), cx) {
                                    r @ ::core::async_iter::PollNext::Item(_) => {
                                        return r;
                                    },
                                    ::core::async_iter::PollNext::Pending => {
                                        any_pending = true;
                                    },
                                    ::core::async_iter::PollNext::Done => {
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
                    if any_pending {
                        ::core::async_iter::PollNext::Pending
                    } else {
                        ::core::async_iter::PollNext::Done
                    }
                }

                fn poll_progress(self: ::std::pin::Pin<&mut Self>, _cx: &mut __futures_crate::task::Context<'_>) -> __futures_crate::task::Poll<()> {
                    // TODO(async_iterator): this macro needs per-stream buffer slots and pending
                    // flags, like `SelectWithStrategy`, before `poll_progress` can be correct.
                    __futures_crate::task::Poll::Ready(())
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
                    s
                }
            }

            StreamSelect(#(Some(#args)),*)

        }
    })
}
