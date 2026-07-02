use crate::stream::{Fuse, StreamExt};
use alloc::vec::Vec;
use core::mem;
use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`ready_chunks`](super::StreamExt::ready_chunks) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct ReadyChunks<St: AsyncIterator> {
        #[pin]
        stream: Fuse<St>,
        items: Vec<St::Item>,
        stream_pending: bool,
        poll_next_pending: bool,
        cap: usize, // https://github.com/rust-lang/futures-rs/issues/1475
    }
}

impl<St: AsyncIterator> ReadyChunks<St> {
    pub(super) fn new(stream: St, capacity: usize) -> Self {
        assert!(capacity > 0);

        Self {
            stream: stream.fuse(),
            items: Vec::with_capacity(capacity),
            stream_pending: false,
            poll_next_pending: false,
            cap: capacity,
        }
    }

    fn take(self: Pin<&mut Self>) -> Vec<St::Item> {
        let cap = self.cap;
        mem::replace(self.project().items, Vec::with_capacity(cap))
    }

    delegate_access_inner!(stream, St, (.));
}

impl<St: AsyncIterator> AsyncIterator for ReadyChunks<St> {
    type Item = Vec<St::Item>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        loop {
            let mut this = self.as_mut().project();
            if this.items.len() >= *this.cap {
                *this.poll_next_pending = false;
                return PollNext::Item(self.take());
            }

            match this.stream.as_mut().poll_next(cx) {
                // Flush all collected data if underlying stream doesn't contain
                // more ready values
                PollNext::Pending => {
                    *this.stream_pending = true;
                    return if this.items.is_empty() {
                        *this.poll_next_pending = true;
                        PollNext::Pending
                    } else {
                        *this.poll_next_pending = false;
                        PollNext::Item(self.take())
                    };
                }

                // Push the ready item into the buffer and check whether it is full.
                // If so, replace our buffer with a new and empty one and return
                // the full one.
                PollNext::Item(item) => {
                    *this.stream_pending = false;
                    this.items.push(item);
                    if this.items.len() >= *this.cap {
                        *this.poll_next_pending = false;
                        return PollNext::Item(self.take());
                    }
                }

                // Since the underlying stream ran out of values, return what we
                // have buffered, if we have anything.
                PollNext::Done => {
                    *this.stream_pending = false;
                    *this.poll_next_pending = false;
                    return if this.items.is_empty() {
                        PollNext::Done
                    } else {
                        PollNext::Item(self.take())
                    };
                }
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        assert!(!*this.poll_next_pending);

        if *this.stream_pending {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Item(item) => {
                    *this.stream_pending = false;
                    this.items.push(item);
                    Poll::Ready(())
                }
                PollNext::Pending => Poll::Pending,
                PollNext::Done => {
                    *this.stream_pending = false;
                    Poll::Ready(())
                }
            }
        } else if !this.items.is_empty() || this.stream.is_done() {
            Poll::Ready(())
        } else {
            this.stream.poll_progress(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let chunk_len = usize::from(!self.items.is_empty());
        let (lower, upper) = self.stream.size_hint();
        let lower = (lower / self.cap).saturating_add(chunk_len);
        let upper = match upper {
            Some(x) => x.checked_add(chunk_len),
            None => None,
        };
        (lower, upper)
    }
}

impl<St: AsyncIterator> FusedStream for ReadyChunks<St> {
    fn is_terminated(&self) -> bool {
        self.stream.is_terminated() && self.items.is_empty()
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for ReadyChunks<S>
where
    S: AsyncIterator + Sink<Item>,
{
    type Error = S::Error;

    delegate_sink!(stream, Item);
}
