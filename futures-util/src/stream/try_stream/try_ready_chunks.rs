use crate::stream::{Fuse, IntoStream, StreamExt};

use alloc::vec::Vec;
use core::pin::Pin;
use core::{fmt, mem};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::{FusedStream, TryStream};
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`try_ready_chunks`](super::TryStreamExt::try_ready_chunks) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct TryReadyChunks<St: TryStream> {
        #[pin]
        stream: Fuse<IntoStream<St>>,
        items: Vec<St::Ok>,
        error: Option<St::Error>,
        stream_pending: bool,
        poll_next_pending: bool,
        cap: usize, // https://github.com/rust-lang/futures-rs/issues/1475
    }
}

impl<St: TryStream> TryReadyChunks<St> {
    pub(super) fn new(stream: St, capacity: usize) -> Self {
        assert!(capacity > 0);

        Self {
            stream: IntoStream::new(stream).fuse(),
            items: Vec::with_capacity(capacity),
            error: None,
            stream_pending: false,
            poll_next_pending: false,
            cap: capacity,
        }
    }

    fn take(self: Pin<&mut Self>) -> Vec<St::Ok> {
        let cap = self.cap;
        mem::replace(self.project().items, Vec::with_capacity(cap))
    }

    delegate_access_inner!(stream, St, (. .));
}

type TryReadyChunksStreamError<St> =
    TryReadyChunksError<<St as TryStream>::Ok, <St as TryStream>::Error>;

impl<St: TryStream> AsyncIterator for TryReadyChunks<St> {
    type Item = Result<Vec<St::Ok>, TryReadyChunksStreamError<St>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let error = {
            let this = self.as_mut().project();
            let error = this.error.take();
            if error.is_some() {
                *this.poll_next_pending = false;
            }
            error
        };
        if let Some(e) = error {
            return PollNext::Item(Err(TryReadyChunksError(self.take(), e)));
        }
        loop {
            let mut this = self.as_mut().project();
            if this.items.len() >= *this.cap {
                *this.poll_next_pending = false;
                return PollNext::Item(Ok(self.take()));
            }

            match this.stream.as_mut().poll_next(cx) {
                // Flush all the collected data if the underlying stream doesn't
                // contain more ready values
                PollNext::Pending => {
                    *this.stream_pending = true;
                    return if this.items.is_empty() {
                        *this.poll_next_pending = true;
                        PollNext::Pending
                    } else {
                        *this.poll_next_pending = false;
                        PollNext::Item(Ok(self.take()))
                    }
                }

                // Push the ready item into the buffer and check whether it is full.
                // If so, return the buffer.
                PollNext::Item(Ok(item)) => {
                    *this.stream_pending = false;
                    this.items.push(item);
                    if this.items.len() >= *this.cap {
                        *this.poll_next_pending = false;
                        return PollNext::Item(Ok(self.take()));
                    }
                }

                // Return the already collected items and the error.
                PollNext::Item(Err(e)) => {
                    *this.stream_pending = false;
                    *this.poll_next_pending = false;
                    return PollNext::Item(Err(TryReadyChunksError(self.take(), e)));
                }

                // Since the underlying stream ran out of values, return what we
                // have buffered, if we have anything.
                PollNext::Done => {
                    *this.stream_pending = false;
                    *this.poll_next_pending = false;
                    return if this.items.is_empty() {
                        PollNext::Done
                    } else {
                        PollNext::Item(Ok(self.take()))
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
                PollNext::Item(Ok(item)) => {
                    *this.stream_pending = false;
                    this.items.push(item);
                    Poll::Ready(())
                }
                PollNext::Item(Err(e)) => {
                    *this.stream_pending = false;
                    *this.error = Some(e);
                    Poll::Ready(())
                }
                PollNext::Pending => Poll::Pending,
                PollNext::Done => {
                    *this.stream_pending = false;
                    Poll::Ready(())
                }
            }
        } else if this.error.is_some() || !this.items.is_empty() || this.stream.is_done() {
            Poll::Ready(())
        } else {
            this.stream.poll_progress(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let chunk_len = usize::from(!self.items.is_empty() || self.error.is_some());
        let (lower, upper) = self.stream.size_hint();
        let lower = (lower / self.cap).saturating_add(chunk_len);
        let upper = match upper {
            Some(x) => x.checked_add(chunk_len),
            None => None,
        };
        (lower, upper)
    }
}

impl<St: TryStream + FusedStream> FusedStream for TryReadyChunks<St> {
    fn is_terminated(&self) -> bool {
        self.stream.is_terminated() && self.items.is_empty() && self.error.is_none()
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for TryReadyChunks<S>
where
    S: TryStream + Sink<Item>,
{
    type Error = <S as Sink<Item>>::Error;

    delegate_sink!(stream, Item);
}

/// Error indicating, that while chunk was collected inner stream produced an error.
///
/// Contains all items that were collected before an error occurred, and the stream error itself.
#[derive(PartialEq, Eq)]
pub struct TryReadyChunksError<T, E>(pub Vec<T>, pub E);

impl<T, E: fmt::Debug> fmt::Debug for TryReadyChunksError<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.1.fmt(f)
    }
}

impl<T, E: fmt::Display> fmt::Display for TryReadyChunksError<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.1.fmt(f)
    }
}

#[cfg(feature = "std")]
impl<T, E: fmt::Debug + fmt::Display> std::error::Error for TryReadyChunksError<T, E> {}
