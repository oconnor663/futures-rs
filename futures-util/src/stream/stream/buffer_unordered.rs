use crate::stream::{Fuse, FuturesUnordered, StreamExt};
use core::fmt;
use core::pin::Pin;
use futures_core::future::Future;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`buffer_unordered`](super::StreamExt::buffer_unordered)
    /// method.
    #[must_use = "streams do nothing unless polled"]
    pub struct BufferUnordered<St>
    where
        St: AsyncIterator,
        St::Item: Future,
    {
        #[pin]
        stream: Fuse<St>,
        in_progress_queue: FuturesUnordered<St::Item>,
        stream_pending: bool,
        max: usize,
    }
}

impl<St> fmt::Debug for BufferUnordered<St>
where
    St: AsyncIterator + fmt::Debug,
    St::Item: Future,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferUnordered")
            .field("stream", &self.stream)
            .field("in_progress_queue", &self.in_progress_queue)
            .field("max", &self.max)
            .finish()
    }
}

impl<St> BufferUnordered<St>
where
    St: AsyncIterator,
    St::Item: Future,
{
    pub(super) fn new(stream: St, n: usize) -> Self {
        Self {
            stream: super::Fuse::new(stream),
            in_progress_queue: FuturesUnordered::new(),
            stream_pending: false,
            max: n,
        }
    }

    delegate_access_inner!(stream, St, (.));
}

impl<St> AsyncIterator for BufferUnordered<St>
where
    St: AsyncIterator,
    St::Item: Future,
{
    type Item = <St::Item as Future>::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();

        // First up, try to spawn off as many futures as possible by filling up
        // our queue of futures.
        while this.in_progress_queue.len() < *this.max {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Item(fut) => {
                    *this.stream_pending = false;
                    this.in_progress_queue.push(fut);
                }
                PollNext::Pending => {
                    *this.stream_pending = true;
                    break;
                }
                PollNext::Done => {
                    *this.stream_pending = false;
                    break;
                }
            }
        }

        // Attempt to pull the next value from the in_progress_queue
        match this.in_progress_queue.poll_next_unpin(cx) {
            PollNext::Item(item) => return PollNext::Item(item),
            PollNext::Pending => {
                if !*this.stream_pending && !this.stream.is_done() {
                    let _ = this.stream.as_mut().poll_progress(cx);
                }
                return PollNext::Pending;
            }
            PollNext::Done => {}
        }

        // If more values are still coming from the stream, we're not done yet
        if this.stream.is_done() {
            PollNext::Done
        } else {
            PollNext::Pending
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        while this.in_progress_queue.len() < *this.max {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Item(fut) => {
                    *this.stream_pending = false;
                    this.in_progress_queue.push(fut);
                }
                PollNext::Pending => {
                    *this.stream_pending = true;
                    break;
                }
                PollNext::Done => {
                    *this.stream_pending = false;
                    break;
                }
            }
        }

        let stream_progress = if !*this.stream_pending && !this.stream.is_done() {
            this.stream.as_mut().poll_progress(cx)
        } else if *this.stream_pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        };
        let queue_progress = Pin::new(this.in_progress_queue).poll_progress(cx);

        match (stream_progress, queue_progress) {
            (Poll::Ready(()), Poll::Ready(())) => Poll::Ready(()),
            _ => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let queue_len = self.in_progress_queue.len();
        let (lower, upper) = self.stream.size_hint();
        let lower = lower.saturating_add(queue_len);
        let upper = match upper {
            Some(x) => x.checked_add(queue_len),
            None => None,
        };
        (lower, upper)
    }
}

impl<St> FusedStream for BufferUnordered<St>
where
    St: AsyncIterator,
    St::Item: Future,
{
    fn is_terminated(&self) -> bool {
        self.in_progress_queue.is_terminated() && self.stream.is_terminated()
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for BufferUnordered<S>
where
    S: AsyncIterator + Sink<Item>,
    S::Item: Future,
{
    type Error = S::Error;

    delegate_sink!(stream, Item);
}
