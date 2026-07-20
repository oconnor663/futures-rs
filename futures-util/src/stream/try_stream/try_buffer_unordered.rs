use crate::future::{IntoFuture, TryFutureExt};
use crate::stream::{Fuse, FuturesUnordered, IntoStream, StreamExt};
use core::pin::Pin;
use futures_core::future::TryFuture;
use futures_core::stream::{Stream, TryStream};
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// Stream for the
    /// [`try_buffer_unordered`](super::TryStreamExt::try_buffer_unordered) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct TryBufferUnordered<St>
    where
        St: TryStream,
        St::Ok: TryFuture,
    {
        #[pin]
        stream: Fuse<IntoStream<St>>,
        in_progress_queue: FuturesUnordered<IntoFuture<St::Ok>>,
        error: Option<St::Error>,
        stream_pending: bool,
        max: usize,
    }
}

impl<St> TryBufferUnordered<St>
where
    St: TryStream,
    St::Ok: TryFuture,
{
    pub(super) fn new(stream: St, n: usize) -> Self {
        Self {
            stream: IntoStream::new(stream).fuse(),
            in_progress_queue: FuturesUnordered::new(),
            error: None,
            stream_pending: false,
            max: n,
        }
    }

    delegate_access_inner!(stream, St, (. .));
}

impl<St> Stream for TryBufferUnordered<St>
where
    St: TryStream,
    St::Ok: TryFuture<Error = St::Error>,
{
    type Item = Result<<St::Ok as TryFuture>::Ok, St::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if let Some(e) = this.error.take() {
            return Poll::Ready(Some(Err(e)));
        }

        // First up, try to spawn off as many futures as possible by filling up
        // our queue of futures. Propagate errors from the stream immediately.
        while this.in_progress_queue.len() < *this.max {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(fut))) => {
                    *this.stream_pending = false;
                    this.in_progress_queue.push(fut.into_future());
                }
                Poll::Ready(Some(Err(e))) => {
                    *this.stream_pending = false;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Pending => {
                    *this.stream_pending = true;
                    break;
                }
                Poll::Ready(None) => {
                    *this.stream_pending = false;
                    break;
                }
            }
        }

        // Attempt to pull the next value from the in_progress_queue
        match this.in_progress_queue.poll_next_unpin(cx) {
            Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
            Poll::Pending => {
                if !*this.stream_pending && !this.stream.is_done() {
                    _ = this.stream.as_mut().poll_progress(cx);
                }
                return Poll::Pending;
            }
            Poll::Ready(None) => {}
        }

        // If more values are still coming from the stream, we're not done yet
        if this.stream.is_done() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        while this.error.is_none() && this.in_progress_queue.len() < *this.max {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(fut))) => {
                    *this.stream_pending = false;
                    this.in_progress_queue.push(fut.into_future());
                }
                Poll::Ready(Some(Err(e))) => {
                    *this.stream_pending = false;
                    *this.error = Some(e);
                    break;
                }
                Poll::Pending => {
                    *this.stream_pending = true;
                    break;
                }
                Poll::Ready(None) => {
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
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item, E> Sink<Item> for TryBufferUnordered<S>
where
    S: TryStream + Sink<Item, Error = E>,
    S::Ok: TryFuture<Error = E>,
{
    type Error = E;

    delegate_sink!(stream, Item);
}
