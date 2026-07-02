use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`flatten`](super::StreamExt::flatten) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Flatten<St, U> {
        #[pin]
        stream: St,
        #[pin]
        next: Option<U>,
    }
}

impl<St, U> Flatten<St, U> {
    pub(super) fn new(stream: St) -> Self {
        Self { stream, next: None }
    }

    delegate_access_inner!(stream, St, ());
}

impl<St> FusedStream for Flatten<St, St::Item>
where
    St: FusedStream,
    St::Item: AsyncIterator,
{
    fn is_terminated(&self) -> bool {
        self.next.is_none() && self.stream.is_terminated()
    }
}

impl<St> AsyncIterator for Flatten<St, St::Item>
where
    St: AsyncIterator,
    St::Item: AsyncIterator,
{
    type Item = <St::Item as AsyncIterator>::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();
        loop {
            if let Some(s) = this.next.as_mut().as_pin_mut() {
                match s.poll_next(cx) {
                    PollNext::Item(item) => break PollNext::Item(item),
                    PollNext::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        break PollNext::Pending;
                    }
                    PollNext::Done => this.next.set(None),
                }
            } else {
                this.next.set(Some(ready_next!(this.stream.as_mut().poll_next(cx))));
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if this.next.is_none() {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Item(s) => this.next.set(Some(s)),
                PollNext::Pending => return Poll::Pending,
                PollNext::Done => return Poll::Ready(()),
            }
        }
        let stream_progress = this.stream.as_mut().poll_progress(cx);
        let next_progress = this.next.as_mut().as_pin_mut().unwrap().poll_progress(cx);
        match (stream_progress, next_progress) {
            (Poll::Ready(()), Poll::Ready(())) => Poll::Ready(()),
            _ => Poll::Pending,
        }
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for Flatten<S, S::Item>
where
    S: AsyncIterator + Sink<Item>,
{
    type Error = S::Error;

    delegate_sink!(stream, Item);
}
