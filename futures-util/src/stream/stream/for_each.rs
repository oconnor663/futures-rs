use core::fmt;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`for_each`](super::StreamExt::for_each) method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct ForEach<St, Fut, F> {
        #[pin]
        stream: St,
        f: F,
        #[pin]
        future: Option<Fut>,
    }
}

impl<St, Fut, F> fmt::Debug for ForEach<St, Fut, F>
where
    St: fmt::Debug,
    Fut: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForEach")
            .field("stream", &self.stream)
            .field("future", &self.future)
            .finish()
    }
}

impl<St, Fut, F> ForEach<St, Fut, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = ()>,
{
    pub(super) fn new(stream: St, f: F) -> Self {
        Self { stream, f, future: None }
    }
}

impl<St, Fut, F> FusedFuture for ForEach<St, Fut, F>
where
    St: FusedStream,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = ()>,
{
    fn is_terminated(&self) -> bool {
        self.future.is_none() && self.stream.is_terminated()
    }
}

impl<St, Fut, F> Future for ForEach<St, Fut, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = ()>,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        loop {
            if let Some(fut) = this.future.as_mut().as_pin_mut() {
                match fut.poll(cx) {
                    Poll::Ready(()) => {}
                    Poll::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        return Poll::Pending;
                    }
                }
                this.future.set(None);
            } else {
                match this.stream.as_mut().poll_next(cx) {
                    PollNext::Item(item) => this.future.set(Some((this.f)(item))),
                    PollNext::Pending => return Poll::Pending,
                    PollNext::Done => break,
                }
            }
        }
        Poll::Ready(())
    }
}
