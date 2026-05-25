use core::fmt;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`fold`](super::StreamExt::fold) method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Fold<St, Fut, T, F> {
        #[pin]
        stream: St,
        f: F,
        accum: Option<T>,
        #[pin]
        future: Option<Fut>,
    }
}

impl<St, Fut, T, F> fmt::Debug for Fold<St, Fut, T, F>
where
    St: fmt::Debug,
    Fut: fmt::Debug,
    T: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fold")
            .field("stream", &self.stream)
            .field("accum", &self.accum)
            .field("future", &self.future)
            .finish()
    }
}

impl<St, Fut, T, F> Fold<St, Fut, T, F>
where
    St: AsyncIterator,
    F: FnMut(T, St::Item) -> Fut,
    Fut: Future<Output = T>,
{
    pub(super) fn new(stream: St, f: F, t: T) -> Self {
        Self { stream, f, accum: Some(t), future: None }
    }
}

impl<St, Fut, T, F> FusedFuture for Fold<St, Fut, T, F>
where
    St: AsyncIterator,
    F: FnMut(T, St::Item) -> Fut,
    Fut: Future<Output = T>,
{
    fn is_terminated(&self) -> bool {
        self.accum.is_none() && self.future.is_none()
    }
}

impl<St, Fut, T, F> Future for Fold<St, Fut, T, F>
where
    St: AsyncIterator,
    F: FnMut(T, St::Item) -> Fut,
    Fut: Future<Output = T>,
{
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let mut this = self.project();
        loop {
            if let Some(fut) = this.future.as_mut().as_pin_mut() {
                // we're currently processing a future to produce a new accum value
                match fut.poll(cx) {
                    Poll::Ready(accum) => *this.accum = Some(accum),
                    Poll::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        return Poll::Pending;
                    }
                }
                this.future.set(None);
            } else if this.accum.is_some() {
                // we're waiting on a new item from the stream
                let a = this.accum.take().unwrap();
                match this.stream.as_mut().poll_next(cx) {
                    PollNext::Item(item) => this.future.set(Some((this.f)(a, item))),
                    PollNext::Pending => {
                        *this.accum = Some(a);
                        return Poll::Pending;
                    }
                    PollNext::Done => return Poll::Ready(a),
                }
            } else {
                panic!("Fold polled after completion")
            }
        }
    }
}
