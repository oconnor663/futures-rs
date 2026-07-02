use core::fmt;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`all`](super::StreamExt::all) method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct All<St, Fut, F> {
        #[pin]
        stream: St,
        f: F,
        done: bool,
        #[pin]
        future: Option<Fut>,
    }
}

impl<St, Fut, F> fmt::Debug for All<St, Fut, F>
where
    St: fmt::Debug,
    Fut: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("All")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .field("future", &self.future)
            .finish()
    }
}

impl<St, Fut, F> All<St, Fut, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = bool>,
{
    pub(super) fn new(stream: St, f: F) -> Self {
        Self { stream, f, done: false, future: None }
    }
}

impl<St, Fut, F> FusedFuture for All<St, Fut, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = bool>,
{
    fn is_terminated(&self) -> bool {
        self.done && self.future.is_none()
    }
}

impl<St, Fut, F> Future for All<St, Fut, F>
where
    St: AsyncIterator,
    F: FnMut(St::Item) -> Fut,
    Fut: Future<Output = bool>,
{
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        let mut this = self.project();
        loop {
            if let Some(fut) = this.future.as_mut().as_pin_mut() {
                // we're currently processing a future to produce a new value
                let res = match fut.poll(cx) {
                    Poll::Ready(res) => res,
                    Poll::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        return Poll::Pending;
                    }
                };
                this.future.set(None);
                if !res {
                    *this.done = true;
                    return Poll::Ready(false);
                } // early exit
            } else if !*this.done {
                // we're waiting on a new item from the stream
                match this.stream.as_mut().poll_next(cx) {
                    PollNext::Item(item) => {
                        this.future.set(Some((this.f)(item)));
                    }
                    PollNext::Pending => return Poll::Pending,
                    PollNext::Done => {
                        *this.done = true;
                        return Poll::Ready(true);
                    }
                }
            } else {
                panic!("All polled after completion")
            }
        }
    }
}
