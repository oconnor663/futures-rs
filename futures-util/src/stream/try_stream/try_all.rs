use core::fmt;
use core::async_iter::PollNext;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use futures_core::stream::TryStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`try_all`](super::TryStreamExt::try_all) method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct TryAll<St, Fut, F> {
        #[pin]
        stream: St,
        f: F,
        done: bool,
        #[pin]
        future: Option<Fut>,
    }
}

impl<St, Fut, F> fmt::Debug for TryAll<St, Fut, F>
where
    St: fmt::Debug,
    Fut: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TryAll")
            .field("stream", &self.stream)
            .field("done", &self.done)
            .field("future", &self.future)
            .finish()
    }
}

impl<St, Fut, F> TryAll<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = bool>,
{
    pub(super) fn new(stream: St, f: F) -> Self {
        Self { stream, f, done: false, future: None }
    }
}

impl<St, Fut, F> FusedFuture for TryAll<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = bool>,
{
    fn is_terminated(&self) -> bool {
        self.done && self.future.is_none()
    }
}

impl<St, Fut, F> Future for TryAll<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = bool>,
{
    type Output = Result<bool, St::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<bool, St::Error>> {
        let mut this = self.project();

        loop {
            if let Some(fut) = this.future.as_mut().as_pin_mut() {
                // we're currently processing a future to produce a new value
                let acc = match fut.poll(cx) {
                    Poll::Ready(acc) => acc,
                    Poll::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        return Poll::Pending;
                    }
                };
                this.future.set(None);
                if !acc {
                    *this.done = true;
                    return Poll::Ready(Ok(false));
                } // early exit
            } else if !*this.done {
                // we're waiting on a new item from the stream
                match this.stream.as_mut().try_poll_next(cx) {
                    PollNext::Item(Ok(item)) => {
                        this.future.set(Some((this.f)(item)));
                    }
                    PollNext::Item(Err(err)) => {
                        *this.done = true;
                        return Poll::Ready(Err(err));
                    }
                    PollNext::Pending => return Poll::Pending,
                    PollNext::Done => {
                        *this.done = true;
                        return Poll::Ready(Ok(true));
                    }
                }
            } else {
                panic!("TryAll polled after completion")
            }
        }
    }
}
