use crate::stream::{FuturesUnordered, StreamExt};
use core::async_iter::PollNext;
use core::fmt;
use core::num::NonZeroUsize;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use futures_core::stream::TryStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the
    /// [`try_for_each_concurrent`](super::TryStreamExt::try_for_each_concurrent)
    /// method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct TryForEachConcurrent<St, Fut, F>
    where
        Fut: Future,
    {
        #[pin]
        stream: Option<St>,
        f: F,
        futures: FuturesUnordered<Fut>,
        stream_pending: bool,
        limit: Option<NonZeroUsize>,
    }
}

impl<St, Fut, F> fmt::Debug for TryForEachConcurrent<St, Fut, F>
where
    St: fmt::Debug,
    Fut: Future + fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TryForEachConcurrent")
            .field("stream", &self.stream)
            .field("futures", &self.futures)
            .field("limit", &self.limit)
            .finish()
    }
}

impl<St, Fut, F> FusedFuture for TryForEachConcurrent<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = Result<(), St::Error>>,
{
    fn is_terminated(&self) -> bool {
        self.stream.is_none() && self.futures.is_empty()
    }
}

impl<St, Fut, F> TryForEachConcurrent<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = Result<(), St::Error>>,
{
    pub(super) fn new(stream: St, limit: Option<usize>, f: F) -> Self {
        Self {
            stream: Some(stream),
            // Note: `limit` = 0 gets ignored.
            limit: limit.and_then(NonZeroUsize::new),
            f,
            futures: FuturesUnordered::new(),
            stream_pending: false,
        }
    }
}

impl<St, Fut, F> Future for TryForEachConcurrent<St, Fut, F>
where
    St: TryStream,
    F: FnMut(St::Ok) -> Fut,
    Fut: Future<Output = Result<(), St::Error>>,
{
    type Output = Result<(), St::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            let mut made_progress_this_iter = false;

            // Check if we've already created a number of futures greater than `limit`
            if this.limit.map(|limit| limit.get() > this.futures.len()).unwrap_or(true) {
                let poll_res = match this.stream.as_mut().as_pin_mut() {
                    Some(stream) => stream.try_poll_next(cx),
                    None => PollNext::Done,
                };

                let elem = match poll_res {
                    PollNext::Item(Ok(elem)) => {
                        *this.stream_pending = false;
                        made_progress_this_iter = true;
                        Some(elem)
                    }
                    PollNext::Done => {
                        *this.stream_pending = false;
                        this.stream.set(None);
                        None
                    }
                    PollNext::Pending => {
                        *this.stream_pending = true;
                        None
                    }
                    PollNext::Item(Err(e)) => {
                        *this.stream_pending = false;
                        // Empty the stream and futures so that we know
                        // the future has completed.
                        this.stream.set(None);
                        drop(core::mem::take(this.futures));
                        return Poll::Ready(Err(e));
                    }
                };

                if let Some(elem) = elem {
                    this.futures.push((this.f)(elem));
                }
            }

            match this.futures.poll_next_unpin(cx) {
                PollNext::Item(Ok(())) => made_progress_this_iter = true,
                PollNext::Done => {
                    if this.stream.is_none() {
                        return Poll::Ready(Ok(()));
                    }
                }
                PollNext::Pending => {}
                PollNext::Item(Err(e)) => {
                    // Empty the stream and futures so that we know
                    // the future has completed.
                    this.stream.set(None);
                    drop(core::mem::take(this.futures));
                    return Poll::Ready(Err(e));
                }
            }

            if !made_progress_this_iter {
                if !*this.stream_pending {
                    if let Some(stream) = this.stream.as_mut().as_pin_mut() {
                        let _ = stream.poll_progress(cx);
                    }
                }
                return Poll::Pending;
            }
        }
    }
}
