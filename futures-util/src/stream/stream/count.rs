use core::fmt;
use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`count`](super::StreamExt::count) method.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Count<St> {
        #[pin]
        stream: St,
        count: usize
    }
}

impl<St> fmt::Debug for Count<St>
where
    St: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Count").field("stream", &self.stream).field("count", &self.count).finish()
    }
}

impl<St: AsyncIterator> Count<St> {
    pub(super) fn new(stream: St) -> Self {
        Self { stream, count: 0 }
    }
}

impl<St: FusedStream> FusedFuture for Count<St> {
    fn is_terminated(&self) -> bool {
        self.stream.is_terminated()
    }
}

impl<St: AsyncIterator> Future for Count<St> {
    type Output = usize;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Item(_) => *this.count += 1,
                PollNext::Pending => return Poll::Pending,
                PollNext::Done => return Poll::Ready(*this.count),
            }
        }
    }
}
