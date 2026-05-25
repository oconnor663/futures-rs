use core::pin::Pin;
use futures_core::future::{FusedFuture, Future};
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Future for the [`concat`](super::StreamExt::concat) method.
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Concat<St: AsyncIterator> {
        #[pin]
        stream: St,
        accum: Option<St::Item>,
    }
}

impl<St> Concat<St>
where
    St: AsyncIterator,
    St::Item: Extend<<St::Item as IntoIterator>::Item> + IntoIterator + Default,
{
    pub(super) fn new(stream: St) -> Self {
        Self { stream, accum: None }
    }
}

impl<St> Future for Concat<St>
where
    St: AsyncIterator,
    St::Item: Extend<<St::Item as IntoIterator>::Item> + IntoIterator + Default,
{
    type Output = St::Item;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            match this.stream.as_mut().poll_next(cx) {
                PollNext::Done => return Poll::Ready(this.accum.take().unwrap_or_default()),
                PollNext::Pending => return Poll::Pending,
                PollNext::Item(e) => {
                    if let Some(a) = this.accum {
                        a.extend(e)
                    } else {
                        *this.accum = Some(e)
                    }
                }
            }
        }
    }
}

impl<St> FusedFuture for Concat<St>
where
    St: FusedStream,
    St::Item: Extend<<St::Item as IntoIterator>::Item> + IntoIterator + Default,
{
    fn is_terminated(&self) -> bool {
        self.accum.is_none() && self.stream.is_terminated()
    }
}
