use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`chain`](super::StreamExt::chain) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Chain<St1, St2> {
        #[pin]
        first: Option<St1>,
        #[pin]
        second: St2,
    }
}

// All interactions with `Pin<&mut Chain<..>>` happen through these methods
impl<St1, St2> Chain<St1, St2>
where
    St1: AsyncIterator,
    St2: AsyncIterator<Item = St1::Item>,
{
    pub(super) fn new(stream1: St1, stream2: St2) -> Self {
        Self { first: Some(stream1), second: stream2 }
    }
}

impl<St1, St2> FusedStream for Chain<St1, St2>
where
    St1: AsyncIterator,
    St2: FusedStream<Item = St1::Item>,
{
    fn is_terminated(&self) -> bool {
        self.first.is_none() && self.second.is_terminated()
    }
}

impl<St1, St2> AsyncIterator for Chain<St1, St2>
where
    St1: AsyncIterator,
    St2: AsyncIterator<Item = St1::Item>,
{
    type Item = St1::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();
        if let Some(first) = this.first.as_mut().as_pin_mut() {
            match first.poll_next(cx) {
                PollNext::Item(item) => return PollNext::Item(item),
                PollNext::Pending => return PollNext::Pending,
                PollNext::Done => {}
            }

            this.first.set(None);
        }
        this.second.poll_next(cx)
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if let Some(first) = this.first.as_mut().as_pin_mut() {
            let first_progress = first.poll_progress(cx);
            let second_progress = this.second.poll_progress(cx);
            match (first_progress, second_progress) {
                (Poll::Ready(()), Poll::Ready(())) => Poll::Ready(()),
                _ => Poll::Pending,
            }
        } else {
            this.second.poll_progress(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if let Some(first) = &self.first {
            let (first_lower, first_upper) = first.size_hint();
            let (second_lower, second_upper) = self.second.size_hint();

            let lower = first_lower.saturating_add(second_lower);

            let upper = match (first_upper, second_upper) {
                (Some(x), Some(y)) => x.checked_add(y),
                _ => None,
            };

            (lower, upper)
        } else {
            self.second.size_hint()
        }
    }
}
