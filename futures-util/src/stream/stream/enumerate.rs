use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`enumerate`](super::StreamExt::enumerate) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Enumerate<St> {
        #[pin]
        stream: St,
        count: usize,
    }
}

impl<St: AsyncIterator> Enumerate<St> {
    pub(super) fn new(stream: St) -> Self {
        Self { stream, count: 0 }
    }

    delegate_access_inner!(stream, St, ());
}

impl<St: AsyncIterator + FusedStream> FusedStream for Enumerate<St> {
    fn is_terminated(&self) -> bool {
        self.stream.is_terminated()
    }
}

impl<St: AsyncIterator> AsyncIterator for Enumerate<St> {
    type Item = (usize, St::Item);

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let this = self.project();

        match this.stream.poll_next(cx) {
            PollNext::Item(item) => {
                let prev_count = *this.count;
                *this.count += 1;
                PollNext::Item((prev_count, item))
            }
            PollNext::Pending => PollNext::Pending,
            PollNext::Done => PollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().stream.poll_progress(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for Enumerate<S>
where
    S: AsyncIterator + Sink<Item>,
{
    type Error = S::Error;

    delegate_sink!(stream, Item);
}
