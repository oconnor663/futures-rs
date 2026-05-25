use super::assert_stream;
use core::pin::Pin;
use futures_core::future::Future;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

/// Creates a stream of a single element.
///
/// ```
/// # futures::executor::block_on(async {
/// use futures::stream::{self, StreamExt};
///
/// let stream = stream::once(async { 17 });
/// let collected = stream.collect::<Vec<i32>>().await;
/// assert_eq!(collected, vec![17]);
/// # });
/// ```
pub fn once<Fut: Future>(future: Fut) -> Once<Fut> {
    assert_stream::<Fut::Output, _>(Once::new(future))
}

pin_project! {
    /// A stream which emits single element and then EOF.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Once<Fut: Future> {
        #[pin]
        future: Option<Fut>,
        output: Option<Fut::Output>,
    }
}

impl<Fut: Future> Once<Fut> {
    pub(crate) fn new(future: Fut) -> Self {
        Self { future: Some(future), output: None }
    }
}

impl<Fut: Future> AsyncIterator for Once<Fut> {
    type Item = Fut::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();
        if let Some(v) = this.output.take() {
            return PollNext::Item(v);
        }
        let v = match this.future.as_mut().as_pin_mut() {
            Some(fut) => match fut.poll(cx) {
                Poll::Ready(v) => v,
                Poll::Pending => return PollNext::Pending,
            },
            None => return PollNext::Done,
        };

        this.future.set(None);
        PollNext::Item(v)
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if this.output.is_some() || this.future.is_none() {
            return Poll::Ready(());
        }
        let v = match this.future.as_mut().as_pin_mut().unwrap().poll(cx) {
            Poll::Ready(v) => v,
            Poll::Pending => return Poll::Pending,
        };
        this.future.set(None);
        *this.output = Some(v);
        Poll::Ready(())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.future.is_some() || self.output.is_some() {
            (1, Some(1))
        } else {
            (0, Some(0))
        }
    }
}

impl<Fut: Future> FusedStream for Once<Fut> {
    fn is_terminated(&self) -> bool {
        self.future.is_none() && self.output.is_none()
    }
}
