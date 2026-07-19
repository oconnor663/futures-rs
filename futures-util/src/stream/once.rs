use super::assert_stream;
use core::pin::Pin;
use futures_core::future::Future;
use futures_core::ready;
use futures_core::stream::{FusedStream, Stream};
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

impl<Fut: Future> Stream for Once<Fut> {
    type Item = Fut::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if let Some(output) = this.output.take() {
            return Poll::Ready(Some(output));
        }
        let v = match this.future.as_mut().as_pin_mut() {
            Some(fut) => ready!(fut.poll(cx)),
            None => return Poll::Ready(None),
        };

        this.future.set(None);
        Poll::Ready(Some(v))
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if this.output.is_some() || this.future.is_none() {
            return Poll::Ready(());
        }

        let output = ready!(this.future.as_mut().as_pin_mut().unwrap().poll(cx));
        this.future.set(None);
        *this.output = Some(output);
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
