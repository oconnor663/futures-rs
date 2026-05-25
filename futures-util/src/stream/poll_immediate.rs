use core::pin::Pin;
use futures_core::task::{Context, Poll};
use core::async_iter::{AsyncIterator, PollNext};
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [poll_immediate](poll_immediate()) function.
    ///
    /// It will never return [Poll::Pending](core::task::Poll::Pending)
    #[derive(Debug, Clone)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct PollImmediate<S: AsyncIterator> {
        #[pin]
        stream: Option<S>,
        item: Option<S::Item>,
        stream_pending: bool,
    }
}

impl<T, S> AsyncIterator for PollImmediate<S>
where
    S: AsyncIterator<Item = T>,
{
    type Item = Poll<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();
        if let Some(item) = this.item.take() {
            return PollNext::Item(Poll::Ready(item));
        }

        let stream = match this.stream.as_mut().as_pin_mut() {
            // inner is gone, so we can continue to signal that the stream is closed.
            None => return PollNext::Done,
            Some(inner) => inner,
        };

        match stream.poll_next(cx) {
            PollNext::Item(t) => {
                *this.stream_pending = false;
                PollNext::Item(Poll::Ready(t))
            }
            PollNext::Done => {
                *this.stream_pending = false;
                this.stream.set(None);
                PollNext::Done
            }
            PollNext::Pending => {
                *this.stream_pending = true;
                PollNext::Item(Poll::Pending)
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if this.item.is_some() || this.stream.is_none() {
            return Poll::Ready(());
        }

        if *this.stream_pending {
            let stream = this.stream.as_mut().as_pin_mut().unwrap();
            match stream.poll_next(cx) {
                PollNext::Item(item) => {
                    *this.stream_pending = false;
                    *this.item = Some(item);
                    Poll::Ready(())
                }
                PollNext::Done => {
                    *this.stream_pending = false;
                    this.stream.set(None);
                    Poll::Ready(())
                }
                PollNext::Pending => Poll::Pending,
            }
        } else {
            this.stream.as_mut().as_pin_mut().unwrap().poll_progress(cx)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let item_len = usize::from(self.item.is_some());
        let (lower, upper) = self.stream.as_ref().map_or((0, Some(0)), AsyncIterator::size_hint);
        let lower = lower.saturating_add(item_len);
        let upper = match upper {
            Some(x) => x.checked_add(item_len),
            None => None,
        };
        (lower, upper)
    }
}

impl<S: AsyncIterator> super::FusedStream for PollImmediate<S> {
    fn is_terminated(&self) -> bool {
        self.stream.is_none() && self.item.is_none()
    }
}

/// Creates a new stream that always immediately returns [Poll::Ready](core::task::Poll::Ready) when awaiting it.
///
/// This is useful when immediacy is more important than waiting for the next item to be ready.
///
/// # Examples
///
/// ```
/// # futures::executor::block_on(async {
/// use futures::stream::{self, StreamExt};
/// use futures::task::Poll;
///
/// let mut r = stream::poll_immediate(Box::pin(stream::iter(1_u32..3)));
/// assert_eq!(r.next().await, Some(Poll::Ready(1)));
/// assert_eq!(r.next().await, Some(Poll::Ready(2)));
/// assert_eq!(r.next().await, None);
///
/// let mut p = stream::poll_immediate(Box::pin(stream::once(async {
///     futures::pending!();
///     42_u8
/// })));
/// assert_eq!(p.next().await, Some(Poll::Pending));
/// assert_eq!(p.next().await, Some(Poll::Ready(42)));
/// assert_eq!(p.next().await, None);
/// # });
/// ```
pub fn poll_immediate<S: AsyncIterator>(s: S) -> PollImmediate<S> {
    super::assert_stream::<Poll<S::Item>, PollImmediate<S>>(PollImmediate {
        stream: Some(s),
        item: None,
        stream_pending: false,
    })
}
