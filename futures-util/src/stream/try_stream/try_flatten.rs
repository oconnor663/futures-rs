use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::{FusedStream, TryStream};
use futures_core::task::{Context, Poll};
#[cfg(feature = "sink")]
use futures_sink::Sink;
use pin_project_lite::pin_project;

pin_project! {
    /// AsyncIterator for the [`try_flatten`](super::TryStreamExt::try_flatten) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct TryFlatten<St>
    where
        St: TryStream,
    {
        #[pin]
        stream: St,
        #[pin]
        next: Option<St::Ok>,
    }
}

impl<St> TryFlatten<St>
where
    St: TryStream,
    St::Ok: TryStream,
    <St::Ok as TryStream>::Error: From<St::Error>,
{
    pub(super) fn new(stream: St) -> Self {
        Self { stream, next: None }
    }

    delegate_access_inner!(stream, St, ());
}

impl<St> FusedStream for TryFlatten<St>
where
    St: TryStream + FusedStream,
    St::Ok: TryStream,
    <St::Ok as TryStream>::Error: From<St::Error>,
{
    fn is_terminated(&self) -> bool {
        self.next.is_none() && self.stream.is_terminated()
    }
}

impl<St> AsyncIterator for TryFlatten<St>
where
    St: TryStream,
    St::Ok: TryStream,
    <St::Ok as TryStream>::Error: From<St::Error>,
{
    type Item = Result<<St::Ok as TryStream>::Ok, <St::Ok as TryStream>::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();

        loop {
            if let Some(s) = this.next.as_mut().as_pin_mut() {
                match s.try_poll_next(cx) {
                    PollNext::Item(Ok(item)) => return PollNext::Item(Ok(item)),
                    PollNext::Item(Err(e)) => return PollNext::Item(Err(e)),
                    PollNext::Pending => {
                        let _ = this.stream.as_mut().poll_progress(cx);
                        return PollNext::Pending;
                    }
                    PollNext::Done => this.next.set(None),
                }
            } else {
                match this.stream.as_mut().try_poll_next(cx) {
                    PollNext::Item(Ok(s)) => this.next.set(Some(s)),
                    PollNext::Item(Err(e)) => return PollNext::Item(Err(From::from(e))),
                    PollNext::Pending => return PollNext::Pending,
                    PollNext::Done => return PollNext::Done,
                }
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();
        if let Some(s) = this.next.as_mut().as_pin_mut() {
            let stream_progress = this.stream.as_mut().poll_progress(cx);
            let next_progress = s.poll_progress(cx);
            match (stream_progress, next_progress) {
                (Poll::Ready(()), Poll::Ready(())) => Poll::Ready(()),
                _ => Poll::Pending,
            }
        } else {
            this.stream.as_mut().poll_progress(cx)
        }
    }
}

// Forwarding impl of Sink from the underlying stream
#[cfg(feature = "sink")]
impl<S, Item> Sink<Item> for TryFlatten<S>
where
    S: TryStream + Sink<Item>,
{
    type Error = <S as Sink<Item>>::Error;

    delegate_sink!(stream, Item);
}
