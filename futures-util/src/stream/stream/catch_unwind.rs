use core::async_iter::{AsyncIterator, PollNext};
use futures_core::stream::FusedStream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;
use std::any::Any;
use std::boxed::Box;
use std::panic::{catch_unwind, AssertUnwindSafe, UnwindSafe};
use std::pin::Pin;

pin_project! {
    /// AsyncIterator for the [`catch_unwind`](super::StreamExt::catch_unwind) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct CatchUnwind<St> {
        #[pin]
        stream: St,
        caught_unwind: bool,
    }
}

impl<St: AsyncIterator + UnwindSafe> CatchUnwind<St> {
    pub(super) fn new(stream: St) -> Self {
        Self { stream, caught_unwind: false }
    }

    delegate_access_inner!(stream, St, ());
}

impl<St: AsyncIterator + UnwindSafe> AsyncIterator for CatchUnwind<St> {
    type Item = Result<St::Item, Box<dyn Any + Send>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let mut this = self.project();

        if *this.caught_unwind {
            PollNext::Done
        } else {
            let res = catch_unwind(AssertUnwindSafe(|| this.stream.as_mut().poll_next(cx)));

            match res {
                Ok(poll) => poll.map(Ok),
                Err(e) => {
                    *this.caught_unwind = true;
                    PollNext::Item(Err(e))
                }
            }
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        if *this.caught_unwind {
            Poll::Ready(())
        } else {
            let res = catch_unwind(AssertUnwindSafe(|| this.stream.as_mut().poll_progress(cx)));
            match res {
                Ok(poll) => poll,
                Err(_) => {
                    *this.caught_unwind = true;
                    Poll::Ready(())
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.caught_unwind {
            (0, Some(0))
        } else {
            self.stream.size_hint()
        }
    }
}

impl<St: FusedStream + UnwindSafe> FusedStream for CatchUnwind<St> {
    fn is_terminated(&self) -> bool {
        self.caught_unwind || self.stream.is_terminated()
    }
}
