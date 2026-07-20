use super::assert_stream;
use crate::stream::{Fuse, StreamExt};
use core::{fmt, pin::Pin};
use futures_core::stream::{FusedStream, Stream};
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;

pin_project! {
    /// Stream for the [`select()`] function.
    #[must_use = "streams do nothing unless polled"]
    #[project = SelectProj]
    pub struct Select<St1, St2>
    where
        St1: Stream,
        St2: Stream<Item = St1::Item>,
    {
        #[pin]
        stream1: Fuse<St1>,
        #[pin]
        stream2: Fuse<St2>,
        poll_next_never_called: bool,
        stream1_is_current: bool,
        buffered: Option<St1::Item>,
    }
}

enum EitherPin<'a, St1: Stream, St2: Stream<Item = St1::Item>> {
    Left(Pin<&'a mut Fuse<St1>>),
    Right(Pin<&'a mut Fuse<St2>>),
}

impl<St1: Stream, St2: Stream<Item = St1::Item>> EitherPin<'_, St1, St2> {
    fn poll_next(self, cx: &mut Context<'_>) -> Poll<Option<St1::Item>> {
        match self {
            Self::Left(stream) => stream.poll_next(cx),
            Self::Right(stream) => stream.poll_next(cx),
        }
    }

    fn poll_progress(self, cx: &mut Context<'_>) -> Poll<()> {
        match self {
            Self::Left(stream) => stream.poll_progress(cx),
            Self::Right(stream) => stream.poll_progress(cx),
        }
    }
}

impl<St1: Stream, St2: Stream<Item = St1::Item>> SelectProj<'_, St1, St2> {
    fn current_stream(&mut self) -> EitherPin<'_, St1, St2> {
        if *self.stream1_is_current {
            EitherPin::Left(self.stream1.as_mut())
        } else {
            EitherPin::Right(self.stream2.as_mut())
        }
    }

    fn other_stream(&mut self) -> EitherPin<'_, St1, St2> {
        if *self.stream1_is_current {
            EitherPin::Right(self.stream2.as_mut())
        } else {
            EitherPin::Left(self.stream1.as_mut())
        }
    }

    fn swap_current_stream(&mut self) {
        *self.stream1_is_current = !*self.stream1_is_current;
    }
}

/// This function will attempt to pull items from both streams. Each
/// stream will be polled in a round-robin fashion, and whenever a stream is
/// ready to yield an item that item is yielded.
///
/// After one of the two input streams completes, the remaining one will be
/// polled exclusively. The returned stream completes when both input
/// streams have completed.
///
/// Note that this function consumes both streams and returns a wrapped
/// version of them.
///
/// ## Examples
///
/// ```rust
/// # futures::executor::block_on(async {
/// use futures::stream::{ repeat, select, StreamExt };
///
/// let left = repeat(1);
/// let right = repeat(2);
///
/// let mut out = select(left, right);
///
/// for _ in 0..100 {
///     // We should be alternating.
///     assert_eq!(1, out.select_next_some().await);
///     assert_eq!(2, out.select_next_some().await);
/// }
/// # });
/// ```
pub fn select<St1, St2>(stream1: St1, stream2: St2) -> Select<St1, St2>
where
    St1: Stream,
    St2: Stream<Item = St1::Item>,
{
    assert_stream::<St1::Item, _>(Select {
        stream1: stream1.fuse(),
        stream2: stream2.fuse(),
        poll_next_never_called: true,
        stream1_is_current: true,
        buffered: None,
    })
}

impl<St1, St2> Select<St1, St2>
where
    St1: Stream,
    St2: Stream<Item = St1::Item>,
{
    /// Acquires a reference to the underlying streams that this combinator is
    /// pulling from.
    pub fn get_ref(&self) -> (&St1, &St2) {
        (self.stream1.get_ref(), self.stream2.get_ref())
    }

    /// Acquires a mutable reference to the underlying streams that this
    /// combinator is pulling from.
    ///
    /// Note that care must be taken to avoid tampering with the state of the
    /// stream which may otherwise confuse this combinator.
    pub fn get_mut(&mut self) -> (&mut St1, &mut St2) {
        (self.stream1.get_mut(), self.stream2.get_mut())
    }

    /// Acquires a pinned mutable reference to the underlying streams that this
    /// combinator is pulling from.
    ///
    /// Note that care must be taken to avoid tampering with the state of the
    /// stream which may otherwise confuse this combinator.
    pub fn get_pin_mut(self: Pin<&mut Self>) -> (Pin<&mut St1>, Pin<&mut St2>) {
        let this = self.project();
        (this.stream1.get_pin_mut(), this.stream2.get_pin_mut())
    }

    /// Consumes this combinator, returning the underlying streams.
    ///
    /// Note that this may discard intermediate state of this combinator, so
    /// care should be taken to avoid losing resources when this is called.
    pub fn into_inner(self) -> (St1, St2) {
        (self.stream1.into_inner(), self.stream2.into_inner())
    }
}

impl<St1, St2> fmt::Debug for Select<St1, St2>
where
    St1: Stream + fmt::Debug,
    St2: Stream<Item = St1::Item> + fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Select")
            .field("stream1", &self.stream1)
            .field("stream2", &self.stream2)
            .finish()
    }
}

impl<St1, St2> FusedStream for Select<St1, St2>
where
    St1: Stream,
    St2: Stream<Item = St1::Item>,
{
    fn is_terminated(&self) -> bool {
        self.stream1.is_done() && self.stream2.is_done()
    }
}

impl<St1, St2> Stream for Select<St1, St2>
where
    St1: Stream,
    St2: Stream<Item = St1::Item>,
{
    type Item = St1::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<St1::Item>> {
        let mut this = self.project();
        *this.poll_next_never_called = false;

        if let Some(item) = this.buffered.take() {
            // `poll_progress` got this item from the current stream.
            this.swap_current_stream();
            return Poll::Ready(Some(item));
        }

        if let Poll::Ready(Some(item)) = this.current_stream().poll_next(cx) {
            this.swap_current_stream();
            return Poll::Ready(Some(item));
        }
        if let Poll::Ready(Some(item)) = this.other_stream().poll_next(cx) {
            return Poll::Ready(Some(item));
        }

        if this.stream1.is_done() && this.stream2.is_done() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    fn poll_progress(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut this = self.project();

        if *this.poll_next_never_called {
            let progress1 = this.stream1.as_mut().poll_progress(cx);
            let progress2 = this.stream2.as_mut().poll_progress(cx);
            return if progress1.is_pending() || progress2.is_pending() {
                Poll::Pending
            } else {
                Poll::Ready(())
            };
        }

        let mut progress = Poll::Ready(());
        if this.buffered.is_none() {
            match this.current_stream().poll_next(cx) {
                Poll::Ready(Some(item)) => *this.buffered = Some(item),
                Poll::Ready(None) => {}
                Poll::Pending => progress = Poll::Pending,
            }
        }
        if this.buffered.is_some() && this.current_stream().poll_progress(cx).is_pending() {
            progress = Poll::Pending;
        }
        if this.other_stream().poll_progress(cx).is_pending() {
            progress = Poll::Pending;
        }
        progress
    }
}
