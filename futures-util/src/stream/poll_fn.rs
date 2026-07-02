//! Definition of the `PollFn` combinator

use super::assert_stream;
use core::fmt;
use core::pin::Pin;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::task::{Context, Poll};

/// AsyncIterator for the [`poll_fn`] function.
#[must_use = "streams do nothing unless polled"]
pub struct PollFn<F> {
    f: F,
}

impl<F> Unpin for PollFn<F> {}

impl<F> fmt::Debug for PollFn<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PollFn").finish()
    }
}

/// Creates a new stream wrapping a function returning `PollNext<T>`.
///
/// Polling the returned stream calls the wrapped function.
///
/// # Examples
///
/// ```
/// #![feature(async_iterator)]
/// use futures::stream::poll_fn;
/// use core::async_iter::PollNext;
///
/// let mut counter = 1usize;
///
/// let read_stream = poll_fn(move |_| -> PollNext<String> {
///     if counter == 0 { return PollNext::Done; }
///     counter -= 1;
///     PollNext::Item("Hello, World!".to_owned())
/// });
/// ```
pub fn poll_fn<T, F>(f: F) -> PollFn<F>
where
    F: FnMut(&mut Context<'_>) -> PollNext<T>,
{
    assert_stream::<T, _>(PollFn { f })
}

impl<T, F> AsyncIterator for PollFn<F>
where
    F: FnMut(&mut Context<'_>) -> PollNext<T>,
{
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<T> {
        (&mut self.f)(cx)
    }

    fn poll_progress(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}
