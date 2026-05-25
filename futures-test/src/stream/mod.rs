//! Additional combinators for testing streams.

use core::async_iter::AsyncIterator;

pub use crate::assert_unmoved::AssertUnmoved;
pub use crate::interleave_pending::InterleavePending;

/// Additional combinators for testing streams.
pub trait StreamTestExt: AsyncIterator {
    /// Asserts that the given is not moved after being polled.
    ///
    /// A check for movement is performed each time the stream is polled
    /// and when `Drop` is called.
    ///
    /// Aside from keeping track of the location at which the stream was first
    /// polled and providing assertions, this stream adds no runtime behavior
    /// and simply delegates to the child stream.
    fn assert_unmoved(self) -> AssertUnmoved<Self>
    where
        Self: Sized,
    {
        AssertUnmoved::new(self)
    }

    /// Introduces an extra [`Poll::Pending`](futures_core::task::Poll::Pending)
    /// in between each item of the stream.
    ///
    /// # Examples
    ///
    /// ```
    /// #![feature(async_iterator)]
    /// use core::pin::pin;
    ///
    /// use core::async_iter::{AsyncIterator, PollNext};
    /// use futures::stream;
    /// use futures_test::task::noop_context;
    /// use futures_test::stream::StreamTestExt;
    ///
    /// let stream = stream::iter(vec![1, 2]).interleave_pending();
    /// let mut stream = pin!(stream);
    ///
    /// let mut cx = noop_context();
    ///
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Pending);
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Item(1));
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Pending);
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Item(2));
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Pending);
    /// assert_eq!(stream.as_mut().poll_next(&mut cx), PollNext::Done);
    /// ```
    fn interleave_pending(self) -> InterleavePending<Self>
    where
        Self: Sized,
    {
        InterleavePending::new(self)
    }
}

impl<St> StreamTestExt for St where St: AsyncIterator {}
