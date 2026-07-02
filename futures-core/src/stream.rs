//! Asynchronous streams.

use core::async_iter::{AsyncIterator, PollNext};
use core::pin::Pin;
use core::task::Context;

/// An owned dynamically typed async iterator for use in cases where you can't
/// statically type your result or need to add some indirection.
#[cfg(feature = "alloc")]
pub type BoxStream<'a, T> = Pin<alloc::boxed::Box<dyn AsyncIterator<Item = T> + Send + 'a>>;

/// `BoxStream`, but without the `Send` requirement.
#[cfg(feature = "alloc")]
pub type LocalBoxStream<'a, T> = Pin<alloc::boxed::Box<dyn AsyncIterator<Item = T> + 'a>>;

/// A stream which tracks whether or not the underlying stream should no longer be polled.
///
/// `is_terminated` will return `true` if a future should no longer be polled.
pub trait FusedStream: AsyncIterator {
    /// Returns `true` if the stream should no longer be polled.
    fn is_terminated(&self) -> bool;
}

impl<F: ?Sized + FusedStream + Unpin> FusedStream for &mut F {
    fn is_terminated(&self) -> bool {
        <F as FusedStream>::is_terminated(&**self)
    }
}

impl<P> FusedStream for Pin<P>
where
    P: core::ops::DerefMut,
    P::Target: FusedStream,
{
    fn is_terminated(&self) -> bool {
        <P::Target as FusedStream>::is_terminated(&**self)
    }
}

mod private_try_stream {
    use core::async_iter::AsyncIterator;

    pub trait Sealed {}

    impl<S, T, E> Sealed for S where S: ?Sized + AsyncIterator<Item = Result<T, E>> {}
}

/// A convenience for async iterators that return `Result` values that includes
/// a variety of adapters tailored to such futures.
pub trait TryStream: AsyncIterator + private_try_stream::Sealed {
    /// The type of successful values yielded by this future
    type Ok;

    /// The type of failures yielded by this future
    type Error;

    /// Poll this `TryStream` as if it were an `AsyncIterator`.
    fn try_poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> PollNext<Result<Self::Ok, Self::Error>>;
}

impl<S, T, E> TryStream for S
where
    S: ?Sized + AsyncIterator<Item = Result<T, E>>,
{
    type Ok = T;
    type Error = E;

    fn try_poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> PollNext<Result<Self::Ok, Self::Error>> {
        self.poll_next(cx)
    }
}

#[cfg(feature = "alloc")]
mod if_alloc {
    use super::*;
    use alloc::boxed::Box;

    impl<S: ?Sized + FusedStream + Unpin> FusedStream for Box<S> {
        fn is_terminated(&self) -> bool {
            <S as FusedStream>::is_terminated(&**self)
        }
    }
}
