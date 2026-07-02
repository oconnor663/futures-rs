use core::async_iter::AsyncIterator;

#[doc(hidden)]
pub fn assert_is_unpin_stream<S: AsyncIterator + Unpin>(_: &mut S) {}

/// Assert that the next poll to the provided stream will return
/// [`Poll::Pending`](futures_core::task::Poll::Pending).
///
/// # Examples
///
/// ```
/// #![feature(async_iterator)]
/// use core::pin::pin;
///
/// use futures::stream;
/// use futures_test::future::FutureTestExt;
/// use futures_test::assert_stream_pending;
/// use futures_test::assert_stream_next;
/// use futures_test::assert_stream_done;
///
/// let stream = stream::once((async { 5 }).pending_once());
/// let mut stream = pin!(stream);
///
/// assert_stream_pending!(stream);
/// assert_stream_next!(stream, 5);
/// assert_stream_done!(stream);
/// ```
#[macro_export]
macro_rules! assert_stream_pending {
    ($stream:expr) => {{
        let mut stream = &mut $stream;
        $crate::__private::assert::assert_is_unpin_stream(stream);
        let stream = $crate::__private::Pin::new(stream);
        let mut cx = $crate::task::noop_context();
        let poll = $crate::__private::async_iter::AsyncIterator::poll_next(stream, &mut cx);
        if !poll.is_pending() {
            panic!("assertion failed: stream is not pending");
        }
    }};
}

/// Assert that the next poll to the provided stream will return
/// [`Poll::Ready`](futures_core::task::Poll::Ready) with the provided item.
///
/// # Examples
///
/// ```
/// #![feature(async_iterator)]
/// use core::pin::pin;
///
/// use futures::stream;
/// use futures_test::future::FutureTestExt;
/// use futures_test::assert_stream_pending;
/// use futures_test::assert_stream_next;
/// use futures_test::assert_stream_done;
///
/// let stream = stream::once((async { 5 }).pending_once());
/// let mut stream = pin!(stream);
///
/// assert_stream_pending!(stream);
/// assert_stream_next!(stream, 5);
/// assert_stream_done!(stream);
/// ```
#[macro_export]
macro_rules! assert_stream_next {
    ($stream:expr, $item:expr) => {{
        let mut stream = &mut $stream;
        $crate::__private::assert::assert_is_unpin_stream(stream);
        let stream = $crate::__private::Pin::new(stream);
        let mut cx = $crate::task::noop_context();
        match $crate::__private::async_iter::AsyncIterator::poll_next(stream, &mut cx) {
            $crate::__private::async_iter::PollNext::Item(x) => {
                assert_eq!(x, $item);
            }
            $crate::__private::async_iter::PollNext::Done => {
                panic!(
                    "assertion failed: expected stream to provide item but stream is at its end"
                );
            }
            $crate::__private::async_iter::PollNext::Pending => {
                panic!("assertion failed: expected stream to provide item but stream wasn't ready");
            }
        }
    }};
}

/// Assert that the next poll to the provided stream will return an empty
/// [`Poll::Ready`](futures_core::task::Poll::Ready) signalling the
/// completion of the stream.
///
/// # Examples
///
/// ```
/// #![feature(async_iterator)]
/// use core::pin::pin;
///
/// use futures::stream;
/// use futures_test::future::FutureTestExt;
/// use futures_test::assert_stream_pending;
/// use futures_test::assert_stream_next;
/// use futures_test::assert_stream_done;
///
/// let stream = stream::once((async { 5 }).pending_once());
/// let mut stream = pin!(stream);
///
/// assert_stream_pending!(stream);
/// assert_stream_next!(stream, 5);
/// assert_stream_done!(stream);
/// ```
#[macro_export]
macro_rules! assert_stream_done {
    ($stream:expr) => {{
        let mut stream = &mut $stream;
        $crate::__private::assert::assert_is_unpin_stream(stream);
        let stream = $crate::__private::Pin::new(stream);
        let mut cx = $crate::task::noop_context();
        match $crate::__private::async_iter::AsyncIterator::poll_next(stream, &mut cx) {
            $crate::__private::async_iter::PollNext::Item(_) => {
                panic!("assertion failed: expected stream to be done but had more elements");
            }
            $crate::__private::async_iter::PollNext::Done => {}
            $crate::__private::async_iter::PollNext::Pending => {
                panic!("assertion failed: expected stream to be done but was pending");
            }
        }
    }};
}
