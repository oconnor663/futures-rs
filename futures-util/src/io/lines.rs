use super::read_line::read_line_internal;
use core::async_iter::{AsyncIterator, PollNext};
use futures_core::task::{Context, Poll};
use futures_io::AsyncBufRead;
use pin_project_lite::pin_project;
use std::io;
use std::mem;
use std::pin::Pin;
use std::string::String;
use std::vec::Vec;

pin_project! {
    /// AsyncIterator for the [`lines`](super::AsyncBufReadExt::lines) method.
    #[derive(Debug)]
    #[must_use = "streams do nothing unless polled"]
    pub struct Lines<R> {
        #[pin]
        reader: R,
        buf: String,
        bytes: Vec<u8>,
        read: usize,
    }
}

impl<R: AsyncBufRead> Lines<R> {
    pub(super) fn new(reader: R) -> Self {
        Self { reader, buf: String::new(), bytes: Vec::new(), read: 0 }
    }
}

impl<R: AsyncBufRead> AsyncIterator for Lines<R> {
    type Item = io::Result<String>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> PollNext<Self::Item> {
        let this = self.project();
        let n = match read_line_internal(this.reader, cx, this.buf, this.bytes, this.read) {
            Poll::Ready(Ok(n)) => n,
            Poll::Ready(Err(e)) => return PollNext::Item(Err(e)),
            Poll::Pending => return PollNext::Pending,
        };
        *this.read = 0;
        if n == 0 && this.buf.is_empty() {
            return PollNext::Done;
        }
        if this.buf.ends_with('\n') {
            this.buf.pop();
            if this.buf.ends_with('\r') {
                this.buf.pop();
            }
        }
        PollNext::Item(Ok(mem::take(this.buf)))
    }

    fn poll_progress(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}
