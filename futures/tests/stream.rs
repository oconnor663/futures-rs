#![feature(async_iterator)]
#![allow(deprecated)]
use core::async_iter::{AsyncIterator, PollNext as AsyncPollNext};
use std::cell::Cell;
use std::iter;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Context;

use futures::channel::mpsc;
use futures::executor::block_on;
use futures::future::{self, Future};
use futures::lock::Mutex;
use futures::sink::SinkExt;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::task::Poll;
use futures::FutureExt;
use futures_executor::ThreadPool;
use futures_test::task::noop_context;

#[test]
fn select() {
    fn select_and_compare(a: Vec<u32>, b: Vec<u32>, expected: Vec<u32>) {
        let a = stream::iter(a);
        let b = stream::iter(b);
        let vec = block_on(stream::select(a, b).collect::<Vec<_>>());
        assert_eq!(vec, expected);
    }

    select_and_compare(vec![1, 2, 3], vec![4, 5, 6], vec![1, 4, 2, 5, 3, 6]);
    select_and_compare(vec![1, 2, 3], vec![4, 5], vec![1, 4, 2, 5, 3]);
    select_and_compare(vec![1, 2], vec![4, 5, 6], vec![1, 4, 2, 5, 6]);
}

#[test]
fn flat_map() {
    block_on(async {
        let st =
            stream::iter(vec![stream::iter(0..=4u8), stream::iter(6..=10), stream::iter(0..=2)]);

        let values: Vec<_> =
            st.flat_map(|s| s.filter(|v| futures::future::ready(v % 2 == 0))).collect().await;

        assert_eq!(values, vec![0, 2, 4, 6, 8, 10, 0, 2]);
    });
}

#[test]
fn scan() {
    block_on(async {
        let values = stream::iter(vec![1u8, 2, 3, 4, 6, 8, 2])
            .scan(1, |state, e| {
                *state += 1;
                futures::future::ready(if e < *state { Some(e) } else { None })
            })
            .collect::<Vec<_>>()
            .await;

        assert_eq!(values, vec![1u8, 2, 3, 4]);
    });
}

#[test]
fn flatten_unordered() {
    use futures::executor::block_on;
    use futures::stream::*;
    use futures::task::*;
    use std::convert::identity;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::Duration;

    struct DataStream {
        data: Vec<u8>,
        polled: bool,
        wake_immediately: bool,
    }

    impl AsyncIterator for DataStream {
        type Item = u8;

        fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
            if !self.polled {
                if !self.wake_immediately {
                    let waker = ctx.waker().clone();
                    let sleep_time =
                        Duration::from_millis(*self.data.first().unwrap_or(&0) as u64 / 10);
                    thread::spawn(move || {
                        thread::sleep(sleep_time);
                        waker.wake_by_ref();
                    });
                } else {
                    ctx.waker().wake_by_ref();
                }
                self.polled = true;
                AsyncPollNext::Pending
            } else {
                self.polled = false;
                match self.data.pop() {
                    Some(item) => AsyncPollNext::Item(item),
                    None => AsyncPollNext::Done,
                }
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    struct Interchanger {
        polled: bool,
        base: u8,
        wake_immediately: bool,
    }

    impl AsyncIterator for Interchanger {
        type Item = DataStream;

        fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
            if !self.polled {
                self.polled = true;
                if !self.wake_immediately {
                    let waker = ctx.waker().clone();
                    let sleep_time = Duration::from_millis(self.base as u64);
                    thread::spawn(move || {
                        thread::sleep(sleep_time);
                        waker.wake_by_ref();
                    });
                } else {
                    ctx.waker().wake_by_ref();
                }
                AsyncPollNext::Pending
            } else {
                let data: Vec<_> = (0..6).rev().map(|v| v + self.base * 6).collect();
                self.base += 1;
                self.polled = false;
                AsyncPollNext::Item(DataStream {
                    polled: false,
                    data,
                    wake_immediately: self.wake_immediately && self.base % 2 == 0,
                })
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    // basic behaviour
    {
        block_on(async {
            let st = stream::iter(vec![
                stream::iter(0..=4u8),
                stream::iter(6..=10),
                stream::iter(10..=12),
            ]);

            let fl_unordered = st.flatten_unordered(3).collect::<Vec<_>>().await;

            assert_eq!(fl_unordered, vec![0, 6, 10, 1, 7, 11, 2, 8, 12, 3, 9, 4, 10]);
        });

        block_on(async {
            let st = stream::iter(vec![
                stream::iter(0..=4u8),
                stream::iter(6..=10),
                stream::iter(0..=2),
            ]);

            let mut fm_unordered = st
                .flat_map_unordered(1, |s| s.filter(|v| futures::future::ready(v % 2 == 0)))
                .collect::<Vec<_>>()
                .await;

            fm_unordered.sort_unstable();

            assert_eq!(fm_unordered, vec![0, 0, 2, 2, 4, 6, 8, 10]);
        });
    }

    // wake up immediately
    {
        block_on(async {
            let mut fl_unordered = Interchanger { polled: false, base: 0, wake_immediately: true }
                .take(10)
                .map(|s| s.map(identity))
                .flatten_unordered(10)
                .collect::<Vec<_>>()
                .await;

            fl_unordered.sort_unstable();

            assert_eq!(fl_unordered, (0..60).collect::<Vec<u8>>());
        });

        block_on(async {
            let mut fm_unordered = Interchanger { polled: false, base: 0, wake_immediately: true }
                .take(10)
                .flat_map_unordered(10, |s| s.map(identity))
                .collect::<Vec<_>>()
                .await;

            fm_unordered.sort_unstable();

            assert_eq!(fm_unordered, (0..60).collect::<Vec<u8>>());
        });
    }

    // wake up after delay
    {
        block_on(async {
            let mut fl_unordered = Interchanger { polled: false, base: 0, wake_immediately: false }
                .take(10)
                .map(|s| s.map(identity))
                .flatten_unordered(10)
                .collect::<Vec<_>>()
                .await;

            fl_unordered.sort_unstable();

            assert_eq!(fl_unordered, (0..60).collect::<Vec<u8>>());
        });

        block_on(async {
            let mut fm_unordered = Interchanger { polled: false, base: 0, wake_immediately: false }
                .take(10)
                .flat_map_unordered(10, |s| s.map(identity))
                .collect::<Vec<_>>()
                .await;

            fm_unordered.sort_unstable();

            assert_eq!(fm_unordered, (0..60).collect::<Vec<u8>>());
        });

        block_on(async {
            let (mut fm_unordered, mut fl_unordered) = futures_util::join!(
                Interchanger { polled: false, base: 0, wake_immediately: false }
                    .take(10)
                    .flat_map_unordered(10, |s| s.map(identity))
                    .collect::<Vec<_>>(),
                Interchanger { polled: false, base: 0, wake_immediately: false }
                    .take(10)
                    .map(|s| s.map(identity))
                    .flatten_unordered(10)
                    .collect::<Vec<_>>()
            );

            fm_unordered.sort_unstable();
            fl_unordered.sort_unstable();

            assert_eq!(fm_unordered, fl_unordered);
            assert_eq!(fm_unordered, (0..60).collect::<Vec<u8>>());
        });
    }

    // waker panics
    {
        let stream = Arc::new(Mutex::new(
            Interchanger { polled: false, base: 0, wake_immediately: true }
                .take(10)
                .flat_map_unordered(10, |s| s.map(identity)),
        ));

        struct PanicWaker;

        impl ArcWake for PanicWaker {
            fn wake_by_ref(_arc_self: &Arc<Self>) {
                panic!("WAKE UP");
            }
        }

        std::thread::spawn({
            let stream = stream.clone();
            move || {
                let mut st = poll_fn(|cx| {
                    let mut lock = match stream.lock().poll_unpin(cx) {
                        Poll::Ready(lock) => lock,
                        Poll::Pending => return AsyncPollNext::Pending,
                    };

                    let panic_waker = waker(Arc::new(PanicWaker));
                    let mut panic_cx = Context::from_waker(&panic_waker);

                    match lock.poll_next_unpin(&mut panic_cx) {
                        AsyncPollNext::Item(_) => AsyncPollNext::Item(()),
                        AsyncPollNext::Pending => AsyncPollNext::Pending,
                        AsyncPollNext::Done => AsyncPollNext::Done,
                    }
                });

                block_on(st.next())
            }
        })
        .join()
        .unwrap_err();

        block_on(async move {
            let mut values: Vec<_> = stream.lock().await.by_ref().collect().await;
            values.sort_unstable();

            assert_eq!(values, (0..60).collect::<Vec<u8>>());
        });
    }

    // stream panics
    {
        let st = stream::iter(iter::once(
            once(Box::pin(async { panic!("Polled") })).left_stream::<DataStream>(),
        ))
        .chain(
            Interchanger { polled: false, base: 0, wake_immediately: true }
                .map(|stream| stream.right_stream())
                .take(10),
        );

        let stream = Arc::new(Mutex::new(st.flatten_unordered(10)));

        std::thread::spawn({
            let stream = stream.clone();
            move || {
                let mut st = poll_fn(|cx| {
                    let mut lock = match stream.lock().poll_unpin(cx) {
                        Poll::Ready(lock) => lock,
                        Poll::Pending => return AsyncPollNext::Pending,
                    };

                    match lock.poll_next_unpin(cx) {
                        AsyncPollNext::Item(data) => AsyncPollNext::Item(data),
                        AsyncPollNext::Pending => AsyncPollNext::Pending,
                        AsyncPollNext::Done => AsyncPollNext::Done,
                    }
                });

                block_on(st.next())
            }
        })
        .join()
        .unwrap_err();

        block_on(async move {
            let mut values: Vec<_> = stream.lock().await.by_ref().collect().await;
            values.sort_unstable();

            assert_eq!(values, (0..60).collect::<Vec<u8>>());
        });
    }

    fn timeout<I: Clone>(time: Duration, value: I) -> impl Future<Output = I> {
        let ready = Arc::new(AtomicBool::new(false));
        let mut spawned = false;

        future::poll_fn(move |cx| {
            if !spawned {
                let waker = cx.waker().clone();
                let ready = ready.clone();

                std::thread::spawn(move || {
                    std::thread::sleep(time);
                    ready.store(true, Ordering::Release);

                    waker.wake_by_ref()
                });
                spawned = true;
            }

            if ready.load(Ordering::Acquire) {
                Poll::Ready(value.clone())
            } else {
                Poll::Pending
            }
        })
    }

    fn build_nested_fu<S: AsyncIterator + Unpin>(
        st: S,
    ) -> impl AsyncIterator<Item = S::Item> + Unpin
    where
        S::Item: Clone,
    {
        let inner = st
            .then(|item| timeout(Duration::from_millis(50), item))
            .enumerate()
            .map(|(idx, value)| {
                stream::once(if idx % 2 == 0 {
                    future::ready(value).left_future()
                } else {
                    timeout(Duration::from_millis(100), value).right_future()
                })
            })
            .flatten_unordered(None);

        stream::once(future::ready(inner)).flatten_unordered(None)
    }

    // nested `flatten_unordered`
    let te = ThreadPool::new().unwrap();
    let base_handle = te
        .spawn_with_handle(async move {
            let fu = build_nested_fu(stream::iter(1..=10));

            assert_eq!(fu.count().await, 10);
        })
        .unwrap();

    block_on(base_handle);

    let empty_state_move_handle = te
        .spawn_with_handle(async move {
            let mut fu = build_nested_fu(stream::iter(1..10));
            {
                let mut cx = noop_context();
                let _ = fu.poll_next_unpin(&mut cx);
                let _ = fu.poll_next_unpin(&mut cx);
            }

            assert_eq!(fu.count().await, 9);
        })
        .unwrap();

    block_on(empty_state_move_handle);
}

struct PendingInnerStream;

impl AsyncIterator for PendingInnerStream {
    type Item = i32;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        AsyncPollNext::Pending
    }

    fn poll_progress(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }
}

struct DropAfterDoneBaseStream {
    state: u8,
    dropped: Rc<Cell<bool>>,
}

impl AsyncIterator for DropAfterDoneBaseStream {
    type Item = PendingInnerStream;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        match self.state {
            0 => {
                self.state = 1;
                AsyncPollNext::Item(PendingInnerStream)
            }
            _ => AsyncPollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}

impl Drop for DropAfterDoneBaseStream {
    fn drop(&mut self) {
        self.dropped.set(true);
    }
}

#[test]
fn flatten_unordered_drops_base_stream_after_done() {
    let dropped = Rc::new(Cell::new(false));
    let base = DropAfterDoneBaseStream { state: 0, dropped: dropped.clone() };
    let mut stream = base.flatten_unordered(None);
    let mut cx = noop_context();

    assert!(matches!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Pending));
    assert!(dropped.get());
}

#[test]
fn take_until() {
    fn make_stop_fut(stop_on: u32) -> impl Future<Output = ()> {
        let mut i = 0;
        future::poll_fn(move |_cx| {
            i += 1;
            if i <= stop_on {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
    }

    block_on(async {
        // Verify stopping works:
        let stream = stream::iter(1u32..=10);
        let stop_fut = make_stop_fut(5);

        let stream = stream.take_until(stop_fut);
        let last = stream.fold(0, |_, i| async move { i }).await;
        assert_eq!(last, 5);

        // Verify take_future() works:
        let stream = stream::iter(1..=10);
        let stop_fut = make_stop_fut(5);

        let mut stream = stream.take_until(stop_fut);

        assert_eq!(stream.next().await, Some(1));
        assert_eq!(stream.next().await, Some(2));

        stream.take_future();

        let last = stream.fold(0, |_, i| async move { i }).await;
        assert_eq!(last, 10);

        // Verify take_future() returns None if stream is stopped:
        let stream = stream::iter(1u32..=10);
        let stop_fut = make_stop_fut(1);
        let mut stream = stream.take_until(stop_fut);
        assert_eq!(stream.next().await, Some(1));
        assert_eq!(stream.next().await, None);
        assert!(stream.take_future().is_none());

        // Verify TakeUntil is fused:
        let mut i = 0;
        let stream = stream::poll_fn(move |_cx| {
            i += 1;
            match i {
                1 => AsyncPollNext::Item(1),
                2 => AsyncPollNext::Done,
                _ => panic!("TakeUntil not fused"),
            }
        });

        let stop_fut = make_stop_fut(1);
        let mut stream = stream.take_until(stop_fut);
        assert_eq!(stream.next().await, Some(1));
        assert_eq!(stream.next().await, None);
        assert_eq!(stream.next().await, None);
    });
}

#[test]
#[should_panic]
fn chunks_panic_on_cap_zero() {
    let (_, rx1) = mpsc::channel::<()>(1);

    let _ = rx1.chunks(0);
}

#[test]
#[should_panic]
fn ready_chunks_panic_on_cap_zero() {
    let (_, rx1) = mpsc::channel::<()>(1);

    let _ = rx1.ready_chunks(0);
}

#[test]
fn ready_chunks() {
    let (mut tx, rx1) = mpsc::channel::<i32>(16);

    let mut s = rx1.ready_chunks(2);

    let mut cx = noop_context();
    assert!(s.next().poll_unpin(&mut cx).is_pending());

    block_on(async {
        tx.send(1).await.unwrap();

        assert_eq!(s.next().await.unwrap(), vec![1]);
        tx.send(2).await.unwrap();
        tx.send(3).await.unwrap();
        tx.send(4).await.unwrap();
        assert_eq!(s.next().await.unwrap(), vec![2, 3]);
        assert_eq!(s.next().await.unwrap(), vec![4]);
    });
}

struct PendingThenReady {
    value: i32,
    pending: bool,
    yielded: bool,
}

impl PendingThenReady {
    fn new(value: i32) -> Self {
        Self { value, pending: false, yielded: false }
    }
}

impl AsyncIterator for PendingThenReady {
    type Item = i32;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        if !self.pending {
            self.pending = true;
            cx.waker().wake_by_ref();
            AsyncPollNext::Pending
        } else if !self.yielded {
            self.yielded = true;
            AsyncPollNext::Item(self.value)
        } else {
            AsyncPollNext::Done
        }
    }

    fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        assert!(!self.pending || self.yielded);
        Poll::Ready(())
    }
}

#[test]
fn poll_immediate_progress_buffers_pending_stream_item() {
    let mut stream = stream::poll_immediate(PendingThenReady::new(1));
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(Poll::Pending));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(Poll::Ready(1)));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Done);
}

struct PendingThenReadyFuture {
    pending: bool,
    yielded: bool,
}

impl Future for PendingThenReadyFuture {
    type Output = i32;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.pending {
            self.pending = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else if !self.yielded {
            self.yielded = true;
            Poll::Ready(1)
        } else {
            panic!("future polled after completion")
        }
    }
}

#[test]
fn future_poll_immediate_progress_buffers_pending_item() {
    let mut stream =
        future::poll_immediate(PendingThenReadyFuture { pending: false, yielded: false });
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(Poll::Pending));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(Poll::Ready(1)));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Done);
}

struct ReadyChunksSource {
    state: u8,
}

impl AsyncIterator for ReadyChunksSource {
    type Item = i32;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        match self.state {
            0 => {
                self.state = 1;
                AsyncPollNext::Item(1)
            }
            1 => {
                self.state = 2;
                cx.waker().wake_by_ref();
                AsyncPollNext::Pending
            }
            2 => {
                self.state = 3;
                AsyncPollNext::Item(2)
            }
            _ => AsyncPollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        assert_ne!(self.state, 2);
        Poll::Ready(())
    }
}

#[test]
fn ready_chunks_progress_buffers_pending_stream_item() {
    let mut stream = ReadyChunksSource { state: 0 }.ready_chunks(4);
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(vec![1]));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(vec![2]));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Done);
}

struct TryReadyChunksSource {
    state: u8,
}

impl AsyncIterator for TryReadyChunksSource {
    type Item = Result<i32, &'static str>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        match self.state {
            0 => {
                self.state = 1;
                AsyncPollNext::Item(Ok(1))
            }
            1 => {
                self.state = 2;
                cx.waker().wake_by_ref();
                AsyncPollNext::Pending
            }
            2 => {
                self.state = 3;
                AsyncPollNext::Item(Err("err"))
            }
            _ => AsyncPollNext::Done,
        }
    }

    fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        assert_ne!(self.state, 2);
        Poll::Ready(())
    }
}

#[test]
fn try_ready_chunks_progress_buffers_pending_stream_error() {
    let mut stream = TryReadyChunksSource { state: 0 }.try_ready_chunks(4);
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Item(Ok(vec![1])));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    match Pin::new(&mut stream).poll_next(&mut cx) {
        AsyncPollNext::Item(Err(err)) => {
            assert_eq!(err.0, Vec::<i32>::new());
            assert_eq!(err.1, "err");
        }
        other => panic!("unexpected poll result: {:?}", other),
    }
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), AsyncPollNext::Done);
}

struct SlowStream {
    times_should_poll: usize,
    times_polled: Rc<Cell<usize>>,
}
impl AsyncIterator for SlowStream {
    type Item = usize;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> AsyncPollNext<Self::Item> {
        self.times_polled.set(self.times_polled.get() + 1);
        if self.times_polled.get() % 2 == 0 {
            cx.waker().wake_by_ref();
            return AsyncPollNext::Pending;
        }
        if self.times_polled.get() >= self.times_should_poll {
            return AsyncPollNext::Done;
        }
        AsyncPollNext::Item(self.times_polled.get())
    }

    fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}

#[test]
fn select_with_strategy_doesnt_terminate_early() {
    for side in [stream::PollNext::Left, stream::PollNext::Right] {
        let times_should_poll = 10;
        let count = Rc::new(Cell::new(0));
        let b = stream::iter([10, 20]);

        let mut selected = stream::select_with_strategy(
            SlowStream { times_should_poll, times_polled: count.clone() },
            b,
            |_: &mut ()| side,
        );
        block_on(async move { while selected.next().await.is_some() {} });
        assert_eq!(count.get(), times_should_poll + 1);
    }
}

async fn is_even(number: u8) -> bool {
    number % 2 == 0
}

#[test]
fn all() {
    block_on(async {
        let empty: [u8; 0] = [];
        let st = stream::iter(empty);
        let all = st.all(is_even).await;
        assert!(all);

        let st = stream::iter([2, 4, 6, 8]);
        let all = st.all(is_even).await;
        assert!(all);

        let st = stream::iter([2, 3, 4]);
        let all = st.all(is_even).await;
        assert!(!all);
    });
}

#[test]
fn any() {
    block_on(async {
        let empty: [u8; 0] = [];
        let st = stream::iter(empty);
        let any = st.any(is_even).await;
        assert!(!any);

        let st = stream::iter([1, 2, 3]);
        let any = st.any(is_even).await;
        assert!(any);

        let st = stream::iter([1, 3, 5]);
        let any = st.any(is_even).await;
        assert!(!any);
    });
}
