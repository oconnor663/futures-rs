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
use futures::{ready, FutureExt};
use futures_core::Stream;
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

    impl Stream for DataStream {
        type Item = u8;

        fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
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
                Poll::Pending
            } else {
                self.polled = false;
                Poll::Ready(self.data.pop())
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

    impl Stream for Interchanger {
        type Item = DataStream;

        fn poll_next(mut self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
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
                Poll::Pending
            } else {
                let data: Vec<_> = (0..6).rev().map(|v| v + self.base * 6).collect();
                self.base += 1;
                self.polled = false;
                Poll::Ready(Some(DataStream {
                    polled: false,
                    data,
                    wake_immediately: self.wake_immediately && self.base % 2 == 0,
                }))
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
                    let mut lock = ready!(stream.lock().poll_unpin(cx));

                    let panic_waker = waker(Arc::new(PanicWaker));
                    let mut panic_cx = Context::from_waker(&panic_waker);
                    let _ = ready!(lock.poll_next_unpin(&mut panic_cx));

                    Poll::Ready(Some(()))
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
                    let mut lock = ready!(stream.lock().poll_unpin(cx));
                    let data = ready!(lock.poll_next_unpin(cx));

                    Poll::Ready(data)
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

    fn build_nested_fu<S: Stream + Unpin>(st: S) -> impl Stream<Item = S::Item> + Unpin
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
                1 => Poll::Ready(Some(1)),
                2 => Poll::Ready(None),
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

struct SlowStream {
    times_should_poll: usize,
    times_polled: Rc<Cell<usize>>,
}
impl Stream for SlowStream {
    type Item = usize;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.times_polled.set(self.times_polled.get() + 1);
        if self.times_polled.get() % 2 == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if self.times_polled.get() >= self.times_should_poll {
            return Poll::Ready(None);
        }
        Poll::Ready(Some(self.times_polled.get()))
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

struct ProgressCountingStream {
    yielded: bool,
    progress_polls: Rc<Cell<usize>>,
}

impl Stream for ProgressCountingStream {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.yielded {
            Poll::Pending
        } else {
            self.yielded = true;
            Poll::Ready(Some(()))
        }
    }

    fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        self.progress_polls.set(self.progress_polls.get() + 1);
        Poll::Pending
    }
}

#[test]
fn forwarding_adapter_forwards_poll_progress() {
    let progress_polls = Rc::new(Cell::new(0));
    let mut stream =
        ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() }
            .map(|()| ());
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn once_buffers_output_from_poll_progress() {
    let mut stream = stream::once(future::ready(17));
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(stream.size_hint(), (1, Some(1)));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(17)));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
}

#[test]
fn poll_immediate_resumes_pending_next_from_poll_progress() {
    struct PendingThenReady {
        next_polls: Rc<Cell<usize>>,
        progress_polls: Rc<Cell<usize>>,
    }

    impl Stream for PendingThenReady {
        type Item = i32;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let next_polls = self.next_polls.get() + 1;
            self.next_polls.set(next_polls);
            match next_polls {
                1 => Poll::Pending,
                2 => Poll::Ready(Some(17)),
                _ => Poll::Ready(None),
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.progress_polls.set(self.progress_polls.get() + 1);
            Poll::Ready(())
        }
    }

    let next_polls = Rc::new(Cell::new(0));
    let progress_polls = Rc::new(Cell::new(0));
    let mut stream = stream::poll_immediate(PendingThenReady {
        next_polls: next_polls.clone(),
        progress_polls: progress_polls.clone(),
    });
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Poll::Pending)));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(next_polls.get(), 2);
    assert_eq!(progress_polls.get(), 0);

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(next_polls.get(), 2);
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Poll::Ready(17))));

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn future_poll_immediate_buffers_output_from_poll_progress() {
    let mut stream = future::poll_immediate(future::ready(17));
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Poll::Ready(17))));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(None));
}

#[test]
fn take_until_progress_waits_for_stop_future() {
    let mut stream = stream::pending::<()>().take_until(future::pending::<()>());
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_pending());
}

#[test]
fn take_until_progress_stops_when_stop_future_completes() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() };
    let mut stream = inner.take_until(future::ready(()));
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(progress_polls.get(), 0);
}

#[test]
fn for_each_polls_progress_while_body_is_pending() {
    let progress_polls = Rc::new(Cell::new(0));
    let stream = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() };
    let mut consumer = stream.for_each(|()| future::pending());
    let mut cx = noop_context();

    assert!(consumer.poll_unpin(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn buffer_unordered_progress_fills_available_capacity() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() }
        .map(|()| future::pending::<()>());
    let mut stream = inner.buffer_unordered(1);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn buffer_unordered_does_not_progress_after_pending_next() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() }
        .map(|()| future::pending::<()>());
    let mut stream = inner.buffer_unordered(2);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 0);
}

#[test]
fn buffered_progress_does_not_refill_completed_slots() {
    let next_polls = Rc::new(Cell::new(0));
    let count = next_polls.clone();
    let inner = stream::iter([future::ready(1), future::ready(2), future::ready(3)])
        .inspect(move |_| count.set(count.get() + 1));
    let mut stream = inner.buffered(2);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(next_polls.get(), 2);
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(1)));
}

#[test]
fn try_buffered_progress_prioritizes_outer_error() {
    let inner = stream::iter([Ok(future::ready(Ok::<_, &'static str>(1))), Err("outer error")]);
    let mut stream = inner.try_buffered(2);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Err("outer error"))));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Ok(1))));
}

#[test]
fn try_buffer_unordered_progress_prioritizes_outer_error() {
    let inner = stream::iter([Ok(future::ready(Ok::<_, &'static str>(1))), Err("outer error")]);
    let mut stream = inner.try_buffer_unordered(2);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Err("outer error"))));
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(Ok(1))));
}

#[test]
fn flatten_unordered_buffered_inner_occupies_limit_slot() {
    let outer_polls = Rc::new(Cell::new(0));
    let count = outer_polls.clone();
    let outer = stream::iter([stream::iter([1]), stream::iter([2])])
        .inspect(move |_| count.set(count.get() + 1));
    let mut stream = outer.flatten_unordered(Some(1));
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    for _ in 0..3 {
        _ = Pin::new(&mut stream).poll_progress(&mut cx);
    }
    assert_eq!(outer_polls.get(), 1);
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(1)));
}

#[test]
fn flatten_unordered_progresses_inner_with_buffered_item() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() };
    let mut stream = stream::iter([inner]).flatten_unordered(None);
    let mut cx = noop_context();

    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn for_each_concurrent_progresses_stream_at_limit() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() };
    let mut consumer = inner.for_each_concurrent(1, |()| future::pending());
    let mut cx = noop_context();

    assert!(consumer.poll_unpin(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
fn select_with_strategy_does_not_consult_strategy_for_buffered_item() {
    struct PendingThenReady {
        polls: usize,
    }

    impl Stream for PendingThenReady {
        type Item = i32;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polls += 1;
            match self.polls {
                1 => Poll::Pending,
                2 => Poll::Ready(Some(1)),
                _ => Poll::Pending,
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    let strategy_calls = Rc::new(Cell::new(0));
    let count = strategy_calls.clone();
    let mut stream = stream::select_with_strategy(
        PendingThenReady { polls: 0 },
        stream::iter([2]),
        move |_: &mut ()| {
            count.set(count.get() + 1);
            stream::PollNext::Left
        },
    );
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(2)));
    assert_eq!(strategy_calls.get(), 1);
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(1)));
    assert_eq!(strategy_calls.get(), 1);
}

#[test]
fn select_runs_only_the_non_yielding_stream_in_the_background() {
    struct CountPolls {
        item: Option<i32>,
        next_polls: Rc<Cell<usize>>,
        progress_polls: Rc<Cell<usize>>,
    }

    impl Stream for CountPolls {
        type Item = i32;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.next_polls.set(self.next_polls.get() + 1);
            match self.item.take() {
                Some(item) => Poll::Ready(Some(item)),
                None => Poll::Pending,
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.progress_polls.set(self.progress_polls.get() + 1);
            Poll::Ready(())
        }
    }

    let left_next = Rc::new(Cell::new(0));
    let left_progress = Rc::new(Cell::new(0));
    let right_next = Rc::new(Cell::new(0));
    let right_progress = Rc::new(Cell::new(0));
    let mut stream = stream::select(
        CountPolls {
            item: Some(1),
            next_polls: left_next.clone(),
            progress_polls: left_progress.clone(),
        },
        CountPolls {
            item: Some(2),
            next_polls: right_next.clone(),
            progress_polls: right_progress.clone(),
        },
    );
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(1)));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!((left_next.get(), right_next.get()), (1, 1));

    // The one buffer slot is full, so further progress only progresses both streams.
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!((left_next.get(), right_next.get()), (1, 1));

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(2)));
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    assert_eq!((left_next.get(), right_next.get()), (2, 1));
}

#[test]
fn select_with_strategy_progresses_pending_side_while_buffer_is_full() {
    struct Left {
        next_polls: usize,
    }

    impl Stream for Left {
        type Item = i32;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.next_polls += 1;
            if self.next_polls == 2 {
                Poll::Ready(Some(1))
            } else {
                Poll::Pending
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    struct Right {
        progress_polls: Rc<Cell<usize>>,
    }

    impl Stream for Right {
        type Item = i32;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.progress_polls.set(self.progress_polls.get() + 1);
            Poll::Ready(())
        }
    }

    let right_progress = Rc::new(Cell::new(0));
    let mut stream = stream::select_with_strategy(
        Left { next_polls: 0 },
        Right { progress_polls: right_progress.clone() },
        |_: &mut ()| stream::PollNext::Left,
    );
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_pending());
    assert_eq!(right_progress.get(), 1);
}

#[test]
fn select_all_progress_buffers_one_item_per_stream() {
    let mut stream = stream::select_all([stream::iter([1]), stream::iter([2]), stream::iter([3])]);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(stream.len(), 3);
    assert_eq!(stream.iter().len(), 3);

    let mut outputs = Vec::new();
    for _ in 0..3 {
        let Poll::Ready(Some(item)) = Pin::new(&mut stream).poll_next(&mut cx) else { panic!() };
        outputs.push(item);
    }
    outputs.sort_unstable();
    assert_eq!(outputs, [1, 2, 3]);
}

#[test]
fn select_all_progresses_streams_with_buffered_items() {
    let first_progress = Rc::new(Cell::new(0));
    let second_progress = Rc::new(Cell::new(0));
    let mut stream = stream::select_all([
        ProgressCountingStream { yielded: false, progress_polls: first_progress.clone() },
        ProgressCountingStream { yielded: false, progress_polls: second_progress.clone() },
    ]);
    let mut cx = noop_context();

    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    assert_eq!((first_progress.get(), second_progress.get()), (0, 0));
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
    assert_eq!((first_progress.get(), second_progress.get()), (1, 1));
}

#[test]
fn select_all_only_progresses_just_yielded_stream() {
    struct CountPolls {
        next_polls: Rc<Cell<usize>>,
        progress_polls: Rc<Cell<usize>>,
    }

    impl Stream for CountPolls {
        type Item = ();

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let polls = self.next_polls.get() + 1;
            self.next_polls.set(polls);
            if polls == 1 {
                Poll::Ready(Some(()))
            } else {
                Poll::Pending
            }
        }

        fn poll_progress(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            self.progress_polls.set(self.progress_polls.get() + 1);
            Poll::Ready(())
        }
    }

    let next_polls = Rc::new(Cell::new(0));
    let progress_polls = Rc::new(Cell::new(0));
    let mut stream = stream::select_all([CountPolls {
        next_polls: next_polls.clone(),
        progress_polls: progress_polls.clone(),
    }]);
    let mut cx = noop_context();

    assert_eq!(Pin::new(&mut stream).poll_next(&mut cx), Poll::Ready(Some(())));
    assert!(Pin::new(&mut stream).poll_progress(&mut cx).is_ready());
    assert_eq!(next_polls.get(), 1);
    assert_eq!(progress_polls.get(), 1);

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    assert_eq!(next_polls.get(), 2);
}

#[test]
fn try_for_each_concurrent_progresses_stream_at_limit() {
    let progress_polls = Rc::new(Cell::new(0));
    let inner = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() }
        .map(Ok::<_, ()>);
    let mut consumer = inner.try_for_each_concurrent(1, |()| future::pending::<Result<(), ()>>());
    let mut cx = noop_context();

    assert!(consumer.poll_unpin(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}

#[test]
#[should_panic]
fn adapter_poll_progress_panics_while_poll_next_is_pending() {
    let progress_polls = Rc::new(Cell::new(0));
    let mut stream = ProgressCountingStream { yielded: false, progress_polls }
        .then(|()| future::pending::<()>());
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
}

#[test]
#[should_panic]
fn chunks_poll_progress_panics_with_partial_chunk() {
    let progress_polls = Rc::new(Cell::new(0));
    let mut stream = ProgressCountingStream { yielded: false, progress_polls }.chunks(2);
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    _ = Pin::new(&mut stream).poll_progress(&mut cx);
}

#[test]
fn zip_progresses_queued_side_when_other_side_is_pending() {
    let progress_polls = Rc::new(Cell::new(0));
    let first = ProgressCountingStream { yielded: false, progress_polls: progress_polls.clone() };
    let mut stream = first.zip(stream::pending::<()>());
    let mut cx = noop_context();

    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    assert_eq!(progress_polls.get(), 1);
}
