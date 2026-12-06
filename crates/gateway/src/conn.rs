//! The HTTP door's connections, around hyper's: one an answer's body can cut (`Cut`), on a
//! socket whose writes are bounded in time (`Stalled`).
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::Sleep;

/// A connection's cut, in each of its requests' extensions: a body that cannot end as it
/// should (`proxy`: the copy of an answer let go of an agent left behind) cuts its
/// connection, which ends with no end of the answer and gives back its place among the door's.
#[derive(Clone, Default)]
pub(crate) struct Cut(Arc<Notify>);

impl Cut {
    pub(crate) fn cut(&self) {
        self.0.notify_one();
    }

    /// `served`, until the connection is cut (its connection then dropped).
    pub(crate) async fn or<E>(&self, served: impl Future<Output = Result<(), E>>) -> Result<(), E> {
        tokio::select! {
            r = served => r,
            () = self.0.notified() => Ok(()),
        }
    }
}

/// A socket whose writes fail (`TimedOut`) once none made progress for `after`
/// (`Config::write_timeout_ms`): a client that reads nothing gives back its connection and
/// what it holds (the door's place, a tail's), whatever the HTTP route (P0.6). A client that
/// takes the bytes, however slowly, is kept; reads are the client's own pace (hyper bounds a
/// request's head, `header_read_timeout`). Progress is the kernel's: a write is pending only
/// once the client's receive window and this socket's buffer are full, so a client of an idle
/// tail (1 B/s of keep-alives) that never reads would be held for days: `Config::tail_max_ms` ends its tail.
pub(crate) struct Stalled<S> {
    io: S,
    after: Duration,
    /// Since the first write that made no progress.
    since: Option<Pin<Box<Sleep>>>,
}

impl<S> Stalled<S> {
    pub(crate) fn new(io: S, after: Duration) -> Stalled<S> {
        Stalled {
            io,
            after,
            since: None,
        }
    }

    /// `r`, or `TimedOut` once writes made no progress for `after`.
    fn timed<T>(&mut self, cx: &mut Context<'_>, r: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if r.is_ready() {
            self.since = None;
            return r;
        }
        let after = self.after;
        let since = (self.since).get_or_insert_with(|| Box::pin(tokio::time::sleep(after)));
        ready!(since.as_mut().poll(cx));
        tracing::warn!("dropped an HTTP client that took nothing for {after:?}");
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the client took nothing",
        )))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Stalled<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Stalled<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.io).poll_write(cx, buf);
        self.timed(cx, r)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let r = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.timed(cx, r)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let r = Pin::new(&mut self.io).poll_flush(cx);
        self.timed(cx, r)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let r = Pin::new(&mut self.io).poll_shutdown(cx);
        self.timed(cx, r)
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A client that never takes a byte, nor sends one.
    struct Asleep;

    impl AsyncRead for Asleep {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for Asleep {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    /// Why: a client that reads nothing keeps no connection, nor what it holds (P0.6: such
    /// readers held the door's places and tails' as long as they liked). Each way of writing
    /// fails once it made no progress for its time, and a reader that takes the bytes,
    /// however slowly, is kept (failed first: no write ever failed).
    #[tokio::test(start_paused = true)]
    async fn a_write_no_one_takes_fails_in_its_time_and_one_taken_slowly_goes_on() {
        let after = Duration::from_secs(5);
        let timed_out = |r: io::Result<()>| r.unwrap_err().kind() == io::ErrorKind::TimedOut;
        let mut s = Stalled::new(Asleep, after);
        let t = crate::clock::tokio_now();
        assert!(timed_out(s.write_all(b"x").await));
        assert!((crate::clock::tokio_now() - t) >= after);
        assert!(timed_out(s.flush().await));
        assert!(timed_out(s.shutdown().await));
        let mut v = Stalled::new(Asleep, after);
        let x = [io::IoSlice::new(b"x")];
        assert!(timed_out(v.write_vectored(&x).await.map(drop)));
        let at = crate::clock::tokio_now();
        let mut b = [0];
        let read = tokio::time::timeout(after * 2, s.read(&mut b)).await;
        assert!(
            read.is_err() && crate::clock::tokio_now() - at >= after * 2,
            "a read is the client's own pace"
        );
        // a reader that takes a byte every 4 s of the 5
        let (a, mut b) = tokio::io::duplex(1);
        let mut s = Stalled::new(a, after);
        let reader = tokio::spawn(async move {
            let mut got = [0; 4];
            for g in &mut got {
                tokio::time::sleep(Duration::from_secs(4)).await;
                *g = b.read_u8().await.unwrap();
            }
            got
        });
        s.write_all(b"abcd").await.unwrap();
        s.flush().await.unwrap();
        assert_eq!(&reader.await.unwrap(), b"abcd");
    }
}
