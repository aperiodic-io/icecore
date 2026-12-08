//! A socket whose writes are bounded in time (`Stalled`): the HTTP door's (icecore-gateway) and
//! the node's native listener's (`LocalNode::listen`).
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Sleep;

/// A socket whose writes fail (`TimedOut`) once none made progress for `after`
/// (the gateway's and the node's `write_timeout_ms`): a client that reads nothing gives back its connection and
/// what it holds (the door's place, a tail's), whatever the HTTP route or native request (P0.6). A client that
/// takes the bytes, however slowly, is kept; reads are the client's own pace (hyper bounds a
/// request's head, `header_read_timeout`). Progress is the kernel's: a write is pending only
/// once the client's receive window and this socket's buffer are full, so a client of an idle
/// tail (1 B/s of keep-alives) that never reads would be held for days: `Config::tail_max_ms` ends its tail.
pub struct Stalled<S> {
    io: S,
    after: Duration,
    /// Since the first write that made no progress.
    since: Option<Pin<Box<Sleep>>>,
}

impl<S> Stalled<S> {
    pub fn new(io: S, after: Duration) -> Stalled<S> {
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
        tracing::warn!("dropped a client that took nothing for {after:?}");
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

    /// Why: a writer that gathers its frames (`rpc::write_loop`) asks whether its stream takes
    /// them in one call; one that said so of a stream that does not would write a slice a
    /// call (the mutant timed out).
    #[test]
    fn it_gathers_a_write_only_where_its_stream_does() {
        let after = Duration::from_secs(5);
        assert!(!Stalled::new(Asleep, after).is_write_vectored());
        assert!(Stalled::new(Vec::<u8>::new(), after).is_write_vectored());
    }
}
