//! Any bytes a socket hands the RPC frame reader (`rpc::read_frame_max`), a read at a time of
//! any size, are frames or refused: no panic, no memory a length only claims (the reader's
//! buffer is checked after every read), and the frames
//! that are well formed come back as they were sent, in order, up to the first that is not.
#![no_main]
use arbitrary::Arbitrary;
use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use icecore_node::proto::{Kind, MAX_FRAME_BYTES};
use icecore_node::rpc::{frame_len_ok, read_frame_max};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use tokio::io::{AsyncRead, ReadBuf};

#[derive(Arbitrary, Debug)]
struct Input {
    /// The largest frame the reader takes: with the top bit, up to 2^31 (past `MAX_FRAME_BYTES`,
    /// which caps it); without, up to 2^16.
    max: u32,
    /// Bytes a read gives at most, less one.
    step: u8,
    /// (kind, req_id, body, lie), sent as the writer sends them but with `lie` added to the
    /// length the frame states.
    frames: Vec<(u8, u64, Vec<u8>, Option<i32>)>,
    /// Bytes after them: anything.
    tail: Vec<u8>,
}

/// A socket that gives `step` bytes a read, then EOF.
struct Socket<'a>(&'a [u8], usize);

impl AsyncRead for Socket<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        b: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let n = self.0.len().min(self.1).min(b.remaining());
        b.put_slice(&self.0[..n]);
        self.0 = &self.0[n..];
        Poll::Ready(Ok(()))
    }
}

fuzz_target!(|i: Input| {
    let mut wire = vec![];
    for (kind, req_id, body, lie) in &i.frames {
        let len =
            (9 + body.len() as i64 + lie.unwrap_or(0) as i64).clamp(0, u32::MAX as i64) as u32;
        wire.extend_from_slice(&len.to_le_bytes());
        wire.push(*kind);
        wire.extend_from_slice(&req_id.to_le_bytes());
        wire.extend_from_slice(body);
    }
    wire.extend_from_slice(&i.tail);
    let (mut s, mut buf, max) = (
        Socket(&wire, 1 + i.step as usize),
        BytesMut::new(),
        if i.max & 1 << 31 != 0 {
            (i.max & !(1 << 31)) as usize
        } else {
            (i.max & 0xffff) as usize
        },
    );
    // what the reader may hold: a frame it takes, or a read's room (64 KiB), and what
    // `BytesMut` rounds a reservation up to; never what a refused length claims
    let held = 2 * (4 + max.min(MAX_FRAME_BYTES) + (64 << 10));
    let mut read = || {
        let r = {
            let mut f = std::pin::pin!(read_frame_max(&mut s, &mut buf, max));
            // (the socket is always ready: one poll ends it)
            let Poll::Ready(r) = f.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
                unreachable!("a ready socket pended")
            };
            r
        };
        assert!(
            buf.capacity() <= held,
            "the reader holds {} bytes",
            buf.capacity()
        );
        r
    };
    for (kind, req_id, body, lie) in &i.frames {
        if lie.is_some_and(|l| l != 0) {
            break; // from here on the bytes are anything
        }
        let r = read();
        if Kind::from_u8(*kind).is_err() || !frame_len_ok(9 + body.len(), max) {
            assert!(r.is_err(), "a bad frame was read");
            return;
        }
        let f = r.unwrap().expect("a whole frame ended the stream");
        assert!(f.kind as u8 == *kind && f.req_id == *req_id && f.body == body[..]);
    }
    // the rest: frames, then the end or a refusal
    for _ in 0..=wire.len() / 13 {
        match read() {
            Ok(Some(_)) => {}
            Ok(None) => return,
            Err(_) => return,
        }
    }
    panic!("more frames than the tail holds");
});
