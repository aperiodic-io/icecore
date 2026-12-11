//! What an event costs the heap: a zstd context (its tables, a few hundred KiB at level 3) is
//! built once a thread, not once an event (an SDK encodes every request of every session, a
//! node's reader decodes every event). libzstd allocates with C's `malloc` and `calloc`: this
//! binary counts them (and calls glibc's), along with Rust's, which are `malloc` too.
#![cfg(all(target_os = "linux", target_env = "gnu"))]
#![allow(
    unsafe_code,
    reason = "the binary's malloc and calloc count bytes, then call glibc's"
)]

use icecore_codec::{Decoder, Encoder, Extents, header};
use std::ffi::c_void;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

static BYTES: AtomicUsize = AtomicUsize::new(0);

unsafe extern "C" {
    fn __libc_malloc(n: usize) -> *mut c_void;
    fn __libc_calloc(n: usize, size: usize) -> *mut c_void;
}

#[unsafe(no_mangle)]
extern "C" fn malloc(n: usize) -> *mut c_void {
    BYTES.fetch_add(n, Relaxed);
    unsafe { __libc_malloc(n) }
}

#[unsafe(no_mangle)]
extern "C" fn calloc(n: usize, size: usize) -> *mut c_void {
    BYTES.fetch_add(n.saturating_mul(size), Relaxed);
    unsafe { __libc_calloc(n, size) }
}

/// The bytes `f` allocates.
fn allocated(f: impl FnOnce()) -> usize {
    let before = BYTES.load(Relaxed);
    f();
    BYTES.load(Relaxed) - before
}

#[test]
fn a_threads_next_session_builds_no_context() {
    // (a session: each request repeats the last and adds a turn)
    let events: Vec<Vec<u8>> = (0..32)
        .scan(String::new(), |s, i| {
            s.push_str(&format!(
                "{{\"role\":\"user\",\"turn\":{i},\"text\":\"hello again\"}}"
            ));
            Some(s.clone().into_bytes())
        })
        .collect();
    let own: usize = events.iter().map(Vec::len).sum();
    // (the thread's first session grows its contexts to fit; the next one fits in them)
    let mut costs = [(0, 0); 2];
    for cost in &mut costs {
        let (mut enc, mut dec) = (Encoder::new(Extents::default()), Decoder::default());
        let mut stored = vec![];
        cost.0 = allocated(|| {
            stored = (0..events.len())
                .map(|seq| enc.encode(seq as u64, &events[seq]).unwrap())
                .collect();
        });
        cost.1 = allocated(|| {
            for (s, e) in stored.iter().zip(&events) {
                assert_eq!(&dec.decode(header(s).unwrap().1).unwrap(), e);
            }
        });
    }
    let (enc, dec) = costs[1];
    let n = events.len();
    // (an encoded event is its frame's bound and the stored bytes, under twice the event)
    assert!(
        enc < 3 * own + 512 * n,
        "the encoder allocated {enc} bytes for {own}"
    );
    // (libzstd builds a prefix's DDict, about 27 KiB, for each event but a root; a context is
    // more than four times that)
    assert!(
        dec < 2 * own + (28 << 10) * n,
        "the decoder allocated {dec} bytes for {own}"
    );
}
