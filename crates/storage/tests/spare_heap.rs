//! What making a spare segment allocates, counted by this binary's own allocator.
#![allow(clippy::disallowed_methods)]

use icecore_storage::{Config, Log};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Allocations of 4 MiB or more (`Spares::make`'s zero buffer is one).
static BIG: AtomicUsize = AtomicUsize::new(0);

struct Counting;

#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if l.size() >= 4 << 20 {
            BIG.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static A: Counting = Counting;

mod props_spares {
    use super::*;

    /// Big allocations while a log opens and readies its first spare.
    fn big_while_a_spare_is_made(fallocate: bool) -> usize {
        let d = tempfile::tempdir().unwrap();
        let mut c = Config::new(d.path());
        (c.segment_size, c.spares, c.fallocate_spares) = (1 << 20, 1, fallocate);
        let before = BIG.load(Ordering::Relaxed);
        let log = Log::open(c).unwrap();
        let t = std::time::Instant::now();
        while log.stats().spares_ready == 0 && t.elapsed() < std::time::Duration::from_secs(10) {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let s = log.stats();
        assert_eq!(s.spares_ready, 1, "{s:?}");
        assert_eq!(
            s.spares_zeroed > 0,
            !fallocate,
            "{s:?} (no fallocate here?)"
        );
        BIG.load(Ordering::Relaxed) - before
    }

    /// Why: a spare reserved by `fallocate` writes no zeros, so it needs no buffer of them: 4 MiB
    /// of heap at each roll, which a node's memory budget and its warm streams' readings
    /// (warm_memory.rs) counted as theirs. A spare zero-filled still takes its buffer.
    #[test]
    fn a_spare_reserved_by_fallocate_allocates_no_buffer_of_zeros() {
        // (one test: the counter is the process's)
        assert_eq!(big_while_a_spare_is_made(true), 0);
        assert!(big_while_a_spare_is_made(false) >= 1);
    }
}
