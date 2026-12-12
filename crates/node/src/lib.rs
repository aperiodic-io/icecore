//! Icecore's local node: the WAL over the segment log, the stream store and its summaries, the
//! object-store uploader, dedup. `icecore-cluster` builds the cluster on it (the design notes, step F).

// (README.md, Build, test, run: fallocate, /proc and /sys, and durability tested on Linux alone)
#[cfg(not(target_os = "linux"))]
compile_error!("the icecore node runs on Linux only (README.md); the client SDKs build anywhere");

pub mod archive;
pub mod backup;
pub use icecore_storage::clock;
pub use icecore_wire::chunks;
pub use icecore_wire::client;
pub mod dedup;
#[cfg(feature = "export")]
pub mod export;
pub mod gate;
#[cfg(feature = "agents")]
pub use icecore_wire::extents;
pub mod keys;
pub mod manifest;
pub mod metrics;
pub mod node;
pub mod obj;
pub mod owned;
pub mod owner;
pub mod panics;
mod smallmap;
pub use icecore_wire::proto;
pub use icecore_wire::rpc;
pub mod sigterm;
pub mod stalled;
pub mod store;
pub mod summary;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod tier;
pub use icecore_wire::transport;
pub mod wal;

/// Allocations a call makes on this thread (`allocs::of`): what a test counts work by where
/// time would be noise.
#[cfg(test)]
#[allow(unsafe_code)]
pub(crate) mod allocs {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local!(static N: Cell<u64> = const { Cell::new(0) });

    struct Counting;
    // SAFETY: each call is the system allocator's, with the caller's own arguments; only a
    // counter is added
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            let _ = N.try_with(|n| n.set(n.get() + 1));
            unsafe { System.alloc(l) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
    }

    #[global_allocator]
    static A: Counting = Counting;

    pub fn of<T>(f: impl FnOnce() -> T) -> u64 {
        let n = N.with(Cell::get);
        drop(f());
        N.with(Cell::get) - n
    }
}
