//! Icecore mesh POC: leaderless, per-writer-log replication over TCP.
//!
//! See `docs/ARCHITECTURE.md` at the repository root.

pub mod archive;
#[doc(hidden)] // (public for the `icecore-node` binary only)
pub use icecore_storage::clock;
pub use icecore_wire::chunks;
pub use icecore_wire::client;
pub mod consensus;
pub mod control;
pub use icecore_node::dedup;
/// Core has no entitlement: a node told to read one refuses to start (`Entitlement::open`), and
/// none is kept.
pub mod entitlement {
    use icecore_node::node::EntitlementConfig;

    pub struct Entitlement;

    impl Entitlement {
        pub fn open(_: &EntitlementConfig) -> anyhow::Result<Entitlement> {
            anyhow::bail!("an entitlement file is the Enterprise edition's: remove `entitlement`")
        }
        pub fn reload(&self) {}
        pub fn create_tenant(&self, _: usize, _: u64) -> Result<(), String> {
            Ok(())
        }
        pub fn join(&self, _: usize, _: usize, _: usize, _: u64) -> Result<(), String> {
            Ok(())
        }
        pub fn expires_seconds(&self, _: u64) -> f64 {
            0.0
        }
    }

    #[cfg(test)]
    mod props_core {
        use super::*;

        /// Why: a Core node holds no entitlement: an operator's `entitlement` section is the
        /// Enterprise edition's, and a node told to read one says so at start rather than run
        /// without what the operator thinks it enforces; nothing expires.
        #[test]
        fn a_core_node_refuses_an_entitlement_and_holds_none() {
            let cfg = EntitlementConfig {
                path: "x".into(),
                reload_ms: 1,
            };
            let Err(e) = Entitlement::open(&cfg) else {
                panic!("a Core node took an entitlement");
            };
            assert!(e.to_string().contains("Enterprise"), "{e}");
            assert_eq!(Entitlement.expires_seconds(u64::MAX), 0.0);
            assert!(Entitlement.create_tenant(9, 9).is_ok());
        }
    }
}
#[cfg(feature = "agents")]
pub use icecore_wire::extents;
// (the clients' history checker: test drivers only, the acceptance suite, the simulation and the
// harness; `history` opts an external one in)
#[cfg(any(test, feature = "history"))]
pub mod history;
pub use icecore_node::metrics;
pub mod node;
use icecore_node::obj;
pub use icecore_node::owned;
pub use icecore_node::store;
pub use icecore_node::summary;
pub use icecore_node::wal;
pub use icecore_wire::placement;
pub use icecore_wire::proto;
pub use icecore_wire::rpc;
pub use icecore_wire::transport;

/// How many heap allocations a closure makes on the calling thread: the unit tests' allocator
/// counts them (`props_class`: the class an append reads allocates nothing).
#[cfg(all(test, feature = "enterprise"))]
#[allow(unsafe_code)]
pub(crate) mod allocs {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local!(static N: Cell<u64> = const { Cell::new(0) });

    struct Counting;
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

    // (its one test: `the_class_an_append_reads_allocates_nothing`)
}
