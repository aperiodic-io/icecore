use super::*;
use proptest::prelude::*;

proptest! {
    #[test]
    fn a_copy_group_fits_the_flush_budget_under_write_caching_and_a_segment_always(
        caching in any::<bool>(),
        flush_bytes in 4096u64..=(8 << 20),
        seg_kib in 64u64..=8192,
    ) {
        let mut c = NodeConfig::single(0, "a", std::path::PathBuf::from("/tmp"), "t".into());
        c.segment_size = seg_kib << 10;
        c.flush_delay_ms = if caching { 100 } else { 0 };
        c.flush_bytes = flush_bytes;
        let (limit, room) = (copy_limit_for(&c), c.segment_size - icecore_storage::SEG_HEADER);
        prop_assert!(limit > 0 && limit <= room, "a group fits a segment: {limit} of {room}");
        if !caching {
            prop_assert_eq!(limit, COPY_CHUNK.min(room), "fsync per group: large groups");
        } else if flush_bytes >= 32 << 10 {
            prop_assert!(limit <= 2 * flush_bytes, "{limit} past twice {flush_bytes}");
        }
    }
}
