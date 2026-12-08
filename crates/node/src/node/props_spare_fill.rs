use super::*;

/// Why: a group commit over a `fallocate`d extent converts it, which journals metadata:
/// a 4 KiB durable write took 0.16-0.23 ms there against 0.13 over written space, and at
/// high throughput that is most of the cost (bench/compare, 3 nodes at 1 CPU, one
/// NVMe, fsync per group: 277-284k records/s with `fallocate` against 349-357k zero-filled).
/// Zero-filling's own writes cost a shared disk of many small streams instead (the many-streams
/// benchmark: 1.17-1.35x appends/s with `fallocate`). A config that does not name it
/// zero-fills spares; one that sets it true reserves them with `fallocate`, in the log's
/// config.
#[test]
fn a_config_that_does_not_name_the_spare_fill_zero_fills_spares() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    assert!(!c.storage().fallocate_spares);
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["fallocate_spares"] = true.into();
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert!(c.storage().fallocate_spares);
}

/// Why: zeros make a later fsync cheaper, which pays only where an ack waits for the
/// fsync. Under write caching (`flush_delay_ms` > 0) none does, and the zeros cost: a roll
/// that found no spare wrote a segment of them on the WAL thread, every node at once, and
/// acks stalled 1.3-2.2 s (an earlier change's default). So a config that does not name the fill gets
/// `fallocate` with write caching and zeros without; one that names it gets what it says.
#[test]
fn the_spare_fill_a_config_does_not_name_goes_by_write_caching_and_a_named_one_wins() {
    use proptest::prelude::*;
    proptest!(|(flush in prop_oneof![Just(0u64), 1u64..10_000], named in proptest::option::of(any::<bool>()))| {
        let mut v: serde_json::Value = serde_json::from_str(
            r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#,
        ).unwrap();
        v["flush_delay_ms"] = flush.into();
        if let Some(b) = named {
            v["fallocate_spares"] = b.into();
        }
        let c: NodeConfig = serde_json::from_value(v).unwrap();
        prop_assert_eq!(c.storage().fallocate_spares, named.unwrap_or(flush > 0));
        // (a config written back, as `init` writes one, names the fill only if it was named)
        let back = serde_json::to_value(&c).unwrap();
        prop_assert_eq!(back.get("fallocate_spares").and_then(|b| b.as_bool()), named);
    });
}

/// Why: main's `init` wrote `"fallocate_spares": false` into every config it made, so a
/// write-caching node upgraded with that config keeps zero-filling its spares, the zeros
/// landing between its deferred fsyncs: it is told at the start, by name, and only then.
#[test]
fn a_write_caching_node_whose_config_names_zeros_is_warned_and_no_other() {
    use proptest::prelude::*;
    proptest!(|(flush in prop_oneof![Just(0u64), 1u64..10_000], named in proptest::option::of(any::<bool>()))| {
        let mut c = NodeConfig::single(0, "a", "/x".into(), "t".into());
        (c.flush_delay_ms, c.fallocate_spares) = (flush, named);
        let w = c.spare_fill_warning();
        prop_assert_eq!(w.is_some(), flush > 0 && named == Some(false), "{:?}", w);
        if let Some(w) = w {
            for said in ["fallocate_spares", "flush_delay_ms", "icecore_spares_zeroed_total", "remove"] {
                prop_assert!(w.contains(said), "{said:?} not in {w:?}");
            }
        }
    });
}
