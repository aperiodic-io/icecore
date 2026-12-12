//! A node's `__positions` against the Resume model's rule A (crates/models/src/consumers.rs,
//! `MC_resume_max_merge` and `ResumeLogs`' `LogFloor`): what a node keeps of a group is the join
//! of its records of the highest generation (`join_positions`), whatever order they reach it in.

use super::*;
use icecore_wire::cursor::{FOLDED, join_positions};
use proptest::prelude::*;

/// One commit's record: its generation, its cursor of writer "w" (epoch, seq), and its
/// order's epoch, seq and time.
type Rec = (u64, Vec<(u64, u64)>, u64, u64, u64);

fn cursor(r: &Rec) -> Vec<(String, u64, u64)> {
    r.1.iter().map(|&(e, s)| ("w".to_string(), e, s)).collect()
}

fn batch(r: &Rec) -> Batch {
    let log = LogId {
        stream: POSITIONS.into(),
        writer: "n".into(),
        epoch: r.2,
    };
    let payload = encode_position(r.0, &cursor(r));
    let b = Batch::encode_keyed_v2(&log, r.3, &[(r.4, b"g\0s", &payload)]).unwrap();
    Batch::parse(b).unwrap()
}

fn rec() -> impl Strategy<Value = Rec> {
    let c = prop::collection::btree_map(0u64..3, prop_oneof![0u64..9, Just(FOLDED)], 0..3);
    (0u64..2, c, 1u64..3, 0u64..3, 0u64..3)
        .prop_map(|(g, c, e, s, t)| (g, c.into_iter().collect(), e, s, t))
}

proptest! {
    /// Why (an earlier change's ceiling, Jepsen's cursor workload: a group resumed at 15 after 18 was
    /// acknowledged): by node time a late or retried commit, stamped after the acknowledged
    /// one, was the newest everywhere. By rule A a node keeps the join of a group's records of
    /// its highest generation, in whatever order replication and repair bring them, so every
    /// node keeps the same, a late commit moves no log back, and a rewind's higher generation
    /// does; under the newest order of them, which ages the position.
    #[test]
    fn a_node_keeps_the_join_of_a_group_s_records_in_any_order(
        recs in prop::collection::vec(rec(), 1..6),
        order in any::<u64>(),
    ) {
        let mut idx: Vec<usize> = (0..recs.len()).collect();
        let mut o = order;
        for i in (1..idx.len()).rev() {
            idx.swap(i, (o % (i as u64 + 1)) as usize);
            o /= i as u64 + 1;
        }
        let mut m = Compact::default();
        for (lsn, &i) in idx.iter().enumerate() {
            apply_compacted(&mut m, &batch(&recs[i]), lsn as u64);
        }
        let (kept_order, _, kept) = m.get(&b"g\0s"[..]).unwrap();
        let want = (recs.iter())
            .map(|r| (r.0, cursor(r)))
            .reduce(join_positions)
            .unwrap();
        prop_assert_eq!(decode_position(kept).unwrap(), want);
        let newest = recs.iter().map(|r| (r.4, "n".to_string(), r.2, r.3)).max().unwrap();
        prop_assert_eq!(kept_order.clone(), newest);
    }

    /// Why: until 1.0 a node reads the position format of this release and the one before
    /// (both 1, since an earlier change); a record of format 0 (a bare cursor: a node or a client before
    /// rule A) is refused, naming its format, never read as generation 0 beside rule A's
    /// records; and so is any other format.
    #[test]
    fn a_position_of_format_1_reads_and_format_0_or_another_is_refused_naming_it(
        g in any::<u64>(), seqs in prop::collection::vec(0u64..1 << 40, 0..4),
    ) {
        let entries: Vec<(String, u64, u64)> =
            seqs.iter().enumerate().map(|(i, s)| (format!("w{i}"), 1, *s)).collect();
        let old = serde_json::to_vec(&entries).unwrap();
        let e = decode_position(&old).unwrap_err().to_string();
        prop_assert!(e.contains("format 0"), "{}", e);
        let new = encode_position(g, &entries);
        prop_assert_eq!(decode_position(&new).unwrap(), (g, entries));
        let other = serde_json::json!({"v": 2, "generation": g, "cursor": []});
        prop_assert!(decode_position(&serde_json::to_vec(&other).unwrap()).is_err());
    }
}

/// Why: a record that does not read (another format, a damaged payload a peer sent with a
/// good CRC) is no position: a node keeps the join of those that read, whichever comes
/// first, and with none that reads it answers none, never one it made up.
#[test]
fn a_record_that_does_not_read_is_left_out_of_the_join() {
    let good: Rec = (1, vec![(0, 4)], 1, 0, 0);
    let other =
        serde_json::to_vec(&serde_json::json!({"v": 2, "generation": 9, "cursor": []})).unwrap();
    let bad = |seq: u64| {
        let log = LogId {
            stream: POSITIONS.into(),
            writer: "n".into(),
            epoch: 1,
        };
        let b = Batch::encode_keyed_v2(&log, seq, &[(0, b"g\0s", &other[..])]).unwrap();
        Batch::parse(b).unwrap()
    };
    for good_first in [true, false] {
        let mut m = Compact::default();
        let (a, b) = if good_first {
            (batch(&good), bad(5))
        } else {
            (bad(5), batch(&good))
        };
        apply_compacted(&mut m, &a, 0);
        apply_compacted(&mut m, &b, 1);
        let (_, _, kept) = m.get(&b"g\0s"[..]).unwrap();
        assert_eq!(
            decode_position(kept).unwrap(),
            (1, cursor(&good)),
            "{good_first}"
        );
    }
    let mut m = Compact::default();
    apply_compacted(&mut m, &bad(5), 0);
    apply_compacted(&mut m, &bad(6), 1);
    let (_, _, kept) = m.get(&b"g\0s"[..]).unwrap();
    assert!(decode_position(kept).is_err());
}
