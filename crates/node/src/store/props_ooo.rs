//! A writer log's out-of-order flag (`Log::ooo`) against a reference.

use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

fn batch(seq: u64) -> Batch {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::parse(Batch::encode(&log, seq, &[(1, &[seq as u8; 600][..])]).unwrap()).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Why: the flag sends every seek by time of the stream to its end (`Store::cursor_at`), so
    /// it must be up exactly when a durable batch is later in the node's log than one after it
    /// in sequence: not for the order batches were marked durable in (group commit marks them as
    /// their tasks wake), and never down when they are out of order, absorbed ones included.
    #[test]
    fn a_log_is_out_of_order_exactly_when_a_batch_is_later_in_the_log_than_one_after_it(
        logged in Just((0..8u64).collect::<Vec<_>>()).prop_shuffle(),
        marked in Just((0..8usize).collect::<Vec<_>>()).prop_shuffle(),
        absorb_after in 0..9usize,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut c = icecore_storage::Config::new(dir.path());
        c.segment_size = 4096 + 2048; // (a few batches a segment: absorbed ones too)
        let mut log = icecore_storage::Log::open(c).unwrap();
        let s = Store::load(log.reader()).unwrap();
        let mut lsns = vec![];
        for &seq in &logged {
            let b = batch(seq);
            prop_assert!(matches!(s.reserve(&b), Reserve::New));
            let m = Meta {
                key: encode_log_key(&b.id.log),
                first_seq: seq,
                count: 1,
                tag: batch_ident(&b.bytes),
                time_ms: 1,
                accept_ms: 1,
            };
            lsns.push((b.clone(), log.append(&[(m, &b.bytes[..])]).unwrap()));
        }
        let mut durable: Vec<(u64, Lsn)> = vec![];
        for (k, &i) in marked.iter().enumerate() {
            if k == absorb_after {
                s.absorb();
            }
            let (b, lsn) = &lsns[i];
            s.mark_durable(b, *lsn);
            durable.push((b.id.first_seq, *lsn));
            let want = durable.iter().any(|&(si, li)| durable.iter().any(|&(sj, lj)| si < sj && li > lj));
            let got = {
                let g = s.inner.lock();
                let ix = g.ix[&b.id.log];
                g.logs.0[&ix].ooo
            };
            prop_assert_eq!(got, want, "durable (seq, lsn) {:?}", durable);
        }
    }
}
