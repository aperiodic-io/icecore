use super::model_release::write;
use super::*;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// a batch of this writer on the dropped stream (false) or the kept one
    Append(usize, bool),
    /// the writer starts again: a new epoch, so new writer logs
    Restart(usize),
    /// a batch is logged and not marked durable yet; then it is
    Hold,
    Release,
    Absorb,
    /// the cleaner copies forward what the kept stream retains in the oldest sealed
    /// segments (at most this many); `true`: the log then drops them
    Clean(usize, bool),
    /// the kept stream forgets its oldest batches past this many
    Trim(usize),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            12 => (0usize..2, any::<bool>()).prop_map(|(w, k)| Op::Append(w, k)),
            2 => (0usize..2).prop_map(Op::Restart),
            1 => Just(Op::Hold),
            2 => Just(Op::Release),
            2 => Just(Op::Absorb),
            4 => (1usize..3, any::<bool>()).prop_map(|(n, d)| Op::Clean(n, d)),
            2 => (0usize..12).prop_map(Op::Trim),
        ],
        1..80,
    )
}

const STREAMS: [&str; 2] = ["d", "k"];

/// A retained batch: its stream, log and append time.
type Held = (usize, LogId, u64);

fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (4096 + 400, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let s = Store::load(log.reader()).unwrap();
    // the reference: the retained batches by LSN, every record the log still has, the
    // logs ever seen, and the LSNs never served again
    let mut held: BTreeMap<Lsn, Held> = BTreeMap::new();
    let mut recs: Vec<(Lsn, usize, LogId)> = vec![];
    let mut seen: BTreeSet<LogId> = BTreeSet::new();
    let mut gone: BTreeSet<Lsn> = BTreeSet::new();
    // (a batch logged and not yet durable, and what was copied and what forgotten past it:
    // a copy forgotten there is one of each)
    let mut late: Option<(Batch, Lsn, u64)> = None;
    let (mut copied, mut stepped): (BTreeSet<Lsn>, BTreeSet<Lsn>) = Default::default();
    let (mut epochs, mut seqs) = ([1u64; 2], HashMap::<LogId, u64>::new());
    let mut size = 0;
    let mut batch = |w: usize, k: bool, epochs: &[u64; 2]| {
        let id = LogId {
            stream: STREAMS[k as usize].into(),
            writer: format!("w{w}"),
            epoch: epochs[w],
        };
        let seq = seqs.entry(id.clone()).or_default();
        *seq += 1;
        let at = *seq - 1;
        Batch::parse(Batch::encode(&id, at, &[(at, &[7u8; 30][..])]).unwrap()).unwrap()
    };
    for op in ops {
        match op {
            Op::Append(w, k) => {
                let b = batch(w, k, &epochs);
                size = b.bytes.len();
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                let (lsn, m) = write(&mut log, &b);
                s.mark_durable(&b, lsn);
                held.insert(lsn, (k as usize, b.id.log.clone(), m.time_ms));
                recs.push((lsn, k as usize, b.id.log.clone()));
                seen.insert(b.id.log.clone());
            }
            Op::Restart(w) => epochs[w] += 1,
            Op::Hold if late.is_none() => {
                let b = batch(0, false, &epochs);
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                let (lsn, m) = write(&mut log, &b);
                recs.push((lsn, 0, b.id.log.clone()));
                seen.insert(b.id.log.clone());
                late = Some((b, lsn, m.time_ms));
            }
            Op::Hold => {}
            Op::Release => {
                if let Some((b, lsn, time)) = late.take() {
                    s.mark_durable(&b, lsn);
                    held.insert(lsn, (0, b.id.log.clone(), time));
                    copied.clear();
                    stepped.clear();
                }
            }
            Op::Absorb => s.absorb(),
            Op::Clean(n, drop) => {
                s.absorb();
                let sealed = log.segments().0;
                let n = (sealed.iter().take(n))
                    .take_while(|g| g.end <= s.absorbed_end())
                    .count();
                let Some(end) = sealed[..n].last().map(|g| g.end) else {
                    continue;
                };
                let bases: Vec<Lsn> = sealed[..n].iter().map(|g| g.base).collect();
                let mut all: Vec<Kept> = (s.retained(&bases, &["k"], 0).into_values())
                    .flatten()
                    .collect();
                all.sort_unstable_by_key(|k| (k.time, k.lsn));
                for k in all {
                    let r = log.reader().read(k.lsn).unwrap().unwrap();
                    let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                    s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                    let h = held.remove(&k.lsn).expect("retained");
                    recs.push((lsn, h.0, h.1.clone()));
                    held.insert(lsn, h);
                    gone.insert(k.lsn);
                    if late.is_some() {
                        copied.insert(lsn);
                    }
                }
                if drop {
                    s.vacate(&bases).unwrap();
                    let floor = log.drop_until(end).unwrap();
                    s.trim(floor);
                    prop_assert!(held.range(..floor).all(|(_, h)| h.0 == 0), "a kept batch");
                    held = held.split_off(&floor);
                    gone = gone.split_off(&floor);
                    recs.retain(|r| r.0 >= floor);
                }
            }
            Op::Trim(n) => {
                let mut kept: Vec<(u64, Lsn)> = (held.iter().filter(|(_, h)| h.0 == 1))
                    .map(|(&lsn, h)| (h.2, lsn))
                    .collect();
                kept.sort_unstable();
                let over = kept.len().saturating_sub(n);
                prop_assert_eq!(s.trim_stream("k", Some((n * size) as u64), None, 0), over);
                for (_, lsn) in kept.into_iter().take(over) {
                    held.remove(&lsn);
                    // forgotten in RAM past a batch not yet durable: stepped over later
                    if late.as_ref().is_some_and(|l| lsn > l.1) {
                        stepped.insert(lsn);
                    }
                }
            }
        }
        let (st, absorbed, sealed) = (s.index_stats(), s.absorbed_end(), log.reader().sealed());
        let base = |lsn: Lsn| {
            sealed
                .iter()
                .find(|g| (g.0..g.1).contains(&lsn))
                .map(|g| g.0)
        };
        prop_assert_eq!(st.logs, seen.len() as u64, "every log ever seen");
        // a log that holds nothing in a sealed segment keeps no room for ranges
        let roomy = |l: &Log| l.cold.is_empty() && l.cold.capacity() > 0;
        let room: Vec<LogId> = (s.inner.lock().logs.values().filter(|l| roomy(l)))
            .map(|l| l.id.clone())
            .collect();
        prop_assert!(room.is_empty(), "room for ranges kept by {:?}", room);
        prop_assert_eq!(st.batches, held.range(absorbed..).count() as u64, "in RAM");
        prop_assert_eq!(st.pending, late.is_some() as u64);
        let dead = gone.len() + copied.len() + stepped.len();
        prop_assert_eq!(st.dead, dead as u64, "never served again");
        // per absorbed segment: an entry where a batch is retained, none where the log has
        // no record of the log (or stream) any more
        let cold = held.range(..absorbed);
        let logs: BTreeSet<_> = cold.clone().map(|(&l, h)| (&h.1, base(l))).collect();
        let streams: BTreeSet<_> = cold.map(|(&l, h)| (h.0, base(l))).collect();
        let old = || recs.iter().filter(|r| r.0 < absorbed);
        let most_logs: BTreeSet<_> = old().map(|r| (&r.2, base(r.0))).collect();
        let most_streams: BTreeSet<_> = old().map(|r| (r.1, base(r.0))).collect();
        let within = |n: u64, least: usize, most: usize| (least as u64..=most as u64).contains(&n);
        prop_assert!(
            within(st.log_segments, logs.len(), most_logs.len()),
            "{} ranges of logs, for {} to {}",
            st.log_segments,
            logs.len(),
            most_logs.len()
        );
        prop_assert!(
            within(st.stream_segments, streams.len(), most_streams.len()),
            "{} totals of streams, for {} to {}",
            st.stream_segments,
            streams.len(),
            most_streams.len()
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn the_index_counts_what_is_retained_and_every_log_ever_seen(ops in ops()) {
        run(ops)?;
    }
}

/// The paths the model reaches only now and then, each time: many passes of a full log
/// with writers replaced, and copies and trims past a batch not yet durable.
#[test]
fn a_capped_log_under_writer_churn_and_a_late_batch() {
    use Op::*;
    let pass = |w: usize| {
        (0..40)
            .map(move |i| Append((w + i) % 2, i % 4 == 0))
            .chain([Clean(20, true), Restart(w % 2), Trim(6)])
    };
    run((0..12).flat_map(pass).collect()).unwrap();
    let fill = || (0..30).map(|i| Append(i % 2, i % 2 == 0));
    run(fill()
        .chain([Hold, Append(0, true), Append(1, true), Clean(1, false)])
        .chain([Trim(3), Release, Clean(2, true), Trim(0)])
        .collect())
    .unwrap();
}
