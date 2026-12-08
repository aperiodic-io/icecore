use super::*;
use crate::proto::{batch_ident, encode_log_key};
use icecore_storage::record::Meta;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    /// a batch logged this many ms after the last
    Append(u64),
    Absorb,
    /// one hold of the lock of an absorb under way: at most this many batches leave RAM
    AbsorbSome(usize),
    /// a checkpoint, then every stream that can leaves RAM
    Doze,
    /// forget what is older than this, at a time this long after the newest batch's
    Age(u64, u64),
    /// forget the oldest while the stream holds more than this many batches' bytes
    Bytes(u64),
    /// the cleaner copies the oldest batch of the oldest sealed segment forward; `true`:
    /// a read's trim forgets the whole stream while the copy is being written
    Copy(bool),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            6 => (0u64..30).prop_map(Op::Append),
            2 => Just(Op::Absorb),
            3 => (1usize..4).prop_map(Op::AbsorbSome),
            2 => Just(Op::Doze),
            3 => (0u64..120, 0u64..60).prop_map(|(a, n)| Op::Age(a, n)),
            2 => (0u64..12).prop_map(Op::Bytes),
            3 => any::<bool>().prop_map(Op::Copy),
        ],
        1..40,
    )
}

/// Why: a read asks for a trim before it is served, so a trim must forget exactly what the
/// limits say (never a batch within them, always every batch past them, wherever it is: in
/// RAM, in a sealed segment, out of RAM, copied forward with its old time), and must know
/// when nothing is due without reading an index again: asked twice, the second answer is
/// none and costs no index read. And a batch a trim forgets while the cleaner writes its
/// copy is not served from the copy, and holds no reader up.
fn run(ops: Vec<Op>) -> Result<(), TestCaseError> {
    let dir = tempfile::tempdir().unwrap();
    let mut c = icecore_storage::Config::new(dir.path().join("log"));
    (c.segment_size, c.spares) = (4096 + 400, 0);
    let mut log = icecore_storage::Log::open(c).unwrap();
    let db = Db::open(&dir.path().join("streams.redb"), 1 << 20).unwrap();
    let s = Store::open(log.reader(), db).unwrap();
    let id = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // the reference: (append time, sequence) retained, oldest first
    let mut held: std::collections::VecDeque<(u64, u64)> = Default::default();
    let (mut time, mut seq, mut size) = (1_000u64, 0u64, 0u64);
    let reads = |s: &Store| s.inner.lock().reads.get();
    for op in ops {
        let trim = match op {
            Op::Append(dt) => {
                time += dt;
                let b = Batch::parse(Batch::encode(&id, seq, &[(seq, &[7u8; 30][..])]).unwrap())
                    .unwrap();
                size = b.bytes.len() as u64;
                prop_assert!(matches!(s.reserve(&b), Reserve::New));
                let m = Meta {
                    key: encode_log_key(&id),
                    first_seq: seq,
                    count: 1,
                    tag: batch_ident(&b.bytes),
                    time_ms: time,
                    accept_ms: time,
                };
                let lsn = log.append(&[(m, &b.bytes[..])]).unwrap();
                s.mark_durable(&b, lsn);
                held.push_back((time, seq));
                seq += 1;
                None
            }
            Op::Absorb => {
                s.absorb();
                None
            }
            Op::AbsorbSome(n) => {
                s.absorb_some(n);
                None
            }
            Op::Doze => {
                s.absorb();
                s.checkpoint().unwrap();
                s.evict(
                    Dormancy {
                        idle_ms: 0,
                        budget: 0,
                    },
                    0,
                );
                None
            }
            Op::Copy(raced) => {
                s.absorb();
                let sealed = log.segments().0;
                let kept: Vec<Kept> = (sealed.iter().filter(|g| g.end <= s.absorbed_end()))
                    .flat_map(|g| s.retained(&[g.base], &["s"], 0).into_values().flatten())
                    .take(1)
                    .collect();
                for k in kept {
                    let r = log.reader().read(k.lsn).unwrap().unwrap();
                    prop_assert!(s.retains(k.lsn, &r.meta));
                    let lsn = log.append(&[(r.meta.clone(), &r.payload[..])]).unwrap();
                    if raced {
                        prop_assert_eq!(s.trim_stream("s", Some(0), None, 0), held.len());
                        held.clear();
                    }
                    s.moved([(k.lsn, lsn, &r.meta, r.payload.len() as u32)]);
                }
                None
            }
            Op::Age(max, later) => Some((None, Some(max), time + later)),
            Op::Bytes(n) => Some((Some(n * size), None, 0)),
        };
        if let Some((bytes, age, now)) = trim {
            let mut gone = 0;
            while let Some(&(t, _)) = held.front() {
                let over = bytes.is_some_and(|m| held.len() as u64 * size > m)
                    || age.is_some_and(|a| now.saturating_sub(t) > a);
                if !over {
                    break;
                }
                held.pop_front();
                gone += 1;
            }
            prop_assert_eq!(
                s.trim_stream("s", bytes, age, now),
                gone,
                "{:?} {:?} at {}",
                bytes,
                age,
                now
            );
            let r = reads(&s);
            prop_assert_eq!(s.trim_stream("s", bytes, age, now), 0, "asked again");
            prop_assert_eq!(reads(&s), r, "asked again: no index read");
        }
        let mut served: Vec<u64> = (s.tail(0, Some("s"), 1 << 20).unwrap().0.iter())
            .map(|b| b.id.first_seq)
            .collect();
        served.sort_unstable();
        prop_assert_eq!(&served, &held.iter().map(|x| x.1).collect::<Vec<_>>());
        prop_assert_eq!(s.stream_bytes("s"), held.len() as u64 * size);
        // a reader wherever it stands, behind the trim too (a position committed before
        // retention passed it), reads what is retained from there on
        for from in [0, seq / 2] {
            let (mut c, mut got) = (Cursor::from([(id.clone(), from)]), vec![]);
            loop {
                let (bs, next) = s.read_cursor("s", &c, 1 << 20).unwrap();
                if bs.is_empty() {
                    break;
                }
                got.extend(
                    bs.into_iter()
                        .map(|b| Batch::parse(b).unwrap().id.first_seq),
                );
                c = next;
            }
            let want: Vec<u64> = served.iter().copied().filter(|&x| x >= from).collect();
            prop_assert_eq!(got, want, "a reader from {}", from);
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn a_trim_forgets_exactly_what_its_limits_say_and_asked_again_reads_nothing(ops in ops()) {
        run(ops)?;
    }
}

/// The paths the model reaches only now and then, each time.
#[test]
fn a_trim_races_the_cleaner_and_stops_inside_a_segment() {
    use Op::*;
    let filled = || (0..10).map(|_| Append(10));
    // a batch forgotten while its copy is written, then more appended and read
    run(filled()
        .chain([Copy(true), Append(1), Append(1), Absorb, Bytes(1)])
        .collect())
    .unwrap();
    // a copy forward, then age limits that stop inside a sealed segment, asked again
    run(filled()
        .chain([
            Copy(false),
            Age(75, 0),
            Age(75, 0),
            Doze,
            Age(30, 0),
            Bytes(2),
        ])
        .collect())
    .unwrap();
}
