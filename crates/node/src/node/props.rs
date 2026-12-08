use super::*;

proptest::proptest! {
    /// Why: a token's prefix is its tenant's boundary (P1: `acme` reached `acme-corp/...`).
    /// A prefix reaches a stream as a reference spells it: the name starts with it, and
    /// the prefix ends in `/` or `.`, or the name ends there or goes on with one. A list
    /// a prefix reaches names only streams it reaches, whatever follows (a list of `acme`
    /// would name `acme-corp`). And a token and a key of the same prefix agree.
    #[test]
    fn a_prefix_reaches_a_stream_only_at_a_boundary(
        prefix in "[a/.-]{0,4}",
        stream in "[a/.-]{0,6}",
        more in "[a/.-]{0,3}",
        read in proptest::bool::ANY,
    ) {
        let sep = |c: Option<char>| matches!(c, Some('/' | '.'));
        let want = stream.starts_with(&prefix)
            && (prefix.is_empty()
                || sep(prefix.chars().last())
                || stream.len() == prefix.len()
                || sep(stream[prefix.len()..].chars().next()));
        proptest::prop_assert_eq!(reaches(&prefix, &stream, false), want);
        if reaches(&prefix, &stream, true) {
            let longer = stream.clone() + &more;
            proptest::prop_assert!(reaches(&prefix, &longer, false), "{}", longer);
        }
        let t = TokenConfig {
            token: "t".into(),
            prefixes: vec![prefix.clone()],
            read,
            write: true,
            append_bytes_per_s: None,
        };
        let key = Scope { prefix: prefix.clone(), read, write: true, class: Default::default() };
        for need in [Need::Read(&stream), Need::Write(&stream), Need::Reach(&stream), Need::List(&stream)] {
            proptest::prop_assert_eq!(t.allows(need), key_allows(&key, need));
        }
        let own = stream.starts_with("__") || stream.starts_with(crate::keys::LEDGER);
        proptest::prop_assert_eq!(t.reads(&stream), read && want && !own);
    }
}

/// Why: a prefix that ends in neither `/` nor `.` reached past its name (`acme` reached
/// `acme-corp/...`) and now stops at a boundary (P1): a config that has one is warned of
/// at the start, as what it reaches changed; one that ends in either, or reaches
/// everything (empty), is not.
#[test]
fn a_prefix_that_reaches_past_its_name_is_warned_of() {
    let t = |p: &str| TokenConfig {
        token: "t".into(),
        prefixes: vec![p.into()],
        read: true,
        write: true,
        append_bytes_per_s: None,
    };
    for p in ["acme", "acme/team", "a-"] {
        assert!(open_prefix(p), "{p}");
        let (mine, other) = (format!("{p}/s"), format!("{p}x/s"));
        assert!(
            t(p).reads(&mine) && !t(p).reads(&other),
            "what the warning says"
        );
    }
    for p in ["acme/", "acme.", ""] {
        assert!(!open_prefix(p), "{p}");
    }
    // (warned of at the start, as `NodeConfig::parse` and the gateway's doors do)
    warn_unbounded(&[t("acme"), t("acme/")]);
}

/// Why: a cursor reads a writer log only as far as it goes on without a gap, so a
/// log held at a gap for long is a writer whose later batches no reader gets (a writer that
/// left the gap, or a node whose repair does not come). `icecore_logs_held_at_gap` counts
/// the logs this node holds past a gap for at least `gap_held_ms`, and lets go of one once
/// its gap fills.
#[tokio::test]
async fn a_log_held_at_a_gap_for_long_is_counted_until_it_fills() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    // (a config that does not name it waits 5 minutes: repair fills a node's gaps first)
    let v = serde_json::to_value(&c).unwrap();
    let mut named = v.as_object().unwrap().clone();
    named.remove("gap_held_ms");
    let unnamed: NodeConfig = serde_json::from_value(named.into()).unwrap();
    assert_eq!((c.gap_held_ms, unnamed.gap_held_ms), (300_000, 300_000));
    c.gap_held_ms = 200;
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let held = |node: &Node| {
        let m = node.metrics();
        let line = m
            .lines()
            .find(|l| l.starts_with("icecore_logs_held_at_gap "));
        line.and_then(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
    };
    let batch = |seq: u64| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
    assert!(node.append(1, batch(1)).await.is_success());
    assert_eq!(held(&node), Some(0), "not yet for long");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(held(&node), Some(1), "held at the gap below seq 1");
    assert!(node.append(1, batch(0)).await.is_success());
    assert_eq!(held(&node), Some(0), "the gap filled");
}

use proptest::prelude::*;

proptest! {
    /// Why: a batch's identity is `(stream, writer, epoch, first_seq)` and its CRC
    /// (findings 10 and 11). A client's batch under the last epoch (`u64::MAX`)
    /// could never be deleted (a delete's floor is an epoch above the writer's), and one
    /// whose header names a CRC other than its own as its identity is taken by every node
    /// for a retry of that batch, or a conflict with it. A client's batch is refused for
    /// either, as for a block that does not decompress, with its identity; a peer's is
    /// not (it was checked where a client sent it), and a client's other batches pass.
    #[test]
    fn a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity(
        epoch in prop_oneof![Just(u64::MAX), Just(u64::MAX - 1), 0u64..1000],
        forged in proptest::option::of(1u64..),
        compressed: bool,
    ) {
        let log = LogId { stream: "s".into(), writer: "w".into(), epoch };
        let b = match compressed {
            true => Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]),
            false => Batch::encode_keyed(&log, 0, &[(1, &b"k"[..], &b"x"[..])]),
        }
        .unwrap();
        // its header's identity (after the magic, two names of one byte, epoch, sequence,
        // count) set, and its CRC made good again
        let b = match forged {
            None => b,
            Some(id) => {
                let mut f = b[..b.len() - 4].to_vec();
                f[30..38].copy_from_slice(&id.to_le_bytes());
                let crc = crc32c::crc32c(&f);
                f.extend_from_slice(&crc.to_le_bytes());
                Bytes::from(f)
            }
        };
        prop_assume!(forged != Some(batch_ident(&b)));
        let ident = Batch::parse(b.clone()).unwrap().ident();
        let refused = epoch == u64::MAX || forged.is_some();
        prop_assert_eq!(client_refuses(Ident::Client, &b).map(|r| r.0), refused.then_some(ident));
        prop_assert_eq!(client_refuses(Ident::Peer(1, 0), &b), None);
    }
}

/// Why: a client's compressed batch whose block does not decompress was acknowledged and
/// never read. `client_refuses` names it for a client, and only for a client: a
/// peer's was checked where a client sent it; a good batch, and bytes that are no batch
/// (refused where they are parsed), are not its.
#[test]
fn a_client_s_batch_that_does_not_decompress_is_unreadable() {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let good = Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]).unwrap();
    let body = &good[..good.len() - 4];
    let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
    let off = (8..body.len())
        .find(|&at| len(at) == body.len() - at)
        .unwrap();
    // (its block's bytes all 0xff: a literal run longer than the block, no decompression)
    let mut bad = body.to_vec();
    bad[off..].fill(0xff);
    let crc = crc32c::crc32c(&bad);
    bad.extend_from_slice(&crc.to_le_bytes());
    let bad = Bytes::from(bad);
    let ident = Batch::parse(bad.clone()).unwrap().ident();
    assert_eq!(
        client_refuses(Ident::Client, &bad).map(|r| r.0),
        Some(ident)
    );
    assert_eq!(client_refuses(Ident::Peer(1, 0), &bad), None);
    assert_eq!(client_refuses(Ident::Client, &good), None);
    assert_eq!(
        client_refuses(Ident::Client, &Bytes::from_static(b"no batch")),
        None
    );
}

/// Why: an operator who leaves a node's timings out gets a peer a second to answer, a
/// repair pass every second, 10 s for a drain (a supervisor's grace is longer), and
/// a native connection's bounds: 5 minutes for a client to take an answer (an SDK feed's
/// app may stop reading while it works on a batch), and 16,384 connections at once, the
/// gateway's.
#[test]
fn a_config_without_its_timings_waits_a_second_for_a_peer_and_between_repairs() {
    let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
    let mut v = serde_json::to_value(&c).unwrap();
    let fields = [
        "rpc_timeout_ms",
        "repair_interval_ms",
        "drain_timeout_ms",
        "write_timeout_ms",
        "max_conns",
    ];
    for field in fields {
        assert!(v.as_object_mut().unwrap().remove(field).is_some());
    }
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!((c.rpc_timeout_ms, c.repair_interval_ms), (1000, 1000));
    assert_eq!(c.drain_timeout_ms, 10_000);
    assert_eq!((c.write_timeout_ms, c.max_conns), (300_000, 16_384));
}

proptest! {
    /// A compacted-stream snapshot (read at every start) round-trips, and any bytes under a
    /// matching checksum decode or are refused, never a panic.
    #[test]
    fn snapshots_round_trip_and_damaged_ones_are_refused(
        m in prop::collection::btree_map(
            prop::collection::vec(any::<u8>(), 0..4),
            ((any::<u64>(), "[a-z0-9-]{0,6}", any::<u64>(), any::<u64>()), any::<u64>(),
             prop::collection::vec(any::<u8>(), 0..4)),
            0..4,
        ),
        at in any::<prop::sample::Index>(), v: u8, cut in any::<prop::sample::Index>(),
    ) {
        let m: Compacted = m.into_iter().map(|(k, (o, l, p))| (k, (o, l, Bytes::from(p)))).collect();
        let b = encode_snapshot(&m);
        prop_assert_eq!(decode_snapshot(&b).unwrap(), m);
        let mut body = b[..b.len() - 4].to_vec();
        let i = at.index(body.len());
        body[i] = v;
        body.truncate(cut.index(body.len() + 1));
        let c = crc32c::crc32c(&body);
        body.extend_from_slice(&c.to_le_bytes());
        let _ = decode_snapshot(&body);
    }

    /// Why: `Node::answer` counts ack outcomes on the hot path by inspecting the frame's
    /// status byte directly instead of decoding the full 10-byte `Ack`. It must agree with
    /// `parse_frame_ack(f).is_ok_and(|a| a.is_success())` for every kind and body.
    #[test]
    fn ack_frame_is_success_matches_parse_frame_ack(
        status in 0u8..8,
        copies: u8,
        nodes: u32,
        crc: u32,
        is_ack: bool,
        junk in prop::collection::vec(any::<u8>(), 0..16),
    ) {
        let kind = if is_ack { Kind::Ack } else { Kind::Push };
        let mut body = vec![status, copies];
        body.extend_from_slice(&nodes.to_le_bytes());
        body.extend_from_slice(&crc.to_le_bytes());
        let f = Frame::new(kind, 1, Bytes::from(body));
        prop_assert_eq!(
            ack_frame_is_success(&f),
            parse_frame_ack(&f).is_ok_and(|a| a.is_success())
        );
        let fj = Frame::new(kind, 1, Bytes::from(junk));
        prop_assert_eq!(
            ack_frame_is_success(&fj),
            parse_frame_ack(&fj).is_ok_and(|a| a.is_success())
        );
    }
}
