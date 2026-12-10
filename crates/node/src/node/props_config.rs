use super::*;

/// Why: `init` writes the config a node starts with, from outside the cgroup the node
/// will run in. The budgets the memory plan sizes were written as `init`'s plan (its
/// container's 13.6 GiB: a 1.7 GiB tail cache and requests in flight for a node limited
/// to 256 MiB, killed by the kernel); they are left out, for the node's own start to size.
#[test]
fn a_written_config_leaves_the_planned_budgets_to_the_node_s_start() {
    let mut c = NodeConfig::single(0, "a", "/d".into(), "t".into());
    c.segment_size = 1 << 20;
    let v = c.as_written();
    for k in PLANNED {
        assert!(v.get(k).is_none(), "{k}");
    }
    assert_eq!(v["segment_size"], 1 << 20);
    let back: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!(back.tail_cache_bytes, tail_cache_bytes());
    assert_eq!(back.inflight_bytes, inflight_bytes());
    assert_eq!(back.dedup_max_total_entries, dedup_max_total_entries());
}

/// Why: under a cgroup limit a budget the config leaves unset is a part of the limit (the
/// memory plan, docs/MEMORY.md), and the start says what they come to, warned of when the
/// config's budgets add up to more than the limit; without a limit, the fixed defaults.
#[test]
fn the_memory_plan_takes_its_parts_of_the_limit_and_says_when_they_pass_it() {
    let gib = 1u64 << 30;
    assert_eq!(plan_of(Some(gib), 16, 1 << 30), gib / 16);
    assert_eq!(plan_of(Some(gib), 16, 7), 7, "never past the fixed default");
    assert_eq!(plan_of(None, 16, 7), 7);
    assert_eq!((tenth_of(Some(gib)), tenth_of(None)), (gib / 10, 0));
    let mut c = NodeConfig::single(0, "a", "/d".into(), "t".into());
    c.memory_reserve_bytes = Some(gib / 10);
    c.dedup_window_ms = Some(1000);
    c.dedup_max_total_entries = (gib / 8 / DEDUP_ID_BYTES) as usize;
    (c.tail_cache_bytes, c.inflight_bytes) = ((gib / 16) as usize, (gib / 16) as usize);
    (c.hot_streams_bytes, c.summary_cache_bytes) = (256 << 20, 64 << 20);
    let (said, over) = c.plan_said(Some(gib));
    assert!(!over, "{said}");
    assert!(
        said.contains("limit 1024 MiB; tail cache 64, requests in flight 192"),
        "{said}"
    );
    assert!(
        said.contains("dedup ids 127, write gate reserve 102"),
        "{said}"
    );
    let (said, over) = c.plan_said(Some(gib / 2));
    assert!(over, "{said}");
    assert!(!c.plan_said(None).1);
    c.say_plan();
    c.say_plan_at(Some(gib / 2));
}

fn peer(id: u32) -> PeerConfig {
    PeerConfig {
        id,
        domain: format!("d{id}"),
        addr: format!("tcp://127.0.0.1:{}", 7000 + id).parse().unwrap(),
    }
}

/// Why: one ConfigMap serves a whole StatefulSet: each pod takes its id from its hostname's
/// ordinal, then its own entry of the peer list (its domain), and keeps the others as its
/// peers. A wrong ordinal or entry is a node that answers for another.
#[test]
fn a_member_takes_its_ordinal_and_its_own_entry_of_the_peer_list() {
    assert_eq!(ordinal("icecore-2").unwrap(), 2);
    assert_eq!(ordinal("icecore-node-12").unwrap(), 12);
    assert!(ordinal("icecore").is_err());
    assert!(ordinal("icecore-x").is_err());
    let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
    c.peers = (0..3).map(peer).collect();
    let m = c.clone().for_member(1).unwrap();
    assert_eq!((m.id, m.domain.as_str()), (1, "d1"));
    assert_eq!(m.peers.iter().map(|p| p.id).collect::<Vec<_>>(), [0, 2]);
    assert!(c.for_member(5).is_err(), "not in the list");
}

/// Why: the list places streams by the config's rules: its target copies, and the copies
/// of each stream or class that names them. A rule left out places a class on the wrong
/// number of nodes.
#[test]
fn the_rules_are_the_target_copies_and_each_class_s_own() {
    let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
    c.target_copies = 3;
    let two = StreamConfig {
        copies: Some(2),
        ..Default::default()
    };
    c.streams.insert("acme/*".into(), two);
    c.streams.insert("free".into(), StreamConfig::default());
    let r = c.rules();
    assert_eq!((r.scheme, r.target_copies), (PLACEMENT_SCHEME, 3));
    assert_eq!(r.copies, BTreeMap::from([("acme/*".to_string(), 2)]));
}

/// Why: a token with `read` alone reads its prefixes and writes nothing; one with both does
/// both, and neither reaches past its prefixes. Its rate is counted under its digest (sent
/// about the cluster in place of the token): the same for one token, another for another.
#[test]
fn a_token_reads_and_writes_as_it_says_and_is_counted_under_its_digest() {
    let token = |read, write| TokenConfig {
        token: "t".into(),
        prefixes: vec!["acme/".into()],
        read,
        write,
        append_bytes_per_s: None,
    };
    let (reader, writer) = (token(true, false), token(true, true));
    assert!(reader.reads("acme/s") && !reader.writes("acme/s"));
    assert!(writer.reads("acme/s") && writer.writes("acme/s"));
    assert!(!writer.reads("beta/s") && !writer.writes("beta/s"));
    let key = rate_key("secret");
    assert_eq!(key, rate_key("secret"));
    assert_ne!(key, rate_key("other"));
    assert!(!key.contains("secret"), "{key}");
    let hex = key.strip_prefix("token/").unwrap();
    assert!(
        hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        "{key}"
    );
}

/// Why: a position a scoped token or a key commits names writer logs; one that names a log
/// the stream does not have on its nodes, or any log of a stream with none, is refused, not
/// stored as a reader's place in another stream's logs.
#[test]
fn a_position_names_only_writer_logs_the_stream_has() {
    let has = HashSet::from([("w".to_string(), 1)]);
    let at = |w: &str, e| vec![(w.to_string(), e, 5)];
    assert!(names_its_writers("s", &at("w", 1), &has).is_ok());
    assert!(names_its_writers("s", &at("w", 2), &has).is_err());
    assert!(names_its_writers("s", &[], &HashSet::new()).is_err());
}

/// Why: a timed read of a tier stream once it left the disk comes from the object
/// store, whose batches carry no time a reader is given: each batch's is 0 (none known; a
/// reader goes by the node's), beside the batches as a plain read gives them; and so from a
/// node that held none of the stream and finds it in the store (`Uploader::adopted`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timed_read_of_a_tier_stream_from_the_store_says_no_time_for_its_batches() {
    let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let age = 60_000;
    let config = |data: &std::path::Path| {
        let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
        let o = serde_json::json!({ "url": format!("file://{}", store.path().display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
        let class = StreamConfig {
            retention_ms: Some(age),
            tier: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        c
    };
    let node = Node::open(config(d.path())).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut want = vec![];
    for seq in 0..3u64 {
        let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
        assert!(node.append(1, b.clone()).await.is_success());
        want.extend_from_slice(&(b.len() as u32).to_le_bytes());
        want.extend_from_slice(&b);
    }
    node.upload_pass().await.unwrap();
    (node.apply_retention_at(crate::store::now_ms() + 2 * age))
        .await
        .unwrap();
    assert!(node.store.trimmed(&log, 2), "off the disk");
    let read = |node: Arc<Node>, times| async move {
        let c = Control::ReadCursor {
            stream: "s".into(),
            cursor: Default::default(),
            max_bytes: 1 << 20,
            times,
        };
        let body = Bytes::from(serde_json::to_vec(&c).unwrap());
        let f = node.handle(Frame::new(Kind::Control, 1, body), Ident::Client);
        f.await.unwrap()
    };
    let f = read(node.clone(), true).await;
    assert_eq!(f.kind, Kind::TimedBatches);
    assert_eq!(
        decode_timed_batches(f.body).unwrap(),
        (vec![0; 3], want.clone().into())
    );
    let plain = read(node.clone(), false).await;
    assert_eq!((plain.kind, &plain.body[..]), (Kind::Batches, &want[..]));
    drop(node);
    // (a node that held none of it: the store's, found by the read)
    let other = tempfile::tempdir().unwrap();
    let node = Node::open(config(other.path())).await.unwrap();
    let f = read(node, true).await;
    assert_eq!(
        decode_timed_batches(f.body).unwrap(),
        (vec![0; 3], want.into())
    );
}

/// Why: a tier class's events leave the node once the object store holds them, so nothing
/// else may drop them first: it takes an age limit and the node's object store, and
/// neither a byte limit nor compaction (each drops what the store does not hold yet), nor
/// the node's own age limit. A class that is not tiered is held to none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_class_takes_an_age_limit_and_a_store_and_nothing_that_drops_first() {
    let d = tempfile::tempdir().unwrap();
    let tier = StreamConfig {
        retention_ms: Some(60_000),
        tier: true,
        ..Default::default()
    };
    let o = format!("file://{}", d.path().join("store").display());
    let object_store: crate::tier::ObjectStoreConfig =
        serde_json::from_value(serde_json::json!({ "url": o })).unwrap();
    let config = |class: StreamConfig, store: bool| {
        let mut c = NodeConfig::single(0, "a", d.path().join("n"), "tok".into());
        // (a stream named, not a class: a compacted class is refused for that alone)
        c.streams.insert("s".into(), class);
        c.object_store = store.then(|| object_store.clone());
        c
    };
    let open =
        |c: NodeConfig| async move { Node::open(c).await.map(drop).map_err(|e| format!("{e:#}")) };
    let opens = |class: StreamConfig, store: bool| open(config(class, store));
    assert_eq!(opens(tier.clone(), true).await, Ok(()));
    // (nor with the node's own age limit, which drops what the store does not hold yet)
    let mut c = config(tier.clone(), true);
    c.retention_ms = Some(60_000);
    let e = open(c).await.unwrap_err();
    assert!(
        e.contains("object_store and the node's retention_ms"),
        "{e}"
    );
    // (a class that is not tiered, with none of it)
    assert_eq!(opens(StreamConfig::default(), false).await, Ok(()));
    let refused = [
        (
            StreamConfig {
                retention_ms: None,
                ..tier.clone()
            },
            true,
        ),
        (
            StreamConfig {
                retention_bytes: Some(1 << 20),
                ..tier.clone()
            },
            true,
        ),
        (
            StreamConfig {
                compacted: true,
                ..tier.clone()
            },
            true,
        ),
        (tier.clone(), false),
    ];
    for (class, store) in refused {
        let e = opens(class.clone(), store).await.unwrap_err();
        assert!(
            e.contains("tier: that takes retention_ms and the node's object_store"),
            "{class:?} {store}: {e}"
        );
    }
    // (how long the store keeps a stream it does not tier says nothing: refused, not
    // taken as said)
    let kept = StreamConfig {
        retention_ms: Some(60_000),
        remote_retention_ms: Some(60_000),
        ..Default::default()
    };
    let e = opens(kept, true).await.unwrap_err();
    assert!(e.contains("remote_retention_ms takes tier"), "{e}");
}

/// Why (O3, U6): the PCPK packs store is gone. A config written for it (`packs`, or a
/// class that says `pack`) would start a node that keeps none of it, its classes held on
/// disk or dropped by age with no store: it is refused, naming what to change, never read
/// as a config without it. What asks for nothing (`null`, `pack: false`, as the release
/// before's `init` writes every field) is no store: read as absent, or a rolling upgrade
/// stops at its first node (upgrade.feature).
#[test]
fn a_config_that_still_names_the_packs_store_is_refused_by_name() {
    let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
        "token": "t", "listen_tcp": null, "peers": []});
    let mut packs = v.clone();
    packs["packs"] = serde_json::json!({ "url": "file:///p" });
    let mut pack = v.clone();
    pack["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": true } });
    let mut none = v.clone();
    none["packs"] = serde_json::Value::Null;
    none["archive"] = serde_json::Value::Null;
    none["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": false } });
    for enterprise in [false, true] {
        for ok in [&v, &none] {
            let c = NodeConfig::parse(&serde_json::to_vec(ok).unwrap(), enterprise);
            assert!(c.unwrap().object_store.is_none());
        }
        for (c, name) in [(&packs, "packs"), (&pack, "streams.s/*.pack")] {
            let e = NodeConfig::parse(&serde_json::to_vec(c).unwrap(), enterprise);
            let e = format!("{:#}", e.unwrap_err());
            assert!(e.contains(name) && e.contains("object_store"), "{e}");
        }
    }
}

proptest::proptest! {
    /// Why (U5, N-1): `archive` merged into `object_store`, and a rolling upgrade restarts
    /// nodes on the config the release before ran. For one release an `archive` section is
    /// read as the `object_store` it now is, field for field (its `pack` dropped: the store
    /// always packs), so the node archives what it did; the next release refuses it. Both
    /// named at once are two stores for one: refused by name, never one of them dropped. A
    /// Community node refuses what a cluster adds under the old name as under the new.
    #[test]
    fn an_archive_of_the_release_before_is_read_as_its_object_store(
        takeover in proptest::option::of(1u64..100_000),
        dests in proptest::collection::btree_map("[a-z0-9-]{1,8}", "[a-z]{1,6}", 0..3),
        timeout in proptest::option::of(1u64..100_000),
        interval in proptest::option::of(1u64..100_000),
        live in proptest::option::of(0u8..=100),
        pack in proptest::option::of(proptest::bool::ANY),
        opts in proptest::collection::btree_map("[a-z_]{1,8}", "[a-z]{1,6}", 0..3),
    ) {
        let mut a = serde_json::json!({ "url": "file:///s", "options": opts });
        for (k, x) in [("takeover_ms", takeover), ("timeout_ms", timeout),
            ("interval_ms", interval), ("pack_live_percent", live.map(u64::from))] {
            if let Some(x) = x {
                a[k] = x.into();
            }
        }
        for (name, dir) in &dests {
            a["destinations"][name] = serde_json::json!({ "url": format!("file:///{dir}") });
        }
        let mut store = a.clone();
        if let Some(p) = pack {
            a["pack"] = p.into();
        }
        let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/nonexistent/x",
            "token": "t", "listen_tcp": null, "peers": []});
        let (mut old, mut new, mut both) = (v.clone(), v.clone(), v);
        old["archive"] = a.clone();
        new["object_store"] = store.clone();
        both["archive"] = a;
        both["object_store"] = store.take();
        let parse = |c: &serde_json::Value, e| NodeConfig::parse(&serde_json::to_vec(c).unwrap(), e);
        for enterprise in [false, true] {
            let (old, new) = (parse(&old, enterprise).unwrap(), parse(&new, enterprise).unwrap());
            proptest::prop_assert!(old.object_store.is_some());
            proptest::prop_assert_eq!(&old.object_store, &new.object_store);
            let (o, n) = (edition(&old, enterprise), edition(&new, enterprise));
            proptest::prop_assert_eq!(o.is_ok(), enterprise || (takeover.is_none() && dests.is_empty()));
            proptest::prop_assert_eq!(o.map_err(|e| e.to_string()), n.map_err(|e| e.to_string()));
            let e = format!("{:#}", parse(&both, enterprise).unwrap_err());
            proptest::prop_assert!(e.contains("archive") && e.contains("object_store"), "{}", e);
        }
    }
}

/// Why: the entitlement file is read again every `reload_ms`; a config that leaves it out
/// reads it every minute, not in a loop, and not never. A tenant's audit stream is
/// `<tenant>/_audit`, and is the one `is_audit` knows.
#[test]
fn the_defaults_an_operator_leaves_out_and_the_audit_stream_s_name() {
    let e: EntitlementConfig = serde_json::from_str(r#"{"path": "/e"}"#).unwrap();
    assert_eq!(e.reload_ms, 60_000);
    let audit = crate::keys::audit_stream("acme");
    assert_eq!(audit, "acme/_audit");
    assert!(crate::keys::is_audit(audit.as_bytes()));
}

/// Why: one WAL holds every partition of a node, so Redpanda's per-partition 256 KiB of
/// unsynced bytes made a write-caching node fsync every 256 KiB, inline past twice that on
/// the runtime thread: the benchmark's saturation went from 512k to 746k records/s at 16 MiB
/// (the design notes). A config that does not name `flush_bytes` holds 8 MiB.
#[test]
fn a_config_that_does_not_name_flush_bytes_holds_8_mib_unsynced() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[],"flush_delay_ms":100}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    assert_eq!(c.storage().flush_bytes, 8 << 20);
}
