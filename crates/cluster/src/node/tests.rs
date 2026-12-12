#[cfg(test)]
use super::*;
// (what the cluster's tests use beside the cluster's own)
use {crate::store::encode_floor, std::path::PathBuf, tokio::sync::mpsc};

/// The local node's test entry points, on a node of a cluster.
#[cfg(test)]
impl Node {
    async fn handle(&self, f: Frame, ident: Ident) -> Result<Frame> {
        self.local.handle(f, ident).await
    }

    async fn push_loop(self: Arc<Self>, req: Frame, ident: Ident, tx: impl Into<Out>) {
        self.local.clone().push_loop(req, ident, tx).await
    }

    async fn control(&self, c: Control, ident: Ident) -> Result<ControlResp> {
        self.local.control(c, ident).await
    }
}

/// `gains_none` against the placement itself: lists of nodes in random failure domains, a
/// node of them, and streams of every class.
#[cfg(test)]
mod props_lists {
    use super::*;
    use proptest::prelude::*;

    fn members() -> impl Strategy<Value = Vec<Member>> {
        proptest::collection::btree_map(0u32..10, 0u8..4, 1..8).prop_map(|m| {
            let member = |(id, d)| Member {
                id,
                domain: format!("d{d}"),
                addr: format!("tcp://h{id}:1"),
            };
            m.into_iter().map(member).collect()
        })
    }

    fn rules() -> impl Strategy<Value = Rules> {
        (1u8..5, proptest::option::of(1u8..5)).prop_map(|(target, class)| Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: target,
            copies: class
                .map(|c| ("scratch/*".to_string(), c))
                .into_iter()
                .collect(),
        })
    }

    fn holds(id: u32, stream: &str, nodes: &[Member], rules: &Rules) -> bool {
        let list: Vec<(u32, &str)> = nodes.iter().map(|n| (n.id, n.domain.as_str())).collect();
        let copies = class_of(&rules.copies, stream).map_or(rules.target_copies, |c| *c.1);
        crate::placement::nodes_of(stream, &list, copies as usize).contains(&id)
    }

    proptest! {
        /// Why (Placement rule `config_agree`): a node on its config's list says nothing more
        /// only when none of the lists it heard is another, and more than half the nodes,
        /// itself among them, go by its own; half is not enough (the mutants of an earlier change found
        /// `config_agrees`' count run by no test).
        #[test]
        fn a_config_list_agrees_only_with_none_other_and_a_strict_majority(
            same in proptest::collection::vec(any::<bool>(), 0..8),
            extra in 0usize..4,
        ) {
            let (mine, other) = ((0, 1), (0, 2));
            let heard: Vec<_> = same.iter().map(|&s| if s { mine } else { other }).collect();
            let nodes = 1 + heard.len() + extra;
            let agreeing = 1 + same.iter().filter(|&&s| s).count();
            let want = same.iter().all(|&s| s) && agreeing > nodes / 2;
            prop_assert_eq!(list_agrees(mine, &heard, nodes), want);
        }
    }

    proptest! {
        /// Why: a node that adopts a list follows every peer's log again from its start, to
        /// find what the list gave it: the whole log of every peer, on every node, for every
        /// change. A node skips that when the list can have given it nothing. If that
        /// judgement is ever wrong the node holds a stream it never fetched, so it is checked
        /// against the placement: whenever it says "nothing", no stream is the node's under
        /// the new list that was not its own under the old. And it must say so for the case
        /// it is for: nodes added to a list that places streams the same way.
        #[test]
        fn a_node_told_a_list_gives_it_nothing_holds_no_stream_it_did_not(
            old in members(), new in members(), added in members(), by in rules(), other in rules(),
            me in 0u32..10, same: bool, grow: bool,
        ) {
            // a list that grew from the old one (nodes of new ids added), or any other list
            let grown: Vec<Member> = (old.iter().cloned())
                .chain(added.into_iter().filter(|a| old.iter().all(|o| o.id != a.id)))
                .collect();
            let new = if grow { grown } else { new };
            let other = if same { by.clone() } else { other };
            let none = gains_none(me, (&old, &by), (&new, &other));
            let member = old.iter().any(|n| n.id == me);
            if grow && same && member {
                prop_assert!(none, "nodes added, placed alike: {old:?} -> {new:?}");
            }
            if !new.iter().any(|n| n.id == me) {
                prop_assert!(none, "a node the list leaves out holds no stream");
            }
            for s in 0..40 {
                for stream in [format!("session-{s}"), format!("scratch/{s}")] {
                    let gained = holds(me, &stream, &new, &other) && !holds(me, &stream, &old, &by);
                    prop_assert!(!(none && gained), "{stream}: {old:?} {by:?} -> {new:?} {other:?}");
                }
            }
        }

        /// Why: `Members::all_hold` skips per-stream rendezvous hashing in `holds` and `holders`.
        /// If it ever returns true when some stream is not held by every member, a node would
        /// store or replicate streams it should not; if it always returned false, the fast path
        /// would be dead.
        #[test]
        fn all_hold_agrees_with_placement(
            nodes in members(),
            by in rules(),
            me in 0u32..10,
        ) {
            let member = nodes.iter().any(|n| n.id == me);
            let fast = all_hold(member, &nodes, &by);
            let distinct_domains: std::collections::HashSet<&str> =
                nodes.iter().map(|n| n.domain.as_str()).collect();
            let min_copies = by
                .copies
                .values()
                .copied()
                .fold(by.target_copies, u8::min) as usize;
            let expected = member && distinct_domains.len() == nodes.len() && min_copies >= nodes.len();
            prop_assert_eq!(fast, expected);
            if fast {
                let list: Vec<(u32, &str)> =
                    nodes.iter().map(|n| (n.id, n.domain.as_str())).collect();
                let mut want_ids: Vec<u32> = nodes.iter().map(|n| n.id).collect();
                want_ids.sort_unstable();
                for s in 0..20 {
                    for stream in [format!("session-{s}"), format!("scratch/{s}")] {
                        prop_assert!(holds(me, &stream, &nodes, &by));
                        let copies =
                            class_of(&by.copies, &stream).map_or(by.target_copies, |c| *c.1);
                        let mut got = crate::placement::nodes_of(&stream, &list, copies as usize);
                        got.sort_unstable();
                        prop_assert_eq!(got, want_ids.clone());
                    }
                }
            }
        }
    }

    #[test]
    fn all_hold_checks_class_copy_boundaries() {
        let nodes: Vec<Member> = (0..3)
            .map(|id| Member {
                id,
                domain: format!("d{id}"),
                addr: format!("tcp://h{id}:1"),
            })
            .collect();
        for (copies, want) in [(1, false), (2, false), (3, true), (4, true)] {
            let r = Rules {
                scheme: PLACEMENT_SCHEME,
                target_copies: 3,
                copies: [("scratch/*".to_string(), copies)].into_iter().collect(),
            };
            assert_eq!(all_hold(true, &nodes, &r), want, "class copies={copies}");
        }
    }
}

#[cfg(test)]
mod props_tokens {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    use proptest::prelude::*;

    fn token(token: &str, prefixes: &[&str], read: bool, write: bool) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            read,
            write,
            append_bytes_per_s: None,
        }
    }

    fn config(dir: &std::path::Path, peer_token: Option<&str>) -> NodeConfig {
        let mut c = icecore_node::test_util::single(0, "a", dir.into(), "admin".into());
        c.peer_token = peer_token.map(Into::into);
        c.tokens = vec![
            token("acme", &["acme/"], true, true),
            token("reader", &["acme/", "beta/"], true, false),
        ];
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: "tcp://127.0.0.1:1".parse().unwrap(),
        }];
        c.rpc_timeout_ms = 50; // nobody listens there
        c
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn a_connection_is_who_its_token_says_and_only_the_peers_token_makes_a_peer() {
        // Why: the handshake decides what every later request may do. A tenant's token must
        // never make a peer (a peer replicates into any stream), and with a peers' token set
        // the unscoped one must not either.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let own = rt
            .block_on(Node::open(config(d1.path(), Some("peers"))))
            .unwrap();
        let mut without = config(d2.path(), None);
        without.tokens = vec![];
        let shared = rt.block_on(Node::open(without)).unwrap();
        let pool = [
            "admin", "peers", "acme", "reader", "other", "", "acm", "acmee",
        ];
        let ids = prop_oneof![0u32..3, 30u32..34];
        proptest!(|(t in 0..pool.len(), node_id in prop::option::of(ids))| {
            let token = pool[t];
            let hello = serde_json::to_vec(&Hello { token: token.into(), node_id, incarnation: None, protocol: None }).unwrap();
            for (node, peers) in [(&own, "peers"), (&shared, "admin")] {
                let scoped = !node.local.cfg.tokens.is_empty();
                let want = match (node_id, token) {
                    // any node's id but its own: a node its list does not have (yet, or
                    // any more) is a peer by the peers' token all the same
                    (Some(id), t) if t == peers && id != 0 && id < 32 => Some(Ident::Peer(id, 0)),
                    (Some(_), _) => None,
                    (None, "admin") => Some(Ident::Client),
                    (None, "acme") if scoped => Some(Ident::Scoped(0)),
                    (None, "reader") if scoped => Some(Ident::Scoped(1)),
                    (None, _) => None,
                };
                prop_assert_eq!(node.local.authenticate(&hello).ok(), want, "{:?} {:?}", token, node_id);
            }
        });
        assert_eq!(own.local.peer_token(), "peers");
        assert_eq!(shared.local.peer_token(), "admin");
        assert!(own.local.authenticate(b"not json").is_err());
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    async fn append(node: &Arc<Node>, ident: Ident, batch: Bytes) -> Ack {
        let f = Frame::new(Kind::Append, 1, encode_append(1, &batch));
        parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap()
    }

    async fn control(node: &Arc<Node>, ident: Ident, c: &Control) -> Result<Frame> {
        let body = Bytes::from(serde_json::to_vec(c).unwrap());
        node.handle(Frame::new(Kind::Control, 1, body), ident).await
    }

    /// How long a test waiting for a node's control plane to take a commit has waited with no
    /// leader known and nothing of its log or vote on its way to the disk
    /// (`Consensus::commit_wait`): "no leader" once that is `limit`. A commit the disk holds is
    /// not one: CI's runner stalled its disk past 20 s (the tests beside it 7 to 30 times their
    /// time), and a guard of 20 s by the clock took it for no leader.
    struct NoLeader {
        limit: Duration,
        waited: Duration,
        since: Instant,
        /// How long it may wait at all, by the clock, leader or not: a node that knows a
        /// leader and whose commits keep failing, or a disk that never answers, ends the test
        /// (nextest has no timeout of its own here).
        backstop: Duration,
        start: Instant,
    }

    impl NoLeader {
        fn new(limit: Duration, backstop: Duration) -> Self {
            let (waited, since, start) = (Duration::ZERO, Instant::now(), Instant::now());
            Self {
                limit,
                waited,
                since,
                backstop,
                start,
            }
        }

        /// Whether `node` has had no leader for `limit`, counting the time since it was last
        /// asked if there was none then and nothing on its way to the disk. Past the backstop,
        /// by the clock, it panics.
        fn said(&mut self, node: &Node) -> bool {
            let backstop = self.backstop;
            assert!(
                self.start.elapsed() < backstop,
                "no commit within the backstop ({backstop:?}), leader or not"
            );
            let c = node.consensus.get();
            if c.is_none_or(|c| c.leader().is_none() && c.commit_wait().is_none()) {
                self.waited += self.since.elapsed();
            }
            self.since = Instant::now();
            self.waited >= self.limit
        }
    }

    /// Why: a test's guard against a node that elects no leader must still end, in bounded
    /// time, for a node that can have none (its one peer is nowhere): the guard counts only
    /// time not spent on the disk, and a guard that never counted would hang the test instead.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_can_have_no_leader_is_said_to_have_none_in_bounded_time() {
        let d = tempfile::tempdir().unwrap();
        let c = NodeConfig {
            control: true,
            ..config(d.path(), Some("peers"))
        };
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let (mut none, t) = (
            NoLeader::new(Duration::from_secs(1), Duration::from_secs(180)),
            Instant::now(),
        );
        while !none.said(&node) {
            assert!(t.elapsed() < Duration::from_secs(10), "never said");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Why: a node whose disk holds its commits has a leader, or is electing one, and is slow;
    /// the guard took the stall for no leader (CI run 46993911269: "no leader" after 20 s, the
    /// tests beside it 7 to 30 times their time). While a commit is held, none of the time
    /// counts.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_the_disk_holds_is_not_taken_for_no_leader() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "t".into());
        c.control = true;
        let disk = Arc::new(std::sync::Mutex::new(()));
        c.hold_control_commit = Some(disk.clone());
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        // (the disk held on a thread of its own until told: a guard is not held across awaits)
        let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.0.send(()).unwrap();
            let _ = release.1.recv();
        });
        held.1.recv().unwrap();
        let command = crate::control::Command::CreateTenant { id: "acme".into() };
        let tenant = Control::Tenant { command };
        let asking = {
            let node = node.clone();
            tokio::spawn(async move { control(&node, Ident::Client, &tenant).await })
        };
        let (mut none, t) = (
            NoLeader::new(Duration::from_secs(1), Duration::from_secs(180)),
            Instant::now(),
        );
        while t.elapsed() < Duration::from_secs(3) {
            assert!(!none.said(&node), "a held commit taken for no leader");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        release.0.send(()).unwrap();
        drop(asking);
    }

    /// Why: a commit the disk holds for good, or a node that knows a leader and whose commits
    /// keep failing, is not "no leader", and would hold the test for ever: past the backstop,
    /// by the clock, it ends the test, saying so (the review of an earlier change).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[should_panic(expected = "no commit within the backstop")]
    async fn a_commit_the_disk_never_finishes_ends_the_test_at_the_backstop() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "t".into());
        c.control = true;
        let disk = Arc::new(std::sync::Mutex::new(()));
        c.hold_control_commit = Some(disk.clone());
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        // (the disk held, on a thread of its own, for 2 s: for good, to a backstop of 1 s; let
        // go then, as the runtime's end waits for the commit it holds. The commit may then
        // land before the request gives up (`PATIENCE`) or not: the backstop is asked either
        // way, a held commit that lands late is not a commit within it)
        let held = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _g = disk.lock().unwrap();
            held.0.send(()).unwrap();
            std::thread::sleep(Duration::from_secs(2));
        });
        held.1.recv().unwrap();
        let command = crate::control::Command::CreateTenant { id: "acme".into() };
        let tenant = Control::Tenant { command };
        let backstop = Duration::from_secs(1);
        let (mut none, t) = (
            NoLeader::new(Duration::from_secs(20), backstop),
            Instant::now(),
        );
        // (a bound of its own: the test fails, not hangs, if the backstop never ends it)
        while t.elapsed() < Duration::from_secs(4) {
            let done = control(&node, Ident::Client, &tenant).await.is_ok();
            assert!(!none.said(&node), "no leader");
            if done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }



    /// Why: the control plane's messages travel on the peers' connections, which replication
    /// shares. One that a frame cannot carry must not be sent (its receiver would drop the
    /// connection, and replication's requests with it); every other must be.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_control_plane_s_wire_sends_what_a_frame_carries_and_nothing_larger() {
        use crate::consensus::Wire;
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path(), Some("peers"))).await.unwrap();
        let wire = PeerWire(Arc::downgrade(&node));
        let sent = async |bytes: usize| {
            let e = wire.send(1, vec![0; bytes].into(), None).await.unwrap_err();
            !e.to_string().contains("do not fit a frame")
        };
        // (nobody listens at the peer's address: a message that is sent fails to connect)
        assert!(sent(100).await && sent(crate::proto::MAX_FRAME_BYTES - 64).await);
        assert!(!sent(crate::proto::MAX_FRAME_BYTES - 63).await);
    }













    /// A label's value as a Prometheus parser reads it back, and what follows its closing quote.
    fn unescape(s: &str) -> Option<(String, &str)> {
        let (mut out, mut it) = (String::new(), s.char_indices());
        while let Some((i, c)) = it.next() {
            match c {
                '"' => return Some((out, &s[i + 1..])),
                '\\' => out.push(match it.next()?.1 {
                    'n' => '\n',
                    c @ ('\\' | '"') => c,
                    _ => return None,
                }),
                '\n' => return None,
                c => out.push(c),
            }
        }
        None
    }

    /// Why: the wall is `allow`, called where each kind of request enters. A call missing, or
    /// made after the request was served (a fetch by ids answers before the other control
    /// requests are looked at), is a hole no test of `allow` itself would see. Every kind of
    /// request, as every identity, about a stream inside and outside each scope, through the
    /// node's own entry points: it is refused exactly when the rule says so.
    #[cfg(feature = "enterprise")]
    #[test]
    fn every_request_through_the_node_is_refused_exactly_when_its_token_does_not_reach_it() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let d = tempfile::tempdir().unwrap();
        let mut c = alone(d.path());
        c.tokens.push(token("writer", &["beta/"], false, true));
        c.tokens.push(token("nothing", &[], true, true));
        let node = rt.block_on(Node::open(c)).unwrap();
        let streams = ["acme/1", "beta/1", "other/1", "acm", POSITIONS];
        for s in &streams[..4] {
            assert!(
                rt.block_on(append(&node, Ident::Client, batch(s, 0)))
                    .is_success()
            );
        }
        let seq = AtomicU64::new(1);
        let log = |s: &str| LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        proptest!(ProptestConfig::with_cases(256), |(who in 0usize..6, what in 0usize..14, at in 0usize..5)| {
            let stream = streams[at];
            let ident = [Ident::Scoped(0), Ident::Scoped(1), Ident::Scoped(2), Ident::Scoped(3), Ident::Client, Ident::Peer(1, 0)][who];
            let s = || stream.to_string();
            let controls = [
                Control::Read { stream: s(), from_time_us: 0, limit: 1 },
                Control::ReadCursor { stream: s(), cursor: vec![], max_bytes: 1 << 10, times: false },
                Control::CursorAt { stream: s(), time_ms: 0 },
                Control::Commit { group: "g".into(), stream: s(), cursor: vec![("w".into(), 1, 1)], generation: 0 },
                Control::Position { group: "g".into(), stream: s() },
                Control::Latest { stream: s() },
                Control::FetchLog { log: log(stream), from_seq: 0, max_bytes: 1 << 10, times: false, end: None },
                Control::Fetch { ids: vec![BatchId { log: log(stream), first_seq: 0 }] },
                Control::Status,
                Control::Inventory { from: 0, max: 1, incarnation: 0, format: INVENTORY_FORMAT, asker: 0 },
                Control::Repair,
            ];
            // what the rule says, spelled out here and not through `need`
            let scope = match ident {
                Ident::Scoped(i) => Some(&node.local.cfg.tokens[i]),
                _ => None,
            };
            // (a prefix ends at a boundary: `/`, `.`, the name's end)
            let at_boundary = |p: &str| p.is_empty() || p.ends_with(['/', '.']) || matches!(stream[p.len()..].chars().next(), None | Some('/' | '.'));
            let reaches = |t: &TokenConfig| t.prefixes.iter().any(|p| stream.starts_with(p.as_str()) && at_boundary(p)) && !stream.starts_with("__");
            let may_read = scope.is_none_or(|t| t.read && reaches(t));
            let may_write = scope.is_none_or(|t| t.write && reaches(t));
            let forbidden = |r: &Result<Frame>| r.as_ref().is_err_and(|e| e.to_string().starts_with("forbidden"));
            match what {
                0..=6 => {
                    let r = rt.block_on(control(&node, ident, &controls[what]));
                    prop_assert_eq!(forbidden(&r), !may_read, "{:?} {:?}: {:?}", ident, controls[what], r.err());
                }
                7..=10 => {
                    let r = rt.block_on(control(&node, ident, &controls[what]));
                    prop_assert_eq!(forbidden(&r), scope.is_some(), "{:?} {:?}", ident, controls[what]);
                    if let (7, Ok(f)) = (what, &r) {
                        prop_assert_eq!(f.kind, Kind::Batches);
                    }
                }
                11 => {
                    // an append: refused before any side effect, or stored
                    let b = batch(stream, seq.fetch_add(1, Ordering::Relaxed));
                    let before = node.local.store.totals().0;
                    let ack = rt.block_on(append(&node, ident, b));
                    // (the node's own streams are written by no client: `handle`)
                    let may = may_write && !stream.starts_with("__");
                    prop_assert_eq!(ack.status == AckStatus::Rejected && node.local.store.totals().0 == before, !may, "{:?} {} {:?}", ident, stream, ack);
                }
                12 => {
                    // only a peer replicates, whatever a token reaches
                    let b = batch(stream, seq.fetch_add(1, Ordering::Relaxed));
                    let f = Frame::new(Kind::Replicate, 1, encode_replicate(1, &b));
                    let r = rt.block_on(node.handle(f, ident));
                    prop_assert_eq!(r.is_ok(), ident == Ident::Peer(1, 0));
                }
                _ => {
                    // a live feed of the stream, or of every stream (which there is not)
                    let every = at == 4;
                    let sub = match every {
                        true => br#"{"stream":null,"from_start":true}"#.to_vec(),
                        false => serde_json::to_vec(&Subscribe { stream: s(), cursor: vec![] }).unwrap(),
                    };
                    let body = Bytes::from(sub);
                    let first = rt.block_on(async {
                        let (tx, mut rx) = mpsc::channel(8);
                        let feed = tokio::spawn(node.clone().push_loop(Frame::new(Kind::Subscribe, 7, body), ident, tx));
                        let first = rx.recv().await.unwrap();
                        drop(rx);
                        feed.await.unwrap();
                        first.kind
                    });
                    let ok = !every && may_read;
                    prop_assert_eq!(first == Kind::Push, ok, "{:?} {} {}", ident, every, stream);
                }
            }
        });
    }

    /// The tokens' node with no peer: what it commits is acknowledged by itself.
    fn alone(dir: &std::path::Path) -> NodeConfig {
        let mut c = config(dir, Some("peers"));
        c.peers = vec![];
        c
    }

    fn cursor_of(stream: &str, writer: &str, epoch: u64, next: u64) -> WireCursor {
        let _ = stream;
        vec![(writer.into(), epoch, next)]
    }

    async fn commit(
        node: &Arc<Node>,
        ident: Ident,
        group: &str,
        stream: &str,
        c: WireCursor,
    ) -> Result<Frame> {
        let c = Control::Commit {
            group: group.into(),
            stream: stream.into(),
            cursor: c,
            generation: 0,
        };
        control(node, ident, &c).await
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_s_names_stay_inside_their_labels() {
        // Why: a token that may only read can still commit a reader's position, under a group
        // name of its choosing, and that name is printed in `/metrics`. A name with a quote
        // and a newline forged a series (the node fenced, another tenant's lag) or made the
        // whole scrape unreadable, on every node the commit replicated to.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(alone(d.path())).await.unwrap();
        assert!(
            append(&node, Ident::Client, batch("acme/1", 0))
                .await
                .is_success()
        );
        let evil = "g\"} 1\nicecore_fatal 1\nx{y=\"";
        let reader = Ident::Scoped(1);
        commit(
            &node,
            reader,
            evil,
            "acme/1",
            cursor_of("acme/1", "w", 1, 0),
        )
        .await
        .unwrap();
        let m = node.local.metrics();
        let fatal: Vec<&str> = m
            .lines()
            .filter(|l| l.starts_with("icecore_fatal"))
            .collect();
        assert_eq!(fatal, ["icecore_fatal 0"]);
        let lag: Vec<&str> = (m
            .lines()
            .filter_map(|l| l.strip_prefix("icecore_group_lag_events{group=\"")))
        .collect();
        assert_eq!(lag.len(), 1, "{m}");
        let (group, rest) = unescape(lag[0]).unwrap();
        assert_eq!((group.as_str(), rest), (evil, ",stream=\"acme/1\"} 1"));
    }

    /// Why: a compressed batch is parsed without being decompressed (its CRC covers the
    /// block), so one whose block does not decompress to its length was acknowledged, stored
    /// and replicated, and every read of it gave nothing. A client's is refused
    /// before it is acknowledged; a good one is taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_s_compressed_batch_that_does_not_decompress_is_refused() {
        let d = tempfile::tempdir().unwrap();
        // (a node of either edition: no scoped tokens, one copy)
        let c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let good = |seq| {
            let evs = [(seq, &b"k"[..], &[7u8; 64][..])];
            Batch::encode_compressed(&log, seq, &evs).unwrap()
        };
        // the block (last, after its length) swapped for one of a shorter buffer, the CRC
        // made good again: it parses, and does not decompress to its length
        let b = good(0);
        let body = &b[..b.len() - 4];
        let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
        let off = (8..body.len())
            .find(|&at| len(at) == body.len() - at)
            .unwrap();
        let mut bad = body[..off].to_vec();
        let short = lz4_flex::block::compress(&[0u8; 8]);
        bad[off - 4..off].copy_from_slice(&(short.len() as u32).to_le_bytes());
        bad.extend_from_slice(&short);
        let crc = crc32c::crc32c(&bad);
        bad.extend_from_slice(&crc.to_le_bytes());
        let bad = Bytes::from(bad);
        assert!(Batch::parse(bad.clone()).unwrap().readable().is_err());
        assert_eq!(
            append(&node, Ident::Client, bad).await.status,
            AckStatus::Rejected
        );
        assert!(
            node.local.store.read("s", 0, 10).unwrap().0.is_empty(),
            "nothing stored"
        );
        assert!(append(&node, Ident::Client, good(0)).await.is_success());
        assert_eq!(node.local.store.read("s", 0, 10).unwrap().0.len(), 1);
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scoped_reader_s_commit_holds_no_more_than_its_stream_does() {
        // Why: a commit is a durable, replicated record that no retention removes, kept in RAM
        // on every node. A token that may only read must not be able to make it large: a
        // cursor of megabytes under a thousand group names was gigabytes on every node, written
        // again at every pass and loaded at every start. A scoped token's commit names only
        // writer logs its stream has here, under a group name of a name's length.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(alone(d.path())).await.unwrap();
        assert!(
            append(&node, Ident::Client, batch("acme/1", 0))
                .await
                .is_success()
        );
        let reader = Ident::Scoped(1);
        let good = || cursor_of("acme/1", "w", 1, 1);
        commit(&node, reader, "g", "acme/1", good()).await.unwrap();
        let long = "g".repeat(MAX_NAME + 1);
        let refused: [(&str, &str, &str, WireCursor); 8] = [
            (
                "a writer log the stream does not have",
                "g",
                "acme/1",
                cursor_of("acme/1", "nobody", 1, 1),
            ),
            (
                "another epoch of its writer",
                "g",
                "acme/1",
                cursor_of("acme/1", "w", 2, 1),
            ),
            (
                "a writer name of megabytes",
                "g",
                "acme/1",
                cursor_of("acme/1", &"w".repeat(1 << 20), 1, 1),
            ),
            ("a stream nobody wrote", "g", "acme/none", good()),
            ("a group name too long", &long, "acme/1", good()),
            ("no group name", "", "acme/1", good()),
            ("a group name with a NUL", "g\0h", "acme/1", good()),
            ("a stream name with a NUL", "g", "acme/1\0x", good()),
        ];
        for (why, group, stream, c) in refused {
            let e = commit(&node, reader, group, stream, c).await;
            assert!(e.is_err(), "{why}");
        }
        // what it holds: the one commit, and a group name of the longest length
        commit(&node, reader, &"g".repeat(MAX_NAME), "acme/1", good())
            .await
            .unwrap();
        assert_eq!(node.local.latest(POSITIONS).len(), 2);
        // the names' rules hold for the unscoped token too; its cursor is its own business
        // (a reader that read a log from another node commits it here before repair brings it)
        commit(
            &node,
            Ident::Client,
            "g2",
            "acme/1",
            cursor_of("acme/1", "nobody", 7, 3),
        )
        .await
        .unwrap();
        for (group, stream) in [
            ("", "acme/1"),
            ("g\0h", "acme/1"),
            (long.as_str(), "acme/1"),
            ("g", "acme/1\0x"),
        ] {
            assert!(
                commit(&node, Ident::Client, group, stream, good())
                    .await
                    .is_err()
            );
        }
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props_fence {
    use super::*;

    fn batch(epoch: u64, seq: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch,
        };
        Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
    }

    async fn replicate(node: &Arc<Node>, origin: u32, b: Bytes) -> Ack {
        let f = Frame::new(Kind::Replicate, 1, encode_replicate(origin, &b));
        parse_frame_ack(&node.handle(f, Ident::Peer(1, 0)).await.unwrap()).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_older_epoch_is_refused_as_no_copy_but_a_hand_off_of_it_is_taken() {
        // Why: a reader folds an epoch once every node fences it (the CursorBound model in crates/models/src/cursor.rs):
        // an append or a replicate of it, new or a retry of one held, is refused and is no copy
        // (Fence, NoFencedCopy), as refused, not a conflict, which a node would yield to a
        // majority for. A node that hands the stream off copies what it holds, as repair does:
        // fenced, a node holding the newer epoch refused it on every pass, and the stream was
        // never given up.
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        assert!(node.append(1, batch(1, 0)).await.is_success());
        assert!(node.append(1, batch(2, 0)).await.is_success());
        for b in [batch(1, 1), batch(1, 0)] {
            assert_eq!(node.append(1, b.clone()).await.status, AckStatus::Rejected);
            assert_eq!(replicate(&node, 1, b).await.status, AckStatus::Rejected);
        }
        let handed = replicate(&node, 1 | HANDOFF, batch(1, 1)).await;
        assert!(handed.is_success(), "{handed:?}");
        let (got, _) = node
            .local
            .store
            .read_cursor("s", &Cursor::new(), 1 << 20)
            .unwrap();
        let ids: Vec<(u64, u64)> = (got.into_iter().map(|b| Batch::parse(b).unwrap().id))
            .map(|id| (id.log.epoch, id.first_seq))
            .collect();
        assert_eq!(ids, [(1, 0), (2, 0), (1, 1)]);
    }
}

#[cfg(test)]
mod props_control_stopped {
    use super::*;

    fn get(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
        use std::io::{Read, Write};
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
            .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        let code = out.split(' ').nth(1).unwrap().parse().unwrap();
        (code, out.split("\r\n\r\n").nth(1).unwrap().to_string())
    }

    /// Why: the control plane's log stops for good on a failed write of its disk (`state.redb`:
    /// redb latches the failure, and the library retries nothing), and the node goes on serving
    /// its streams without it. An operator must see that: `icecore_control_stopped` is 1 and
    /// `/health` (readiness) answers 503, while `/live` stays 200, as the node is not stuck.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_whose_control_plane_stopped_says_so_and_is_not_ready() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "t".into());
        c.control = true;
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap();
        drop(free);
        c.listen_metrics = Some(addr);
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let ask = |path: &'static str| tokio::task::spawn_blocking(move || get(addr, path));
        let stopped = |node: &Node| {
            node.local
                .metrics()
                .contains("\nicecore_control_stopped 1\n")
        };
        assert_eq!(ask("/health").await.unwrap(), (200, "ok\n".into()));
        assert!(!stopped(&node));
        node.consensus.get().unwrap().stop().await;
        assert!(stopped(&node), "{}", node.local.metrics());
        let not_ready = (503, "control plane stopped\n".into());
        assert_eq!(ask("/health").await.unwrap(), not_ready);
        assert_eq!(ask("/live").await.unwrap(), (200, "ok\n".into()));
    }
}

#[cfg(test)]
mod props_edition {}

#[cfg(test)]
mod props_metrics {
    use super::*;

    use proptest::prelude::*;

    use std::collections::BTreeSet;

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = icecore_node::test_util::single(0, "a", dir.into(), "tok".into());
        (c.segment_size, c.peer_token) = (16 << 10, Some("peers".into()));
        c.dedup_window_ms = Some(300_000); // (off unless configured: dedup is counted here)
        let age = |ms| StreamConfig {
            retention_ms: ms,
            ..Default::default()
        };
        c.streams.insert("s/*".into(), age(Some(5_000)));
        c.streams.insert("s/long/*".into(), age(None));
        c.streams.insert("named".into(), age(Some(10_000)));
        // Scoped tokens are the Enterprise edition's; the other metrics hold without them.
        #[cfg(feature = "enterprise")]
        {
            let token = |token: &str, prefixes: &[&str]| TokenConfig {
                token: token.into(),
                prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
                read: true,
                write: true,
                append_bytes_per_s: None,
            };
            c.tokens = vec![
                token("t0", &["s/"]),
                token("t1", &["x/", "y/"]),
                token("t2", &["s/"]),
            ];
        }
        c
    }

    fn log(stream: &str) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        }
    }

    /// The series of a metric, by their labels.
    fn series(m: &str, name: &str) -> BTreeMap<String, u64> {
        (m.lines()
            .filter_map(|l| l.strip_prefix(name)?.strip_prefix('{')))
        .map(|l| {
            let (labels, v) = l.rsplit_once("} ").unwrap();
            (labels.to_string(), v.parse().unwrap())
        })
        .collect()
    }

    const STREAMS: [&str; 6] = ["named", "free", "s/1", "s/2", "s/long/1", "s/long/2"];

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_token_s_traffic_is_counted_under_its_prefixes_never_its_secret() {
        // Why: an operator sees who writes and reads how much, and who is being refused, per
        // tenant: the basis for metering and for finding a noisy neighbour. The label is the
        // token's prefixes (two tokens of one tenant, as during a rotation, count together):
        // the token itself is a secret, and `/metrics` is not behind one.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        // (a node that keeps no control plane has none to diagnose, nor its gauges)
        assert_eq!(node.control_diagnosis(), None);
        let append = |ident: Ident, stream: &str, seq: u64| {
            let b = Batch::encode(&log(stream), seq, &[(seq, b"0123456789")]).unwrap();
            let (node, len) = (node.clone(), b.len() as u64);
            async move {
                let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
                let ack = parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap();
                (ack.is_success(), len)
            }
        };
        let read = |ident: Ident, stream: &str| {
            let c = Control::Read {
                stream: stream.into(),
                from_time_us: 0,
                limit: 10,
            };
            let (node, body) = (node.clone(), Bytes::from(serde_json::to_vec(&c).unwrap()));
            async move {
                let r = node.handle(Frame::new(Kind::Control, 1, body), ident).await;
                r.map(|f| f.body.len() as u64)
            }
        };
        let (mut bytes, mut sent) = (0, 0);
        for (ident, seq) in [
            (Ident::Scoped(0), 0),
            (Ident::Scoped(2), 1),
            (Ident::Scoped(0), 2),
        ] {
            let (ok, len) = append(ident, "s/1", seq).await;
            assert!(ok);
            bytes += len;
        }
        for stream in ["x/1", "named"] {
            assert!(!append(Ident::Scoped(0), stream, 0).await.0);
        }
        assert!(read(Ident::Scoped(0), "x/1").await.is_err());
        sent += read(Ident::Scoped(2), "s/1").await.unwrap();
        let (ok, one) = append(Ident::Scoped(1), "x/1", 0).await;
        let (ok2, whole) = append(Ident::Client, "named", 0).await;
        assert!(ok && ok2);
        // (a peer's requests are the cluster's own: under no token)
        read(Ident::Peer(1, 0), "s/1").await.unwrap();
        let m = node.local.metrics();
        for secret in ["t0", "t1", "t2", "tok", "peers"] {
            assert!(!m.contains(&format!("\"{secret}\"")), "a token in\n{m}");
        }
        let by = |name: &str| series(&m, name);
        let (acme, other, all) = ("token=\"s/\"", "token=\"x/,y/\"", "token=\"*\"");
        let want = |a, b, c| {
            [(acme, a), (other, b), (all, c)]
                .map(|(l, v)| (l.to_string(), v))
                .into()
        };
        assert_eq!(by("icecore_token_appends_total"), want(3, 1, 1));
        assert_eq!(
            by("icecore_token_append_bytes_total"),
            want(bytes, one, whole)
        );
        assert_eq!(by("icecore_token_requests_total"), want(2, 0, 0));
        assert_eq!(by("icecore_token_sent_bytes_total"), want(sent, 0, 0));
        assert_eq!(by("icecore_token_refused_total"), want(3, 0, 0));
        // and by what was asked and how it went, whoever asked
        let rep = Frame::new(Kind::Replicate, 1, encode_replicate(0, &Bytes::new()));
        assert!(
            node.handle(rep, Ident::Client).await.is_err(),
            "a client cannot replicate"
        );
        let c = Control::Commit {
            group: "g".into(),
            stream: "s/1".into(),
            cursor: vec![],
            generation: 0,
        };
        let f = Frame::new(
            Kind::Control,
            1,
            Bytes::from(serde_json::to_vec(&c).unwrap()),
        );
        node.handle(f, Ident::Client).await.unwrap();
        let m = node.local.metrics();
        let by = |name: &str| series(&m, name);
        let req = by("icecore_requests_total");
        let n = |kind: &str, outcome: &str| req[&format!("kind=\"{kind}\",outcome=\"{outcome}\"")];
        assert_eq!((n("append", "ok"), n("append", "error")), (5, 2));
        assert_eq!(
            (n("read", "ok"), n("read", "forbidden"), n("read", "error")),
            (2, 1, 0)
        );
        assert_eq!(
            (n("replicate", "error"), n("replicate", "forbidden")),
            (1, 0)
        );
        assert_eq!((n("commit", "ok"), n("control", "ok")), (1, 0));
        let read = by("icecore_read_bytes_total")[r#"stream="s/*""#];
        assert!(
            read > sent && read < 3 * sent,
            "two reads of s/1: {read} {sent}"
        );
    }

    #[derive(Debug, Clone)]
    enum Op {
        /// A client append: stream, writer, seq, payload variant, dedup key.
        Append(usize, usize, u64, u8, u8),
        /// A peer's copy of a batch of writer 9.
        Replicate(usize, u64, u8),
        /// The last client append again, byte for byte.
        Retry,
    }

    fn keyed(stream: &str, writer: usize, seq: u64, variant: u8, key: u8) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: format!("w{writer}"),
            epoch: 1,
        };
        let payload = vec![variant; 10 + variant as usize];
        Batch::encode_keyed(&log, seq, &[(seq, &[key], &payload)]).unwrap()
    }

    fn class_of(stream: &str) -> &str {
        match stream {
            x if x.starts_with("s/long/") => "s/long/*",
            x if x.starts_with("s/") => "s/*",
            "named" => "named",
            _ => "*",
        }
    }

    fn under(node: &Node) -> u64 {
        let m = node.local.metrics();
        let l = (m.lines())
            .find(|l| l.starts_with("icecore_under_replicated_batches "))
            .unwrap();
        l.rsplit_once(' ').unwrap().1.parse().unwrap()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: with Icecore as the only broker, its own counters are the ingest numbers: the
        /// producers' are gone. What a stream ingested is what the node kept of its appends,
        /// after dedup (not what retention leaves), and what it stored as a peer's copy is
        /// counted apart, so the two add up to what the node holds. Every append is timed,
        /// under what its client was told. Against a model of the node: which identities it
        /// holds (a new one is stored, the same bytes again are a duplicate, other bytes a
        /// conflict) and which keys each stream has seen.
        #[test]
        fn ingest_is_counted_per_stream_after_dedup_and_every_append_is_timed(
            ops in prop::collection::vec(prop_oneof![
                6 => (0usize..6, 0usize..2, 0u64..3, 0u8..2, 0u8..4)
                    .prop_map(|(s, w, q, v, k)| Op::Append(s, w, q, v, k)),
                2 => (0usize..6, 0u64..3, 0u8..4).prop_map(|(s, q, k)| Op::Replicate(s, q, k)),
                1 => Just(Op::Retry),
            ], 1..24),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            let d = tempfile::tempdir().unwrap();
            let (m, status) = rt.block_on(async {
                let node = Node::open(config(d.path())).await.unwrap();
                let mut last = None;
                for op in &ops {
                    match *op {
                        Op::Append(s, w, q, v, k) => {
                            let b = keyed(STREAMS[s], w, q, v, k);
                            last = Some(b.clone());
                            node.append(1, b).await;
                        }
                        Op::Replicate(s, q, k) => {
                            node.replicate(keyed(STREAMS[s], 9, q, 0, k), true, (1, 0), None).await;
                        }
                        Op::Retry => {
                            if let Some(b) = last.clone() {
                                node.append(1, b).await;
                            }
                        }
                    }
                }
                (node.local.metrics(), node.local.counters())
            });
            // the model
            let mut held: BTreeMap<(usize, usize, u64), (u8, u8)> = BTreeMap::new();
            let mut seen: BTreeSet<(usize, u8)> = BTreeSet::new();
            let (mut events, mut copies, mut dropped) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
            let mut outcomes: BTreeMap<&str, u64> = BTreeMap::new();
            let mut last = None;
            for op in &ops {
                let (s, w, q, v, k, client) = match *op {
                    Op::Append(s, w, q, v, k) => {
                        last = Some((s, w, q, v, k));
                        (s, w, q, v, k, true)
                    }
                    Op::Retry => match last {
                        Some((s, w, q, v, k)) => (s, w, q, v, k, true),
                        None => continue,
                    },
                    Op::Replicate(s, q, k) => (s, 9, q, 0, k, false),
                };
                let key = class_of(STREAMS[s]).to_string();
                let outcome = match held.get(&(s, w, q)) {
                    None => {
                        held.insert((s, w, q), (v, k));
                        let dup = client && seen.contains(&(s, k));
                        seen.insert((s, k));
                        let to = if client { &mut events } else { &mut copies };
                        *to.entry(key.clone()).or_insert(0u64) += !dup as u64;
                        if dup {
                            *dropped.entry(key).or_insert(0u64) += 1;
                        }
                        "ok"
                    }
                    // (a copy the node refuses leaves no ids: it holds none of its events)
                    Some(&had) => if had == (v, k) { "duplicate" } else { "rejected" },
                };
                if client {
                    *outcomes.entry(outcome).or_insert(0) += 1;
                }
            }
            let labelled = |m: BTreeMap<String, u64>| -> BTreeMap<String, u64> {
                m.into_iter().map(|(k, v)| (format!("stream=\"{k}\""), v)).collect()
            };
            let nonzero = |m: BTreeMap<String, u64>| -> BTreeMap<String, u64> {
                m.into_iter().filter(|(_, v)| *v > 0).collect()
            };
            prop_assert_eq!(nonzero(series(&m, "icecore_appended_events_total")), nonzero(labelled(events)));
            prop_assert_eq!(nonzero(series(&m, "icecore_replicated_events_total")), nonzero(labelled(copies)));
            prop_assert_eq!(nonzero(series(&m, "icecore_dedup_dropped_total")), nonzero(labelled(dropped)));
            let bytes: u64 = series(&m, "icecore_appended_bytes_total").values().sum::<u64>()
                + series(&m, "icecore_replicated_bytes_total").values().sum::<u64>();
            prop_assert_eq!(bytes, status.bytes, "what was kept is what the node holds");
            for outcome in ["ok", "duplicate", "rejected", "error"] {
                let n = series(&m, "icecore_append_seconds_count")
                    .get(&format!("outcome=\"{outcome}\""))
                    .copied();
                prop_assert_eq!(n, Some(outcomes.get(outcome).copied().unwrap_or(0)), "{}", outcome);
            }
        }
    }

    /// Why: a peer's reply for one batch says nothing of the append's attempts being over, and
    /// a repair pass confirms only the batches at or below the peer's frontier, for that peer.
    /// Counting a batch before its attempts end, or dropping the ones a pass did not reach,
    /// makes the gauge twitch or lie.
    #[tokio::test]
    async fn a_reply_does_not_settle_a_batch_and_repair_confirms_only_what_the_peer_holds() {
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let batch = |seq: u64| {
            Batch::parse(Batch::encode(&log("x"), seq, &[(seq, b"x")]).unwrap()).unwrap()
        };
        let (a, b) = (batch(0), batch(1));
        node.track(&a, 0b110);
        node.track(&b, 0b110);
        node.confirmed(&a.id, 0b010); // a reply, not the end of the attempts
        assert_eq!(under(&node), 0);
        node.confirmed(&a.id, 0);
        node.confirmed(&b.id, 0);
        assert_eq!(under(&node), 2);
        let theirs = |contiguous| {
            vec![Frontier {
                log: log("x"),
                contiguous,
                high: contiguous,
            }]
        };
        node.confirm(1, &theirs(1)); // peer 2 still owes both
        assert_eq!(under(&node), 2);
        node.confirm(2, &theirs(1)); // a is complete
        assert_eq!(under(&node), 1);
        node.confirm(2, &theirs(2));
        assert_eq!(under(&node), 1); // peer 1 still owes b
        node.confirm(1, &theirs(2));
        assert_eq!(under(&node), 0);
    }
}

/// The append rate limit against the two things it promises: a token's appends leave no faster
/// than its rate (plus the burst an idle token saves up), and a token within its rate is not
/// held back.
#[cfg(test)]
mod model_limiter {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]
    use super::*;

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = icecore_node::test_util::single(0, "a", dir.into(), "tok".into());
        (c.segment_size, c.peer_token) = (1 << 20, Some("peers".into()));
        let token = |token: &str, prefix: &str, rate| TokenConfig {
            token: token.into(),
            prefixes: vec![prefix.into()],
            read: true,
            write: true,
            append_bytes_per_s: rate,
        };
        c.tokens = vec![token("t0", "a/", Some(40_000)), token("t1", "b/", None)];
        c
    }

    fn batch(stream: &str, seq: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, seq, &[(seq, &[7u8; 1_000][..])]).unwrap()
    }

    async fn append(node: &Arc<Node>, ident: Ident, b: Bytes) -> Ack {
        let f = Frame::new(Kind::Append, 1, encode_append(1, &b));
        parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap()
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_token_over_its_rate_waits_then_is_refused_and_its_neighbour_is_not_held() {
        // Why: one tenant's burst must not become every tenant's latency. A token over its
        // rate is slowed (its acks wait), and past what an append may wait it is refused
        // before any side effect, with an answer its client retries; a token without a limit,
        // on the same node at the same time, is acknowledged as fast as ever.
        let d = tempfile::tempdir().unwrap();
        let node = Node::open(config(d.path())).await.unwrap();
        let size = batch("a/1", 0).len() as u64;
        // one at a time: its saved-up second goes at once, the rest at its rate (40 kB/s)
        let start = Instant::now();
        for seq in 0..60 {
            assert!(
                append(&node, Ident::Scoped(0), batch("a/1", seq))
                    .await
                    .is_success()
            );
        }
        let took = start.elapsed().as_millis() as u64;
        let at_rate = (60 * size - 40_000) * 1000 / 40_000;
        assert!(
            took >= at_rate * 9 / 10,
            "{took} ms, at its rate {at_rate} ms"
        );
        // its waits are counted, in microseconds: no more than the time it all took (one
        // append at a time: the waits do not overlap; on a slow disk there is little to wait for)
        let waited = node.local.traffic[1].rate_wait_us.load(Ordering::Relaxed);
        assert!(waited <= took * 1000, "{waited} us waited in {took} ms");
        // all at once: some wait their turn, the rest are refused and leave nothing behind
        let held = node.local.store.totals().0;
        let burst = (60..260).map(|seq| append(&node, Ident::Scoped(0), batch("a/1", seq)));
        let neighbour = async {
            for seq in 0..50 {
                assert!(
                    append(&node, Ident::Scoped(1), batch("b/1", seq))
                        .await
                        .is_success()
                );
            }
        };
        let burst = async {
            let start = Instant::now();
            (futures::future::join_all(burst).await, start.elapsed())
        };
        let ((acks, took), ()) = tokio::join!(burst, neighbour);
        let ok = acks.iter().filter(|a| a.is_success()).count() as u64;
        let refused: Vec<&Ack> = acks.iter().filter(|a| !a.is_success()).collect();
        // no more went ahead than its rate gives the time they took, and the second it may
        // have saved up (the appends before, on a slow disk, were under its rate)
        let most = (took.as_millis() as u64 + 1000) * 40_000 / 1000 / size + 2;
        assert!(
            ok >= 10 && ok <= most,
            "{ok} of 200 went ahead (at most {most})"
        );
        assert!(!refused.is_empty() && took.as_millis() >= 400, "{took:?}");
        assert!(
            refused
                .iter()
                .all(|a| (a.status, a.copies) == (AckStatus::Unknown, 0))
        );
        assert_eq!(node.local.store.totals().0, held + ok + 50);
        // the neighbour waited for no rate: its token's counters below say so, the thing
        // itself (how long its appends took is the disk's: 16 s on a loaded runner, where
        // a bound of 5 s failed; their turns at the log against another tenant's backlog
        // are `wal::model`'s)
        // and it shows: under the token's prefixes
        let m = node.local.metrics();
        let line = |name: &str| {
            let head = format!("icecore_token_{name}{{token=\"a/\"}} ");
            let v = m.lines().find_map(|l| l.strip_prefix(head.as_str()));
            v.unwrap_or_else(|| panic!("no {head}"))
                .parse::<u64>()
                .unwrap()
        };
        assert_eq!(line("over_rate_total"), refused.len() as u64);
        assert!(line("rate_wait_microseconds_total") >= at_rate * 900);
        for none in ["over_rate_total", "rate_wait_microseconds_total"] {
            let line = format!("icecore_token_{none}{{token=\"b/\"}} 0");
            assert!(m.contains(&line), "no {line} in {m}");
        }
    }

    /// Why: the rate of a key is counted on one node of the cluster, whichever node an append
    /// reaches (crates/models/src/rate.rs, `forward`): a node that is not first in the key's
    /// order passes the append to it, and a node asked that way counts it and passes it on
    /// to none. Three nodes, a call at each: only the first holds a counter. (Mutants of
    /// `admit_rate`: no forwarding, forwarding by the wrong comparison, and to the wrong peer.)
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rate_is_counted_on_the_first_node_of_its_order_whichever_node_is_asked() {
        let dir = tempfile::tempdir().unwrap();
        let mut held = vec![];
        let mut addrs = vec![];
        for _ in 0..3 {
            let s = tokio::net::TcpSocket::new_v4().unwrap();
            s.set_reuseaddr(true).unwrap();
            s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            addrs.push(s.local_addr().unwrap());
            held.push(s);
        }
        let domains = ["a", "b", "c"];
        let mut nodes = vec![];
        for i in 0..3u32 {
            let mut c = icecore_node::test_util::single(
                i,
                domains[i as usize],
                dir.path().join(format!("n{i}")),
                "tok".into(),
            );
            c.listen_tcp = Some(addrs[i as usize]);
            c.peers = (0..3u32)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    id: j,
                    domain: domains[j as usize].into(),
                    addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
                })
                .collect();
            c.rpc_timeout_ms = 2000;
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        drop(held);
        let counted = |key: &str| -> Vec<usize> {
            (0..3)
                .filter(|&i| nodes[i].rates.lock().contains_key(key))
                .collect()
        };
        let members: Vec<Member> = (0..3u32)
            .map(|i| Member {
                id: i,
                domain: domains[i as usize].into(),
                addr: String::new(),
            })
            .collect();
        // keys that start at each node of the list
        let mut firsts = std::collections::BTreeMap::new();
        for n in 0..256 {
            let key = format!("token/{n}");
            firsts.entry(rate_order(&members, &key)[0]).or_insert(key);
        }
        assert_eq!(firsts.len(), 3);
        for (first, key) in &firsts {
            for node in &nodes {
                // (the first call is the key's: a burst's worth is free, so none waits)
                assert_eq!(node.admit_rate(key, 1_000_000, 10, false).await, Some(0));
            }
            assert_eq!(counted(key), [*first as usize], "{key}");
        }
        // and a node asked as a peer counts it where it is, and asks no one
        let key = "token/local";
        nodes[2].admit_rate(key, 1_000_000, 10, true).await.unwrap();
        assert_eq!(counted(key), [2]);
    }

    /// Why: every node and gateway must pick the same node to count a rate, whatever order
    /// its list is in, or the rate is counted twice (crates/models/src/rate.rs,
    /// `shared_order`); and a key must pick its node by its digest, or every rate of the
    /// cluster is counted on the lowest node (a mutant of `rate_order`: `if !ids.is_empty()`
    /// without its `!`, which never turned a list, and divided by zero for none).
    #[test]
    fn a_rate_s_order_is_the_lists_ids_turned_by_its_key_whatever_order_the_list_is_in() {
        let list = |ids: &[u32]| -> Vec<Member> {
            let member = |&id| Member {
                id,
                domain: format!("d{id}"),
                addr: String::new(),
            };
            ids.iter().map(member).collect()
        };
        assert!(rate_order(&[], "token/a").is_empty());
        let order = rate_order(&list(&[2, 0, 1]), "token/a");
        assert_eq!(order, rate_order(&list(&[1, 2, 0]), "token/a"));
        // (the ids in turn, from wherever the key starts)
        assert_eq!(order.len(), 3);
        assert!(
            order.windows(2).all(|w| (w[0] + 1) % 3 == w[1]),
            "{order:?}"
        );
        // and the keys start all over the list
        let firsts: std::collections::BTreeSet<u32> = (0..64)
            .map(|i| rate_order(&list(&[0, 1, 2]), &format!("token/{i}"))[0])
            .collect();
        assert_eq!(firsts.len(), 3, "{firsts:?}");
    }

    /// Why: what a counter owes is measured from now. At time 0 an owed second and a second
    /// of time since the start are the same number, which hid a rate change that took the
    /// debt from the wrong end (a mutant of `admit_at`: `-` to `+`). Half a second owed at
    /// ten seconds, at twice the rate, is a quarter second owed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rate_of_zero_is_refused_at_the_open() {
        // Why: a rate of 0 would refuse every append of the token for ever; a tenant that may
        // not write is said with `write: false`.
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.tokens[0].append_bytes_per_s = Some(0);
        assert!(Node::open(c).await.is_err());
        let json = r#"{"token":"t","prefixes":["a/"],"append_bytes_per_s":1000}"#;
        let t: TokenConfig = serde_json::from_str(json).unwrap();
        assert_eq!(t.append_bytes_per_s, Some(1000));
        let t: TokenConfig = serde_json::from_str(r#"{"token":"t","prefixes":["a/"]}"#).unwrap();
        assert_eq!(t.append_bytes_per_s, None);
    }
}

#[cfg(test)]
mod props {

    use super::*;

    use proptest::prelude::*;

    /// Why: a peer's answer names the batch it is about by its CRC (`Ack::crc`), a refusal
    /// too: the origin goes by an answer only for the bytes it sent. Bytes that are no batch
    /// are refused under their last four, and fewer than four under none, never a panic.
    #[tokio::test]
    async fn a_replica_that_is_no_batch_is_refused_under_its_own_crc() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        for (bytes, crc) in [(vec![], 0), (vec![1, 2, 3], 0), (vec![9; 40], 0x0909_0909)] {
            let ack = node
                .replicate(Bytes::from(bytes.clone()), true, (1, 0), None)
                .await;
            assert_eq!((ack.status, ack.crc), (AckStatus::Rejected, crc));
            // and a client's: no stream to place it by, so no node to send it to
            let ack = node.append(1, Bytes::from(bytes)).await;
            assert_eq!((ack.status, ack.crc), (AckStatus::Rejected, crc));
        }
    }

    /// Why: a node serves a peer's inventory on the thread that serves its appends, and a
    /// page's work (the frontier of every log it names, and its JSON both ways) runs there
    /// without a break. With 50k streams a page of 16k records named 16k logs, and appends
    /// waited behind it: p99 ack 78 ms, 42 ms with pages of 256. A page names at most
    /// `INVENTORY_PAGE` logs whatever the peer asks, and the pages still name every log the
    /// node wrote.
    #[tokio::test]
    async fn an_inventory_page_is_short_and_the_pages_name_every_log() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        (c.dormant_after_ms, c.hot_streams_bytes, c.segment_size) = (0, 0, 8 << 10);
        let node = Node::open(c).await.unwrap();
        let n = 2_500;
        for i in 0..n {
            let log = LogId {
                stream: format!("s{i}"),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
            assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
        }
        // (its streams on disk, their batches out of RAM with the segments a filler seals: a
        // node of 2,500 streams, not of the few in RAM)
        let filler = LogId {
            stream: "filler".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..20 {
            let b = Batch::encode(&filler, seq, &[(seq, &[0u8; 2_000][..])]).unwrap();
            assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
        }
        node.local.apply_retention().await.unwrap();
        let hot = node.local.store.streams_in_ram().len();
        assert!(hot < 100, "{hot} streams in RAM");
        let (mut from, mut incarnation, mut named) = (0, 0, std::collections::BTreeSet::new());
        loop {
            let ask = Control::Inventory {
                from,
                max: u32::MAX,
                incarnation,
                format: 0,
                asker: 0,
            };
            let ControlResp::Inventory(inv) = node.control(ask, Ident::Client).await.unwrap()
            else {
                panic!("not an inventory");
            };
            let logs = inv.logs.len();
            assert!(
                logs <= super::super::INVENTORY_PAGE,
                "a page of {logs} logs"
            );
            assert!(
                inv.next > from || inv.next >= inv.end,
                "no progress at {from}"
            );
            named.extend(inv.logs.into_iter().map(|f| f.log.stream));
            (from, incarnation) = (inv.next, inv.incarnation);
            if from >= inv.end {
                break;
            }
        }
        assert_eq!(named.len(), n + 1);
    }

    /// Why: a page's work is a frontier per log it names (`Store::inventory`), and repair
    /// follows every record a peer logs. Pages cut at 256 records named ~256 logs each at 1k
    /// streams, a frontier per record, where 16k-record pages had named each log once: 1k
    /// streams lost 11% of their throughput (a broker benchmark at 8723caa). Following
    /// 4 records of each of 1,000 streams costs at most a frontier per stream.
    #[tokio::test]
    async fn an_inventory_of_1k_streams_names_each_once_not_a_frontier_per_record() {
        let d = tempfile::tempdir().unwrap();
        let c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        let node = Node::open(c).await.unwrap();
        let (streams, rounds) = (1_000, 4);
        for seq in 0..rounds {
            for s in 0..streams {
                let log = LogId {
                    stream: format!("s{s}"),
                    writer: "w".into(),
                    epoch: 1,
                };
                let b = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
                assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
            }
        }
        let (mut from, mut incarnation, mut frontiers) = (0, 0, 0);
        loop {
            let ask = Control::Inventory {
                from,
                max: u32::MAX,
                incarnation,
                format: 0,
                asker: 0,
            };
            let ControlResp::Inventory(inv) = node.control(ask, Ident::Client).await.unwrap()
            else {
                panic!("not an inventory");
            };
            frontiers += inv.logs.len();
            (from, incarnation) = (inv.next, inv.incarnation);
            if from >= inv.end {
                break;
            }
        }
        let records = streams * rounds as usize;
        assert!(
            frontiers <= streams,
            "{frontiers} frontiers for {records} records of {streams} streams"
        );
    }

    /// Why: repair's inventory answers cost a node more as JSON than all its other control
    /// traffic (50k streams, one subscriber each), so they are binary. A peer that asks for
    /// another format (one before the binary format sends none, and reads only JSON; no release
    /// kept since, features/upgrade.feature) is refused, loudly, not answered in a format it
    /// cannot read.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
        let ask = async |format| {
            let c = Control::Inventory {
                from: 0,
                max: 8,
                incarnation: 0,
                format,
                asker: 0,
            };
            let body = Bytes::from(serde_json::to_vec(&c).unwrap());
            let f = Frame::new(Kind::Control, 1, body);
            node.handle(f, Ident::Peer(1, 0)).await.unwrap().body
        };
        let binary = ask(INVENTORY_FORMAT).await;
        assert!(binary.starts_with(b"PCI\x01"), "{binary:?}");
        let read = Inventory::decode(&binary).unwrap();
        assert_eq!(read.logs.iter().map(|f| &f.log).collect::<Vec<_>>(), [&log]);
        // (as a node before the binary format sends it, which no release kept since does: no
        // `format`) refused, naming the format
        let c = br#"{"op":"inventory","from":0,"max":8,"incarnation":0}"#;
        let f = Frame::new(Kind::Control, 1, Bytes::from_static(c));
        let e = format!("{:#}", node.handle(f, Ident::Peer(1, 0)).await.unwrap_err());
        assert!(
            e.contains("format 0") && e.contains("answers in format 1"),
            "{e}"
        );
    }

    /// Why: the cluster's hook answers any request it is passed. One the local node answers
    /// itself goes back to it (`control_cluster`), rather than being refused.
    #[tokio::test]
    async fn the_cluster_s_hook_passes_a_local_request_back_to_the_local_node() {
        let d = tempfile::tempdir().unwrap();
        let c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        let node = Node::open(c).await.unwrap();
        let hook: Arc<dyn ext::Ext> = node.clone();
        let said = hook.control(Control::Status, Ident::Client).await.unwrap();
        assert!(matches!(said, ControlResp::Status(_)), "{said:?}");
    }

    /// Why: a byte-identical retry is a duplicate, whatever the config says today.
    /// A batch stored while segments were larger was refused as too large when it was sent
    /// again after `segment_size` was lowered: a client whose first attempt's answer was lost
    /// was told `Rejected` (nothing stored) of a batch the node holds, and a peer's copy went
    /// uncounted. Only a batch the node does not hold is refused for its size.
    #[tokio::test]
    async fn a_retry_of_a_batch_stored_under_larger_segments_is_a_duplicate() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let log = |writer: &str| LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        let big = vec![7u8; 40 << 10];
        let mine = Batch::encode(&log("w"), 0, &[(0, &big)]).unwrap();
        let peers = Batch::encode(&log("peer"), 0, &[(0, &big)]).unwrap();
        let node = Node::open(c.clone()).await.unwrap();
        assert_eq!(node.append(1, mine.clone()).await.status, AckStatus::Ok);
        assert_eq!(
            node.replicate(peers.clone(), true, (1, 0), None)
                .await
                .status,
            AckStatus::Ok
        );
        drop(node);
        c.segment_size = 16 << 10;
        let node = Node::open(c).await.unwrap();
        assert!(node.append(1, mine).await.is_success(), "a client's retry");
        let ack = node.replicate(peers, true, (1, 0), None).await;
        assert_eq!(ack.status, AckStatus::Duplicate, "a peer's retry");
        // what it does not hold is still refused for its size, from a client and from a peer
        for writer in ["w2", "peer2"] {
            let new = Batch::encode(&log(writer), 0, &[(0, &big)]).unwrap();
            assert_eq!(
                node.append(1, new.clone()).await.status,
                AckStatus::Rejected
            );
            assert_eq!(
                node.replicate(new, true, (1, 0), None).await.status,
                AckStatus::Rejected
            );
        }
        assert!(!node.local.is_fatal());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Why: a batch within the batch cap that no segment of this node can hold (8 MiB
        /// batches on 8 MiB segments: the nightly harness's disk-full and compaction scenarios)
        /// was answered `Unknown`, so its client retried every node until its deadline (the
        /// `Unknown` append of SESSION-LOG §8), and with dedup ids claimed it fenced the node,
        /// which exited. It is refused before any side effect, by the client's node and by a
        /// peer, and the node goes on taking what fits.
        #[test]
        fn a_batch_no_segment_can_hold_is_refused_and_the_node_goes_on(
            seg_kib in prop::sample::select(vec![16u64, 64]),
            over in -64i64..64,
            keyed in any::<bool>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.segment_size = seg_kib << 10;
                let node = Node::open(c).await.unwrap();
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                // the rule spelled out: a record of the batch, its key the longer (replacing) one
                let room = (seg_kib << 10) as usize - icecore_storage::SEG_HEADER as usize;
                let record = |bytes: usize| {
                    let key = encode_replacing_key(&log).len();
                    icecore_storage::record::encoded_len(key, bytes)
                };
                let empty = Batch::encode_keyed(&log, 0, &[(0, b"k", b"")]).unwrap().len();
                let target = (room as i64 + over).max(empty as i64 + 1) as usize;
                let payload = vec![7u8; (0..).find(|&p| record(empty + p) >= target).unwrap()];
                let b = match keyed {
                    true => Batch::encode_keyed(&log, 0, &[(0, b"k", &payload)]).unwrap(),
                    false => Batch::encode(&log, 0, &[(0, &payload)]).unwrap(),
                };
                let fits = record(b.len()) <= room;
                let ack = node.append(1, b.clone()).await;
                let want = if fits { AckStatus::Ok } else { AckStatus::Rejected };
                prop_assert_eq!(ack.status, want, "{} bytes, room {}", b.len(), room);
                let log2 = LogId { writer: "peer".into(), ..log.clone() };
                let b2 = match keyed {
                    true => Batch::encode_keyed(&log2, 0, &[(0, b"k2", &payload)]).unwrap(),
                    false => Batch::encode(&log2, 0, &[(0, &payload)]).unwrap(),
                };
                // (its writer's name is longer: it fits by its own bytes)
                let want = if record(b2.len()) <= room { AckStatus::Ok } else { AckStatus::Rejected };
                prop_assert_eq!(node.replicate(b2, true, (1, 0), None).await.status, want);
                prop_assert!(!node.local.is_fatal());
                let small = Batch::encode_keyed(&log, 1, &[(1, b"k3", b"x")]).unwrap();
                prop_assert_eq!(node.append(1, small).await.status, AckStatus::Ok);
                Ok(())
            })?;
        }

        /// Why: a replica that refuses a batch (here a conflict: it holds other bytes under the
        /// identity) stores none of its events, so it must not remember their dedup keys: it
        /// did, and dropped a later batch's events with those keys as duplicates of events it
        /// never stored, then acknowledged that batch (`mesh/MC_dedup_refused`,
        /// `DedupLosesNothing`).
        #[test]
        fn a_refused_replica_drops_no_later_event_as_its_duplicate(key in 0u8..4) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.segment_size = 64 << 10;
                let node = Node::open(c).await.unwrap();
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                let held = Batch::encode_keyed(&log, 0, &[(0, b"held", b"v")]).unwrap();
                prop_assert_eq!(node.append(1, held).await.status, AckStatus::Ok);
                let k = [b'k', key];
                let other = Batch::encode_keyed(&log, 0, &[(0, &k, b"x")]).unwrap();
                prop_assert_eq!(node.replicate(other, true, (1, 0), None).await.status, AckStatus::Conflict);
                let log2 = LogId { writer: "w2".into(), ..log.clone() };
                let later = Batch::encode_keyed(&log2, 0, &[(0, &k, b"later")]).unwrap();
                prop_assert_eq!(node.append(1, later).await.status, AckStatus::Ok);
                let stored = node.local.store.log_batches(&log2, 0, 1 << 20).unwrap();
                let kept: u64 = stored.into_iter().map(|b| Batch::parse(b).unwrap().kept()).sum();
                prop_assert_eq!(kept, 1, "the later event was dropped as a duplicate");
                Ok(())
            })?;
        }

        /// The known limit of dedup across a failover (the design notes, "Known limit"), pinned: a
        /// client's retry taken by a node that has not yet got the original (its copy still on
        /// the way: a peer timeout under load) keeps the event, and the original's copy then
        /// arrives as its origin decided. That node serves the event twice. This is what the
        /// SDK's model test `events_larger_than_a_batch_come_back_whole_once_and_in_order`
        /// met once on a saturated machine (300 ms peer timeouts, repair off): the design notes §8.
        #[test]
        fn a_resent_event_taken_before_its_original_s_copy_arrives_is_kept_twice(key in 0u8..4) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.segment_size = 64 << 10;
                let node = Node::open(c).await.unwrap();
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                let k = [b'k', key];
                // the application's resend, in a later batch, reaches this node first
                let resend = Batch::encode_keyed(&log, 1, &[(1, &k, b"event")]).unwrap();
                prop_assert_eq!(node.append(1, resend).await.status, AckStatus::Ok);
                let original = Batch::encode_keyed(&log, 0, &[(0, &k, b"event")]).unwrap();
                prop_assert_eq!(node.replicate(original, true, (1, 0), None).await.status, AckStatus::Ok);
                let stored = node.local.store.log_batches(&log, 0, 1 << 20).unwrap();
                let kept: u64 = stored.into_iter().map(|b| Batch::parse(b).unwrap().kept()).sum();
                prop_assert_eq!(kept, 2);
                Ok(())
            })?;
        }

        /// Every segment with a batch at or past `since` is scanned, and nothing before the last
        /// that is wholly older.
        #[test]
        fn the_dedup_window_starts_after_the_last_wholly_older_segment(
            gaps in proptest::collection::vec(0u64..3, 0..8),
            since in 0u64..12,
        ) {
            let (mut t, mut segs) = (0, vec![]);
            for (i, g) in gaps.iter().enumerate() {
                t += g;
                let base = 10 + 5 * i as u64;
                segs.push(icecore_storage::Sealed { base, end: base + 5, bytes: 1, max_time: t });
            }
            let at = window_start(&segs, 10, since);
            for s in &segs {
                prop_assert!(s.max_time < since || s.base >= at, "{s:?} skipped at {at}");
            }
            let last_older = segs.iter().filter(|s| s.max_time < since).map(|s| s.end).max();
            prop_assert_eq!(at, last_older.unwrap_or(10));
        }
    }
}

/// Property tests of a list's pages (`merge_pages`).
#[cfg(test)]
mod props_list {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    proptest! {
        /// Why: a stream is on some of the nodes, and each node gives the first names it
        /// holds. A page made of those must not pass over a name that a node with more to
        /// say has not reached yet: paging to the end names every stream of every node, once,
        /// in order, whatever the page size and however the streams are spread.
        #[test]
        fn paging_through_the_nodes_pages_names_every_stream_once_in_order(
            nodes in prop::collection::vec(prop::collection::btree_set("[ab/]{1,3}", 0..12), 1..5),
            limit in 1usize..5,
        ) {
            let all: Vec<String> = (nodes.iter().flatten().cloned().collect::<BTreeSet<_>>()).into_iter().collect();
            let (mut got, mut after) = (Vec::<String>::new(), String::new());
            loop {
                let page = |n: &BTreeSet<String>| {
                    let rest: Vec<String> = n.iter().filter(|x| **x > after).cloned().collect();
                    let more = rest.len() > limit;
                    (rest.into_iter().take(limit).collect::<Vec<_>>(), more)
                };
                let (names, more) = merge_pages(nodes.iter().map(page).collect(), limit);
                prop_assert!(names.len() <= limit);
                prop_assert!(!more || !names.is_empty(), "more, and no name to page from");
                after = names.last().cloned().unwrap_or(after);
                got.extend(names);
                if !more {
                    break;
                }
            }
            prop_assert_eq!(got, all);
        }
    }
}

/// The lists a node went by since it last settled (`PlacementFile::since`, an earlier change; crates/models/
/// src/owned.rs, OwnedLists rule `lists_kept`).
#[cfg(test)]
mod props_since {
    use super::*;
    use proptest::prelude::*;

    fn member(id: u32) -> Member {
        Member {
            id,
            domain: format!("d{id}"),
            addr: format!("tcp://127.0.0.1:{}", 1 + id),
        }
    }

    proptest! {
        /// Why: a node new to an owned stream refuses a promise until it has settled, across a
        /// restart too; a record that forgot the lists before it settled would let it promise
        /// a copy short of what the stream's earlier nodes acknowledged. Of format 4 it keeps
        /// them as they were, with their versions; one of format 3 reads each as its config's
        /// (version 0, which places nothing: `config_unsettled`). One of format 2 (a release
        /// before the N-1 one) is refused naming its format and what to do, as is a format this
        /// node does not know: never read short.
        #[test]
        fn a_placement_keeps_the_lists_since_the_node_last_settled(
            lists in prop::collection::vec((0u64..9, prop::collection::btree_set(0u32..6, 1..6)), 0..4),
            copies in 1u8..4,
        ) {
            let cfg = NodeConfig::single(0, "d0", "/nowhere".into(), "tok".into());
            let rules = Rules { target_copies: copies, ..cfg.rules() };
            let since: Vec<Listed> = (lists.iter())
                .map(|(v, l)| Listed { version: *v, nodes: l.iter().copied().map(member).collect(), rules: rules.clone() })
                .collect();
            let f = PlacementFile {
                format: PLACEMENT_FORMAT,
                version: 7,
                nodes: (0..3).map(member).collect(),
                rules: rules.clone(),
                handed_off: since.is_empty(),
                since: since.clone(),
            };
            let mut v = serde_json::to_value(&f).unwrap();
            let (m, handed_off, got) = decode_placement(&cfg, &serde_json::to_vec(&v).unwrap()).unwrap();
            prop_assert_eq!((m.version, handed_off), (7, since.is_empty()));
            prop_assert_eq!(&got, &since);
            v["format"] = 3.into();
            for l in v["since"].as_array_mut().unwrap() {
                l.as_object_mut().unwrap().remove("version");
            }
            let (_, _, got) = decode_placement(&cfg, &serde_json::to_vec(&v).unwrap()).unwrap();
            let config: Vec<Listed> = since.iter().map(|l| Listed { version: 0, ..l.clone() }).collect();
            prop_assert_eq!(&got, &config);
            v["format"] = 2.into();
            v.as_object_mut().unwrap().remove("since");
            let why = decode_placement(&cfg, &serde_json::to_vec(&v).unwrap()).err().map(|e| format!("{e:#}")).unwrap_or_default();
            prop_assert!(why.contains("format 2") && why.contains("reads 3 to 4") && why.contains("a release before"), "{}", why);
            v["format"] = (PLACEMENT_FORMAT + 1).into();
            prop_assert!(decode_placement(&cfg, &serde_json::to_vec(&v).unwrap()).is_err());
        }

        /// Why: a node asks an earlier list for a stream's nodes (`pull_copies`), and decides by
        /// it whether it is new to the stream (`gained`): the nodes of a stream by a list are
        /// as many as its copies, in distinct failure domains, of the list alone, and the same
        /// whatever order the list names them in.
        #[test]
        fn a_list_places_a_stream_on_as_many_of_its_nodes_whatever_their_order(
            ids in prop::collection::btree_set(0u32..8, 1..8),
            copies in 1u8..4,
            stream in "[a-z]{1,6}",
        ) {
            let cfg = NodeConfig::single(0, "d0", "/nowhere".into(), "tok".into());
            let rules = Rules { target_copies: copies, ..cfg.rules() };
            let nodes: Vec<Member> = ids.iter().copied().map(member).collect();
            let on = placed_by(&stream, &nodes, &rules);
            prop_assert_eq!(on.len(), nodes.len().min(copies as usize));
            prop_assert!(on.iter().all(|i| ids.contains(i)));
            let back: Vec<Member> = nodes.iter().rev().cloned().collect();
            prop_assert_eq!(placed_by(&stream, &back, &rules), on);
        }
    }
}

/// The off-site archive on real nodes (crates/cluster/src/archive.rs; the Archive model in crates/models/src/archive.rs):
/// two nodes of one list that are given the same logs, as replication gives them, a `file://`
/// store behind a fault switch, and a restore of an empty node from that store alone.
#[cfg(test)]
mod model_archive {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    use crate::archive::{Archive, DEFAULT, Dest, ObjectStoreConfig, Restored};

    use proptest::prelude::*;


    /// The first keeps a retention of its own; the others what the node's cap leaves.
    const STREAMS: [&str; 3] = ["kept", "plain", "other"];

    /// The tests' takeover bound: longer than any run on any machine, so a heartbeat lapses
    /// only when a test moves the store's clock on (`Faults::ahead`), and a look ends only
    /// when one moves the look's (`Faults::lag`). A starved runner is slow, never late.
    const BOUND: u64 = 3_600_000;

    fn at(store: &std::path::Path) -> ObjectStoreConfig {
        let url = format!("file://{}", store.display());
        // (no stream split to a pack of its own: these count a pass's packs; splitting is
        // `tier::props_tier`'s and `features/object_store.feature`'s)
        let c = serde_json::json!({
            "url": url, "takeover_ms": BOUND, "compact_grace_ms": 0, "split_stream_bytes": 0,
        });
        serde_json::from_value(c).unwrap()
    }

    /// Node `id` of a cluster of two (its peer is listed, and never answers).
    fn config(id: u32, data: &std::path::Path, store: &std::path::Path) -> NodeConfig {
        let mut c =
            icecore_node::test_util::single(id, ["a", "b"][id as usize], data.into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1 - id,
            domain: ["a", "b"][1 - id as usize].into(),
            addr: "tcp://127.0.0.1:1".parse().unwrap(),
        }];
        (c.rpc_timeout_ms, c.segment_size, c.retention_bytes) = (50, 64 << 10, Some(192 << 10));
        let own = StreamConfig {
            retention_bytes: Some(40 << 10),
            ..Default::default()
        };
        c.streams.insert(STREAMS[0].into(), own);
        c.object_store = Some(at(store));
        c
    }

    fn log_of(stream: &str, epoch: u64) -> LogId {
        LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch,
        }
    }

    fn batch(log: &LogId, seq: u64) -> Bytes {
        Batch::encode(log, seq, &[(seq, &payload(log, seq)[..])]).unwrap()
    }

    fn payload(log: &LogId, seq: u64) -> Vec<u8> {
        // (bytes no compression shrinks: a chunk's are put compressed, and the tests count
        // packs' sizes and find a batch's bytes in them)
        let mut x = (seq << 32 | log.epoch).wrapping_add(0x9e37_79b9_7f4a_7c15);
        let payload: Vec<u8> = (0..6000)
            .map(|_| {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (x >> 56) as u8
            })
            .collect();
        payload
    }

    /// The node is given the log's batches `from..to`, as replication or repair gives them.
    async fn give(node: &Node, log: &LogId, seqs: std::ops::Range<u64>) {
        let batches: Vec<Batch> = seqs
            .map(|seq| Batch::parse(batch(log, seq)).unwrap())
            .collect();
        for held in node.local.take(&batches).await.unwrap() {
            assert_eq!(held, Ok(true));
        }
    }

    /// The node is given the stream's delete below `epoch`, as its record reaches a node of
    /// the stream (`Node::delete_stream` on another, which this one's peer is not here to
    /// acknowledge).
    async fn delete(node: &Node, stream: &str, epoch: u64) {
        let seq = node.local.floor_seq.fetch_add(1, Ordering::Relaxed);
        let record = Batch::encode(
            &node.local.floor_log,
            seq,
            &[(0, &encode_floor(stream, epoch))],
        );
        let record = Batch::parse(record.unwrap()).unwrap();
        assert_eq!(node.local.take(&[record]).await.unwrap(), [Ok(true)]);
    }

    /// Why: an archive pass puts chunks, deletes a tenant's objects and compacts packs: a
    /// fenced node changes nothing it stores until it restarts (an earlier change's review), off-site
    /// neither. Unfenced, the same pass puts the stream's chunks.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_fenced_node_archives_nothing() {
        let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, data.path(), store.path()))
            .await
            .unwrap();
        give(&node, &log_of(STREAMS[1], 1), 0..20).await;
        let files = || walk(store.path()).len();
        node.local.fence().store(true, Ordering::Release);
        node.archive_pass().await.unwrap();
        assert_eq!(files(), 0);
        node.local.fence().store(false, Ordering::Release);
        node.archive_pass().await.unwrap();
        assert!(files() > 0);
    }

    #[cfg(feature = "enterprise")]
    fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
        (entries.map(|e| e.path()))
            .flat_map(|p| if p.is_dir() { walk(&p) } else { vec![p] })
            .collect()
    }

    /// The stream's batches as the node serves them to a reader from the start.
    fn read(node: &Node, stream: &str) -> Vec<Bytes> {
        let (mut out, mut cursor) = (vec![], Default::default());
        loop {
            let (batches, next) = node
                .local
                .store
                .read_cursor(stream, &cursor, 1 << 20)
                .unwrap();
            if batches.is_empty() {
                return out;
            }
            out.extend(batches);
            cursor = next;
        }
    }

    /// An empty node of its own restored from what `store` holds.
    async fn restored(
        store: &std::path::Path,
        tenant: Option<&str>,
        lossy: bool,
    ) -> Result<(tempfile::TempDir, Arc<Node>, Restored)> {
        let data = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", data.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let node = Node::open(c).await.unwrap();
        let did = (Archive::open(&at(store))?.restore(&node, tenant, lossy)).await?;
        Ok((data, node, did))
    }

    fn dest(node: &Node) -> &Dest {
        &node.archive.as_ref().unwrap().dests[DEFAULT]
    }

    fn stat(node: &Node, of: impl Fn(&crate::archive::Stats) -> &AtomicU64) -> u64 {
        of(&dest(node).packer.stats).load(Ordering::Relaxed)
    }

    /// The packs under `dir` (a store, or a scope of it), by their paths, in order.
    fn packs(dir: &std::path::Path) -> Vec<PathBuf> {
        fn walk(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                match e.path().is_dir() {
                    true => walk(&e.path(), out),
                    false => out.push(e.path()),
                }
            }
        }
        let mut out = vec![];
        walk(dir, &mut out);
        out.retain(|p| p.components().any(|c| c.as_os_str() == "pack"));
        out.sort();
        out
    }

    /// The sequences of each log's live chunks under `dir`, by the packs' indexes and marks
    /// (`Stored::dead`: a chunk a tomb, a floor or a newer generation says is dead is none, as
    /// a restore takes it). A pack whose index does not read (a torn PUT, gone at the next look
    /// at everything) names nothing: a restore takes it for none.
    fn ranges(dir: &std::path::Path) -> BTreeMap<LogId, Vec<(u64, u64)>> {
        use crate::archive::{Entry, Held, Stored};
        let mut view: BTreeMap<LogId, Stored> = BTreeMap::new();
        for (at, path) in packs(dir).iter().enumerate() {
            let b = std::fs::read(path).unwrap_or_default();
            let index = crate::archive::pack_index(&b, b.len() as u64);
            for (log, entry) in index.into_iter().flatten() {
                let s = view.entry(log).or_default();
                match entry {
                    Entry::Chunk {
                        from,
                        to,
                        begin,
                        era,
                        ..
                    } => s.chunks.push(Held {
                        from,
                        to,
                        begin,
                        era,
                        at,
                    }),
                    Entry::Floor(f) => s.floors.push((f, at)),
                    Entry::Tomb => s.tombs.push(at),
                }
            }
        }
        let mut out: BTreeMap<LogId, Vec<(u64, u64)>> = BTreeMap::new();
        for (log, s) in view {
            let mut live: Vec<_> = (s.chunks.iter())
                .filter(|c| !s.dead(c))
                .map(|c| (c.from, c.to))
                .collect();
            live.sort();
            live.dedup();
            if !live.is_empty() {
                out.insert(log, live);
            }
        }
        out
    }

    /// The node put no heartbeat for ten minutes: the others take it for gone.
    fn stale(store: &std::path::Path, id: u32) {
        let then = std::time::SystemTime::now() - Duration::from_millis(2 * BOUND);
        let path = store.join(format!("_/nodes/{id}"));
        if let Ok(beat) = std::fs::File::options().write(true).open(path) {
            beat.set_modified(then).unwrap();
        }
    }

    /// A byte of the pack's last chunk changed (not of its index: the pack is still named).
    fn flip(path: &std::path::Path) {
        let mut b = std::fs::read(path).unwrap();
        let at = b.len() - 10;
        b[at] ^= 1;
        std::fs::write(path, b).unwrap();
    }

    /// A pack of one chunk of `log`, `from..to` put where the log began at `begin`, under
    /// scope `_` of `store` as node 9 names its `n`th.
    fn put_pack(
        store: &std::path::Path,
        n: u64,
        log: &LogId,
        (from, to, begin): (u64, u64, u64),
        bytes: Vec<u8>,
    ) -> PathBuf {
        let item = crate::archive::Item::Chunk {
            from,
            to,
            begin,
            era: 0,
            bytes: bytes.into(),
        };
        let pack = crate::archive::encode_pack(&[(log.clone(), item)], false);
        let dir = store.join("_/pack");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!(
            "{:013}-9-{n}.{}",
            crate::store::now_ms(),
            pack.len()
        ));
        std::fs::write(&path, pack).unwrap();
        path
    }

    /// Two nodes of one list over one store, in the order of `stream`'s list.
    async fn pair(
        stream: &str,
    ) -> (
        Vec<tempfile::TempDir>,
        tempfile::TempDir,
        Arc<Node>,
        Arc<Node>,
    ) {
        pair_with(stream, |_| {}).await
    }

    /// `pair`, each node's config changed by `edit`.
    async fn pair_with(
        stream: &str,
        edit: impl Fn(&mut NodeConfig),
    ) -> (
        Vec<tempfile::TempDir>,
        tempfile::TempDir,
        Arc<Node>,
        Arc<Node>,
    ) {
        let store = tempfile::tempdir().unwrap();
        let dirs = vec![tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let mut nodes = vec![];
        for id in 0..2 {
            let mut c = config(id, dirs[id as usize].path(), store.path());
            edit(&mut c);
            nodes.push(Node::open(c).await.unwrap());
        }
        let first = nodes[0].archive_list(stream)[0] as usize;
        let (a, b) = (nodes[first].clone(), nodes[1 - first].clone());
        (dirs, store, a, b)
    }

    /// Why: the archive is one place, and its bytes are the owner's to pay for. Every node
    /// of a stream holds its batches, and one of them archives it: the first of the
    /// stream's list whose heartbeat is fresh. The store holds each batch once, however
    /// many nodes pass, and a restore gives the log back (the Archive model: First, Single).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_is_in_the_archive_once_though_every_node_holds_it() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        for from in [0, 4] {
            for node in [&a, &b] {
                give(node, &log, from..from + 4).await;
            }
            // (the second in the list first: it sees no heartbeat but its own, and the
            // first's when that one has passed)
            b.archive_pass().await.unwrap();
            a.archive_pass().await.unwrap();
            b.archive_pass().await.unwrap();
        }
        let held = ranges(store.path());
        let all: Vec<(u64, u64)> = held.into_values().flatten().collect();
        let (mut covered, mut next) = (0, 0);
        for (from, to) in all {
            assert_eq!(from, next, "a hole, or a sequence twice");
            (covered, next) = (covered + to - from, to);
        }
        assert_eq!(covered, 8);
        // (what the second put before it saw the first is the one overlap there is)
        assert!(stat(&a, |s| &s.chunks) >= 1);
        let logical: u64 = (0..8).map(|seq| batch(&log, seq).len() as u64).sum();
        let stored: u64 = (packs(store.path()).iter())
            .map(|p| std::fs::metadata(p).unwrap().len())
            .sum();
        assert!(stored < logical + 1024, "{stored} bytes for {logical}");
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
        assert_eq!((did.logs, did.unread.len()), (1, 0));
    }

    /// Why: there is no failure detector but the store. When the archiver's heartbeat is
    /// older than the bound, the next node of the list archives the stream from where the
    /// store's chunks end, not from the log's start; and the first, back, goes on from
    /// where the other got to (the Archive model: Resume, Lapse, Yield, Ahead).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_node_takes_over_from_what_the_store_holds_and_gives_back() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        for node in [&a, &b] {
            give(node, &log, 0..4).await;
        }
        a.archive_pass().await.unwrap();
        b.archive_pass().await.unwrap();
        assert_eq!((stat(&a, |s| &s.chunks), stat(&b, |s| &s.chunks)), (1, 0));
        // the archiver is gone: within the bound nothing changes, past it the other goes on
        give(&b, &log, 4..8).await;
        b.archive_pass().await.unwrap();
        assert_eq!(stat(&b, |s| &s.chunks), 0, "the first is fresh");
        assert!(
            b.local
                .metrics()
                .contains("icecore_archive_lag_seconds{destination=\"default\"} 0\n")
        );
        stale(store.path(), a.local.cfg.id);
        b.archive_pass().await.unwrap();
        assert_eq!(
            (stat(&b, |s| &s.chunks), stat(&b, |s| &s.takeovers)),
            (1, 1)
        );
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 4), (4, 8)]);
        // the first is back, and holds the rest by then
        give(&a, &log, 4..12).await;
        give(&b, &log, 8..12).await;
        dest(&a).packer.faults.lock().away = true;
        a.archive_pass().await.unwrap();
        // (back from a lapse, it puts nothing until the other has looked again: Handover)
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 4), (4, 8)]);
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 4), (4, 8), (8, 12)]);
        assert_eq!((stat(&a, |s| &s.chunks), stat(&b, |s| &s.chunks)), (2, 1));
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(read(&twin, STREAMS[1]).len(), 12);
    }

    /// Why: the deletion bound with packs (docs/ARCHITECTURE.md, "Deletes followed to every
    /// copy"). A log's chunks can be in the packs of a node that archived it once and does not
    /// now (the first of the list came back: Handover), and is fresh. The archiver's tomb must
    /// reach those packs within the bound, as it reaches every object of the log without packs.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_reaches_the_packs_of_a_fresh_node_that_archived_the_log_before() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&b, &log, 0..4).await;
        // the first of the list is not there yet: the other packs the log
        b.archive_pass().await.unwrap();
        // it comes, and (once the other has looked again) archives the log itself
        give(&a, &log, 0..4).await;
        a.archive_pass().await.unwrap();
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        let chunks_of = |log: &LogId| -> usize {
            (packs(store.path()).iter())
                .map(|p| {
                    let b = std::fs::read(p).unwrap();
                    let index = crate::archive::pack_index(&b, b.len() as u64).unwrap();
                    let chunk = |e: &(LogId, crate::archive::Entry)| {
                        e.0 == *log && matches!(e.1, crate::archive::Entry::Chunk { .. })
                    };
                    index.iter().filter(|e| chunk(e)).count()
                })
                .sum()
        };
        assert!(chunks_of(&log) > 0, "the other's pack holds the log");
        delete(&a, STREAMS[1], 2).await;
        delete(&b, STREAMS[1], 2).await;
        for _ in 0..3 {
            a.archive_pass().await.unwrap();
            b.archive_pass().await.unwrap();
        }
        assert_eq!(chunks_of(&log), 0, "a deleted log's chunks left in a pack");
    }

    /// Why: compaction drops a log's chunks only once the store holds its delete (icecore-models
    /// `archive_pack`, `by_record`). A node that holds the delete and packed the log before
    /// puts the tomb itself, then compacts: with the archiver away, a restore still leaves the
    /// log out, where chunks dropped on the node's word alone would leave the archiver's chunk
    /// of it behind a hole.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_holds_a_delete_puts_its_tomb_before_it_compacts() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&b, &log, 0..4).await;
        b.archive_pass().await.unwrap();
        give(&a, &log, 0..8).await;
        a.archive_pass().await.unwrap();
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        assert!(stored(store.path(), &log, 0) && stored(store.path(), &log, 4));
        // the delete, and the archiver cannot reach the store
        delete(&a, STREAMS[1], 2).await;
        delete(&b, STREAMS[1], 2).await;
        dest(&a).packer.faults.lock().down = true;
        b.archive_pass().await.unwrap();
        assert!(
            !stored(store.path(), &log, 0),
            "the other's packs rid of the log"
        );
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(
            (read(&twin, STREAMS[1]).len(), did.unread.len()),
            (0, 0),
            "{did:?}"
        );
    }

    /// Why: a node knows a chunk is in the store only by the store's answer and by reading
    /// its pack back. A PUT whose answer is lost, one that left less than the pack, and a store
    /// that is away each fail the pass and are counted, the lag shows what waits, and the
    /// next pass reads the packs for where the log's archive ends: nothing is put twice, and
    /// a pack cut short is removed (the Archive model: Confirm, Reads, Resume).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chunk_counts_only_once_the_store_gives_it_back() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..3).await;
        dest(&a).packer.faults.lock().down = true;
        assert!(a.archive_pass().await.is_err());
        assert_eq!(
            (stat(&a, |s| &s.failures), packs(store.path()).len()),
            (1, 0)
        );
        let lag = |node: &Node| {
            let m = node.local.metrics();
            let line = (m.lines()).find(|l| l.starts_with("icecore_archive_lag_seconds{"));
            line.unwrap()
                .rsplit(' ')
                .next()
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(lag(&a) > 0.0);
        dest(&a).packer.faults.lock().down = false;
        dest(&a).packer.faults.lock().unanswered = true;
        assert!(a.archive_pass().await.is_err());
        assert_eq!(packs(store.path()).len(), 1, "it arrived");
        a.archive_pass().await.unwrap();
        assert_eq!((packs(store.path()).len(), lag(&a)), (1, 0.0));
        give(&a, &log, 3..5).await;
        dest(&a).packer.faults.lock().tear = true;
        assert!(a.archive_pass().await.is_err());
        // (a torn pack is said: a strict restore refuses, a lossy one lists it, until the next
        // pass removes it and puts the chunk again: an earlier change)
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(format!("{e:#}").contains("cut short"), "{e:#}");
        let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
        assert_eq!((read(&twin, STREAMS[1]).len(), did.unread.len()), (3, 1));
        a.archive_pass().await.unwrap();
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 3), (3, 5)]);
        assert_eq!(stat(&a, |s| &s.failures), 3);
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
    }

    /// Why: retention never waits for the archive (a full disk stops appends, and a store
    /// that is away would fill it). What a node drops before any chunk holds it is lost to
    /// the archive, and the node says how much: the log goes on in the store from where
    /// the node has it, the chunks under the hole go, and a restore gives the log from
    /// there (the Archive model: Begin).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_retention_drops_while_the_store_is_away_is_counted() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..5).await;
        a.archive_pass().await.unwrap();
        dest(&a).packer.faults.lock().down = true;
        give(&a, &log, 5..80).await;
        assert!(a.archive_pass().await.is_err());
        a.local.apply_retention().await.unwrap();
        let ours = read(&a, STREAMS[1]);
        assert!(ours.len() < 60, "{}", ours.len());
        dest(&a).packer.faults.lock().down = false;
        a.archive_pass().await.unwrap();
        assert_eq!(stat(&a, |s| &s.skipped), 80 - ours.len() as u64 - 5);
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(
            held.first().map(|r| r.0),
            Some(80 - ours.len() as u64),
            "{held:?}"
        );
        assert_eq!(stat(&a, |s| &s.unknown_starts), 0);
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == ours);
        assert_eq!((did.starts, did.unread.len()), (1, 0));
    }

    /// Why: a store away from a log's first batch on lost what retention dropped before the
    /// first chunk, and nothing counted it: the count went by where the store's chunks ended,
    /// and there were none (the codebase audit of 2026-11-27, finding 5). A node knows where
    /// a log began from the first pass that looks at it, whether the store answers or not:
    /// what it drops above that before a chunk holds it is counted. A log it had trimmed
    /// before it first looked (the archive came later, or the node restarted) has a
    /// beginning it cannot vouch for: that is counted apart, and not as sequences.
    /// Why: a log this node holds from its first sequence when it first looks at it has a
    /// beginning it can vouch for: its first chunk counts no unknown start (`first_seen`).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_first_seen_from_its_start_has_no_unknown_start() {
        let (_dirs, _store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..4).await;
        a.archive_pass().await.unwrap();
        assert!(stat(&a, |s| &s.chunks) > 0);
        assert_eq!(stat(&a, |s| &s.unknown_starts), 0);
        assert_eq!(stat(&a, |s| &s.skipped), 0);
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_retention_drops_before_the_first_chunk_is_counted_or_said_unknown() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let (log, late) = (log_of(STREAMS[1], 1), log_of(STREAMS[1], 2));
        dest(&a).packer.faults.lock().down = true;
        give(&a, &log, 0..40).await;
        assert!(a.archive_pass().await.is_err());
        // (the second log is first looked at once retention has trimmed it)
        for seq in 0..40 {
            give(&a, &late, seq..seq + 1).await;
            give(&a, &log, 40 + seq..41 + seq).await;
        }
        a.local.apply_retention().await.unwrap();
        let (kept, kept_late) = (a.local.store.begins(&log).0, a.local.store.begins(&late).0);
        assert!(
            kept > 40 && kept_late > 0 && kept_late < 40,
            "{kept} {kept_late}"
        );
        dest(&a).packer.faults.lock().down = false;
        a.archive_pass().await.unwrap();
        let held = ranges(store.path());
        let first = |l: &LogId| held.get(l).and_then(|r| r.first()).map(|r| r.0);
        assert_eq!(
            (first(&log), first(&late)),
            (Some(kept), Some(kept_late)),
            "{held:?}"
        );
        assert_eq!(stat(&a, |s| &s.skipped), kept);
        assert_eq!(stat(&a, |s| &s.unknown_starts), 1);
        // and from there on what it drops of either is counted
        dest(&a).packer.faults.lock().down = true;
        give(&a, &late, 40..120).await;
        assert!(a.archive_pass().await.is_err());
        a.local.apply_retention().await.unwrap();
        dest(&a).packer.faults.lock().down = false;
        a.archive_pass().await.unwrap();
        let lost = a.local.store.begins(&late).0 - 40;
        assert!(lost > 0);
        assert_eq!(stat(&a, |s| &s.skipped), kept + lost);
        assert_eq!(stat(&a, |s| &s.unknown_starts), 1);
    }

    /// Why: under write caching a batch is written, and served, before its fsync, and a power
    /// cut takes back what was not fsynced. A pass syncs first and read on past that: a batch
    /// written while it put was put too, and could be in the archive and on no node (the
    /// codebase audit of 2026-11-27, finding 4). It puts only what lies below the LSN its sync
    /// returned (a batch replaced or copied since is past it too), and the next pass the
    /// rest (the Archive model: Bound, Synced).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_puts_only_what_its_sync_made_durable() {
        let (_dirs, store, a, _b) = pair_with(STREAMS[1], |c| c.flush_delay_ms = BOUND).await;
        let (before, log) = (log_of(STREAMS[1], 1), log_of(STREAMS[1], 2));
        give(&a, &before, 0..2).await;
        give(&a, &log, 0..2).await;
        let gate = crate::archive::Gate::default();
        dest(&a)
            .packer
            .faults
            .lock()
            .gates
            .insert("beat", gate.clone());
        let pass = {
            let a = a.clone();
            tokio::spawn(async move { a.archive_pass().await })
        };
        // held after its sync and heartbeat, before it reads a log: a batch is written, not
        // fsynced
        gate.reached.notified().await;
        give(&a, &log, 2..4).await;
        assert_eq!(read(&a, STREAMS[1]).len(), 6);
        gate.go.notify_one();
        pass.await.unwrap().unwrap();
        let held = || ranges(store.path()).into_values().collect::<Vec<_>>();
        assert_eq!(held(), [vec![(0, 2)], vec![(0, 2)]]);
        // (and it waits: the log is not archived to its end)
        assert!(
            a.archive
                .as_ref()
                .unwrap()
                .dirty
                .noted()
                .1
                .contains_key(&log)
        );
        a.archive_pass().await.unwrap();
        assert_eq!(held(), [vec![(0, 2)], vec![(0, 2), (2, 4)]]);
    }

    /// The chunk of `log`'s sequences 4..6, as a node puts it.
    fn encode_top(log: &LogId) -> Vec<u8> {
        crate::archive::encode_chunk(log, 4, 6, 0, &[batch(log, 4), batch(log, 5)], &[0, 0])
    }

    /// Why: a restore must not give back less than the archive should hold and say it is
    /// all. A chunk that does not read, an object that is missing under chunks that are
    /// there, and a name that is not the archive's each fail it, naming what; told to go
    /// on, it restores the rest and lists what it passed over. What the store did not
    /// answer for fails it either way (the Archive model: Verify, Begin, Sound).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_refuses_an_object_that_does_not_read_or_is_missing() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        for from in [0, 2, 4] {
            give(&a, &log, from..from + 2).await;
            a.archive_pass().await.unwrap();
        }
        let files = packs(store.path());
        assert_eq!(files.len(), 3);
        let whole = std::fs::read(&files[1]).unwrap();
        for damage in 0..2 {
            match damage {
                0 => flip(&files[1]),
                _ => std::fs::remove_file(&files[1]).unwrap(),
            }
            // (one that does not read is its own sequences; one that is gone, all that the
            // chunk above it says the log held below it)
            let what = [
                "sequences 2..4 are in no chunk",
                "sequences 0..4 are in no chunk",
            ];
            let e = restored(store.path(), None, false).await.err().unwrap();
            assert!(format!("{e:#}").contains(what[damage]), "{damage}: {e:#}");
            let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
            assert_eq!(did.unread.len(), 1, "{did:?}");
            // (the log begins above the hole: a reader from there reaches its end)
            assert_eq!(read(&twin, STREAMS[1]).len(), 2);
            std::fs::write(&files[1], &whole).unwrap();
        }
        // the newest chunk damaged where it lies (its pack reads): it is missed
        std::fs::remove_file(&files[2]).unwrap();
        let mut top = encode_top(&log);
        let newest = put_pack(store.path(), 1, &log, (4, 6, 0), top.clone());
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(read(&twin, STREAMS[1]).len(), 6);
        std::fs::remove_file(&newest).unwrap();
        let middle = top.len() / 2;
        top[middle] ^= 1;
        let newest = put_pack(store.path(), 2, &log, (4, 6, 0), top);
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(
            format!("{e:#}").contains("sequences 4..6 are in no chunk"),
            "{e:#}"
        );
        std::fs::remove_file(&newest).unwrap();
        // other bytes under an identity the archive holds, in a pack of their own
        let other = Batch::encode(&log, 3, &[(0, &b"other bytes"[..])]).unwrap();
        let clash = crate::archive::encode_chunk(&log, 3, 4, 0, &[other], &[0]);
        let clash = put_pack(store.path(), 3, &log, (3, 4, 0), clash);
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(
            format!("{e:#}").contains("other bytes under one identity"),
            "{e:#}"
        );
        let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
        assert_eq!((did.conflicts.len(), read(&twin, STREAMS[1]).len()), (1, 4));
        std::fs::remove_file(clash).unwrap();
        // a name that is not the archive's, among the chunks or anywhere under the prefix
        for odd in [
            files[0].with_file_name("copy-of-a-chunk"),
            store.path().join("notes"),
        ] {
            std::fs::write(&odd, b"x").unwrap();
            let e = restored(store.path(), None, true).await.err().unwrap();
            assert!(format!("{e:#}").contains("not the archive's"), "{e:#}");
            std::fs::remove_file(&odd).unwrap();
        }
        // a node that holds anything is no node to restore into
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        let again = Archive::open(&at(store.path())).unwrap();
        let e = again.restore(&twin, None, false).await.err().unwrap();
        assert!(format!("{e:#}").contains("not empty"), "{e:#}");
        // the store away
        dest(&a).packer.faults.lock().down = true;
        let e = a.archive.as_ref().unwrap().restore(&a, None, true).await;
        assert!(e.is_err());
    }

    /// Why: where a restored log begins is said by its newest chunks alone (those that
    /// reach furthest; of two, the one put after a trim), and a chunk that lies below
    /// where the log began is passed over, with no hole (the Archive model: Begin).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restored_log_begins_where_its_newest_chunk_says() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..1).await;
        a.archive_pass().await.unwrap();
        let dir = packs(store.path())[0].parent().unwrap().to_path_buf();
        // (the chunks, each `from, to, begin`; the restore's first sequence, batches, chunks)
        let cases = [
            // a node away put 0..4, one that held from 2 put 2..3: 0..4 is the newest, and the
            // log begins at 2, the highest begin the store holds (`Stored::base`)
            (vec![(0, 4, 0), (2, 3, 2)], (2, 2, 2)),
            // two reach 7: the one put once the log was trimmed to 6 says it begins there
            (vec![(5, 7, 5), (6, 7, 6)], (6, 1, 2)),
            // 0..2 lies below where the log began when 5..7 was put
            (vec![(0, 2, 0), (5, 7, 5)], (5, 2, 1)),
        ];
        for (held, (first, n, read_chunks)) in cases {
            std::fs::remove_dir_all(&dir).unwrap();
            for (k, &(from, to, begin)) in held.iter().enumerate() {
                let batches: Vec<_> = (from..to).map(|seq| batch(&log, seq)).collect();
                let chunk = crate::archive::encode_chunk(
                    &log,
                    from,
                    to,
                    begin,
                    &batches,
                    &vec![0; batches.len()],
                );
                put_pack(store.path(), k as u64, &log, (from, to, begin), chunk);
            }
            let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
            let got = read(&twin, STREAMS[1]);
            let at = Batch::parse(got[0].clone()).unwrap().id.first_seq;
            assert_eq!(
                (at, got.len(), did.chunks),
                (first, n, read_chunks),
                "{held:?}"
            );
        }
    }

    /// Why: a node that held bytes no majority held logs the majority's in their place
    /// (`yield_to_majority`). If it had archived its own, the archive would give back
    /// what the cluster had replaced: the log's chunks are put again.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_a_node_replaced_is_archived_as_it_is_now() {
        let (_dirs, store, a, _b) = pair(STREAMS[2]).await;
        let log = log_of(STREAMS[2], 1);
        let ours = Batch::encode(&log, 0, &[(0, &b"no majority held this"[..])]).unwrap();
        let ours = Batch::parse(ours).unwrap();
        assert_eq!(a.local.take(&[ours]).await.unwrap(), [Ok(true)]);
        give(&a, &log, 1..3).await;
        a.archive_pass().await.unwrap();
        let theirs = Batch::parse(batch(&log, 0)).unwrap();
        a.local.replace_with(&theirs).await.unwrap();
        a.archive_pass().await.unwrap();
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(did.conflicts.len(), 0, "{did:?}");
        assert!(read(&twin, STREAMS[2]) == read(&a, STREAMS[2]));
        assert!(read(&twin, STREAMS[2])[0] == theirs.bytes);
    }

    /// Why: a replaced batch is put again from the chunk that holds it, and no lower: the
    /// chunk that ends where the replaced batch begins holds none of it, and stays. A
    /// delete that a pass reached is done with (nor is it looked at at every pass after).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_batch_puts_again_the_chunks_from_the_one_that_holds_it() {
        let (_dirs, store, a, _b) = pair(STREAMS[2]).await;
        let log = log_of(STREAMS[2], 1);
        give(&a, &log, 0..2).await;
        a.archive_pass().await.unwrap();
        let ours = Batch::encode(&log, 2, &[(2, &b"no majority held this"[..])]).unwrap();
        let ours = Batch::parse(ours).unwrap();
        assert_eq!(a.local.take(&[ours]).await.unwrap(), [Ok(true)]);
        give(&a, &log, 3..4).await;
        a.archive_pass().await.unwrap();
        let pruned = stat(&a, |s| &s.pruned);
        a.local
            .replace_with(&Batch::parse(batch(&log, 2)).unwrap())
            .await
            .unwrap();
        a.archive_pass().await.unwrap();
        assert_eq!(stat(&a, |s| &s.pruned) - pruned, 1);
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 2), (2, 4)]);
        delete(&a, STREAMS[2], 2).await;
        assert_eq!(dest(&a).deleted.all()[0].0, STREAMS[2]);
        a.archive_pass().await.unwrap();
        assert!(dest(&a).deleted.all().is_empty());
    }

    /// Why: a stream deleted again while a pass follows its delete has logs the pass may
    /// have put untombed: that delete waits for the next pass, not for a look at everything
    /// (`icecore_deleted_oldest_seconds` would read 0 meanwhile).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stream_deleted_again_during_a_pass_waits_for_the_next() {
        let (_dirs, _store, a, _b) = pair(STREAMS[2]).await;
        give(&a, &log_of(STREAMS[2], 1), 0..2).await;
        a.archive_pass().await.unwrap();
        delete(&a, STREAMS[2], 2).await;
        let gate = crate::archive::Gate::default();
        dest(&a)
            .packer
            .faults
            .lock()
            .gates
            .insert("pack", gate.clone());
        let pass = {
            let a = a.clone();
            tokio::spawn(async move { a.archive_pass().await })
        };
        // (held at the PUT of the first delete's tomb: a writer of a newer epoch, deleted)
        let reached = tokio::time::timeout(Duration::from_secs(10), gate.reached.notified());
        reached.await.expect("the pass puts the tomb");
        give(&a, &log_of(STREAMS[2], 2), 0..1).await;
        delete(&a, STREAMS[2], 3).await;
        gate.go.notify_one();
        pass.await.unwrap().unwrap();
        let oldest = || a.archive.as_ref().unwrap().oldest_deleted();
        assert!(oldest().is_some(), "the second delete is followed");
        a.archive_pass().await.unwrap();
        assert_eq!(oldest(), None);
    }

    /// Why: the deletion bound (docs/ARCHITECTURE.md, "Deletes followed to every copy"). A
    /// deleted stream's chunks go at its archiver's next pass, and until then the node says
    /// how long ago the delete was made; a restart notes the deletes its log holds again,
    /// and is done with them once it has looked at everything (the Followed model in crates/models/src/deletes.rs,
    /// Sweep).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_s_chunks_go_at_the_next_pass_and_how_late_is_said_until_then() {
        let (_dirs, store, mut a, _b) = pair(STREAMS[2]).await;
        let late = |node: &Node| {
            let m = node.local.metrics();
            let at = m
                .find("icecore_deleted_oldest_seconds{copy=\"archive\"} ")
                .unwrap();
            let v = m[at..].lines().next().unwrap().rsplit(' ').next().unwrap();
            v.parse::<f64>().unwrap()
        };
        let log = log_of(STREAMS[2], 1);
        give(&a, &log, 0..2).await;
        a.archive_pass().await.unwrap();
        assert_eq!(ranges(store.path()).len(), 1);
        assert_eq!(late(&a), 0.0);
        // (made five seconds ago, by the record's time)
        let seq = a.local.floor_seq.fetch_add(1, Ordering::Relaxed);
        let at = (crate::store::now_ms() - 5_000) * 1000;
        let record = Batch::encode(
            &a.local.floor_log,
            seq,
            &[(at, &encode_floor(STREAMS[2], 2))],
        );
        let record = Batch::parse(record.unwrap()).unwrap();
        assert_eq!(a.local.take(&[record]).await.unwrap(), [Ok(true)]);
        assert!((5.0..60.0).contains(&late(&a)), "{}", late(&a));
        a.archive_pass().await.unwrap();
        assert!(ranges(store.path()).is_empty());
        assert_eq!(late(&a), 0.0);
        let c = a.local.cfg.clone();
        while Arc::strong_count(&a) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(a);
        a = Node::open(c).await.unwrap();
        // (counted from the start: a delete followed before it is no delete left late)
        let since = late(&a);
        assert!(since > 0.0 && since < 5.0, "{since}");
        // (not while its look at everything fails)
        dest(&a).packer.faults.lock().sweep_down = true;
        let _ = a.archive_pass().await;
        assert!(late(&a) >= since);
        dest(&a).packer.faults.lock().sweep_down = false;
        for _ in 0..100 {
            a.archive_pass().await.unwrap();
            if late(&a) == 0.0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(late(&a), 0.0);
    }

    /// Why (audit §7.2, stream splitting in the one loop; the diff's mutants): a destination
    /// puts a stream at `split_stream_bytes` in a pack of its own, marked split.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_destination_puts_a_busy_stream_in_a_pack_of_its_own() {
        let (_dirs, store, a, _b) = pair_with(STREAMS[1], |c| {
            c.object_store.as_mut().unwrap().split_stream_bytes = 1;
        })
        .await;
        for stream in [STREAMS[1], STREAMS[2]] {
            give(&a, &log_of(stream, 1), 0..2).await;
        }
        a.archive_pass().await.unwrap();
        let packs = packs(store.path());
        assert_eq!(packs.len(), 2, "a pack a stream");
        for p in packs {
            let b = std::fs::read(&p).unwrap();
            assert!(icecore_node::archive::pack_split(&b), "{p:?}");
            let index = crate::archive::pack_index(&b, b.len() as u64).unwrap();
            let streams: std::collections::BTreeSet<_> =
                index.iter().map(|e| &e.0.stream).collect();
            assert_eq!(streams.len(), 1, "{p:?}");
        }
    }

    /// Why (the one loop's `Sync::run`, the destination's rule; the diff's mutants): a log that
    /// fails by itself fails the pass and holds up no other: the others are put in it.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_destination_s_log_that_fails_holds_up_no_other() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let (bad, good) = (log_of(STREAMS[1], 1), log_of(STREAMS[1], 2));
        a.archive_pass().await.unwrap();
        for log in [&bad, &good] {
            give(&a, log, 0..2).await;
        }
        dest(&a).packer.faults.lock().fail_log = Some(bad.clone());
        assert!(a.archive_pass().await.is_err());
        assert!(stored(store.path(), &good, 0), "the other log put");
        assert!(!stored(store.path(), &bad, 0));
        dest(&a).packer.faults.lock().fail_log = None;
        a.archive_pass().await.unwrap();
        assert!(stored(store.path(), &bad, 0), "looked at again");
    }

    /// Why (audit §7.2): a cluster's destinations put through the node's one upload limit,
    /// the uploader's and the export's (`Archive::share`): a pass's packs wait their turn, and
    /// the node's metrics say how long.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cluster_node_s_packs_keep_to_its_upload_limit_and_say_so() {
        let (_dirs, _store, a, _b) = pair_with(STREAMS[1], |c| {
            let o = c.object_store.as_mut().unwrap();
            (o.upload_bytes_per_sec, o.upload_burst_bytes) = (Some(1_000), 0);
        })
        .await;
        let log = log_of(STREAMS[1], 1);
        for n in 0..2 {
            give(&a, &log, n..n + 1).await;
            a.archive_pass().await.unwrap();
        }
        let m = a.local.metrics();
        let waited = (m.lines())
            .find_map(|l| l.strip_prefix("icecore_upload_waited_seconds_total "))
            .unwrap_or_else(|| panic!("{m}"));
        assert!(waited.parse::<f64>().unwrap() > 0.0, "{m}");
    }

    /// Why: a quiet stream costs a PUT a pass while each log has an object of its own (results/
    /// archive-packing.md). Packed, a pass puts one object of every log's new chunk, no object
    /// of any log's own, and a restore gives every log back from the packs alone, each batch
    /// with the time the node accepted it (a dedup window counts from it).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_packs_every_log_s_new_chunk_in_one_object_and_a_restore_reads_it() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let logs = [
            log_of(STREAMS[1], 1),
            log_of(STREAMS[2], 1),
            log_of(STREAMS[2], 2),
        ];
        for (n, from) in [0, 1].into_iter().enumerate() {
            for log in &logs {
                give(&a, log, from..from + 1).await;
            }
            a.archive_pass().await.unwrap();
            assert_eq!(packs(store.path()).len(), n + 1);
        }
        assert_eq!(stat(&a, |s| &s.packs), 2);
        assert_eq!(stat(&a, |s| &s.chunks), 6);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        for stream in [STREAMS[1], STREAMS[2]] {
            // (a restore takes a log at a time: a stream of two logs reads in another order),
            // each batch with the time the archived node accepted it (an earlier change's dedup window)
            let sorted = |n: &Node| {
                let mut v: Vec<_> = (read(n, stream).into_iter())
                    .map(|b| {
                        let id = Batch::parse(b.clone()).unwrap().id;
                        (b, n.local.store.time_of_batch(&id))
                    })
                    .collect();
                v.sort();
                v
            };
            assert!(sorted(&twin) == sorted(&a), "{stream}");
        }
        assert_eq!((did.logs, did.chunks, did.unread.len()), (3, 6, 0));
    }

    /// Why: a pack holds other logs' chunks, so no archiver removes a log's bytes from one
    /// (icecore-models `archive_pack`). A delete and a trim reach a packed archive as marks in
    /// the next pack: a restore leaves the deleted log out (`gone_filter`), and gives the
    /// trimmed one back from where the node holds it, with no hole (a floor mark).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_and_a_trim_reach_a_packed_archive_as_marks() {
        let (_dirs, store, a, _b) = pair(STREAMS[0]).await;
        let (kept, gone) = (log_of(STREAMS[0], 1), log_of(STREAMS[2], 1));
        for from in [0, 4, 8, 12] {
            give(&a, &kept, from..from + 4).await;
            give(&a, &gone, from..from + 1).await;
            a.archive_pass().await.unwrap();
        }
        a.local.apply_retention().await.unwrap();
        delete(&a, STREAMS[2], 2).await;
        give(&a, &kept, 16..17).await;
        a.archive_pass().await.unwrap();
        // (the marks' pack: the deleted log's chunks are compacted away at once after it)
        assert_eq!(stat(&a, |s| &s.packs), 5);
        let ours = read(&a, STREAMS[0]);
        assert!(ours.len() < 17 && !ours.is_empty(), "{}", ours.len());
        assert!(stat(&a, |s| &s.pruned) >= 2, "chunks said dead");
        let left = ranges(store.path());
        assert_eq!(left.len(), 1, "{left:?}");
        // (nothing was dropped before it was archived: the trim came after)
        assert_eq!(stat(&a, |s| &s.skipped), 0);
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(
            read(&twin, STREAMS[0]) == ours,
            "{}",
            read(&twin, STREAMS[0]).len()
        );
        assert_eq!((read(&twin, STREAMS[2]).len(), did.unread.len()), (0, 0));
        // (nor is a delete a pack holds marked again)
        let put = stat(&a, |s| &s.packs);
        a.archive_pass().await.unwrap();
        assert_eq!(stat(&a, |s| &s.packs), put);
    }

    /// Why: a log that retention trims and nothing is appended to gets no new chunk to say
    /// where it begins. The look at everything reaches it, and the next pack says so with a
    /// floor mark: a restore gives back what the node holds, not what retention dropped. And
    /// a pack the mark leaves with nothing live goes at once (the one loop's rule: a rewrite
    /// for space alone waits for the look).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_quiet_log_s_trim_reaches_a_packed_archive_as_a_floor() {
        let (_dirs, store, a, _b) = pair(STREAMS[0]).await;
        let kept = log_of(STREAMS[0], 1);
        for from in [0, 4, 8, 12] {
            give(&a, &kept, from..from + 4).await;
            a.archive_pass().await.unwrap();
        }
        a.local.apply_retention().await.unwrap();
        let ours = read(&a, STREAMS[0]);
        assert!(ours.len() < 16 && !ours.is_empty(), "{}", ours.len());
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(
            read(&twin, STREAMS[0]) == ours,
            "{}",
            read(&twin, STREAMS[0]).len()
        );
        assert_eq!(did.unread.len(), 0);
        // (the four, less the two all dead, and the floor's own)
        assert_eq!(packs(store.path()).len(), 3, "the floor's own pack");
    }

    /// Why: a restore reads nothing larger than a chunk into memory, and a pack's read-back is
    /// a GET of all of it. A pass cuts its packs at the bound (a test's: 32 KiB), puts what waits
    /// before a chunk that would pass it, and a restore reads every pack's index, a second read
    /// where the first did not hold it all.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_cuts_its_packs_at_the_bound() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        // (eight logs of a chunk of 12 KB each: two to a pack)
        let logs: Vec<LogId> = (1..=8)
            .map(|e| log_of(STREAMS[1 + e as usize % 2], e))
            .collect();
        for log in &logs {
            give(&a, log, 0..2).await;
        }
        a.archive_pass().await.unwrap();
        let sizes: Vec<u64> = (packs(store.path()).iter())
            .map(|p| std::fs::metadata(p).unwrap().len())
            .collect();
        assert_eq!(sizes.len(), 4, "{sizes:?}");
        assert!(sizes.iter().all(|s| *s <= 32 << 10), "{sizes:?}");
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        for stream in [STREAMS[1], STREAMS[2]] {
            assert_eq!(
                read(&twin, stream).len(),
                read(&a, stream).len(),
                "{stream}"
            );
        }
        assert_eq!((did.logs, did.unread.len()), (8, 0));
    }

    /// Why: a pack is read back whole, by a GET that takes nothing past `MAX_PACK`. Marks are
    /// entries too: a pass that deletes or trims many logs at once put all their marks in one
    /// pack past the bound (past `MAX_PACK`, its read-back was refused, the pass failed and
    /// forgot its packs, and the next pass put the same marks again). They are cut at the bound
    /// as chunks are.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_cuts_its_packs_of_marks_at_the_bound() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        // (2000 logs of a batch each, then a delete of them all: 2000 tombs, ~50 KB of index)
        for e in 1..=2000 {
            give(&a, &log_of(STREAMS[1], e), 0..1).await;
        }
        a.archive_pass().await.unwrap();
        delete(&a, STREAMS[1], 2001).await;
        a.archive_pass().await.unwrap();
        let sizes: Vec<u64> = (packs(store.path()).iter())
            .map(|p| std::fs::metadata(p).unwrap().len())
            .collect();
        assert!(sizes.iter().all(|s| *s <= 32 << 10), "{sizes:?}");
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]).is_empty(), "a deleted log restored");
    }

    /// Why: what a node knows of the packs is all it goes by (icecore-models `archive_pack`,
    /// `resume_reads`). One that packs archives nothing until it has looked at everything; then
    /// it goes by the packs' indexes, marks too (a delete marked once is not marked again), and a
    /// pack whose index does not read names nothing: its logs' chunks are put again, and a
    /// restore says it passed over that pack.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_packed_node_goes_by_what_the_packs_indexes_say() {
        let (_dirs, store, a, _b) = pair(STREAMS[0]).await;
        let (kept, gone) = (log_of(STREAMS[0], 1), log_of(STREAMS[2], 1));
        dest(&a).packer.faults.lock().sweep_down = true;
        give(&a, &kept, 0..4).await;
        give(&a, &gone, 0..1).await;
        let _ = a.archive_pass().await;
        assert!(packs(store.path()).is_empty(), "archived before it looked");
        dest(&a).packer.faults.lock().sweep_down = false;
        for from in [4, 8, 12] {
            give(&a, &kept, from..from + 4).await;
            a.archive_pass().await.unwrap();
        }
        a.local.apply_retention().await.unwrap();
        delete(&a, STREAMS[2], 2).await;
        give(&a, &kept, 16..17).await;
        a.archive_pass().await.unwrap();
        let put = stat(&a, |s| &s.packs);
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        let rewritten = stat(&a, |s| &s.compacted);
        assert!(stat(&a, |s| &s.packs) - put <= rewritten, "marked again");
        // the newest pack's index damaged (its first entry's log)
        let first = packs(store.path()).last().unwrap().clone();
        let mut b = std::fs::read(&first).unwrap();
        b[15] ^= 1;
        std::fs::write(&first, b).unwrap();
        let (put, rewritten) = (stat(&a, |s| &s.packs), stat(&a, |s| &s.compacted));
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        let new = stat(&a, |s| &s.packs) - put - (stat(&a, |s| &s.compacted) - rewritten);
        assert!(new >= 1, "its logs' chunks put again");
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(format!("{e:#}").contains("index"), "{e:#}");
        let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
        assert!(read(&twin, STREAMS[0]) == read(&a, STREAMS[0]));
        assert_eq!(did.unread.len(), 1, "{did:?}");
    }

    /// Why: a pack cut short holds sequences no index names, and a restore without them may be
    /// short: it says so, and goes on only when told to. A name under `pack/` the archive did
    /// not write is not passed over.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_refuses_a_pack_cut_short_or_not_the_archive_s() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..3).await;
        a.archive_pass().await.unwrap();
        give(&a, &log, 3..6).await;
        dest(&a).packer.faults.lock().tear = true;
        assert!(a.archive_pass().await.is_err());
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(format!("{e:#}").contains("cut short"), "{e:#}");
        let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
        assert_eq!((read(&twin, STREAMS[1]).len(), did.unread.len()), (3, 1));
        let junk = packs(store.path())[0].with_file_name("not-a-pack");
        std::fs::write(&junk, b"x").unwrap();
        let e = restored(store.path(), None, true).await.err().unwrap();
        assert!(format!("{e:#}").contains("not the archive's"), "{e:#}");
    }

    /// Whether any object under `dir` holds the bytes of `log`'s batch at `seq` (a window of
    /// its payload, which no other batch has).
    fn stored(dir: &std::path::Path, log: &LogId, seq: u64) -> bool {
        let b = batch(log, seq);
        let window = &b[b.len() - 256..];
        packs(dir).iter().any(|f| {
            let all = std::fs::read(f).unwrap_or_default();
            all.windows(window.len()).any(|w| w == window)
        })
    }

    /// Why: the deletion bound (`delete.feature`: the archive rid of a deleted stream's bytes
    /// within seconds). Its archiver puts the delete as a tomb, and once the store holds it,
    /// rewrites its own packs without the log at once (icecore-models `archive_pack`, `owners`):
    /// no object holds its bytes after the pass, and the other logs restore as before.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_rids_the_node_s_packs_of_the_log_at_its_next_pass() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let (kept, gone) = (log_of(STREAMS[1], 1), log_of(STREAMS[2], 1));
        // (each pack three quarters the kept log's: well above pack_live_percent without the
        // deleted log, and put again for its delete alone)
        for n in [0, 1] {
            give(&a, &kept, 3 * n..3 * n + 3).await;
            give(&a, &gone, n..n + 1).await;
            a.archive_pass().await.unwrap();
        }
        assert!(stored(store.path(), &gone, 0) && stored(store.path(), &gone, 1));
        delete(&a, STREAMS[2], 2).await;
        a.archive_pass().await.unwrap();
        assert!(!stored(store.path(), &gone, 0) && !stored(store.path(), &gone, 1));
        assert!(stored(store.path(), &kept, 0) && stored(store.path(), &kept, 1));
        // (both packs put again without it; the tomb stays until a look at everything, which
        // alone knows every pack that could hold the log)
        assert_eq!(stat(&a, |s| &s.compacted), 2);
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
        assert_eq!((read(&twin, STREAMS[2]).len(), did.unread.len()), (0, 0));
        // (and at the look at everything the tomb goes with the last chunk it was for)
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        assert_eq!(stat(&a, |s| &s.compacted), 3);
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
    }

    /// Why: space. Retention leaves a pack's chunks dead (icecore-models `archive_pack`): at the
    /// look at everything a pack with nothing live goes, and one whose live bytes are under
    /// `pack_live_percent` of it is put again with them alone; the packs' live share says so,
    /// and a restore gives back what the node holds.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pack_with_too_little_live_is_put_again_and_one_with_none_removed() {
        let (_dirs, store, a, _b) = pair(STREAMS[0]).await;
        // (each pack the trimmed log's four batches and another log's one, which no retention
        // trims: a fifth of it live once the first is trimmed)
        let (kept, other) = (log_of(STREAMS[0], 1), log_of(STREAMS[1], 1));
        for (n, from) in [0, 4, 8, 12].into_iter().enumerate() {
            give(&a, &kept, from..from + 4).await;
            give(&a, &other, n as u64..n as u64 + 1).await;
            a.archive_pass().await.unwrap();
        }
        let before: u64 = (packs(store.path()).iter())
            .map(|p| std::fs::metadata(p).unwrap().len())
            .sum();
        a.local.apply_retention().await.unwrap();
        give(&a, &kept, 16..17).await;
        a.archive_pass().await.unwrap();
        let put = stat(&a, |s| &s.packs);
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        assert!(stat(&a, |s| &s.compacted) >= 1);
        // (one at least put again with what is live in it, not only removed)
        assert!(
            stat(&a, |s| &s.packs) > put,
            "nothing put again under pack_live_percent"
        );
        let bytes = |dir: &std::path::Path| -> u64 {
            (packs(dir).iter())
                .map(|p| std::fs::metadata(p).unwrap().len())
                .sum()
        };
        assert!(
            bytes(store.path()) < before,
            "{} of {before}",
            bytes(store.path())
        );
        let live = stat(&a, |s| &s.live_permille);
        assert!(live < 1000, "{live}");
        // (the next look finds what compaction left live)
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        let live = stat(&a, |s| &s.live_permille);
        assert!(live >= 500, "{live}");
        let said = format!(
            "icecore_archive_pack_live_ratio{{destination=\"default\"}} {}\n",
            live as f64 / 1000.0
        );
        assert!(a.local.metrics().contains(&said), "{said}");
        // and a look that finds every pack above pack_live_percent puts none again
        let (put, compacted) = (stat(&a, |s| &s.packs), stat(&a, |s| &s.compacted));
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        assert_eq!(
            (stat(&a, |s| &s.packs), stat(&a, |s| &s.compacted)),
            (put, compacted)
        );
        // a pack mostly live keeps a trimmed chunk: retention is no delete, and forces nothing
        // (a batch of the trimmed log and four of another, one pack under the 32 KiB bound)
        let more = log_of(STREAMS[1], 2);
        give(&a, &kept, 17..18).await;
        give(&a, &more, 0..4).await;
        a.archive_pass().await.unwrap();
        let mostly = packs(store.path())
            .into_iter()
            .max_by_key(|p| std::fs::metadata(p).unwrap().modified().unwrap());
        let mostly = mostly.unwrap();
        give(&a, &kept, 18..30).await;
        a.archive_pass().await.unwrap();
        a.local.apply_retention().await.unwrap();
        give(&a, &kept, 30..31).await;
        a.archive_pass().await.unwrap();
        dest(&a).age_sweep().await;
        a.archive_pass().await.unwrap();
        assert!(mostly.exists(), "a pack four fifths live put again");
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[0]) == read(&a, STREAMS[0]));
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
        assert_eq!(did.unread.len(), 0);
    }

    /// Why: a node that is gone leaves its packs (icecore-models `archive_pack`, `owners`): the
    /// first fresh node compacts them, so a delete reaches what the gone node put.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_fresh_node_compacts_the_packs_of_one_that_is_gone() {
        let (_dirs, store, a, b) = pair(STREAMS[2]).await;
        let gone = log_of(STREAMS[2], 1);
        for node in [&a, &b] {
            give(node, &gone, 0..2).await;
        }
        // (a alone puts the log's packs: b looks only once a is gone)
        a.archive_pass().await.unwrap();
        assert!(stored(store.path(), &gone, 0));
        stale(store.path(), a.local.cfg.id);
        delete(&b, STREAMS[2], 2).await;
        for _ in 0..3 {
            b.archive_pass().await.unwrap();
        }
        assert!(!stored(store.path(), &gone, 0) && !stored(store.path(), &gone, 1));
        assert!(stat(&b, |s| &s.compacted) >= 1);
    }

    /// Why: a replaced batch's old bytes stay in their pack (an archiver may not touch another
    /// log's bytes there), and its new ones go in the next pack as the log's next generation:
    /// a restore takes the newest generation of each sequence, and finds no conflict
    /// (icecore-models `archive_pack`, `era_wins`).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_batch_in_a_pack_is_restored_as_it_is_now() {
        let (_dirs, store, a, _b) = pair(STREAMS[2]).await;
        let log = log_of(STREAMS[2], 1);
        let ours = Batch::encode(&log, 0, &[(0, &b"no majority held this"[..])]).unwrap();
        let ours = Batch::parse(ours).unwrap();
        assert_eq!(a.local.take(&[ours]).await.unwrap(), [Ok(true)]);
        give(&a, &log, 1..3).await;
        a.archive_pass().await.unwrap();
        let theirs = Batch::parse(batch(&log, 0)).unwrap();
        a.local.replace_with(&theirs).await.unwrap();
        a.archive_pass().await.unwrap();
        assert_eq!(packs(store.path()).len(), 2);
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(did.conflicts.len(), 0, "{did:?}");
        assert!(read(&twin, STREAMS[2]) == read(&a, STREAMS[2]));
        assert!(read(&twin, STREAMS[2])[0] == theirs.bytes);
    }

    /// Why: a pack counts only once the store gives it back (icecore-models `archive_pack`,
    /// `confirm`). One torn or unanswered counts for nothing: the node forgets what it knew
    /// of the store's packs, looks at everything again, and puts its logs' chunks again; a
    /// restore gives every batch back.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pack_counts_only_once_the_store_gives_it_back() {
        let (_dirs, store, a, _b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..3).await;
        a.archive_pass().await.unwrap();
        for fault in [0, 1] {
            give(&a, &log, 3 + 3 * fault..6 + 3 * fault).await;
            match fault {
                0 => dest(&a).packer.faults.lock().tear = true,
                _ => dest(&a).packer.faults.lock().unanswered = true,
            }
            assert!(a.archive_pass().await.is_err());
            a.archive_pass().await.unwrap();
        }
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[1]) == read(&a, STREAMS[1]));
        assert_eq!(read(&twin, STREAMS[1]).len(), 9);
        assert_eq!(did.unread.len(), 0, "{did:?}");
    }









    /// Why: the archive is a task of the node that serves, started with its listeners and
    /// run for as long as it does: an operator configures it and does nothing more. A pass
    /// that fails is tried again, and counted. A node without a control plane archives a
    /// stream whose name looks like a tenant's to the default destination, under that
    /// name's prefix; a node without an archive runs no pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_serves_archives_by_itself() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        (c.segment_size, c.object_store) = (64 << 10, Some(at(store.path())));
        // (a node alone, as a Community node runs: no takeover bound, which it refuses)
        c.object_store.as_mut().unwrap().interval_ms = 10;
        c.object_store.as_mut().unwrap().takeover_ms = None;
        let log = log_of("acme/s", 1);
        // (a node opened without its listeners archives nothing: a restore's)
        let node = Node::open(c.clone()).await.unwrap();
        give(&node, &log, 0..2).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(packs(store.path()).is_empty());
        drop(node);
        let node = Node::start(c.clone()).await.unwrap();
        give(&node, &log, 2..5).await;
        // (a bound on a failure only: a starved runner takes longer, and passes all the same)
        let deadline = Instant::now() + Duration::from_secs(600);
        let held = |store: &std::path::Path| -> u64 {
            let all = ranges(&store.join("acme")).into_values().flatten();
            all.map(|r| r.1 - r.0).sum()
        };
        while held(store.path()) < 5 {
            assert!(Instant::now() < deadline, "{}", held(store.path()));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // the store away: passes fail, are counted, and go on once it is back
        dest(&node).packer.faults.lock().down = true;
        give(&node, &log, 5..6).await;
        while stat(&node, |s| &s.failures) < 2 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        dest(&node).packer.faults.lock().down = false;
        while held(store.path()) < 6 {
            assert!(Instant::now() < deadline, "{}", held(store.path()));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // and a node with no archive runs no pass
        let d = tempfile::tempdir().unwrap();
        c.object_store = None;
        c.data_dir = d.path().into();
        Node::open(c).await.unwrap().archive_pass().await.unwrap();
    }


    /// Why: an operator's config is read strictly (a misspelt field must not be a default),
    /// the defaults are the documented recovery point and takeover bound, and a
    /// destination cannot take the default's name.
    #[test]
    fn the_archive_s_config_is_read_strictly() {
        let c: ObjectStoreConfig = serde_json::from_str(r#"{"url": "s3://b/p"}"#).unwrap();
        assert_eq!(
            (c.interval_ms, c.timeout_ms, c.takeover_ms),
            (5_000, 10_000, None)
        );
        assert!(
            serde_json::from_str::<ObjectStoreConfig>(r#"{"url": "s3://b/p", "intervl_ms": 1}"#)
                .is_err()
        );
        // (packs are the archive's only objects: a config that still says `pack` is refused,
        // not read as packed or not)
        assert!(
            serde_json::from_str::<ObjectStoreConfig>(r#"{"url": "s3://b/p", "pack": true}"#)
                .is_err()
        );
        assert!(serde_json::from_str::<ObjectStoreConfig>(r#"{}"#).is_err());
        for (name, ok) in [
            ("eu-1", true),
            ("default", false),
            ("EU", false),
            ("", false),
        ] {
            let c = serde_json::json!({ "url": "file:///tmp/a", "destinations": { name: { "url": "file:///tmp/b" } } });
            let c: ObjectStoreConfig = serde_json::from_value(c).unwrap();
            assert_eq!(Archive::open(&c).is_ok(), ok, "{name:?}");
        }
    }

    /// Why: one config of the store (the design notes, U5): an Enterprise node
    /// takes `object_store` as its archive, and the archive's passes are the only ones that
    /// put. The node's own uploader (a node alone's passes) puts nothing: it knows nothing of
    /// a stream's other nodes, and two would put every batch twice. What the archive puts is
    /// recorded in the node's `REMOTE` table once it reads back, and its series are said once.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn an_enterprise_node_archives_by_its_object_store_and_puts_nothing_twice() {
        let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, data.path(), store.path()))
            .await
            .unwrap();
        assert!(node.archive.is_some() && node.local.uploader.is_some());
        assert!(
            node.local.uploads().is_none(),
            "a cluster's passes are the archive's"
        );
        let log = log_of(STREAMS[1], 1);
        give(&node, &log, 0..20).await;
        node.local.upload_pass().await.unwrap();
        assert_eq!(
            walk(store.path()).len(),
            0,
            "the node alone's pass puts nothing"
        );
        node.archive_pass().await.unwrap();
        assert_eq!(packs(store.path()).len(), 1);
        let ends = node.local.store.db().remote_ends(&log).unwrap();
        assert_eq!(ends.map(|e| e.1), Some(20), "REMOTE names what was put");
        let m = node.local.metrics();
        let said = m
            .matches("# TYPE icecore_archive_chunks_total counter")
            .count();
        assert_eq!(said, 1, "{m}");
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// Batches appended to a stream, and given to node 0, node 1, or both (2).
        Append(usize, u8, u8),
        /// A node's archive pass.
        Pass(usize),
        /// The store fails a node's every call, or is back.
        Down(usize, bool),
        /// A node's next chunk's PUT is answered and holds nothing; or arrives, unanswered.
        Tear(usize),
        Unanswered(usize),
        /// A node's retention pass.
        Retain(usize),
        Delete(usize),
        Restart(usize),
        /// A node puts no heartbeat for longer than the bound, and makes no pass; or is back.
        Away(usize, bool),
        /// A restore of what the store holds now, whatever the passes got to.
        Check,
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let (s, n) = (|| 0..STREAMS.len(), || 0..2usize);
        prop::collection::vec(
            prop_oneof![
                8 => (s(), 1u8..8, 0u8..3).prop_map(|(s, k, to)| Op::Append(s, k, to)),
                6 => n().prop_map(Op::Pass),
                1 => (n(), any::<bool>()).prop_map(|(n, d)| Op::Down(n, d)),
                1 => n().prop_map(Op::Tear),
                1 => n().prop_map(Op::Unanswered),
                3 => n().prop_map(Op::Retain),
                1 => s().prop_map(Op::Delete),
                1 => n().prop_map(Op::Restart),
                2 => (n(), any::<bool>()).prop_map(|(n, a)| Op::Away(n, a)),
                2 => Just(Op::Check),
            ],
            1..30,
        )
    }

    /// What the test knows beside the nodes: each stream's writer (its epoch, the next
    /// sequence, and how far each node was given the log), and every batch appended.
    struct Known {
        writers: [(u64, u64, [u64; 2]); STREAMS.len()],
        appended: BTreeMap<(LogId, u64), Bytes>,
    }

    /// The store's objects named as chunks whose size is not their name's (a PUT torn).
    fn torn(store: &std::path::Path) -> usize {
        let len = |p: &PathBuf| p.to_str()?.rsplit('.').next()?.parse::<u64>().ok();
        (packs(store).iter())
            .filter(|p| len(p) != std::fs::metadata(p).ok().map(|m| m.len()))
            .count()
    }

    /// Restores an empty node from the store and holds it against what was appended
    /// (the Archive model: Sound, Loud, Joined, Listed): the restore is not refused unless the
    /// store holds a torn object, which a lossy one lists; every batch is one that was
    /// appended, and of each log it holds a run without a hole.
    async fn check(
        store: &std::path::Path,
        k: &Known,
    ) -> std::result::Result<Arc<Node>, TestCaseError> {
        let torn = torn(store);
        let (_dir, twin, did) = match restored(store, None, false).await {
            Ok(r) => r,
            Err(_) if torn > 0 => match restored(store, None, true).await {
                Ok(r) => r,
                Err(e) => return Err(TestCaseError::fail(format!("lossy: {e:#}"))),
            },
            Err(e) => {
                return Err(TestCaseError::fail(format!(
                    "the restore was refused: {e:#}"
                )));
            }
        };
        prop_assert!(did.conflicts.is_empty(), "{did:?}");
        prop_assert!(did.unread.len() <= torn, "{did:?}");
        for stream in STREAMS {
            let mut next: BTreeMap<LogId, u64> = BTreeMap::new();
            for bytes in read(&twin, stream) {
                let b = Batch::parse(bytes.clone()).unwrap();
                let id = (b.id.log.clone(), b.id.first_seq);
                prop_assert_eq!(k.appended.get(&id), Some(&bytes), "{:?}", id);
                let at = next.entry(b.id.log).or_insert(b.id.first_seq);
                prop_assert_eq!(*at, b.id.first_seq, "a hole in {}", stream);
                *at += 1;
            }
        }
        Ok(twin)
    }

    async fn run(ops: Vec<Op>) -> std::result::Result<(), TestCaseError> {
        let store = tempfile::tempdir().unwrap();
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        // (nodes of the control plane, whose copy of the tenants knows none: the first
        // fresh one looks at what the store holds for the cluster, `Dest::sweep`)
        async fn open(mut c: NodeConfig) -> Arc<Node> {
            c.control = true;
            let node = Node::open(c).await.unwrap();
            (node.plane).confirmed(tokio::time::Instant::now(), Default::default());
            node
        }
        let cfg = |i: usize| config(i as u32, dirs[i].path(), store.path());
        let mut nodes = vec![open(cfg(0)).await, open(cfg(1)).await];
        let mut k = Known {
            writers: [(1, 0, [0, 0]); STREAMS.len()],
            appended: BTreeMap::new(),
        };
        let (mut down, mut away, mut took) = ([false; 2], [false; 2], false);
        // (a node is given a log up to its end, as repair gives it)
        async fn sync(node: &Node, k: &mut Known, s: usize, i: usize) {
            let (epoch, next, given) = &mut k.writers[s];
            give(node, &log_of(STREAMS[s], *epoch), given[i]..*next).await;
            given[i] = *next;
        }
        for op in ops {
            match op {
                Op::Append(s, n, to) => {
                    let (epoch, next, _) = &mut k.writers[s];
                    let log = log_of(STREAMS[s], *epoch);
                    for seq in *next..*next + n as u64 {
                        k.appended.insert((log.clone(), seq), batch(&log, seq));
                    }
                    *next += n as u64;
                    for i in (0..2).filter(|i| to == 2 || to as usize == *i) {
                        sync(&nodes[i], &mut k, s, i).await;
                    }
                }
                Op::Pass(i) if !away[i] => {
                    let faulty = {
                        let f = dest(&nodes[i]).packer.faults.lock();
                        f.down || f.tear || f.unanswered
                    };
                    let passed = nodes[i].archive_pass().await;
                    prop_assert!(passed.is_ok() || faulty, "{:?}", passed);
                }
                Op::Pass(_) => {}
                Op::Down(i, d) => {
                    down[i] = d;
                    dest(&nodes[i]).packer.faults.lock().down = d;
                }
                Op::Tear(i) => dest(&nodes[i]).packer.faults.lock().tear = true,
                Op::Unanswered(i) => dest(&nodes[i]).packer.faults.lock().unanswered = true,
                Op::Retain(i) => nodes[i].local.apply_retention().await.unwrap(),
                Op::Delete(s) => {
                    // (on both: a delete is the cluster's)
                    let floor = k.writers[s].0 + 1;
                    for node in &nodes {
                        delete(node, STREAMS[s], floor).await;
                    }
                    k.writers[s] = (floor, 0, [0, 0]);
                }
                Op::Restart(i) => {
                    let gone = nodes.remove(i);
                    drop(gone);
                    nodes.insert(i, open(cfg(i)).await);
                    dest(&nodes[i]).packer.faults.lock().down = down[i];
                    // (it knows no more than a node that was away)
                    took = true;
                }
                Op::Away(i, gone) => {
                    if gone {
                        stale(store.path(), i as u32);
                    } else if away[i] {
                        dest(&nodes[i]).packer.faults.lock().away = true;
                    }
                    (away[i], took) = (gone, true);
                }
                Op::Check => drop(check(store.path(), &k).await?),
            }
        }
        // every node up, with all of every log, the store back, and a few passes
        for i in 0..2 {
            // (a node that was away and is back, and has not passed since, still finds at
            // its next pass that its heartbeat lapsed: the store's clock says so)
            {
                let mut f = dest(&nodes[i]).packer.faults.lock();
                *f = crate::archive::Faults {
                    away: away[i] || f.away,
                    ..Default::default()
                };
            }
            for s in 0..STREAMS.len() {
                sync(&nodes[i], &mut k, s, i).await;
            }
        }
        for round in 0..4 {
            for node in &nodes {
                let passed = node.archive_pass().await;
                prop_assert!(passed.is_ok() || round < 2, "{:?}", passed);
            }
        }
        let twin = check(store.path(), &k).await?;
        for (s, stream) in STREAMS.iter().enumerate() {
            // Whole: a reader of the restored log gets what the nodes' readers get, to the
            // end (it begins where the node that archived it last had it begin)
            let theirs = read(&twin, stream);
            let ours = [read(&nodes[0], stream), read(&nodes[1], stream)];
            let least = ours.iter().min_by_key(|r| r.len()).unwrap();
            prop_assert!(
                theirs.ends_with(least),
                "{}: {} of {}",
                stream,
                theirs.len(),
                least.len()
            );
            // NoResurrect: nothing below the epoch the stream is deleted below
            let epoch = k.writers[s].0;
            let old = |b: &Bytes| Batch::parse(b.clone()).unwrap().id.log.epoch < epoch;
            prop_assert!(!theirs.iter().any(old), "{} is back", stream);
        }
        // Single: no sequence is in two chunks, unless a node was away or restarted
        for (dir, mut held) in ranges(store.path()) {
            held.sort();
            let twice = held.windows(2).any(|w| w[1].0 < w[0].1);
            prop_assert!(took || !twice, "{:?}: {:?}", dir, held);
        }
        Ok(())
    }

    /// Why: the lag is the recovery point. A batch durable while a pass is on its way may
    /// be past what the pass read of its log: the log waits for the next pass, and its
    /// lag is not 0 meanwhile (the review of 4c1465c: it was taken for done).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_appended_to_during_a_pass_waits_for_the_next() {
        let (_d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, _d.path(), store.path()))
            .await
            .unwrap();
        let archive = node.archive.as_ref().unwrap();
        let log = log_of(STREAMS[1], 1);
        archive.note(&log);
        let noted = archive.dirty.noted();
        tokio::time::sleep(Duration::from_millis(5)).await;
        archive.note(&log);
        archive.dirty.settle([&log], &noted);
        assert!(archive.dirty.noted().1.contains_key(&log));
        let lag = "icecore_archive_lag_seconds{destination=\"default\"} 0\n";
        assert!(
            !node.local.metrics().contains(lag),
            "{}",
            node.local.metrics()
        );
        // (in seconds: how long ago the oldest batch that waits was logged)
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let m = node.local.metrics();
        let line = "icecore_archive_lag_seconds{destination=\"default\"} ";
        let at = m.find(line).unwrap() + line.len();
        let secs: f64 = m[at..].lines().next().unwrap().parse().unwrap();
        assert!((1.1..3600.0).contains(&secs), "{secs}");
        // (a pass that began after it is done with it)
        let noted = archive.dirty.noted();
        archive.dirty.settle([&log], &noted);
        assert!(!archive.dirty.noted().1.contains_key(&log));
    }

    /// Why: a restore takes a healthy archive (the Archive model: Sound, Handover). A node new
    /// to the heartbeats (started, or back from a lapse) may find another in a pass by a
    /// look that did not have it: that one would put under what the new archiver prunes,
    /// and the restore take it for a missing object. The new one puts nothing until each
    /// other fresh node has looked again; and its logs wait, the lag says so.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_new_to_the_heartbeats_waits_for_the_others_to_look_again() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        for node in [&a, &b] {
            give(node, &log, 0..4).await;
        }
        // the second archives while the first has no heartbeat
        b.archive_pass().await.unwrap();
        for node in [&a, &b] {
            give(node, &log, 4..8).await;
        }
        let held = || {
            ranges(store.path())
                .into_values()
                .flatten()
                .collect::<Vec<_>>()
        };
        assert_eq!(held(), [(0, 4)]);
        a.archive_pass().await.unwrap();
        assert_eq!(
            held(),
            [(0, 4)],
            "the first waits for the second to look again"
        );
        let caught_up = "icecore_archive_lag_seconds{destination=\"default\"} 0\n";
        assert!(!a.local.metrics().contains(caught_up));
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        assert_eq!(held(), [(0, 4), (4, 8)]);
        assert!(
            a.local.metrics().contains(caught_up),
            "{}",
            a.local.metrics()
        );
    }

    /// Why: a node that starts finds the logs it holds by looking at everything (nothing
    /// is noted in memory yet). A node that waits (Handover) must not take that look while
    /// it archives nothing: the logs it is first for would then wait for the hour's.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_waited_looks_at_everything_once_it_acts() {
        let (dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        give(&a, &log, 0..4).await;
        // (started again: what it holds is noted nowhere)
        let id = a.local.cfg.id;
        drop(a);
        let a = Node::open(config(id, dirs[id as usize].path(), store.path()))
            .await
            .unwrap();
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
        assert_eq!(held, [(0, 4)]);
    }

    /// Why: a node forgets what it knew of the store when its own heartbeat lapsed (by the
    /// store's clock: another may have gone on) or when a node went stale or came, and
    /// counts it a takeover; but not at its first look, and not again for a node that
    /// stays stale (the Archive model: Lapse, Yield).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_takeover_is_counted_when_a_heartbeat_lapsed_and_once_for_a_node_gone() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        let took = |n: &Node| stat(n, |s| &s.takeovers);
        node.archive_pass().await.unwrap();
        node.archive_pass().await.unwrap();
        assert_eq!(
            took(&node),
            0,
            "not at its first look, nor within the bound"
        );
        // (the store's clock past the bound since its last heartbeat, nothing waiting)
        dest(&node).packer.faults.lock().ahead = Duration::from_millis(BOUND + 1000);
        node.archive_pass().await.unwrap();
        assert_eq!(took(&node), 1, "its own heartbeat lapsed");
        // another node's heartbeat, stale: counted when it goes, not at each pass after
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        for node in [&a, &b, &a] {
            node.archive_pass().await.unwrap();
        }
        let before = took(&a);
        stale(store.path(), b.local.cfg.id);
        for _ in 0..3 {
            a.archive_pass().await.unwrap();
        }
        assert_eq!(took(&a), before + 1);
    }

    /// Why: an object under the archive's prefix that it did not write is not taken for
    /// one of its own: a heartbeat's name is a node's id, and a chunk is listed as its log's
    /// only under its log's scope and its epoch's spelling. Neither fails a pass; a restore
    /// refuses what it cannot place.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_object_the_archive_did_not_write_is_not_taken_for_its_own() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        let log = log_of("acme/s", 1);
        give(&node, &log, 0..2).await;
        node.archive_pass().await.unwrap();
        std::fs::write(store.path().join("_/nodes/not-a-node"), b"x").unwrap();
        node.archive_pass().await.unwrap();
        assert!(restored(store.path(), None, false).await.is_err());
        std::fs::remove_file(store.path().join("_/nodes/not-a-node")).unwrap();
        assert!(restored(store.path(), None, false).await.is_ok());
        // a writer log's object of its own, as an archive before packs named it: refused
        let own = store
            .path()
            .join("acme/log/acme%2Fs/w/00000000000000000001");
        std::fs::create_dir_all(&own).unwrap();
        let own = own.join("00000000000000000000-00000000000000000002.1");
        std::fs::write(&own, b"x").unwrap();
        let e = restored(store.path(), None, true).await.err().unwrap();
        assert!(format!("{e:#}").contains("not the archive's"), "{e:#}");
        std::fs::remove_file(&own).unwrap();
        // the pack under another tenant's scope
        let chunk = packs(&store.path().join("acme")).remove(0);
        let rest = chunk.strip_prefix(store.path().join("acme")).unwrap();
        let elsewhere = store.path().join("beta").join(rest);
        std::fs::create_dir_all(elsewhere.parent().unwrap()).unwrap();
        std::fs::copy(&chunk, &elsewhere).unwrap();
        let e = restored(store.path(), None, false).await.err().unwrap();
        assert!(format!("{e:#}").contains("not the archive's"), "{e:#}");
    }

    /// Why: a pass with nothing new puts nothing; and a restore says how many chunks it
    /// passed over below where a log begins.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_with_nothing_new_puts_nothing_and_a_restore_counts_what_lies_below() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        let b = log_of(STREAMS[1], 1);
        give(&node, &b, 0..2).await;
        node.archive_pass().await.unwrap();
        assert_eq!(stat(&node, |s| &s.chunks), 1);
        node.archive_pass().await.unwrap();
        assert_eq!(stat(&node, |s| &s.chunks), 1);
        // a chunk below a log that begins later (trimmed there) is passed over, and counted
        let below =
            crate::archive::encode_chunk(&b, 4, 6, 4, &[batch(&b, 4), batch(&b, 5)], &[0, 0]);
        put_pack(store.path(), 0, &b, (4, 6, 4), below);
        let (_d, twin, did) = restored(store.path(), None, true).await.unwrap();
        assert_eq!(did.below, 1, "{did:?}");
        assert_eq!(read(&twin, STREAMS[1]).len(), 2);
    }


    /// Why: what a pass is told to look at (a batch replaced, a stream deleted) must not
    /// be lost to a pass that waits (Handover): it is looked at once the node acts, and
    /// once only.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_waits_keeps_what_it_is_to_look_at() {
        let (_dirs, store, a, b) = pair(STREAMS[2]).await;
        let log = log_of(STREAMS[2], 1);
        let ours = Batch::encode(&log, 0, &[(0, &b"no majority held this"[..])]).unwrap();
        let ours = Batch::parse(ours).unwrap();
        assert_eq!(a.local.take(&[ours]).await.unwrap(), [Ok(true)]);
        give(&a, &log, 1..3).await;
        a.archive_pass().await.unwrap();
        // the first lapses, the second looks; the first replaces the batch, and waits
        dest(&a).packer.faults.lock().away = true;
        b.archive_pass().await.unwrap();
        let theirs = Batch::parse(batch(&log, 0)).unwrap();
        a.local.replace_with(&theirs).await.unwrap();
        a.archive_pass().await.unwrap();
        b.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert!(read(&twin, STREAMS[2])[0] == theirs.bytes);
        // (and not again at every pass)
        let put = stat(&a, |s| &s.chunks);
        a.archive_pass().await.unwrap();
        assert_eq!(stat(&a, |s| &s.chunks), put);
    }

    /// Why: a node goes by its look only while its heartbeat is fresh (the Archive model:
    /// Deadline): past that another may have taken over and pruned, and a chunk put then
    /// would be under it. A pass that outlives half the bound puts nothing more, fails,
    /// and is counted; the next goes on.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pass_that_outlives_its_look_puts_nothing_more() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        // (a look at everything first: a node archives nothing before)
        node.archive_pass().await.unwrap();
        give(&node, &log_of(STREAMS[1], 1), 0..2).await;
        // every call moves the look's clock on by the bound and takes no longer: the
        // heartbeat and its listing end past the three quarters of it the look holds,
        // however fast the machine. Nothing waits, so no call nears its real deadline. With
        // real latency before a 2 s deadline, a loaded runner had a listing's page run out
        // of its deadline first (an earlier change's mutants baseline)
        dest(&node).packer.faults.lock().lag = Some(Duration::from_millis(BOUND));
        let e = (node.archive_pass().await).expect_err("no call fits in the look");
        assert!(format!("{e:#}").contains("outlived its look"), "{e:#}");
        assert!(packs(store.path()).is_empty());
        assert_eq!(stat(&node, |s| &s.failures), 1);
        // calls that fit: what is put lands before the bound has gone by since the
        // heartbeat (by the store's clock)
        dest(&node).packer.faults.lock().lag = None;
        node.archive_pass().await.unwrap();
        let at = |p: &std::path::Path| std::fs::metadata(p).unwrap().modified().unwrap();
        let beat = at(&store.path().join("_/nodes/0"));
        let files = packs(store.path());
        assert!(!files.is_empty());
        for f in files {
            assert!(at(&f) <= beat + Duration::from_millis(BOUND), "{f:?}");
        }
    }





    /// Why: a node goes by what the packs' indexes say of its logs (icecore-models
    /// `archive_pack`, `resume_reads`): a look at everything that fails is taken again at the
    /// next pass, and its logs wait for it, not lost; once it ends they are archived.
    /// Otherwise it is taken once an hour.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_at_everything_that_fails_is_taken_again_and_its_logs_wait() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        dest(&node).packer.faults.lock().sweep_down = true;
        for i in 0..5 {
            give(&node, &log_of(STREAMS[1], 1), i..i + 1).await;
            assert!(node.archive_pass().await.is_err());
        }
        let held = || -> u64 {
            let all = ranges(store.path()).into_values().flatten();
            all.map(|r| r.1 - r.0).sum()
        };
        assert_eq!(held(), 0);
        assert_eq!(stat(&node, |s| &s.sweeps), 0);
        dest(&node).packer.faults.lock().sweep_down = false;
        node.archive_pass().await.unwrap();
        node.archive_pass().await.unwrap();
        assert_eq!(held(), 5);
        assert_eq!(stat(&node, |s| &s.sweeps), 1, "once, not at every pass");
        dest(&node).age_sweep().await;
        node.archive_pass().await.unwrap();
        assert_eq!(stat(&node, |s| &s.sweeps), 2, "and again an hour on");
    }






    /// Why (CI's mutants at d6349cf): a look at everything begun before a takeover is not
    /// the look after: another node may have archived meanwhile (it came), or this one's
    /// heartbeat lapsed. Its listing is thrown away, and the next pass looks again.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_at_everything_begun_before_a_takeover_is_not_the_look_after() {
        for came in [true, false] {
            let store = tempfile::tempdir().unwrap();
            let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
            let cfg = |id: u32| config(id, dirs[id as usize].path(), store.path());
            let node = Node::open(cfg(0)).await.unwrap();
            for i in 0..12 {
                give(&node, &log_of(&format!("s{i}"), 1), 0..1).await;
            }
            node.archive_pass().await.unwrap();
            let swept = || stat(&node, |s| &s.sweeps);
            let before = swept();
            // (the listing outlives the pass's look; it ends before the next pass)
            let held = Arc::new(tokio::sync::Notify::new());
            dest(&node).packer.faults.lock().held = Some(held.clone());
            dest(&node).age_sweep().await;
            node.archive_pass().await.unwrap();
            assert_eq!(swept(), before, "the listing ended within the look");
            dest(&node).packer.faults.lock().held = None;
            held.notify_one();
            let _other = match came {
                true => {
                    let other = Node::open(cfg(1)).await.unwrap();
                    other.archive_pass().await.unwrap();
                    Some(other)
                }
                false => {
                    dest(&node).packer.faults.lock().away = true;
                    None
                }
            };
            node.archive_pass().await.unwrap();
            assert_eq!(
                swept(),
                before,
                "came {came}: a listing from before was used"
            );
            node.archive_pass().await.unwrap();
            assert_eq!(swept(), before + 1, "came {came}");
        }
    }


    /// Why: a node with no copy of the tenants (no control plane, or one it has not heard
    /// from) touches nothing of theirs in the store: a `moved` mark a cluster of tenants left
    /// is not its to remove, though its streams all go to the default destination
    /// (`Scopes::has_copy`).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_with_no_copy_of_the_tenants_leaves_a_moved_mark_alone() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        give(&node, &log_of(STREAMS[1], 1), 0..2).await;
        node.archive_pass().await.unwrap();
        let mark = store.path().join("acme/moved");
        std::fs::create_dir_all(mark.parent().unwrap()).unwrap();
        std::fs::write(&mark, "eu").unwrap();
        let archive = node.archive.as_ref().unwrap();
        for _ in 0..2 {
            archive.dests[crate::archive::DEFAULT].age_sweep().await;
            node.archive_pass().await.unwrap();
        }
        assert!(
            mark.exists(),
            "a mark of a tenant the node does not know was removed"
        );
    }

    /// Why: a Core node (no `tenants`) answers the archive no tenant: nothing routes
    /// elsewhere than the default destination, nothing is deleted or known, and no part of
    /// the tenants' state is put beside the packs.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_core_node_has_no_tenants_for_the_archive() {
        use crate::archive::Scopes;
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        assert_eq!(node.routes(), (vec![], vec![]));
        assert!(!node.is_deleted("acme") && !node.knows("acme") && !node.has_copy());
        assert!(node.parts().is_none());
        let archive = node.archive.as_ref().unwrap();
        assert!(archive.deleted().await.unwrap().is_empty());
        let homes = archive.homes(Some("acme"), true).await.unwrap();
        assert!(homes.named.is_empty() && homes.deleted.is_empty());
    }

    /// Why: a `moved` mark is a tenant's, and only a tenant's id names one. Any other
    /// object of that name is not the archive's, and a restore says so.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_moved_mark_of_no_tenant_is_not_the_archive_s() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        give(&node, &log_of(STREAMS[1], 1), 0..2).await;
        node.archive_pass().await.unwrap();
        std::fs::write(store.path().join("_/moved"), "eu").unwrap();
        let Err(refused) = restored(store.path(), None, false).await else {
            panic!("a restore took a store with an object not the archive's");
        };
        assert!(
            format!("{refused:#}").contains("not the archive's"),
            "{refused:#}"
        );
    }


    /// Why (the review of d9ca169): a deleted log's chunks all go, whoever put them. B archives `log` by a look that does not have A; A's listing
    /// is taken before the beat at which its wait clears, while B's last PUT lands. The
    /// stream is then deleted: A removes what it listed; B's chunk must not survive.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_look_at_everything_follows_the_beat_that_ends_a_handover() {
        let (_dirs, store, a, b) = pair(STREAMS[1]).await;
        let log = log_of(STREAMS[1], 1);
        for node in [&a, &b] {
            give(node, &log, 0..2).await;
        }
        b.archive_pass().await.unwrap(); // B alone: archives 0..2
        give(&b, &log, 2..4).await;
        give(&a, &log, 2..4).await;
        // (a pass held at a point, `Faults::gates`; let go by the test)
        let hold = |node: &Node, at: &'static str| {
            let gate = crate::archive::Gate::default();
            dest(node)
                .packer
                .faults
                .lock()
                .gates
                .insert(at, gate.clone());
            gate
        };
        // B's pass k: its look without A, held before its PUT of 2..4
        let put = hold(&b, "pack");
        let bk = {
            let b = b.clone();
            tokio::spawn(async move { b.archive_pass().await })
        };
        put.reached.notified().await;
        // A's first pass: waits for B
        a.archive_pass().await.unwrap();
        assert!(
            ranges(store.path()).values().flatten().count() == 1,
            "B has not put yet"
        );
        delete(&a, STREAMS[1], 2).await;
        // A's next pass, held after its heartbeat is put, before the heartbeats are listed
        let listed = hold(&a, "beat");
        let an = {
            let a = a.clone();
            tokio::spawn(async move { a.archive_pass().await })
        };
        listed.reached.notified().await;
        // B's PUT lands
        put.go.notify_one();
        bk.await.unwrap().unwrap();
        assert_eq!(
            ranges(store.path()).values().flatten().count(),
            2,
            "B put 2..4"
        );
        // B's pass k+1: a beat A's wait sees, as A's beat lists
        b.archive_pass().await.unwrap();
        listed.go.notify_one();
        let _ = an.await.unwrap();
        a.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        let (_d, twin, _) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(read(&twin, STREAMS[1]).len(), 0, "a deleted log came back");
        assert_eq!(
            ranges(store.path()),
            BTreeMap::new(),
            "a deleted log's chunk B put is still in the archive"
        );
    }

    /// Why (the review of d9ca169): logs found only by the look at everything (after a restart) are all
    /// archived though the store fails their pack at that pass.
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_store_error_on_the_swept_logs_pack_loses_none_of_them() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        give(&node, &log_of("other", 1), 0..1).await;
        give(&node, &log_of("plain", 1), 0..1).await;
        node.local.checkpoint().await.unwrap();
        drop(node);
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        dest(&node).packer.faults.lock().unanswered = true;
        assert!(node.archive_pass().await.is_err());
        for _ in 0..3 {
            node.archive_pass().await.unwrap();
        }
        let held: Vec<String> = (ranges(store.path()).keys())
            .map(|l| l.stream.clone())
            .collect();
        assert_eq!(held, ["other", "plain"]);
    }

    /// Why (the review of d9ca169): two nodes, a destination whose listing outlives `takeover_ms` (not only
    /// the look): once a look at everything is due, is a new batch still archived?
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_listing_longer_than_the_takeover_bound_stops_no_node() {
        let store = tempfile::tempdir().unwrap();
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let mut nodes = vec![];
        for id in 0..2 {
            let c = config(id, dirs[id as usize].path(), store.path());
            nodes.push(Node::open(c).await.unwrap());
        }
        for i in 0..20 {
            for n in &nodes {
                give(n, &log_of(&format!("s{i}"), 1), 0..1).await;
            }
        }
        for i in [1, 0, 1, 0] {
            nodes[i].archive_pass().await.unwrap();
        }
        let n = packs(store.path()).len();
        // (each node's listing does not end while the passes go on: longer than any bound)
        let held = Arc::new(tokio::sync::Notify::new());
        for node in &nodes {
            dest(node).packer.faults.lock().held = Some(held.clone());
            dest(node).age_sweep().await;
        }
        for node in &nodes {
            give(node, &log_of("s0", 1), 1..2).await;
        }
        for i in [1, 0, 1, 0, 1, 0] {
            nodes[i].archive_pass().await.unwrap();
        }
        let took = stat(&nodes[0], |s| &s.takeovers) + stat(&nodes[1], |s| &s.takeovers);
        let swept = stat(&nodes[0], |s| &s.sweeps) + stat(&nodes[1], |s| &s.sweeps);
        assert_eq!(
            packs(store.path()).len(),
            n + 1,
            "not archived; takeovers {took}, sweeps {swept}"
        );
    }

    /// Why: a destination grows, and listing all of it outlives a look; that must not
    /// leave a pass no room to put, nor send every pass back to listing it all again (the
    /// third review of fb71cd1: the destination was archived no more).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_destination_whose_listing_outlives_a_look_is_still_archived() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        // a destination of some size
        for i in 0..14 {
            give(&node, &log_of(&format!("s{i}"), 1), 0..1).await;
        }
        node.archive_pass().await.unwrap();
        let n = packs(store.path()).len();
        let swept = || stat(&node, |s| &s.sweeps);
        let before = swept();
        // (control: a pass without the look at everything puts within the look)
        give(&node, &log_of("s0", 1), 1..2).await;
        node.archive_pass().await.unwrap();
        assert_eq!(packs(store.path()).len(), n + 1);
        // the hour's look at everything, whose listing outlives every look meanwhile
        let held = Arc::new(tokio::sync::Notify::new());
        dest(&node).packer.faults.lock().held = Some(held.clone());
        dest(&node).age_sweep().await;
        give(&node, &log_of("s1", 1), 1..2).await;
        let mut errors = vec![];
        for _ in 0..3 {
            if let Err(e) = node.archive_pass().await {
                errors.push(format!("{e:#}"));
            }
        }
        assert_eq!(
            packs(store.path()).len(),
            n + 2,
            "archived no more: {errors:?}"
        );
        // (one listing, waited for by none of them, used once it ends: no pass began another)
        assert_eq!(swept(), before);
        dest(&node).packer.faults.lock().held = None;
        held.notify_one();
        node.archive_pass().await.unwrap();
        assert_eq!(swept(), before + 1);
    }

    /// Why: a restore reads a log of any length. It holds one chunk of it in memory at a
    /// time, not all of them (the review of 4c1465c: a long log's chunks were all held
    /// until the last was read).
    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_holds_one_chunk_of_a_log_at_a_time() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = Node::open(config(0, d.path(), store.path())).await.unwrap();
        let log = log_of(STREAMS[1], 1);
        for from in 0..4 {
            give(&node, &log, from * 2..from * 2 + 2).await;
            node.archive_pass().await.unwrap();
        }
        let sizes: Vec<u64> = packs(store.path())
            .iter()
            .map(|p| std::fs::metadata(p).unwrap().len())
            .collect();
        assert_eq!(sizes.len(), 4);
        let (_d, twin, did) = restored(store.path(), None, false).await.unwrap();
        assert_eq!(read(&twin, STREAMS[1]).len(), 8);
        assert!(
            did.held <= *sizes.iter().max().unwrap(),
            "{} of {sizes:?}",
            did.held
        );
    }

    /// CI's counterexample (mutants' baseline at 4c1465c): node 0 is the stream's first,
    /// its heartbeat goes stale, node 1 archives the log, node 0 comes back, and the
    /// stream is deleted. Node 0's first pass after must see that its heartbeat lapsed,
    /// look at everything, and so find the log node 1 put, and remove it (Lapse, Gone).
    #[cfg(feature = "enterprise")]
    #[test]
    fn a_delete_after_a_node_s_heartbeat_lapsed_reaches_what_the_other_archived() {
        use Op::*;
        let ops = vec![
            Pass(1),
            Append(0, 1, 1),
            Pass(0),
            Away(0, true),
            Away(0, false),
            Pass(1),
            Delete(0),
        ];
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(run(ops)).unwrap();
    }

    proptest! {
        /// Why: the archive is what is left when the cluster is gone. Whatever two nodes
        /// of a list, their retention, a delete, a store that is away or loses an answer
        /// or tears a chunk, a restart and a takeover do in any order: a restore of the
        /// store alone is never refused, gives back only what was appended and of each
        /// log a run without a hole, to its end once the nodes have passed; nothing of a
        /// deleted stream; and no sequence is in the store twice unless a node was away
        /// (the Archive model in crates/models/src/archive.rs, step for step on real nodes).
        #[cfg(feature = "enterprise")]
        #[test]
        fn a_restore_gives_back_what_the_nodes_hold(ops in ops()) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(run(ops))?;

        }
    }

    /// Why: a restore tells a log where it begins so that a reader from the start is
    /// served. Told wrongly, it would hide batches the node holds: a log is only moved up
    /// to a sequence the node holds nothing below, never back, and not a deleted one; and
    /// a batch of a deleted log is not taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_log_begins_where_it_is_told_only_if_the_node_holds_nothing_below() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 64 << 10;
        let node = Node::open(c).await.unwrap();
        let late = log_of("late", 1);
        // a log that came without its first five batches (a restore's, a repair's)
        give(&node, &late, 5..7).await;
        assert_eq!(
            read(&node, "late").len(),
            0,
            "a reader from the start waits for 0..5"
        );
        assert!(!node.local.begin_at(&late, 0).await.unwrap());
        assert!(!node.local.begin_at(&late, 6).await.unwrap(), "it holds 5");
        assert!(!node.local.begin_at(&log_of("unknown", 1), 5).await.unwrap());
        assert_eq!(read(&node, "late").len(), 0);
        assert!(node.local.begin_at(&late, 5).await.unwrap());
        assert_eq!(read(&node, "late").len(), 2);
        assert!(
            !node.local.begin_at(&late, 5).await.unwrap(),
            "it begins there already"
        );
        assert!(!node.local.begin_at(&late, 3).await.unwrap(), "never back");
        // (what it was told outlives a restart)
        node.local.checkpoint().await.unwrap();
        // a log held from its start is not moved; nor a deleted one
        let whole = log_of(STREAMS[1], 1);
        give(&node, &whole, 0..3).await;
        assert!(!node.local.begin_at(&whole, 2).await.unwrap());
        assert_eq!(read(&node, STREAMS[1]).len(), 3);
        delete(&node, "late", 2).await;
        assert!(!node.local.begin_at(&late, 9).await.unwrap());
        let old = Batch::parse(batch(&late, 7)).unwrap();
        assert_eq!(node.local.take(&[old]).await.unwrap(), [Ok(false)]);
        // (a writer at the floor writes the new stream of the name: its log is told)
        let new = log_of("late", 2);
        give(&node, &new, 4..5).await;
        assert!(node.local.begin_at(&new, 4).await.unwrap());
        assert_eq!(read(&node, "late").len(), 1);
    }

    /// CI's counterexample (formal-coverage at 245c2b9): node 1's PUT of a chunk is torn,
    /// and a later chunk of the same log covers its sequences. The torn object stays until
    /// the next look at everything, and is no chunk meanwhile: a restore takes it for
    /// none, and so does Single (the model test counted it, the spec does not).
    #[cfg(feature = "enterprise")]
    #[test]
    fn a_torn_chunk_is_not_left_beside_the_one_that_covers_it() {
        use Op::*;
        let ops = vec![
            Pass(0),
            Append(2, 1, 1),
            Tear(1),
            Pass(1),
            Pass(0),
            Pass(1),
            Append(2, 1, 0),
        ];
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(run(ops)).unwrap();
    }

    /// Writer `w`'s batch at `seq` of the stream, holding one event under dedup id `key`.
    fn keyed(stream: &str, w: &str, seq: u64, key: &str) -> Batch {
        let log = LogId {
            stream: stream.into(),
            writer: w.into(),
            epoch: 1,
        };
        let payload = format!("{w}:{key}");
        let b = Batch::encode_keyed(&log, seq, &[(1, key.as_bytes(), payload.as_bytes())]);
        Batch::parse(b.unwrap()).unwrap()
    }

    /// The events a restore of `store` gives back of the stream, kept (not dropped), as their
    /// payloads, in order.
    async fn restored_events(store: &std::path::Path, stream: &str) -> Vec<String> {
        let (_dir, node, _) = restored(store, None, false).await.unwrap();
        let batches = read(&node, stream)
            .into_iter()
            .map(|b| Batch::parse(b).unwrap());
        let events = batches.flat_map(|b| b.try_events().unwrap());
        let mut out: Vec<String> = events
            .map(|e| String::from_utf8(e.payload.to_vec()).unwrap())
            .collect();
        out.sort();
        out
    }

    /// Two nodes of one list over one store, each with a dedup window.
    async fn dedup_pair(
        stream: &str,
    ) -> (
        Vec<tempfile::TempDir>,
        tempfile::TempDir,
        Arc<Node>,
        Arc<Node>,
    ) {
        pair_with(stream, |c| c.dedup_window_ms = Some(60_000)).await
    }

    /// Why (rule `index`, crates/models/src/dedup_read.rs): the log may hold a dedup
    /// id twice (two producers' copies after a failover), and the archive holds it once. A
    /// copy that reaches the node after the first was archived is put with its event
    /// dropped, counted; its batch's identity and sequences stay.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn the_archive_holds_a_dedup_id_once_though_the_log_holds_it_twice() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = dedup_pair(s).await;
        assert_eq!(
            a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        a.archive_pass().await.unwrap();
        a.archive_pass().await.unwrap();
        assert_eq!(
            a.local.take(&[keyed(s, "b", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        assert_eq!(
            a.local.take(&[keyed(s, "c", 0, "y")]).await.unwrap(),
            [Ok(true)]
        );
        a.archive_pass().await.unwrap();
        assert_eq!(restored_events(store.path(), s).await, ["a:x", "c:y"]);
        assert_eq!(stat(&a, |s| &s.late_copies), 1);
    }

    /// Why (rule `index`; the diff's mutants): a pass holds its index of the stream's ids from
    /// one log to the next, built once an archive epoch: two writers' copies of one id taken
    /// before one pass are put once, though neither is in the store when the second is read.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn two_logs_copies_of_one_id_in_one_pass_are_put_once() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = dedup_pair(s).await;
        a.archive_pass().await.unwrap();
        for w in ["a", "b"] {
            assert_eq!(
                a.local.take(&[keyed(s, w, 0, "x")]).await.unwrap(),
                [Ok(true)]
            );
        }
        a.archive_pass().await.unwrap();
        assert_eq!(restored_events(store.path(), s).await, ["a:x"]);
        assert_eq!(stat(&a, |s| &s.late_copies), 1);
    }

    /// Why (rule `from_archive`): a node that takes a stream over holds no index of what the
    /// old one put; it rebuilds it from what the archive holds, each id from when this node
    /// took its batch (an earlier change's review: never when it was put, which may be long after, and
    /// would skip an event sent again a window after the first). Holding "a"'s copy too, as
    /// replication gives it, it skips "b"'s. Not holding it yet (its repair to come: the
    /// bound, spec/README), it cannot time it, so holds none, and keeps "b"'s: a copy, no loss.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_node_that_takes_the_archive_over_skips_a_copy_of_an_id_the_archive_holds() {
        for holds_a in [true, false] {
            let s = STREAMS[1];
            let (_dirs, store, a, b) = dedup_pair(s).await;
            assert_eq!(
                a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
                [Ok(true)]
            );
            if holds_a {
                assert_eq!(
                    b.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
                    [Ok(true)]
                );
            }
            a.archive_pass().await.unwrap();
            a.archive_pass().await.unwrap();
            assert_eq!(
                b.local.take(&[keyed(s, "b", 0, "x")]).await.unwrap(),
                [Ok(true)]
            );
            assert_eq!(
                b.local.take(&[keyed(s, "c", 0, "y")]).await.unwrap(),
                [Ok(true)]
            );
            stale(store.path(), a.local.cfg.id);
            for _ in 0..3 {
                b.archive_pass().await.unwrap();
            }
            let got = restored_events(store.path(), s).await;
            let late = stat(&b, |s| &s.late_copies);
            match holds_a {
                true => assert_eq!((got, late), (vec!["a:x".into(), "c:y".into()], 1)),
                false => assert_eq!(
                    (got, late),
                    (vec!["a:x".into(), "b:x".into(), "c:y".into()], 0)
                ),
            }
        }
    }

    /// Why (an earlier change's review, finding 1, as the archive meets it): the archive measures the
    /// window in the node's time (when it took each batch), not when it puts them. An id sent
    /// again more than the window after its first copy is new to the write path, and an
    /// archive that puts both at one pass (it was behind: the store away) keeps both.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn an_archive_that_catches_up_keeps_an_id_sent_again_after_the_window() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = pair_with(s, |c| c.dedup_window_ms = Some(300)).await;
        assert_eq!(
            a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            a.local.take(&[keyed(s, "b", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        a.archive_pass().await.unwrap();
        assert_eq!(restored_events(store.path(), s).await, ["a:x", "b:x"]);
        assert_eq!(stat(&a, |s| &s.late_copies), 0);
    }

    /// Writer `w`'s batch at `seq` of the stream, an event per key (payload `w:key`).
    fn keyed_many(stream: &str, w: &str, seq: u64, keys: &[&str]) -> Batch {
        let log = LogId {
            stream: stream.into(),
            writer: w.into(),
            epoch: 1,
        };
        let payloads: Vec<String> = keys.iter().map(|k| format!("{w}:{k}")).collect();
        let events: Vec<(u64, &[u8], &[u8])> = (keys.iter().zip(&payloads))
            .map(|(k, p)| (1, k.as_bytes(), p.as_bytes()))
            .collect();
        Batch::parse(Batch::encode_keyed(&log, seq, &events).unwrap()).unwrap()
    }

    /// Why (rule `identity`): an event's copy is its log and its own sequence (its batch's
    /// first plus its place), so a later copy of an id in the same writer's log, at another
    /// sequence, is another copy: skipped, as the archive puts it and as a takeover reads it
    /// back. Here "a" holds w and x at 0 and 1, and x again at 2.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_copy_in_the_same_writer_s_log_is_told_by_its_own_sequence() {
        for takeover in [false, true] {
            let s = STREAMS[1];
            let (_dirs, store, a, b) = dedup_pair(s).await;
            let first = keyed_many(s, "a", 0, &["w", "x"]);
            let again = keyed_many(s, "a", 2, &["x"]);
            assert_eq!(
                a.local.take(std::slice::from_ref(&first)).await.unwrap(),
                [Ok(true)]
            );
            a.archive_pass().await.unwrap();
            a.archive_pass().await.unwrap();
            let by = match takeover {
                false => a.clone(),
                true => {
                    assert_eq!(b.local.take(&[first]).await.unwrap(), [Ok(true)]);
                    stale(store.path(), a.local.cfg.id);
                    b.clone()
                }
            };
            assert_eq!(by.local.take(&[again]).await.unwrap(), [Ok(true)]);
            for _ in 0..3 {
                by.archive_pass().await.unwrap();
            }
            let got = restored_events(store.path(), s).await;
            assert_eq!(got, ["a:w", "a:x"], "takeover {takeover}");
            assert_eq!(stat(&by, |s| &s.late_copies), 1, "takeover {takeover}");
        }
    }

    /// Why (rule `gap`, an earlier change's review): a pass archives a stream's logs one after another, so it
    /// meets an id's copies in no order of time. Writer "b" sends x, and "a" sends x again more
    /// than a window later (two events: the node keeps both); an archive behind puts both at
    /// one pass, "a"'s log first. Both are archived, and a restore gives both back.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn an_archive_that_meets_a_later_event_first_keeps_an_earlier_one_of_its_id() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = pair_with(s, |c| c.dedup_window_ms = Some(300)).await;
        assert_eq!(
            a.local.take(&[keyed(s, "b", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        a.archive_pass().await.unwrap();
        assert_eq!(restored_events(store.path(), s).await, ["a:x", "b:x"]);
        assert_eq!(stat(&a, |s| &s.late_copies), 0);
    }

    /// Why (an earlier change's review): around a takeover one batch may be archived twice under its
    /// identity, whole by one node and with a copy's event dropped by another (`Batch::without`:
    /// the same sequences). A restore takes the first and reads the other as that batch again,
    /// not as other bytes under its identity: it neither stops nor loses an event.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_restore_takes_a_batch_archived_whole_and_with_an_event_dropped_once() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = dedup_pair(s).await;
        let whole = keyed_many(s, "a", 0, &["w", "x"]);
        assert_eq!(
            a.local.take(std::slice::from_ref(&whole)).await.unwrap(),
            [Ok(true)]
        );
        a.archive_pass().await.unwrap();
        // (the other node's chunk of it, x dropped, in a pack beside the first)
        let dropped = whole.without(&[false, true]).unwrap();
        let chunk = crate::archive::encode_chunk(&whole.id.log, 0, 2, 0, &[dropped], &[0]);
        put_pack(store.path(), 7, &whole.id.log, (0, 2, 0), chunk);
        let got = restored(store.path(), None, false).await;
        let (_dir, node, did) = got.expect("a restore that does not stop");
        assert!(did.conflicts.is_empty(), "{:?}", did.conflicts);
        let held = read(&node, s).into_iter().map(|b| Batch::parse(b).unwrap());
        let events: usize = held.map(|b| b.kept() as usize).sum();
        assert_eq!(events, 2, "{events} events");
    }

    /// Why (rule `from_archive`, its bound): a takeover reads back only the chunks put within
    /// twice the window (an id older than that is no copy's to skip), and passes over one
    /// that does not read rather than fail the pass. Here "a"'s copy is older, and then
    /// damaged: "b"'s copy is archived either way, and the pass goes on.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_takeover_reads_back_only_the_window_and_passes_over_a_chunk_that_does_not_read() {
        for damaged in [false, true] {
            let s = STREAMS[1];
            let (_dirs, store, a, b) = pair_with(s, |c| {
                c.dedup_window_ms = Some(if damaged { 60_000 } else { 200 });
            })
            .await;
            assert_eq!(
                a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
                [Ok(true)]
            );
            a.archive_pass().await.unwrap();
            a.archive_pass().await.unwrap();
            if damaged {
                for path in packs(store.path()) {
                    flip(&path);
                }
            } else {
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
            assert_eq!(
                b.local.take(&[keyed(s, "b", 0, "x")]).await.unwrap(),
                [Ok(true)]
            );
            stale(store.path(), a.local.cfg.id);
            for _ in 0..3 {
                b.archive_pass().await.unwrap();
            }
            assert_eq!(stat(&b, |s| &s.late_copies), 0, "damaged {damaged}");
            if !damaged {
                let got = restored_events(store.path(), s).await;
                assert_eq!(got, ["a:x", "b:x"]);
            }
        }
    }

    /// Why (rule `identity`): a PUT that tore (the store holds less than was sent) fails the
    /// log's pass, and the next pass puts the chunk again. Its ids are indexed already, as its
    /// own: the chunk is put as it was, not with its events dropped as copies of themselves.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_chunk_put_again_after_a_torn_put_keeps_its_own_ids() {
        let s = STREAMS[1];
        let (_dirs, store, a, _b) = dedup_pair(s).await;
        a.archive_pass().await.unwrap();
        assert_eq!(
            a.local.take(&[keyed(s, "a", 0, "x")]).await.unwrap(),
            [Ok(true)]
        );
        dest(&a).packer.faults.lock().tear = true;
        let _ = a.archive_pass().await;
        a.archive_pass().await.unwrap();
        assert_eq!(restored_events(store.path(), s).await, ["a:x"]);
        assert_eq!(stat(&a, |s| &s.late_copies), 0);
    }

    /// A tier stream on a cluster of three over one object store (the design notes,
    /// U5; the Tiered model's rules on Enterprise nodes): the archive's owner pass is the only
    /// uploader, and every node records what the store holds of the tier logs it holds in its
    /// `REMOTE` table, trims them only below it, and serves a reader from the start whole,
    /// from its disk and the store. Against a reference of what each node was given.
    #[cfg(feature = "enterprise")]
    mod model_tiered {
        use super::*;

        const TIER: &str = "t";
        const PLAIN: &str = "p";

        /// Node `id` of three (its peers listed, and never answering), with tier stream `t`.
        fn config3(id: u32, data: &std::path::Path, store: &std::path::Path) -> NodeConfig {
            let names = ["a", "b", "c"];
            let mut c =
                icecore_node::test_util::single(id, names[id as usize], data.into(), "tok".into());
            c.peers = (0..3u32)
                .filter(|&p| p != id)
                .map(|p| PeerConfig {
                    id: p,
                    domain: names[p as usize].into(),
                    addr: "tcp://127.0.0.1:1".parse().unwrap(),
                })
                .collect();
            (c.rpc_timeout_ms, c.segment_size, c.target_copies) = (50, 64 << 10, 3);
            let tier = StreamConfig {
                retention_ms: Some(3_600_000),
                tier: true,
                ..Default::default()
            };
            c.streams.insert(TIER.into(), tier);
            c.object_store = Some(at(store));
            c
        }

        /// What node `node` serves a reader of `stream` from the start, through its frames: from
        /// its disk and, below what it holds, the store.
        async fn served(node: &Node, stream: &str) -> Result<Vec<Bytes>> {
            let (mut cursor, mut out) = (vec![], vec![]);
            loop {
                let req = Control::ReadCursor {
                    stream: stream.into(),
                    cursor: cursor.clone(),
                    max_bytes: 1 << 20,
                    times: false,
                };
                let body = Bytes::from(serde_json::to_vec(&req).unwrap());
                let f = LocalNode::handle(
                    &node.local,
                    Frame::new(Kind::Control, 1, body),
                    Ident::Client,
                );
                // (a node that has heard no peer since it started, or is new to the stream,
                // says nothing more: the end of what it serves here, `restart_looks`)
                let f = match f.await {
                    Err(e) if format!("{e:#}").contains("says nothing") => return Ok(out),
                    f => f?,
                };
                anyhow::ensure!(f.kind == Kind::Batches, "{:?}: {:?}", f.kind, f.body);
                if f.body.is_empty() {
                    return Ok(out);
                }
                let mut b = &f.body[..];
                while b.len() >= 4 {
                    let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
                    let x = Batch::parse(f.body.slice_ref(&b[4..4 + n]))?;
                    b = &b[4 + n..];
                    let at = cursor.iter_mut().find(|c: &&mut (String, u64, u64)| {
                        (c.0.as_str(), c.1) == (x.id.log.writer.as_str(), x.id.log.epoch)
                    });
                    match at {
                        Some(c) => c.2 = x.end_seq(),
                        None => cursor.push((x.id.log.writer.clone(), x.id.log.epoch, x.end_seq())),
                    }
                    out.push(x.bytes);
                }
            }
        }

        /// Retention past every batch the node holds (its tier logs to what `REMOTE` names).
        async fn trim(node: &Node) {
            let later = crate::store::now_ms() + 7_200_000;
            node.local.apply_retention_at(later).await.unwrap();
        }

        async fn three(store: &std::path::Path, dirs: &[tempfile::TempDir]) -> Vec<Arc<Node>> {
            let mut nodes = vec![];
            for (i, d) in dirs.iter().enumerate() {
                nodes.push(
                    Node::open(config3(i as u32, d.path(), store))
                        .await
                        .unwrap(),
                );
            }
            nodes
        }

        #[derive(Clone, Debug)]
        enum Op {
            /// Batches of the tier log appended, given to the nodes of a mask (the others
            /// behind until a later append gives them all).
            Append(u8, u8),
            Pass(usize),
            Trim(usize),
            /// A node puts no heartbeat for longer than the bound, and makes no pass; or is back.
            Away(usize, bool),
            Restart(usize),
            Read(usize),
        }

        fn ops() -> impl Strategy<Value = Vec<Op>> {
            let n = || 0..3usize;
            prop::collection::vec(
                prop_oneof![
                    5 => (1u8..4, 1u8..8).prop_map(|(k, m)| Op::Append(k, m)),
                    6 => n().prop_map(Op::Pass),
                    3 => n().prop_map(Op::Trim),
                    1 => (n(), any::<bool>()).prop_map(|(i, a)| Op::Away(i, a)),
                    1 => n().prop_map(Op::Restart),
                    3 => n().prop_map(Op::Read),
                ],
                1..30,
            )
        }

        /// A read from the start on a node is what was appended, byte for byte, in order, from
        /// the first batch on: at least all the node was given (from its disk or the store), and
        /// at most what was appended (what a peer put of the rest, from the store).
        async fn check(
            node: &Node,
            appended: &[Bytes],
            given: u64,
        ) -> std::result::Result<(), TestCaseError> {
            let got = served(node, TIER).await;
            let got =
                got.map_err(|e| TestCaseError::fail(format!("node {}: {e:#}", node.local.cfg.id)))?;
            prop_assert!(
                got.len() as u64 >= given && got.len() <= appended.len(),
                "node {}: {} of {} given, {} appended",
                node.local.cfg.id,
                got.len(),
                given,
                appended.len()
            );
            prop_assert!(
                got[..] == appended[..got.len()],
                "node {}: not as appended",
                node.local.cfg.id
            );
            Ok(())
        }

        async fn run(ops: Vec<Op>) -> std::result::Result<(), TestCaseError> {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let mut nodes = three(store.path(), &dirs).await;
            let log = log_of(TIER, 1);
            let (mut appended, mut given, mut away) = (vec![], [0u64; 3], [false; 3]);
            for op in ops {
                match op {
                    Op::Append(k, mask) => {
                        let from = appended.len() as u64;
                        appended.extend((from..from + k as u64).map(|s| batch(&log, s)));
                        for i in (0..3).filter(|i| mask & (1 << i) != 0) {
                            give(&nodes[i], &log, given[i]..appended.len() as u64).await;
                            given[i] = appended.len() as u64;
                        }
                    }
                    Op::Pass(i) if !away[i] => nodes[i].archive_pass().await.unwrap(),
                    Op::Pass(_) => {}
                    Op::Trim(i) => trim(&nodes[i]).await,
                    Op::Away(i, gone) => {
                        if gone {
                            stale(store.path(), i as u32);
                        } else if away[i] {
                            dest(&nodes[i]).packer.faults.lock().away = true;
                        }
                        away[i] = gone;
                    }
                    Op::Restart(i) => {
                        drop(nodes.remove(i));
                        let c = config3(i as u32, dirs[i].path(), store.path());
                        nodes.insert(i, Node::open(c).await.unwrap());
                        // (it finds at its next pass that its heartbeat lapsed, if it did)
                        dest(&nodes[i]).packer.faults.lock().away = away[i];
                    }
                    Op::Read(i) => check(&nodes[i], &appended, given[i]).await?,
                }
            }
            // every node back, with all of the log, a few passes, and retention everywhere
            for i in 0..3 {
                if away[i] {
                    dest(&nodes[i]).packer.faults.lock().away = true;
                }
                give(&nodes[i], &log, given[i]..appended.len() as u64).await;
                given[i] = appended.len() as u64;
            }
            for _ in 0..3 {
                for node in &nodes {
                    node.archive_pass().await.unwrap();
                }
            }
            for node in &nodes {
                trim(node).await;
            }
            for node in &nodes {
                check(node, &appended, given[0]).await?;
                // NoDataLoss: what it trimmed is in the store, by its own `REMOTE` table
                let ends = node.local.store.db().remote_ends(&log).unwrap();
                let trimmed =
                    (0..appended.len() as u64).filter(|&s| node.local.store.trimmed(&log, s));
                for s in trimmed {
                    prop_assert!(
                        ends.is_some_and(|e| s < e.1),
                        "node {}: {} trimmed",
                        node.local.cfg.id,
                        s
                    );
                }
            }
            Ok(())
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(12))]
            /// Why (the Tiered model's `confirm`, `reads`, `tier_gate`, `adopt_first` on a
            /// cluster; the Archive model's First and takeover): whichever node puts the tier log
            /// (the first fresh one of its list, another after a takeover or a restart), every
            /// node trims it only below what its own `REMOTE` says the store holds, and a reader
            /// from the start on any node gets every batch it was given, byte for byte, from its
            /// disk and the store: on a node that does not put the log too.
            #[test]
            fn a_tier_stream_on_three_nodes_reads_whole_from_any_node(ops in ops()) {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(run(ops))?;
            }
        }


        /// Why (an earlier change's rule, the Tiered model's `adopt_first`): a node restarted behind its
        /// peers (stopped while the producer's batches were acknowledged by the others) that
        /// takes the log over must take the pack its peer put, which reaches past all it holds,
        /// and put none of its own: one of its prefix would be stale the moment it lands, the
        /// log's bytes twice in the store for good. It puts only what lies past the store's end.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_node_behind_its_peers_takes_their_pack_and_puts_none_of_its_own() {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let mut nodes = three(store.path(), &dirs).await;
            let log = log_of(TIER, 1);
            let list = nodes[0].archive_list(TIER);
            let (first, behind) = (list[0] as usize, list[1] as usize);
            give(&nodes[first], &log, 0..8).await;
            give(&nodes[behind], &log, 0..3).await;
            nodes[first].archive_pass().await.unwrap();
            assert_eq!(packs(store.path()).len(), 1);
            // the first is gone; the one behind restarts and takes over
            stale(store.path(), first as u32);
            drop(nodes.remove(behind));
            let c = config3(behind as u32, dirs[behind].path(), store.path());
            nodes.insert(behind, Node::open(c).await.unwrap());
            let b = &nodes[behind];
            b.archive_pass().await.unwrap();
            assert_eq!(packs(store.path()).len(), 1, "it put none of its own");
            assert_eq!(stat(b, |s| &s.chunks), 0);
            let ends = b.local.store.db().remote_ends(&log).unwrap();
            assert_eq!(ends.map(|e| e.1), Some(8), "it took the peer's pack");
            // what it holds past the store's end, and that alone, it puts
            give(b, &log, 3..12).await;
            b.archive_pass().await.unwrap();
            let held: Vec<_> = ranges(store.path()).into_values().flatten().collect();
            assert_eq!(held, [(0, 8), (8, 12)]);
            trim(b).await;
            let want: Vec<Bytes> = (0..12).map(|s| batch(&log, s)).collect();
            assert!(served(b, TIER).await.unwrap() == want);
        }

        /// Why: a node restarted with the object store away reads a tier stream it holds from
        /// its disk. Its archive's passes looked at everything in every destination before
        /// the restart, which its disk keeps (`Db::adopted`): no look at the store comes
        /// first, which would fail, and the feed would end though nothing is missing.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_node_restarted_with_the_store_away_reads_what_it_holds() {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let mut nodes = three(store.path(), &dirs).await;
            let log = log_of(TIER, 1);
            for node in &nodes {
                give(node, &log, 0..4).await;
                node.archive_pass().await.unwrap();
            }
            drop(nodes.remove(0));
            let node = Node::open(config3(0, dirs[0].path(), store.path())).await;
            let node = node.unwrap();
            node.local
                .uploader
                .as_ref()
                .unwrap()
                .packer
                .faults
                .lock()
                .down = true;
            let want: Vec<Bytes> = (0..4).map(|s| batch(&log, s)).collect();
            assert!(served(&node, TIER).await.unwrap() == want);
        }


        /// Why (`Dest::owns`, the Archive model's `by_record`): every node holds rows of a tier
        /// log deleted on all of them, but only the node whose packs hold its chunks puts the
        /// tomb; the others' rows name packs they do not compact, and a tomb of theirs would be
        /// a pack of nothing in the store for good. The owner's tomb compacts the log away.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_deleted_tier_log_gets_one_tomb_from_the_node_whose_packs_hold_it() {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let nodes = three(store.path(), &dirs).await;
            let log = log_of(TIER, 1);
            let owner = nodes[0].archive_list(TIER)[0] as usize;
            for node in &nodes {
                give(node, &log, 0..4).await;
            }
            nodes[owner].archive_pass().await.unwrap();
            for node in &nodes {
                node.archive_pass().await.unwrap();
                let ends = node.local.store.db().remote_ends(&log).unwrap();
                assert_eq!(ends.map(|e| e.1), Some(4), "node {}", node.local.cfg.id);
            }
            for node in &nodes {
                delete(node, TIER, 2).await;
            }
            for _ in 0..2 {
                for node in &nodes {
                    node.archive_pass().await.unwrap();
                }
            }
            for (i, node) in nodes.iter().enumerate() {
                let want = if i == owner { 2 } else { 0 };
                assert_eq!(
                    stat(node, |s| &s.packs),
                    want,
                    "node {i}: its pack and the tomb"
                );
            }
            assert!(ranges(store.path()).get(&log).is_none_or(|r| r.is_empty()));
        }

        /// Why (the Tiered model's `read_retry` and `compact_confirms`, on a node that does not
        /// put): a node that trimmed a tier log below what its `REMOTE` names reads it from a
        /// pack another node put. That node's compaction (a delete of a stream in the same
        /// pack) moves the chunk to a rewrite and removes the pack under the read; this node's
        /// table still names the old one. The read looks again: the pack gone, it looks at the
        /// scope's packs, takes the rewrite and reads the chunk there, byte for byte.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_cold_read_on_a_node_that_does_not_put_follows_a_compaction_under_it() {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let nodes = three(store.path(), &dirs).await;
            let list = nodes[0].archive_list(TIER);
            // (a plain stream of the same list: one owner, and one pack of both)
            let names = (0..).map(|i| format!("{PLAIN}{i}"));
            let plain = names.into_iter().find(|s| nodes[0].archive_list(s) == list);
            let plain = plain.unwrap();
            let (log, plain) = (log_of(TIER, 1), log_of(&plain, 1));
            let (owner, other) = (&nodes[list[0] as usize], &nodes[list[1] as usize]);
            for node in [owner, other] {
                give(node, &log, 0..2).await;
                give(node, &plain, 0..2).await;
            }
            owner.archive_pass().await.unwrap();
            other.archive_pass().await.unwrap();
            trim(other).await;
            assert!(
                other.local.store.trimmed(&log, 0),
                "trimmed below what REMOTE names"
            );
            let gate = crate::archive::Gate::default();
            let u = other.local.uploader.as_ref().unwrap();
            u.packer.faults.lock().gates.insert("read", gate.clone());
            let reading = tokio::spawn({
                let other = other.clone();
                async move { served(&other, TIER).await }
            });
            gate.reached.notified().await;
            for node in [owner, other] {
                delete(node, &plain.stream, 2).await;
            }
            let before = packs(store.path());
            owner.archive_pass().await.unwrap();
            assert!(
                !packs(store.path()).contains(&before[0]),
                "the pack read is gone"
            );
            gate.go.notify_one();
            let want: Vec<Bytes> = (0..2).map(|s| batch(&log, s)).collect();
            assert!(reading.await.unwrap().unwrap() == want);
        }

        /// Why (O5, results/archive-packing.md): at 50k quiet streams a pass puts a pack a
        /// `PACK_BYTES` of what is new (one in a release build, 8 MiB; a test's are 32 KiB), not
        /// an object a stream, and a pass with nothing new puts nothing; what the store holds of
        /// each log is in `REMOTE`, not in memory, so the node's memory does not grow by a
        /// chunk's name a log a pass. Run by hand, in release (docs/MEMORY.md has the numbers):
        /// `cargo test --release -p icecore-cluster --lib quiet_streams -- --ignored --nocapture`.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "50k streams, by hand in release"]
        async fn quiet_streams() {
            const N: usize = 50_000;
            let (data, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let node = Node::open(config(0, data.path(), store.path()))
                .await
                .unwrap();
            let rss = || {
                let s = std::fs::read_to_string("/proc/self/status").unwrap();
                let l = s
                    .lines()
                    .find(|l| l.starts_with("VmRSS:"))
                    .unwrap()
                    .to_string();
                l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap()
            };
            for round in 0..3u64 {
                for chunk in (0..N).collect::<Vec<_>>().chunks(1000) {
                    let batches: Vec<Batch> = (chunk.iter())
                        .map(|i| {
                            let log = log_of(&format!("q/{i}"), 1);
                            let b = Batch::encode(&log, round, &[(round, &[7u8; 100][..])]);
                            Batch::parse(b.unwrap()).unwrap()
                        })
                        .collect();
                    node.local.take(&batches).await.unwrap();
                }
                let (packs, before, t) = (stat(&node, |s| &s.packs), rss(), Instant::now());
                node.archive_pass().await.unwrap();
                let put = stat(&node, |s| &s.packs) - packs;
                let bytes = stat(&node, |s| &s.bytes);
                println!(
                    "round {round}: {put} packs in {:.1} s, {bytes} chunk bytes so far, RSS {before} -> {} KiB",
                    t.elapsed().as_secs_f64(),
                    rss()
                );
                let most = (N * 300).div_ceil(icecore_node::tier::PACK_BYTES) as u64 + 1;
                assert!(
                    put <= most,
                    "{put} packs for {N} quiet streams (at most {most})"
                );
            }
            let (packs, before) = (stat(&node, |s| &s.packs), rss());
            node.archive_pass().await.unwrap();
            assert_eq!(stat(&node, |s| &s.packs), packs, "nothing new: nothing put");
            println!("quiet pass: 0 packs, RSS {before} -> {} KiB", rss());
        }

        /// Why (O4): a tier stream's chunks are its cold reads, which must match what the disk
        /// served byte for byte. The archive's index of dedup ids (`Ids`) drops a copy's
        /// event in a plain stream's chunk; never in a tier stream's.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_tier_stream_s_chunks_are_its_batches_whatever_the_dedup_window() {
            let store = tempfile::tempdir().unwrap();
            let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
            let mut nodes = vec![];
            for (i, d) in dirs.iter().enumerate() {
                let mut c = config3(i as u32, d.path(), store.path());
                c.dedup_window_ms = Some(60_000);
                nodes.push(Node::open(c).await.unwrap());
            }
            let owner = &nodes[nodes[0].archive_list(TIER)[0] as usize];
            let copies = [keyed(TIER, "a", 0, "x"), keyed(TIER, "b", 0, "x")];
            for b in &copies {
                assert_eq!(
                    owner.local.take(std::slice::from_ref(b)).await.unwrap(),
                    [Ok(true)]
                );
                owner.archive_pass().await.unwrap();
            }
            assert_eq!(stat(owner, |s| &s.late_copies), 0);
            trim(owner).await;
            let want: Vec<Bytes> = copies.iter().map(|b| b.bytes.clone()).collect();
            assert!(served(owner, TIER).await.unwrap() == want);
        }
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props_audit {
    use super::*;
    use crate::control::Command;

    /// Why: a node with the audit log sends a command about a tenant to the log as `Logged`,
    /// so it is recorded; a command about no tenant (a list of nodes, `Command::Replace`) is
    /// in no tenant's audit log and is sent as it is (as `Logged` it is refused: nothing to
    /// record it in); and a node without the audit log records nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_command_about_a_tenant_is_sent_to_be_recorded() {
        let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = |dir: &std::path::Path, audit| {
            let mut c = icecore_node::test_util::single(0, "a", dir.into(), "admin".into());
            (c.control, c.audit) = (true, audit);
            Node::open(c)
        };
        let (on, off) = (
            node(d1.path(), true).await.unwrap(),
            node(d2.path(), false).await.unwrap(),
        );
        let tenant = || Command::CreateTenant { id: "acme".into() };
        let list = || Command::Replace {
            from: 0,
            nodes: vec![Member {
                id: 0,
                domain: "a".into(),
                addr: "tcp://n0:7000".into(),
            }],
            rules: Rules {
                scheme: 1,
                target_copies: 3,
                copies: Default::default(),
            },
        };
        assert!(
            matches!(on.logged(tenant()), Command::Logged { command, .. } if *command == tenant())
        );
        assert_eq!(on.logged(list()), list());
        // (a tenant's archive destination is about the tenant)
        let routed = || Command::SetArchive {
            tenant: "acme".into(),
            archive: Some("eu".into()),
        };
        assert!(
            matches!(on.logged(routed()), Command::Logged { command, .. } if *command == routed())
        );
        assert_eq!(off.logged(tenant()), tenant());
        assert_eq!(off.logged(list()), list());
    }



}

/// The controller at the code (the Replace model in crates/models/src/mesh_b.rs): `replacement` and `Command::Replace`
/// on a cluster of lists, against the model's invariants and its rule written out.
#[cfg(test)]
mod model_replace {
    use super::*;
    use crate::control::{Command, State};
    use proptest::prelude::*;

    const GRACE: Duration = Duration::from_millis(3_000);

    #[derive(Clone, Debug)]
    enum Op {
        /// Time passes, in ms.
        Tick(u64),
        /// A node stops, or starts again with its list.
        Stop(usize),
        Start(usize),
        /// A repair pass of node `0`, of `1` ms a peer: it takes a peer's list if newer.
        Pass(usize, u64),
        /// The controller's probe of node `0` (`Node::probe`): every peer at once, each up
        /// one answers and each other misses it.
        Probe(usize),
        /// Node `0` has followed every peer of its list and handed off (`handed_off`).
        Settle(usize),
        /// Node `0`, which thinks it leads, runs the controller (`Node::replace`).
        Decide(usize),
    }

    fn ops(n: usize) -> impl Strategy<Value = Vec<Op>> {
        let node = move || 0..n;
        let op = prop_oneof![
            3 => (500u64..4_000).prop_map(Op::Tick),
            1 => node().prop_map(Op::Stop),
            1 => node().prop_map(Op::Start),
            4 => (node(), 0u64..2_500).prop_map(|(i, ms)| Op::Pass(i, ms)),
            4 => node().prop_map(Op::Probe),
            3 => node().prop_map(Op::Settle),
            3 => node().prop_map(Op::Decide),
        ];
        prop::collection::vec(op, 0..200)
    }

    fn member(id: u32) -> Member {
        Member {
            id,
            domain: format!("d{id}"),
            addr: format!("tcp://127.0.0.1:{}", 7000 + id),
        }
    }

    struct Sim {
        up: Vec<bool>,
        /// The node was never stopped: it answers every probe, and is never replaced.
        always_up: Vec<bool>,
        /// The list each node goes by (version, nodes).
        list: Vec<(u64, Vec<Member>)>,
        settled: Vec<bool>,
        /// The peers each node's settle waits for (a bit per id): those of its list down.
        waits: Vec<u32>,
        heard: Vec<HashMap<u32, Heard>>,
        /// The control plane's state: one log, applied in order on every node.
        log: State,
        start: Instant,
        now: Instant,
    }

    impl Sim {
        fn rank(&self, i: usize) -> (u64, u64) {
            rank(self.list[i].0, &self.list[i].1, &rules())
        }
        /// Node `i` goes by a newer list (`adopt_list`), and the model's invariants hold of
        /// the change: the version up, no node back, at most one gone, of a list `i` is in.
        fn adopt(&mut self, i: usize, version: u64, nodes: Vec<Member>) {
            if rank(version, &nodes, &rules()) <= self.rank(i) {
                return;
            }
            let (old_v, old) = &self.list[i];
            if nodes.iter().any(|n| n.id == i as u32) {
                assert!(
                    version > *old_v,
                    "VersionUp: {old_v} -> {version} at node {i}"
                );
                assert!(
                    nodes.iter().all(|n| old.contains(n)),
                    "NoReAdd: {old:?} -> {nodes:?}"
                );
                assert!(
                    old.len() - nodes.len() <= 1,
                    "OneAtATime: {old:?} -> {nodes:?}"
                );
            }
            assert!(nodes.len() >= 3, "FloorKept: {nodes:?}");
            self.list[i] = (version, nodes);
            self.settled[i] = false;
            self.waits[i] = 0;
        }
    }

    fn rules() -> Rules {
        Rules {
            scheme: PLACEMENT_SCHEME,
            target_copies: 3,
            copies: Default::default(),
        }
    }

    /// the Replace model's Look, as the spec writes it: the nodes of the list gone past the grace
    /// are exactly one, every other answered with this list and settled, and the rest are
    /// as many domains as a stream needs.
    fn reference(s: &Sim, me: usize) -> Option<u32> {
        let (_, nodes) = &s.list[me];
        let heard = &s.heard[me];
        let gone = |id: u32| {
            let h = heard.get(&id);
            h.is_some_and(|h| h.missed >= MISSES && s.now.duration_since(h.at) > GRACE)
        };
        let gone: BTreeSet<u32> = (nodes.iter().map(|n| n.id))
            .filter(|&id| id != me as u32 && gone(id))
            .collect();
        let x = *gone.iter().next()?;
        let others = (nodes.iter().map(|n| n.id)).filter(|&id| id != me as u32 && id != x);
        // (or it waits only for `x`, rule `waits`)
        let only_x = |w: u32| w != 0 && w & !(1 << x) == 0;
        let settled = |id| {
            heard.get(&id).is_some_and(|h| {
                h.missed == 0 && h.list == s.rank(me) && (h.settled || only_x(h.waits))
            })
        };
        (gone.len() == 1 && others.clone().all(settled) && nodes.len() > 3).then_some(x)
    }

    proptest! {
        /// Why: the controller takes a node out of every stream's placement with no operator,
        /// so its rules are all that stands between a slow node and a cluster cut below what
        /// a stream needs, or a node seeing two of its peers leave at once. Whatever any
        /// node that thinks it leads does, with nodes stopping, starting and hearing each
        /// other in any order, every change of a list a node makes keeps the Replace model's
        /// invariants, `replacement` decides as the spec's rule does, and a node it takes
        /// out had not answered for the grace, nor its last probes: a node never stopped is
        /// never replaced, however long a repair pass takes.
        #[test]
        fn a_node_is_replaced_only_as_the_model_allows(n in 4usize..7, ops in ops(6)) {
            let start = Instant::now();
            let all: Vec<Member> = (0..n as u32).map(member).collect();
            let mut s = Sim {
                up: vec![true; n],
                always_up: vec![true; n],
                list: vec![(1, all); n],
                settled: vec![true; n],
                waits: vec![0; n],
                heard: vec![HashMap::new(); n],
                log: State::default(),
                start,
                now: start,
            };
            let mut replaced = 0;
            for op in ops {
                match op {
                    Op::Tick(ms) => s.now += Duration::from_millis(ms),
                    Op::Stop(i) if i < n => (s.up[i], s.always_up[i]) = (false, false),
                    Op::Start(i) if i < n => s.up[i] = true,
                    Op::Pass(i, ms) if i < n && s.up[i] => {
                        let peers: Vec<usize> = (0..n).filter(|&j| j != i && s.up[j]).collect();
                        for j in peers {
                            let (v, nodes) = s.list[j].clone();
                            s.adopt(i, v, nodes);
                            s.now += Duration::from_millis(ms); // (its fetch)
                        }
                    }
                    Op::Probe(i) if i < n && s.up[i] => {
                        for j in (0..n).filter(|&j| j != i) {
                            let h = s.heard[i].entry(j as u32).or_insert(Heard {
                                at: s.start, list: (0, 0), settled: false, waits: 0, missed: 0,
                            });
                            if s.up[j] {
                                *h = Heard { at: s.now, list: rank(s.list[j].0, &s.list[j].1, &rules()), settled: s.settled[j], waits: s.waits[j], missed: 0 };
                                let (v, nodes) = s.list[j].clone();
                                s.adopt(i, v, nodes);
                            } else {
                                h.missed += 1;
                            }
                        }
                    }
                    Op::Settle(i) if i < n && s.up[i] => {
                        let down = s.list[i].1.iter().filter(|m| !s.up[m.id as usize]);
                        s.waits[i] = down.map(|m| 1 << m.id).sum();
                        s.settled[i] |= s.waits[i] == 0;
                    }
                    Op::Decide(i) if i < n && s.up[i] => {
                        // every node goes by the list the log gave last
                        if let Some(l) = s.log.list().cloned() {
                            s.adopt(i, l.version, l.nodes);
                        }
                        let (v, nodes) = s.list[i].clone();
                        if !nodes.iter().any(|m| m.id == i as u32) {
                            continue;
                        }
                        let got = replacement(
                            i as u32, &nodes, &rules(), s.rank(i), &s.heard[i], s.start, s.now, GRACE,
                        );
                        prop_assert_eq!(got, reference(&s, i));
                        let Some(x) = got else { continue };
                        // the leader itself settled, or waits only for `x` (rule `waits`)
                        let w = s.waits[i];
                        if !s.settled[i] && !(w != 0 && w & !(1 << x) == 0) {
                            continue;
                        }
                        let last = s.heard[i].get(&x).map_or(s.start, |h| h.at);
                        prop_assert!(s.now.duration_since(last) > GRACE);
                        prop_assert!(!s.always_up[x as usize], "node {} answered every probe", x);
                        let left: Vec<Member> = nodes.into_iter().filter(|m| m.id != x).collect();
                        let c = Command::Replace { from: v, nodes: left.clone(), rules: rules() };
                        let newest = s.log.list().map_or(0, |l| l.version);
                        let took = s.log.apply(&c);
                        // Commit: refused exactly when a list was given from a newer one
                        prop_assert_eq!(took.is_ok(), v >= newest, "{:?}", took);
                        if took.is_ok() {
                            prop_assert_eq!(s.log.list().map(|l| l.version), Some(v + 1));
                            replaced += 1;
                            s.adopt(i, v + 1, left);
                        }
                    }
                    _ => {}
                }
            }
            // (a list is never cut below three nodes: at most n - 3 replacements)
            prop_assert!(replaced <= n - 3);
        }
    }

    fn answered(at: Instant, list: (u64, u64), missed: u32) -> Heard {
        Heard {
            at,
            list,
            settled: true,
            waits: 0,
            missed,
        }
    }

    /// Why: a node killed before its peers settled under their list holds them unsettled,
    /// waiting for it (its log to follow, a hand-off to it); a leader that waited for them
    /// to settle would never replace it (Replace rule `waits`, `MC_replace_dies_unsettled`;
    /// the scenario "A node switched off is replaced" raced into this). One that waits for
    /// another node too is no single node down.
    #[test]
    fn a_peer_waiting_only_for_the_gone_node_lets_it_be_replaced() {
        let start = Instant::now();
        let nodes: Vec<Member> = (0..4).map(member).collect();
        let list = rank(1, &nodes, &rules());
        let late = start + GRACE * 2;
        let waiting = |waits| Heard {
            settled: false,
            waits,
            ..answered(late, list, 0)
        };
        let gone = answered(start, list, MISSES);
        let with = |w2| -> HashMap<u32, Heard> {
            [(1, answered(late, list, 0)), (2, waiting(w2)), (3, gone)].into()
        };
        let decide =
            |h: &HashMap<u32, Heard>| replacement(0, &nodes, &rules(), list, h, start, late, GRACE);
        assert_eq!(decide(&with(1 << 3)), Some(3), "it waits only for node 3");
        assert_eq!(
            decide(&with(1 << 3 | 1 << 1)),
            None,
            "it waits for node 1 too"
        );
        assert_eq!(decide(&with(1 << 2)), None, "it waits for itself");
        assert_eq!(
            decide(&with(0)),
            None,
            "unsettled and waiting for no one: still moving"
        );
    }

    /// Why: "gone" must mean a peer does not answer, not that the leader was busy. A leader
    /// that just restarted catches up from its first peer for longer than the grace; that
    /// peer answered every probe, and must not be taken out of the list for good. (It failed
    /// first with the answers stamped by the repair pass, one peer at a time.)
    #[test]
    fn a_peer_that_answers_is_not_gone_however_long_its_repair_turn() {
        let start = Instant::now();
        let nodes: Vec<Member> = (0..4).map(member).collect();
        let list = rank(1, &nodes, &rules());
        let at = |ms| start + Duration::from_millis(ms);
        // the last probe was before peer 1's repair turn of 3.5 s; it answered it
        let heard: HashMap<u32, Heard> = [1, 2, 3].map(|id| (id, answered(at(0), list, 0))).into();
        let got = replacement(0, &nodes, &rules(), list, &heard, start, at(3_600), GRACE);
        assert_eq!(got, None, "every peer answered the last probe");
        // past the grace with one probe missed, or two: still not gone
        for missed in 1..MISSES {
            let mut late = heard.clone();
            late.insert(1, answered(at(0), list, missed));
            let got = replacement(0, &nodes, &rules(), list, &late, start, at(3_600), GRACE);
            assert_eq!(got, None, "{missed} probes missed");
        }
        let mut gone = heard.clone();
        gone.insert(1, answered(at(0), list, MISSES));
        let got = replacement(0, &nodes, &rules(), list, &gone, start, at(3_600), GRACE);
        assert_eq!(got, Some(1));
        // and one that is gone does not block the others' answers being fresh
        let got = replacement(0, &nodes, &rules(), list, &gone, start, at(2_900), GRACE);
        assert_eq!(got, None, "within the grace of its last answer");
    }

    /// Why: only the control plane's leader decides, and only from a list every node shares:
    /// any other node deciding would race the leader, and one on its config's list would
    /// publish a list no operator gave. Every case, against the rule. (Its own settle is
    /// `replacement`'s, as any node's.)
    #[test]
    fn only_the_leader_of_an_operator_s_list_decides() {
        for version in [0, 1, 7] {
            for member in [false, true] {
                for leader in [None, Some(2), Some(5)] {
                    let want = version > 0 && member && leader == Some(2);
                    let got = decides(version, member, leader, 2);
                    assert_eq!(got, want, "{version} {member} {leader:?}");
                }
            }
        }
    }

    /// Why: the grace is a bound an operator sets: a node silent for exactly that long is
    /// not gone yet, one silent a moment longer is.
    #[test]
    fn a_node_is_gone_only_past_the_grace() {
        let start = Instant::now();
        let nodes: Vec<Member> = (0..4).map(member).collect();
        let list = rank(1, &nodes, &rules());
        let mut heard: HashMap<u32, Heard> = [1, 2].map(|id| (id, answered(start, list, 0))).into();
        heard.insert(3, answered(start, list, MISSES));
        let decide = |ms| {
            replacement(
                0,
                &nodes,
                &rules(),
                list,
                &heard,
                start,
                start + Duration::from_millis(ms),
                GRACE,
            )
        };
        assert_eq!(decide(3_000), None, "at the grace");
        assert_eq!(decide(3_001), Some(3), "past it");
    }

    /// Why: a grace shorter than three probes would replace a node for missing fewer, so a
    /// node refuses it at the start; exactly three probes is the least it takes.
    #[cfg(feature = "enterprise")]
    #[tokio::test]
    async fn a_grace_of_three_probes_is_taken_and_a_shorter_one_refused() {
        let d = tempfile::tempdir().unwrap();
        let mut cfg = icecore_node::test_util::single(0, "a", d.path().join("n"), "t".into());
        cfg.control = true;
        (cfg.repair_interval_ms, cfg.rpc_timeout_ms) = (1_000, 1_000);
        let least = 3 * (1_000 + 1_000);
        cfg.replace_after_ms = Some(least - 1);
        let e = Node::open(cfg.clone()).await.err().expect("refused");
        assert!(format!("{e:#}").contains("at least 6000"), "{e:#}");
        cfg.replace_after_ms = Some(least);
        Node::open(cfg).await.unwrap();
    }

    /// Why: a leader that just started has heard from no one. It must give every node the
    /// grace from its own start, not take the whole cluster for gone; and a node of a list
    /// that names more copies than the rest can hold is never taken out.
    #[test]
    fn a_new_leader_waits_the_grace_and_the_floor_counts_domains() {
        let start = Instant::now();
        let nodes: Vec<Member> = (0..4).map(member).collect();
        let list = rank(1, &nodes, &rules());
        // nodes 1 and 2 answer; node 3 never has, and missed every probe since the start
        let heard = |list| -> HashMap<u32, Heard> {
            [(1, 0), (2, 0), (3, MISSES)]
                .map(|(id, missed)| (id, answered(start, list, missed)))
                .into()
        };
        let at = |ms| start + Duration::from_millis(ms);
        let decide = |rules: &Rules, now| {
            replacement(0, &nodes, rules, list, &heard(list), start, now, GRACE)
        };
        assert_eq!(
            decide(&rules(), at(2_000)),
            None,
            "within the grace of the start"
        );
        assert_eq!(decide(&rules(), at(3_500)), Some(3));
        let mut four = rules();
        four.copies.insert("big/*".into(), 4);
        assert_eq!(decide(&four, at(3_500)), None, "a class on four nodes");
        // two failure domains left of three nodes: no stream would be on three
        let mut shared = nodes.clone();
        shared[1].domain = "d2".into();
        let list = rank(1, &shared, &rules());
        let got = replacement(
            0,
            &shared,
            &rules(),
            list,
            &heard(list),
            start,
            at(3_500),
            GRACE,
        );
        assert_eq!(got, None);
    }
}


// (a control plane needs the Enterprise edition)
#[cfg(all(test, feature = "enterprise"))]
/// `icecore_control_commit_wait_seconds`, read from `/metrics` as an operator reads it.
mod props_control_metrics {
    use super::*;
    use crate::control::Command;

    fn gauge(node: &Node, name: &str) -> Option<f64> {
        let m = node.local.metrics();
        let line = m.lines().find(|l| l.split(' ').next() == Some(name))?;
        line.rsplit(' ').next()?.parse().ok()
    }

    /// Why: the control plane's log waits for each commit of its log or vote (an fsync) before
    /// it does anything else, an election's timer too: a disk that stalls it holds the control
    /// plane still (CI's audit test: five nodes for 30 s). An operator reads how long it has
    /// waited: 0 at rest, rising while a commit is held, and 0 again once it is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_control_plane_s_wait_for_its_disk_is_read_in_metrics() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "admin".into());
        c.control = true;
        let commits = Arc::new(std::sync::Mutex::new(()));
        c.hold_control_commit = Some(commits.clone());
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let end = Instant::now() + Duration::from_secs(90);
        while node.consensus.get().and_then(|c| c.leader()) != Some(0) {
            assert!(Instant::now() < end, "no leader");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let wait = || gauge(&node, "icecore_control_commit_wait_seconds");
        while wait() != Some(0.0) {
            assert!(Instant::now() < end, "{:?} at rest", wait());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // a commit held on a thread of its own, as a stalled disk holds it
        let ((held, holding), (go, stop)) =
            (std::sync::mpsc::channel(), std::sync::mpsc::channel());
        let hold = std::thread::spawn(move || {
            let _g = commits.lock().unwrap();
            held.send(()).unwrap();
            let _ = stop.recv();
        });
        holding.recv().unwrap();
        let c = node.consensus.get().unwrap().clone();
        let create = Command::CreateTenant { id: "acme".into() };
        let proposed = tokio::spawn(async move { c.propose(create).await });
        while !wait().is_some_and(|w| w >= 0.2) {
            assert!(Instant::now() < end, "{:?} while a commit is held", wait());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        go.send(()).unwrap();
        hold.join().unwrap();
        let _ = proposed.await;
        while wait() != Some(0.0) {
            assert!(Instant::now() < end, "{:?} once done", wait());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

mod props_cleaner {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]
}

#[cfg(test)]
mod props_delete {
    // Most of these tests are of the Enterprise edition; its helpers go unused without it.
    #![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

    use super::*;

    fn seqs(node: &Node, stream: &str) -> Vec<(u64, u64)> {
        let (bs, _) = node
            .local
            .store
            .read_cursor(stream, &Cursor::new(), 1 << 20)
            .unwrap();
        (bs.into_iter().map(|b| Batch::parse(b).unwrap().id))
            .map(|id| (id.log.epoch, id.first_seq))
            .collect()
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_node_s_own_records_are_acknowledged_on_a_majority() {
        // Why: a delete and a reader's position are acknowledged to their caller once durable
        // on this many nodes. One fewer, and the loss of one node loses an acknowledged delete.
        let d = tempfile::tempdir().unwrap();
        let peer = |id: u32, domain: &str| PeerConfig {
            id,
            domain: domain.into(),
            addr: "tcp://127.0.0.1:1".parse().unwrap(),
        };
        for (peers, want) in [
            (vec![], 1),
            (vec![peer(1, "b")], 2),
            (vec![peer(1, "b"), peer(2, "c")], 2),
        ] {
            let dir = d.path().join(format!("n{}", peers.len()));
            let mut c = icecore_node::test_util::single(0, "a", dir, "tok".into());
            let all = 1 + peers.len() as u8;
            (c.peers, c.segment_size) = (peers, 1 << 20);
            let node = Node::open(c).await.unwrap();
            assert_eq!((node.copies(), node.majority()), (all, want));
        }
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_learns_of_a_delete_from_its_record_forgets_values_and_dedup_ids_too() {
        // Why: only the node that accepts a delete runs `delete_stream`. Every other node
        // learns of it when the delete's record becomes durable there (a replica, repair): it
        // must forget the same things then, or it serves a deleted compacted stream's values
        // and drops the new stream's events as duplicates, for as long as it runs.
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let compacted = StreamConfig {
            compacted: true,
            ..Default::default()
        };
        c.streams.insert("kv".into(), compacted);
        let keyed = |stream: &str, epoch, seq| {
            let log = LogId {
                stream: stream.into(),
                writer: "w".into(),
                epoch,
            };
            Batch::encode_keyed(&log, seq, &[(seq, b"k", b"v")]).unwrap()
        };
        let node = Node::open(c).await.unwrap();
        for stream in ["kv", "ev"] {
            assert!(node.append(1, keyed(stream, 1, 0)).await.is_success());
        }
        assert_eq!(node.local.latest("kv").len(), 1);
        // the delete's record, as a peer that accepted the delete replicates it
        let floors = LogId {
            stream: FLOORS.into(),
            writer: "node-1".into(),
            epoch: 1,
        };
        let events = [encode_floor("kv", 2), encode_floor("ev", 2)];
        let events: Vec<(u64, &[u8])> = events.iter().map(|e| (0, &e[..])).collect();
        let record = Batch::encode(&floors, 0, &events).unwrap();
        let f = Frame::new(Kind::Replicate, 1, encode_replicate(1, &record));
        let ack = parse_frame_ack(&node.handle(f, Ident::Peer(1, 0)).await.unwrap()).unwrap();
        assert!(ack.is_success(), "{ack:?}");
        assert_eq!(
            (node.local.store.floor("kv"), node.local.store.floor("ev")),
            (2, 2)
        );
        assert_eq!(node.local.latest("kv"), vec![]);
        // the new stream's event with the old one's id is stored, not dropped
        assert!(node.append(1, keyed("ev", 2, 0)).await.is_success());
        let dropped = node.local.dedup_dropped.load(Ordering::Relaxed);
        assert_eq!((seqs(&node, "ev"), dropped), (vec![(2, 0)], 0));
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_goes_above_a_writer_only_its_peer_holds() {
        // Why: a delete's epoch is above every writer log the stream's nodes hold
        // (`delete_floor`): a writer whose copy only a peer holds is deleted too, by that peer's
        // answer to `CursorAt`; below it, that writer would read on after the delete.
        let dir = tempfile::tempdir().unwrap();
        let (_held, addrs): (Vec<_>, Vec<_>) =
            (0..2).map(|_| icecore_node::test_util::reserve()).unzip();
        let mut nodes = vec![];
        for i in 0..2u32 {
            let domain = |i: u32| ["a", "b"][i as usize];
            let n = dir.path().join(format!("n{i}"));
            let mut c = icecore_node::test_util::single(i, domain(i), n, "tok".into());
            let j = 1 - i;
            (c.listen_tcp, c.segment_size) = (Some(addrs[i as usize]), 1 << 20);
            c.peers = vec![PeerConfig {
                id: j,
                domain: domain(j).into(),
                addr: format!("tcp://{}", addrs[j as usize]).parse().unwrap(),
            }];
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 7,
        };
        // (a replicate, which no node sends on: the peer's copy alone)
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let f = Frame::new(Kind::Replicate, 1, encode_replicate(0, &b));
        let ack = parse_frame_ack(&nodes[1].handle(f, Ident::Peer(0, 0)).await.unwrap());
        assert!(ack.unwrap().is_success());
        assert_eq!(seqs(&nodes[0], "s"), vec![]);
        let floor = nodes[0].delete_stream("s").await.unwrap();
        assert!(floor > 7, "{floor}");
    }
}

#[cfg(test)]
mod props_restart {
    use super::*;

    /// Why: a node whose storage faulted must not run on (fsyncgate): `run` returns, and the
    /// binary exits 70 so that its supervisor restarts it and it recovers (diskfull.feature).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_run_returns_once_its_storage_faults() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        let (_held, at) = icecore_node::test_util::reserve();
        c.listen_tcp = Some(at);
        (c.repair_interval_ms, c.retention_interval_ms) = (1, 1);
        c.storage_failpoints.fail_data_sync_after = Some(0);
        let addr = format!("tcp://{}", c.listen_tcp.unwrap()).parse().unwrap();
        let run = tokio::spawn(Node::run(c, |_| std::future::pending()));
        let mc = crate::client::MeshClient::new(vec![addr], "tok".into()).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        // (until it listens) the append's sync fails, and the node fences its storage
        for _ in 0..100 {
            let sent = tokio::time::timeout(Duration::from_secs(1), mc.append(0, &b, 1)).await;
            if run.is_finished() || matches!(sent, Ok(Ok(_))) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let ran = tokio::time::timeout(Duration::from_secs(10), run).await;
        let ran = ran.expect("run returns").unwrap();
        assert!(matches!(ran, Ok(false)), "{ran:?}");
    }

    /// Why: a retention pass that fails must be said, and the node's retention go on: `run`'s
    /// loop runs the next step after it (`retention_step`).
    #[tokio::test]
    async fn a_retention_step_returns_its_store_s_error() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        c.storage_failpoints.fail_at = Some("summary:before_commit");
        let node = Node::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        assert!(node.local.retention_step().await.is_err());
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    fn config(dir: &std::path::Path) -> NodeConfig {
        let mut c = icecore_node::test_util::single(0, "a", dir.into(), "tok".into());
        c.segment_size = 8 << 10;
        c.target_copies = 1;
        c.dormant_after_ms = 0;
        c
    }

    /// Why: a node dropped in place is not stopped: its listeners and connections hold it, and
    /// its log with it, so a node opened again in the process waited for ever (or, before the
    /// log's lock, wrote over it). `shutdown` stops it whoever holds it: its directory is free
    /// at once, it takes no write after, and its port is free.
    #[cfg(feature = "enterprise")]
    #[test]
    fn a_node_shut_down_lets_its_data_directory_and_port_go_while_it_is_still_held() {
        let d = tempfile::tempdir().unwrap();
        let mut c = config(d.path());
        let free = || {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        (c.listen_tcp, c.listen_metrics) = (Some(free()), Some(free()));
        // (and its control plane's log, which holds its own lock)
        c.control = true;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = |seq| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
        rt().block_on(async {
            // (started as the binary starts it: the metrics port answers from before the open)
            let node = Node::start(c.clone()).await.unwrap();
            // a connection, which holds the node
            let addr = format!("tcp://{}", c.listen_tcp.unwrap()).parse().unwrap();
            let mc = crate::client::MeshClient::new(vec![addr], "tok".into()).unwrap();
            assert!(mc.append(0, &b(0), 1).await.unwrap().ack.is_success());
            let held = Arc::strong_count(&node);
            node.shutdown().await;
            let wal = open_wal(c.storage(), c.commit_delay(), Duration::ZERO)
                .await
                .unwrap();
            assert_eq!(wal.reader.next_lsn(), 1);
            let control = std::fs::File::open(d.path().join("control/lock")).unwrap();
            assert!(
                control.try_lock().is_ok(),
                "the control plane's log is free"
            );
            assert!(!node.append(1, b(1)).await.is_success());
            assert!(held > 1, "only the test held it");
            for addr in [c.listen_tcp, c.listen_metrics].into_iter().flatten() {
                let mut bound = std::net::TcpListener::bind(addr);
                for _ in 0..50 {
                    if bound.is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    bound = std::net::TcpListener::bind(addr);
                }
                assert!(bound.is_ok(), "{addr} is still bound");
            }
        });
    }
}


/// Why: an inventory may leave out a log only when the peer asking holds all of it, so what
/// `Acked` says the peer holds must be what it was sent and acknowledged, in the incarnation
/// it acknowledged it in: never more (RepairSkip.Hidden). The reference is the model's: the
/// set of sequences the peer acknowledged per incarnation, dropped when another one answers
/// (`reset_on_restart`, `ack_carries_incarnation`).
// (peers need the Enterprise edition)
#[cfg(all(test, feature = "enterprise"))]
mod model_acked {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    /// Why: a page's work is a frontier per log it names, looked up before any filter after it
    /// could drop the log. The page judges a log by its own records (RepairSkip's
    /// `skip_by_page`): one whose records here the asker acknowledged is left out though its
    /// high, logged later, is not; the later page, whose record it lacks, names it. Every
    /// record is judged in the page that holds its LSN, and the asker reads each LSN once.
    #[tokio::test]
    async fn a_page_judges_a_log_by_its_own_records_and_the_next_names_what_it_lacks() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let log = |s: &str| LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        // LSNs: late 0, late 1, other 0, late 2
        for (s, seq) in [("late", 0), ("late", 1), ("other", 0), ("late", 2)] {
            let b = Batch::encode(&log(s), seq, &[(seq, b"x")]).unwrap();
            assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
        }
        for seq in 0..2 {
            let id = BatchId {
                log: log("late"),
                first_seq: seq,
            };
            node.acked_by(1, 7, &id, seq + 1);
        }
        let boot = node.local.incarnation;
        let page = |from, max| {
            let ask = Control::Inventory {
                from,
                max,
                incarnation: boot,
                format: 0,
                asker: 7,
            };
            let node = node.clone();
            async move {
                let ControlResp::Inventory(inv) =
                    node.control(ask, Ident::Peer(1, 0)).await.unwrap()
                else {
                    panic!("not an inventory");
                };
                let named: Vec<String> = inv.logs.into_iter().map(|f| f.log.stream).collect();
                (named, inv.next)
            }
        };
        let (first, next) = page(0, 2).await;
        assert_eq!(
            (first, next),
            (Vec::<String>::new(), 2),
            "late 0..2: acknowledged"
        );
        let (rest, _) = page(next, 2).await;
        assert_eq!(rest, ["late", "other"], "late 2 is not, nor other");
    }

    /// Why: repair reads, decodes and looks up every log a peer's inventory names, and at 50k
    /// streams most are logs the asker already acknowledged by replicate. The inventory leaves
    /// out a log only for the peer that asks, at the incarnation it acknowledged in, and only
    /// if it acknowledged every sequence the node holds of it (RepairSkip: contiguous_acks,
    /// reset_on_restart); a client, another peer or another incarnation is told of it.
    #[tokio::test]
    async fn an_inventory_leaves_out_only_what_the_asker_acknowledged_whole() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let log = |s: &str| LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        for s in ["whole", "hole", "short"] {
            for seq in 0..3 {
                let b = Batch::encode(&log(s), seq, &[(seq, b"x")]).unwrap();
                assert_eq!(node.append(1, b).await.status, AckStatus::Ok);
            }
        }
        let ack = |peer, inc, s: &str, seqs: std::ops::Range<u64>| {
            for seq in seqs {
                let id = BatchId {
                    log: log(s),
                    first_seq: seq,
                };
                node.acked_by(peer, inc, &id, seq + 1);
            }
        };
        ack(1, 7, "whole", 0..3);
        ack(1, 7, "hole", 1..3);
        ack(1, 7, "short", 0..2);
        // (sent before this node knew peer 3's boot: tagged with none)
        ack(3, 0, "whole", 0..3);
        let named = |ident, asker| {
            let ask = Control::Inventory {
                from: 0,
                max: u32::MAX,
                incarnation: 0,
                format: 0,
                asker,
            };
            let node = node.clone();
            async move {
                let ControlResp::Inventory(inv) = node.control(ask, ident).await.unwrap() else {
                    panic!("not an inventory");
                };
                let mut s: Vec<String> = inv.logs.into_iter().map(|f| f.log.stream).collect();
                s.sort();
                s
            }
        };
        let all = ["hole", "short", "whole"];
        assert_eq!(named(Ident::Peer(1, 0), 7).await, ["hole", "short"]);
        assert_eq!(
            named(Ident::Peer(1, 0), 8).await,
            all,
            "another incarnation"
        );
        assert_eq!(
            named(Ident::Peer(1, 0), 0).await,
            all,
            "a peer that says none"
        );
        assert_eq!(
            named(Ident::Peer(3, 0), 0).await,
            all,
            "acknowledged under none"
        );
        assert_eq!(named(Ident::Peer(2, 0), 7).await, all, "another peer");
        assert_eq!(named(Ident::Client, 7).await, all, "a client");
    }

    /// Why: a node's log holds the replicas its peers sent it, and a peer's repair was told of
    /// every log it wrote itself: at 50k streams a frontier looked up on both nodes for each,
    /// a tenth of a node's CPU. A peer holds what it sends, in the incarnation its link's hello
    /// said (RepairSkip's `from_b`): the inventory leaves out a log the asker sent whole, at
    /// that incarnation, and names it to another incarnation, another peer, and for a copy it
    /// handed off (which it gives up after).
    #[tokio::test]
    async fn an_inventory_leaves_out_what_the_asker_sent_itself_in_its_incarnation() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let log = |s: &str| LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        for (s, origin) in [("sent", 1), ("handed", 1 | HANDOFF), ("late", 1)] {
            for seq in 0..3 {
                let b = Batch::encode(&log(s), seq, &[(seq, b"x")]).unwrap();
                let f = Frame::new(Kind::Replicate, 1, encode_replicate(origin, &b));
                // (late: its link's hello from before this incarnation of the peer)
                let inc = if s == "late" { 6 } else { 7 };
                let ack = parse_frame_ack(&node.handle(f, Ident::Peer(1, inc)).await.unwrap());
                assert!(ack.unwrap().is_success(), "{s} {seq}");
            }
        }
        let named = |ident, asker| {
            let ask = Control::Inventory {
                from: 0,
                max: u32::MAX,
                incarnation: 0,
                format: 0,
                asker,
            };
            let node = node.clone();
            async move {
                let ControlResp::Inventory(inv) = node.control(ask, ident).await.unwrap() else {
                    panic!("not an inventory");
                };
                let mut s: Vec<String> = inv.logs.into_iter().map(|f| f.log.stream).collect();
                s.sort();
                s
            }
        };
        let all = ["handed", "late", "sent"];
        assert_eq!(named(Ident::Peer(1, 7), 7).await, ["handed", "late"]);
        assert_eq!(
            named(Ident::Peer(1, 8), 8).await,
            all,
            "another incarnation"
        );
        assert_eq!(named(Ident::Peer(2, 7), 7).await, all, "another peer");
    }

    /// Why: a hand-off asks its peers what each stream lacks and hands it over before it
    /// releases the stream, checkpoints and records the placement: a fence set while it waits
    /// on them (an earlier change's review) changes nothing more on the node's disk. No stream is released
    /// past the fence, nor the hand-off recorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_fenced_while_it_hands_off_releases_nothing_after_the_fence() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = linked_pair(dir.path()).await;
        let streams: Vec<String> = (0..3).map(|i| format!("s{i}")).collect();
        for s in &streams {
            let log = LogId {
                stream: s.clone(),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::parse(Batch::encode(&log, 0, &[(1, &b"x"[..])]).unwrap()).unwrap();
            assert_eq!(nodes[1].local.take(&[b]).await.unwrap(), [Ok(true)]);
        }
        // node 1 left out of the list: it hands every stream to node 0
        let member = Member {
            id: 0,
            domain: "a".into(),
            addr: nodes[1].local.cfg.peers[0].addr.to_string(),
        };
        for n in &nodes {
            assert!(n.adopt(1, vec![member.clone()]).await.unwrap());
        }
        // its first release waits for the list's lock, its peer's answers in
        let ((held, holding), (go, release)) =
            (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let n = nodes[1].clone();
        let hold = std::thread::spawn(move || {
            let _g = n.adopting.blocking_lock();
            held.send(()).unwrap();
            let _ = release.recv();
        });
        holding.recv().unwrap();
        let n = nodes[1].clone();
        let handing = tokio::spawn(async move { n.hand_off().await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        nodes[1].local.wal.fatal.store(true, Ordering::Release);
        go.send(()).unwrap();
        hold.join().unwrap();
        assert_eq!(handing.await.unwrap().0, 0);
        for s in &streams {
            assert!(nodes[1].local.store.held(s).is_some(), "{s} released");
        }
        assert!(!nodes[1].handed_off.load(Ordering::Acquire));
    }

    /// Why: the list's lock (`adopting`) is held across the placement's writes and fsyncs, and
    /// a hand-off that waited for it blocked its tokio worker as long as the holder's disk took
    /// (a test hung on a timer that worker drove). It waits off the worker: on a runtime
    /// of one thread, a timer fires while a hand-off waits on the lock, its holder stalled.
    #[test]
    fn a_timer_fires_while_a_hand_off_waits_on_the_list_s_lock() {
        let dir = tempfile::tempdir().unwrap();
        let (fired, timer) = std::sync::mpsc::channel();
        let (held, holding) = std::sync::mpsc::channel();
        let (go, release) = std::sync::mpsc::channel::<()>();
        let root = dir.path().to_path_buf();
        let rt = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let nodes = linked_pair(&root).await;
                let log = LogId {
                    stream: "s".into(),
                    writer: "w".into(),
                    epoch: 1,
                };
                let b = Batch::parse(Batch::encode(&log, 0, &[(1, &b"x"[..])]).unwrap()).unwrap();
                assert_eq!(nodes[1].local.take(&[b]).await.unwrap(), [Ok(true)]);
                let member = Member {
                    id: 0,
                    domain: "a".into(),
                    addr: nodes[1].local.cfg.peers[0].addr.to_string(),
                };
                for n in &nodes {
                    assert!(n.adopt(1, vec![member.clone()]).await.unwrap());
                }
                // the lock's holder, stalled as on a slow disk, on a thread of its own
                let n = nodes[1].clone();
                let hold = std::thread::spawn(move || {
                    let _g = n.adopting.blocking_lock();
                    held.send(()).unwrap();
                    let _ = release.recv();
                });
                holding.recv().unwrap();
                let n = nodes[1].clone();
                let handing = tokio::spawn(async move { n.hand_off().await });
                // (time for the hand-off to reach the lock: its peer's answers in)
                tokio::time::sleep(Duration::from_millis(500)).await;
                fired.send(()).unwrap();
                handing.await.unwrap();
                hold.join().unwrap();
            });
        });
        let on_time = timer.recv_timeout(Duration::from_secs(10));
        go.send(()).unwrap();
        assert!(on_time.is_ok(), "no timer fired while the hand-off waited");
        rt.join().unwrap();
    }

    /// Two nodes, each the other's peer, listening.
    async fn linked_pair(dir: &std::path::Path) -> Vec<Arc<Node>> {
        reserving_pair(dir, Some(0)).await
    }

    /// `linked_pair` with the write gate's disk reserve `disk_reserve_bytes`.
    async fn reserving_pair(
        dir: &std::path::Path,
        disk_reserve_bytes: Option<u64>,
    ) -> Vec<Arc<Node>> {
        let mut held = vec![];
        let mut addrs = vec![];
        for _ in 0..2 {
            let s = tokio::net::TcpSocket::new_v4().unwrap();
            s.set_reuseaddr(true).unwrap();
            s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            addrs.push(s.local_addr().unwrap());
            held.push(s);
        }
        let mut nodes = vec![];
        for i in 0..2u32 {
            let dom = ["a", "b"][i as usize];
            let mut c =
                icecore_node::test_util::single(i, dom, dir.join(format!("n{i}")), "tok".into());
            (c.listen_tcp, c.segment_size) = (Some(addrs[i as usize]), 1 << 20);
            c.peers = vec![PeerConfig {
                id: 1 - i,
                domain: ["a", "b"][1 - i as usize].into(),
                addr: format!("tcp://{}", addrs[1 - i as usize]).parse().unwrap(),
            }];
            (c.rpc_timeout_ms, c.disk_reserve_bytes) = (2000, disk_reserve_bytes);
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        nodes
    }

    /// Why: the write gate (crates/models/src/gate.rs). A fresh replicate is a new write here:
    /// under the reserve it is refused before any side effect, as a client's append (`Unknown`,
    /// no copy: the origin answers its client `Unknown` and the client retries; the
    /// model's `gate_fresh`, `short_is_unknown`). A hand-off's copy is of what is acknowledged:
    /// it passes the gate and waits only under its floor, half the reserve (`repair_floor`),
    /// as repair does, which stops its pass there with an error that says why.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn under_the_write_gate_a_fresh_replicate_is_refused_and_repair_waits_under_its_floor() {
        let dir = tempfile::tempdir().unwrap();
        // (the default reserve: `disk_reserve_bytes` unset)
        let nodes = reserving_pair(dir.path(), None).await;
        let reserve = nodes[1].local.gate.reserve[icecore_node::gate::DISK];
        assert_eq!(reserve, 2 << 20, "two segments");
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = |q: u64| Batch::encode(&log, q, &[(q, b"x")]).unwrap();
        let held = |q: u64| {
            let id = BatchId {
                log: log.clone(),
                first_seq: q,
            };
            nodes[1]
                .local
                .store
                .has(&id, Batch::parse(b(q)).unwrap().ident())
        };
        nodes[1]
            .local
            .free_seen
            .store(reserve - 1, Ordering::Relaxed);
        nodes[1].local.look(None);
        let ack = nodes[1].replicate(b(0), true, (0, 0), None).await;
        assert_eq!((ack.status, ack.copies), (AckStatus::Unknown, 0), "refused");
        assert!(!held(0), "before any side effect");
        // a hand-off's copy, over the floor: taken
        let ack = nodes[1].replicate(b(0), false, (0, 0), None).await;
        assert_eq!(ack.status, AckStatus::Ok);
        // a fresh replicate of what it holds writes nothing: a duplicate, gate or not (the
        // model's `Written`, held first; a lost ack's retry was refused, review of the gate)
        let ack = nodes[1].replicate(b(0), true, (0, 0), None).await;
        assert_eq!(ack.status, AckStatus::Duplicate);
        // under it: it waits (refused, sent again later)
        nodes[1]
            .local
            .free_seen
            .store(reserve / 2 - 1, Ordering::Relaxed);
        nodes[1].local.look(None);
        let ack = nodes[1].replicate(b(1), false, (0, 0), None).await;
        assert_eq!((ack.status, ack.copies), (AckStatus::Unknown, 0));
        assert!(!held(1));
        // repair under the floor fetches nothing, and says why
        let (ack, _) = nodes[0].append_timed(1, b(1), vec![]).await;
        assert_eq!(ack.status, AckStatus::Ok);
        let (fetched, errors) = nodes[1].repair_pass().await;
        assert_eq!(fetched, 0);
        assert!(errors.iter().any(|e| e.contains("floor")), "{errors:?}");
        assert!(!held(1));
        // over it by less than the page it fetches: it waits, the page counted whole (a 4 MiB
        // page uncounted wrote past a 1 MiB floor, review of the gate)
        let big = Batch::encode(&log, 2, &[(2, &vec![7u8; 600 << 10][..])]).unwrap();
        let (ack, _) = nodes[0].append_timed(1, big, vec![]).await;
        assert_eq!(ack.status, AckStatus::Ok);
        nodes[1]
            .local
            .free_seen
            .store(reserve / 2 + (64 << 10), Ordering::Relaxed);
        nodes[1].local.look(None);
        let (fetched, errors) = nodes[1].repair_pass().await;
        assert_eq!(fetched, 0, "{errors:?}");
        assert!(errors.iter().any(|e| e.contains("floor")), "{errors:?}");
        // with room for it over the floor, under the reserve: repair takes them
        nodes[1]
            .local
            .free_seen
            .store(reserve / 2 + (1 << 20), Ordering::Relaxed);
        nodes[1].local.look(None);
        let (fetched, errors) = nodes[1].repair_pass().await;
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(fetched, 2);
        assert!(held(1));
        // over the reserve: a fresh replicate is taken
        nodes[1].local.free_seen.store(reserve, Ordering::Relaxed);
        nodes[1].local.look(None);
        let ack = nodes[1].replicate(b(3), true, (0, 0), None).await;
        assert_eq!(ack.status, AckStatus::Ok);
        let m = nodes[1].local.metrics();
        assert!(
            m.contains("icecore_write_gate_refused_total{resource=\"disk\"} 1\n"),
            "{m}"
        );
    }

    /// How many logs node `at`'s inventory names to the other node, asked as it.
    async fn how_many_named(nodes: &[Arc<Node>], at: usize) -> usize {
        let (node, asker) = (nodes[at].clone(), nodes[1 - at].asker());
        let ask = Control::Inventory {
            from: 0,
            max: u32::MAX,
            incarnation: 0,
            format: 0,
            asker,
        };
        let who = Ident::Peer(1 - at as u32, asker);
        let ControlResp::Inventory(inv) = node.control(ask, who).await.unwrap() else {
            panic!("not an inventory");
        };
        inv.logs.len()
    }

    /// Why: a peer that took a replicate and recorded it (its inventory then leaves the log out
    /// for the sender), whose reply was lost (the sender gave up on it), confirms it to no one:
    /// the sender counted it under-replicated (`icecore_under_replicated_batches`) and named its
    /// log to the peer at every repair pass, for good. Its repair now sends the peer such a
    /// batch again (RepairSkip's `resend`), and the peer's duplicate ack clears the count and
    /// records it.
    #[tokio::test]
    async fn a_batch_whose_reply_was_lost_is_sent_again_and_stops_counting_under_target() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = linked_pair(dir.path()).await;
        let named = |at: usize| how_many_named(&nodes, at);
        // (node 1 asks once first: node 0 tags what it sends it with what it said)
        named(0).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let bytes = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        let batch = Batch::parse(bytes.clone()).unwrap();
        let id = BatchId {
            log: log.clone(),
            first_seq: 0,
        };
        // node 0 holds it and counts it for node 1, its append's attempts over; node 1 took the
        // replicate and recorded it, and its answer went nowhere
        let (ack, _) = nodes[0].append_timed(1, bytes.clone(), vec![]).await;
        assert_eq!(ack.status, AckStatus::Ok);
        nodes[0].track(&batch, 1 << 1);
        nodes[0].confirmed(&id, 0);
        let f = Frame::new(Kind::Replicate, 1, encode_replicate(0, &bytes));
        let lost = nodes[1]
            .handle(f, Ident::Peer(0, nodes[0].asker()))
            .await
            .unwrap();
        assert!(parse_frame_ack(&lost).unwrap().is_success());
        assert_eq!(
            (named(0).await, named(1).await),
            (1, 0),
            "the lost reply's state"
        );
        let (_, errors) = nodes[0].repair_pass().await;
        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            nodes[0].under.lock().is_empty(),
            "still counted under target"
        );
        assert_eq!(named(0).await, 0, "node 0 still names the log to node 1");
    }

    /// Why: a re-send costs repair a batch of up to the frame cap, sequentially, for each log a
    /// peer is counted for. A peer that refuses (a conflict, a full disk, a closed epoch) would
    /// take one a log at every pass, holding the pass up: it gets one, and the pass's re-sends
    /// end there. A pass sends at most `RESEND_BATCHES`, the rest left for the next; `icecore_repair_resent_total` counts what was sent.
    #[tokio::test]
    async fn a_pass_re_sends_at_most_one_to_a_refusing_peer_and_at_most_its_cap() {
        let count = |s: String| {
            let log = LogId {
                stream: s,
                writer: "w".into(),
                epoch: 1,
            };
            (Batch::encode(&log, 0, &[(0, b"x")]).unwrap(), log)
        };
        // (peers that answer each replicate at once: their answers come well inside the RPC
        // timeout however slow this build is, as a real peer's fsync a batch under coverage did
        // not, which ended the pass early)
        for (status, logs, sent) in [
            (AckStatus::Conflict, 2, 1),
            (AckStatus::Ok, RESEND_BATCHES + 10, RESEND_BATCHES),
        ] {
            let d = tempfile::tempdir().unwrap();
            let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
            c.segment_size = 1 << 20;
            c.peers = vec![PeerConfig {
                id: 1,
                domain: "b".into(),
                addr: format!("tcp://{}", answering_peer(1, status).await.0)
                    .parse()
                    .unwrap(),
            }];
            let node = Node::open(c).await.unwrap();
            let peer = node.members().peers[0].clone();
            for i in 0..logs {
                let (b, log) = count(format!("s{i}"));
                node.append_timed(1, b.clone(), vec![]).await;
                node.track(&Batch::parse(b).unwrap(), 1 << 1);
                node.confirmed(&BatchId { log, first_seq: 0 }, 0);
            }
            node.resend_unconfirmed(&peer).await;
            assert_eq!(
                node.resent.load(Ordering::Relaxed),
                sent as u64,
                "{status:?}"
            );
            assert_eq!(
                node.under.lock().len(),
                logs - sent * (status == AckStatus::Ok) as usize
            );
            let said = format!("icecore_repair_resent_total {sent}\n");
            assert!(node.local.metrics().contains(&said), "{said}");
        }
    }

    /// A peer, as node `id`, that answers each replicate at once with `status` (`Ok`: one it
    /// took), and the streams of the batches it was sent, in order.
    async fn answering_peer(
        id: u32,
        status: AckStatus,
    ) -> (std::net::SocketAddr, Arc<parking_lot::Mutex<Vec<String>>>) {
        use crate::rpc::read_frame;
        use bytes::BytesMut;
        use tokio::io::AsyncWriteExt;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let sent = Arc::new(parking_lot::Mutex::new(vec![]));
        let seen = sent.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        let body = match f.kind {
                            Kind::Hello => PEER_PROTOCOL.to_le_bytes().to_vec().into(),
                            Kind::Replicate | Kind::ReplicateTimed => {
                                let timed = f.kind == Kind::ReplicateTimed;
                                let b = match timed {
                                    true => decode_replicate_timed(f.body).unwrap().1[0].1.clone(),
                                    false => decode_replicate(f.body).unwrap().1,
                                };
                                let b = Batch::parse(b).unwrap();
                                seen.lock().push(b.id.log.stream.clone());
                                let crc = ack_crc(b.ident());
                                let (copies, nodes) = (1, 1 << id);
                                let a = Ack {
                                    status,
                                    copies,
                                    nodes,
                                    crc,
                                };
                                match timed {
                                    true => encode_acks(&[a]),
                                    false => a.encode(),
                                }
                            }
                            _ => Bytes::new(),
                        };
                        let mut out = BytesMut::new();
                        Frame::new(Kind::Ack, f.req_id, body).encode_into(&mut out);
                        s.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        (at, sent)
    }

    /// Why: a pass re-sends a log's lowest unconfirmed batch log by log, and stops at the first
    /// the peer refuses. It took them in a hash map's order, which differs from one map to the
    /// next: which logs went, and where the pass stopped, differed from one run to the next, and
    /// the simulation's seed 208 ran two ways. They go in their logs' order.
    #[tokio::test]
    async fn a_pass_re_sends_in_its_logs_order() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let (at, sent) = answering_peer(1, AckStatus::Conflict).await;
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        let node = Node::open(c).await.unwrap();
        let peer = node.members().peers[0].clone();
        for i in (0..64).rev() {
            let log = LogId {
                stream: format!("s{i:02}"),
                writer: "w".into(),
                epoch: 1,
            };
            let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
            node.append_timed(1, b.clone(), vec![]).await;
            node.track(&Batch::parse(b).unwrap(), 1 << 1);
            node.confirmed(&BatchId { log, first_seq: 0 }, 0);
        }
        node.resend_unconfirmed(&peer).await;
        assert_eq!(
            *sent.lock(),
            ["s00"],
            "the first log, refused: the pass ends"
        );
    }

    /// Why: the re-send is only for what the peer is counted for once the append's own attempts
    /// are over: one still in flight is the append's to send, and a batch counted for another
    /// peer only is not this peer's (sent to it, it would take a copy it is not one of).
    #[tokio::test]
    async fn a_re_send_sends_only_what_the_peer_is_counted_for_once_the_append_is_over() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = linked_pair(dir.path()).await;
        let peer = nodes[0].members().peers[0].clone();
        let mut ids = vec![];
        // (in flight, counted for node 1; over, counted for node 3 only)
        for (s, peers, over) in [("in-flight", 1u32 << 1, false), ("other", 1 << 3, true)] {
            let log = LogId {
                stream: s.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
            let (ack, _) = nodes[0].append_timed(1, bytes.clone(), vec![]).await;
            assert_eq!(ack.status, AckStatus::Ok);
            nodes[0].track(&Batch::parse(bytes).unwrap(), peers);
            let id = BatchId { log, first_seq: 0 };
            if over {
                nodes[0].confirmed(&id, 0);
            }
            ids.push(id);
        }
        nodes[0].resend_unconfirmed(&peer).await;
        for id in &ids {
            assert!(
                nodes[1].local.store.get(id).is_none(),
                "{} was sent",
                id.log.stream
            );
        }
    }

    /// Why: the re-send is bounded and quiet when it cannot help: a counted batch this node no
    /// longer holds is not sent (`forget_gone` takes it out of the count), and a peer that cannot
    /// be reached ends the pass's re-sends at the first, its batches still counted.
    #[tokio::test]
    async fn a_re_send_skips_what_this_node_no_longer_holds_and_stops_at_a_peer_it_cannot_reach() {
        let d = tempfile::tempdir().unwrap();
        // (a port nothing listens on)
        let gone = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{gone}").parse().unwrap(),
        }];
        c.rpc_timeout_ms = 500;
        let node = Node::open(c).await.unwrap();
        let peer = node.members().peers[0].clone();
        let counted = |s: &str, held: bool| {
            let log = LogId {
                stream: s.into(),
                writer: "w".into(),
                epoch: 1,
            };
            let bytes = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
            (log, bytes, held)
        };
        // one it never held, then one it holds
        for (log, bytes, held) in [counted("never", false), counted("held", true)] {
            if held {
                let (ack, _) = node.append_timed(1, bytes.clone(), vec![]).await;
                assert_eq!(ack.status, AckStatus::Ok);
            }
            node.track(&Batch::parse(bytes).unwrap(), 1 << 1);
            node.confirmed(&BatchId { log, first_seq: 0 }, 0);
            node.resend_unconfirmed(&peer).await;
        }
        assert_eq!(node.under.lock().len(), 2, "a batch went out of the count");
    }

    /// Why: the skip is the point of the records (repair CPU at 50k dormant streams), and
    /// it rests on both ends naming the same asker: the one a node says in its inventory
    /// requests (`asker`), the one its peer tags what it sends it with (`asker_of`), and the
    /// one its hello says to what it sends (`from_b`). Two real nodes, an append between
    /// them: each one's inventory for the other leaves the log out.
    #[tokio::test]
    async fn two_nodes_leave_out_of_each_other_s_inventory_what_an_append_gave_both() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = linked_pair(dir.path()).await;
        let named = |at: usize| how_many_named(&nodes, at);
        // (node 1 asks once first: node 0 tags what it sends it with what it said)
        named(0).await;
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        for seq in 0..3 {
            let bytes = Batch::encode(&log, seq, &[(seq, b"x")]).unwrap();
            let targets = nodes[0].targets("s");
            let (ack, _) = nodes[0].append_timed(1, bytes, targets).await;
            assert_eq!(ack.status, AckStatus::Ok);
        }
        // the acks are recorded as the replies land, after the appends answered and in any
        // order (`acks_out_of_order_close_their_hole`): wait on the inventory itself
        let mut left = (usize::MAX, usize::MAX);
        for _ in 0..1000 {
            left = (named(0).await, named(1).await);
            if left == (0, 0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(left.0, 0, "node 0 names to node 1 what node 1 acknowledged");
        assert_eq!(left.1, 0, "node 1 names to node 0 what node 0 sent it");
    }

    /// Why: an append answers once its own copy is durable (copies 1) and its fan-out's
    /// replies land after, in any order. A record of one range lost the lower run when an ack
    /// above a gap came first (0, then 2, then 1: `[1, 3)`), and the log was named to the peer
    /// for good though it holds all of it: repair at every pass for a stream nothing writes
    /// to again (the two-node test, under coverage load).
    #[test]
    fn acks_out_of_order_close_their_hole() {
        let mut got = Acked::default();
        for s in [0, 2, 1] {
            got.record(7, s, s + 1);
        }
        assert!(got.covers(7, 0, 3));
    }

    /// Why: holes that stay (replies lost for good) fill the record's runs. Past the cap the
    /// lowest run goes, by the old holes that repair names anyway: dropping the highest would
    /// drop every newer ack, and name a log written since to the peer for good again.
    #[test]
    fn a_full_record_drops_its_lowest_run_not_the_newest_ack() {
        let mut got = Acked::default();
        for k in 0..=ACKED_RUNS as u64 {
            got.record(7, 2 * k, 2 * k + 1);
        }
        let high = 2 * ACKED_RUNS as u64 + 10;
        got.record(7, high, high + 1);
        assert!(got.covers(7, high, high + 1), "the newest ack was dropped");
        assert!(!got.covers(7, 0, 1), "the lowest run stayed");
        // (it keeps `ACKED_RUNS`: two went, the lowest first, for the 18 it was given)
        assert_eq!(got.runs.len(), ACKED_RUNS);
        assert!(got.covers(7, 4, 5), "a run within the cap went");
    }

    proptest! {
        /// With far more holes than the record keeps: it never says more than was acknowledged
        /// in the incarnation of the last ack, and its runs stay at most `ACKED_RUNS`, sorted,
        /// apart (not touching).
        #[test]
        fn a_full_record_says_no_more_than_was_acknowledged(
            acks in prop::collection::vec((0u64..2, 0u64..200, 1u64..4), 0..100),
            asks in prop::collection::vec((0u64..2, 0u64..200, 1u64..6), 1..20),
        ) {
            let (mut got, mut inc, mut held) = (Acked::default(), None, BTreeSet::new());
            for (i, first, len) in acks {
                got.record(i, first, first + len);
                if inc != Some(i) {
                    (inc, held) = (Some(i), BTreeSet::new());
                }
                held.extend(first..first + len);
                prop_assert!(got.runs.len() <= ACKED_RUNS);
                prop_assert!(got.runs.windows(2).all(|w| w[0].1 < w[1].0), "{:?}", got.runs);
                for &(i, lo, len) in &asks {
                    if got.covers(i, lo, lo + len) {
                        prop_assert_eq!(inc, Some(i));
                        prop_assert!((lo..lo + len).all(|s| held.contains(&s)));
                    }
                }
            }
        }

        /// It says the peer holds `lo..hi` exactly when every sequence of it was acknowledged
        /// in the incarnation of the last ack, in whatever order they came (the reference: a
        /// set of sequences, as `RepairSkip`'s `acked` bits).
        #[test]
        fn it_says_the_peer_holds_only_what_it_acknowledged(
            acks in prop::collection::vec((0u64..3, 0u64..24, 1u64..5), 0..40),
            asks in prop::collection::vec((0u64..3, 0u64..24, 0u64..6), 1..20),
        ) {
            let (mut got, mut inc, mut held) = (Acked::default(), None, BTreeSet::new());
            for (i, first, len) in acks {
                got.record(i, first, first + len);
                if inc != Some(i) {
                    (inc, held) = (Some(i), BTreeSet::new());
                }
                held.extend(first..first + len);
                for &(i, lo, len) in &asks {
                    let all = inc == Some(i) && (lo..lo + len).all(|s| held.contains(&s));
                    prop_assert_eq!(got.covers(i, lo, lo + len) && len > 0, all && len > 0, "{} {}..{}", i, lo, lo + len);
                }
            }
        }

        /// In order, each ack following the last (as a writer's batches are), it says all.
        #[test]
        fn in_order_acks_cover_all_of_them(
            from in 0u64..100,
            lens in prop::collection::vec(1u64..5, 1..20),
            inc in any::<u64>(),
        ) {
            let (mut got, mut end) = (Acked::default(), from);
            for len in lens {
                got.record(inc, end, end + len);
                end += len;
                prop_assert!(got.covers(inc, from, end));
                prop_assert!(!got.covers(inc, from, end + 1));
                prop_assert!(!got.covers(inc.wrapping_add(1), from, end));
            }
        }
    }
}

/// The peer's side of `Kind::ReplicateTimed` (crates/models/src/replicate_many.rs) against the
/// model's reference: each batch of a frame is answered, in order, as a `Replicate` of it would
/// be after the batches before it.
#[cfg(test)]
#[cfg(feature = "enterprise")]
mod model_replicate_many {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    /// A frame of `batches` from `origin`, each accepted at 1.
    fn timed(origin: u32, batches: &[Bytes]) -> Bytes {
        encode_replicate_timed(origin, batches.iter().map(|b| (b, 1)))
    }

    /// Batch `(log, seq)`'s bytes; `other`: another batch under its identity.
    fn batch(log: u8, seq: u8, other: bool) -> Bytes {
        let id = LogId {
            stream: format!("s{log}"),
            writer: "w".into(),
            epoch: 1,
        };
        let payload: &[u8] = if other { b"y" } else { b"x" };
        Batch::encode(&id, seq as u64, &[(0, payload)]).unwrap()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        /// Why: one frame carries many streams' batches, and the origin credits batch i from
        /// ack i alone. A peer that answered a batch with another's outcome, stored a batch it
        /// answered as refused, or took a byte-identical copy (a retry, or a client's hedged
        /// copy in the same frame as its original) for a conflict, would lose an acked batch or
        /// set off a conflict's repair over nothing. Each ack is the reference's (new: `Ok`,
        /// held with the same bytes: `Duplicate`, other bytes: `Conflict`), confirms the
        /// batch's own identity at this node when it succeeds, and the node holds exactly the
        /// batches the reference does; a frame from another origin than the connection's peer
        /// is refused whole, and so is one on a connection of no peer.
        #[test]
        fn each_batch_of_a_frame_is_answered_as_its_own_replicate_in_order(
            frames in prop::collection::vec(
                prop::collection::vec((0u8..3, 0u8..3, prop::bool::weighted(0.15)), 1..6),
                1..6,
            ),
        ) {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            rt.block_on(async {
                let d = tempfile::tempdir().unwrap();
                let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
                c.segment_size = 1 << 20;
                let node = Node::open(c).await.unwrap();
                let mut held: HashMap<(u8, u8), Bytes> = HashMap::new();
                // replicates counted by outcome: each batch one, a refused frame one error
                let mut counted = [0u64; 2];
                let taken = frames.len();
                for f in frames {
                    let batches: Vec<Bytes> = f.iter().map(|&(l, s, o)| batch(l, s, o)).collect();
                    let spoofed = Frame::new(Kind::ReplicateTimed, 1, timed(2, &batches));
                    prop_assert!(node.handle(spoofed, Ident::Peer(1, 0)).await.is_err());
                    let client = Frame::new(Kind::ReplicateTimed, 1, timed(1, &batches));
                    prop_assert!(node.handle(client, Ident::Client).await.is_err());
                    counted[1] += 2;
                    let req = Frame::new(Kind::ReplicateTimed, 1, timed(1, &batches));
                    let answer = node.handle(req, Ident::Peer(1, 0)).await.unwrap();
                    prop_assert_eq!(answer.kind, Kind::Ack);
                    let acks = decode_acks(answer.body, batches.len()).unwrap();
                    for ((&(l, s, _), b), a) in f.iter().zip(&batches).zip(&acks) {
                        let want = match held.get(&(l, s)) {
                            None => {
                                held.insert((l, s), b.clone());
                                AckStatus::Ok
                            }
                            Some(h) if h == b => AckStatus::Duplicate,
                            Some(_) => AckStatus::Conflict,
                        };
                        prop_assert_eq!(a.status, want, "{:?}", (l, s));
                        counted[!a.is_success() as usize] += 1;
                        if a.is_success() {
                            prop_assert!(a.confirms(batch_ident(b), 0), "{:?}", a);
                        }
                    }
                }
                // (another request counts once: only a frame of replicates counts its acks)
                let status = Bytes::from(serde_json::to_vec(&Control::Status).unwrap());
                node.handle(Frame::new(Kind::Control, 1, status), Ident::Client).await.unwrap();
                let m = node.local.metrics();
                prop_assert!(m.contains("icecore_requests_total{kind=\"control\",outcome=\"error\"} 0\n"), "{}", m);
                prop_assert!(!m.contains("icecore_requests_total{kind=\"control\",outcome=\"ok\"} 0\n"), "{}", m);
                let line = format!("icecore_replicate_frames_total {taken}\n");
                prop_assert!(m.contains(&line), "{}", line);
                for (outcome, n) in ["ok", "error"].into_iter().zip(counted) {
                    let line = format!("icecore_requests_total{{kind=\"replicate\",outcome=\"{outcome}\"}} {n}\n");
                    prop_assert!(m.contains(&line), "{}", line);
                }
                for l in 0..3u8 {
                    for s in 0..3u8 {
                        let id = Batch::parse(batch(l, s, false)).unwrap().id;
                        let h = held.get(&(l, s));
                        let crc = h.map_or(0, batch_ident);
                        prop_assert_eq!(node.local.store.has(&id, crc), h.is_some(), "{:?}", (l, s));
                    }
                }
                Ok(())
            })?;
        }
    }

    /// Why (the invariant "a replicate request is accepted only from an authenticated
    /// peer"): a peer's timed replicate (`Kind::ReplicateTimed`) is refused from another origin
    /// than its link's peer, from a client, and as a hand-off of more than one batch; taken, each
    /// batch is logged with the time its origin accepted it, and a time of 0 is none (the batch
    /// is accepted here, now), as repair takes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_replicate_is_taken_only_from_its_peer_with_its_time() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        let node = Node::open(c).await.unwrap();
        let (a, b) = (batch(0, 0, false), batch(0, 1, false));
        let frame = |origin, parts: &[(&Bytes, u64)]| {
            Frame::new(
                Kind::ReplicateTimed,
                1,
                encode_replicate_timed(origin, parts.iter().copied()),
            )
        };
        let spoofed = frame(2, &[(&a, 4242)]);
        assert!(node.handle(spoofed, Ident::Peer(1, 0)).await.is_err());
        assert!(
            node.handle(frame(1, &[(&a, 4242)]), Ident::Client)
                .await
                .is_err()
        );
        let two = frame(1 | HANDOFF, &[(&a, 4242), (&b, 4242)]);
        assert!(node.handle(two, Ident::Peer(1, 0)).await.is_err());
        let answer = node.handle(frame(1, &[(&a, 4242), (&b, 0)]), Ident::Peer(1, 0));
        let answer = answer.await.unwrap();
        let acks = decode_acks(answer.body, 2).unwrap();
        assert!(acks.iter().all(|a| a.status == AckStatus::Ok), "{acks:?}");
        let time = |x: &Bytes| {
            node.local
                .store
                .time_of_batch(&Batch::parse(x.clone()).unwrap().id)
        };
        assert_eq!(time(&a), Some(4242));
        assert!(
            time(&b).is_some_and(|t| t > 4242),
            "{:?}: accepted now",
            time(&b)
        );
    }

    /// Why: repair asks a peer's log with each batch's accept time, and every peer taken
    /// answers with them (`OLDEST_PEER_PROTOCOL` 9): an answer without them (`Kind::Batches`,
    /// a peer of 6's) or of any other kind is no fetch's, refused, by name, with nothing logged,
    /// never logged as accepted on arrival. A batch answered with its time is logged with it;
    /// one whose time is 0 (none known there) as accepted on arrival, never at 0.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_repair_answer_without_times_is_refused_and_logs_nothing() {
        use crate::rpc::read_frame;
        use bytes::BytesMut;
        use tokio::io::AsyncWriteExt;
        let (a, b) = (batch(0, 0, false), batch(1, 0, false));
        // (the answer's kind, and the batch it holds with its time)
        let answer = Arc::new(parking_lot::Mutex::new((Kind::Batches, a.clone(), 0u64)));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let kind = answer.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let kind = kind.clone();
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        let (k, body) = match f.kind {
                            Kind::Hello => (
                                Kind::Ack,
                                Bytes::copy_from_slice(&PEER_PROTOCOL.to_le_bytes()),
                            ),
                            _ => {
                                let (k, sent, t) = kind.lock().clone();
                                let mut body = (sent.len() as u32).to_le_bytes().to_vec();
                                body.extend_from_slice(&sent);
                                match k {
                                    Kind::TimedBatches => (k, encode_timed_batches(&[t], &body)),
                                    _ => (k, Bytes::from(body)),
                                }
                            }
                        };
                        let mut out = BytesMut::new();
                        Frame::new(k, f.req_id, body).encode_into(&mut out);
                        s.write_all(&out).await.unwrap();
                    }
                });
            }
        });
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        (c.target_copies, c.segment_size) = (2, 1 << 20);
        let node = Node::open(c).await.unwrap();
        let p = node.members().peers[0].clone();
        node.peer_client(&p).await.unwrap();
        let frontier = |x: &Bytes| Frontier {
            log: Batch::parse(x.clone()).unwrap().id.log,
            contiguous: 1,
            high: 1,
        };
        let sent = Batch::parse(a.clone()).unwrap().id;
        for (kind, x) in [(Kind::Batches, a.clone()), (Kind::Ack, b.clone())] {
            // (`a`'s bytes whatever is asked: never logged)
            *answer.lock() = (kind, a.clone(), 0);
            let e = node
                .fetch_missing(&p, vec![frontier(&x)])
                .await
                .unwrap_err();
            let named = format!("unexpected fetch response {kind:?}");
            assert!(format!("{e:#}").contains(&named), "{e:#}");
            assert_eq!(
                node.local.store.time_of_batch(&sent),
                None,
                "nothing logged"
            );
        }
        // with its time: logged with it; with 0, as accepted now
        let before = crate::store::now_ms();
        for (x, t) in [(&a, 0u64), (&b, 4242)] {
            *answer.lock() = (Kind::TimedBatches, x.clone(), t);
            assert_eq!(node.fetch_missing(&p, vec![frontier(x)]).await.unwrap(), 1);
            let id = Batch::parse(x.clone()).unwrap().id;
            let got = node.local.store.time_of_batch(&id).unwrap();
            match t {
                0 => assert!(got >= before, "{got}: accepted on arrival"),
                _ => assert_eq!(got, t),
            }
        }
    }
}

/// A node built without `agents` (the design notes §4.3) and the control plane.
#[cfg(not(feature = "agents"))]
mod props_no_agents {
    use super::*;
    use crate::control::{Class, Command};

    /// Why: the plane applies an extents class alike in every build (planes must not differ by
    /// build), so the node an operator sends one to refuses it itself, by name, before it is
    /// proposed: nothing reaches the log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_without_agents_refuses_an_extents_class_before_it_is_proposed() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "admin".into());
        c.control = true;
        let node = Node::open(c).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let end = Instant::now() + Duration::from_secs(90);
        while node.consensus.get().and_then(|c| c.leader()) != Some(0) {
            assert!(Instant::now() < end, "no leader");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let tenant = |command| Control::Tenant { command };
        let create = tenant(Command::CreateTenant { id: "acme".into() });
        node.control(create, Ident::Client).await.unwrap();
        let class = Class {
            retention_ms: Some(60_000),
            extents: true,
            ..Default::default()
        };
        let set = Command::SetClass {
            tenant: "acme".into(),
            class,
        };
        // (alone, and in a restore of the tenants from an archive Icecore wrote)
        let restore = Command::Restore {
            commands: vec![set.clone()],
        };
        for command in [set, restore] {
            let refused = match node.control(tenant(command), Ident::Client).await.unwrap() {
                ControlResp::Tenant { refused } => refused,
                r => panic!("{r:?}"),
            };
            let not_here = Some("an extents class is not in this build");
            assert_eq!(refused.as_deref(), not_here);
        }
        let held = node.plane.state().class("acme/s");
        assert!(held.is_none_or(|c| !c.extents), "{held:?}");
    }
}

/// `short_export` (`icecore-node backup`, features/import.feature) against the placement: a
/// node's export is the cluster's whole only if the list gives it every stream and repair has
/// filled every log it holds. (Enterprise: a Community node refuses a config of peers.)
#[cfg(all(test, feature = "enterprise"))]
mod props_export {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]
        /// Why: the export goes to a Community node, which then is the data: a node of a list
        /// that leaves it some streams, or one still waiting on repair, would export them
        /// short, and the restore would be missing streams or have holes, silently.
        #[test]
        fn an_export_is_refused_unless_the_node_holds_every_stream_whole(
            nodes in 1u32..4,
            copies in 1u8..4,
            gap in any::<bool>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let d = tempfile::tempdir().unwrap();
            let mut c = icecore_node::test_util::single(0, "d0", d.path().into(), "tok".into());
            c.target_copies = copies;
            c.peers = (1..nodes)
                .map(|id| Member {
                    id,
                    domain: format!("d{id}"),
                    addr: format!("tcp://127.0.0.1:{}", 1 + id),
                })
                .collect();
            let said = rt.block_on(async {
                let node = Node::open(c).await.unwrap();
                let log = LogId { stream: "s".into(), writer: "w".into(), epoch: 1 };
                for seq in [0, if gap { 2 } else { 1 }] {
                    let b = Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
                    node.local.append(1, b).await;
                }
                short_export(&node.local).unwrap()
            });
            let whole = copies as u32 >= nodes && !gap;
            prop_assert_eq!(said.is_none(), whole, "{:?}", said);
            if let Some(why) = said {
                let want = if (copies as u32) < nodes { "every stream" } else { "a gap" };
                prop_assert!(why.contains(want), "{}", why);
            }
        }
    }
    /// Why: `icecore-node backup` opens the local node alone. A placement.json that no start
    /// of the release before this one carried into streams.redb (11) holds the list the node
    /// adopted: checked against the config's list instead, the export may pass short. It is
    /// refused, naming the file.
    #[test]
    fn an_export_refuses_a_placement_file_not_yet_carried() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "d0", d.path().into(), "tok".into());
        c.target_copies = 1;
        let nodes: Vec<Member> = (0..3)
            .map(|id| Member {
                id,
                domain: format!("d{id}"),
                addr: format!("tcp://127.0.0.1:{}", 1 + id),
            })
            .collect();
        let f = PlacementFile {
            format: PLACEMENT_FORMAT,
            version: 1,
            nodes,
            rules: c.rules(),
            handed_off: true,
            since: vec![],
        };
        std::fs::create_dir_all(d.path()).unwrap();
        std::fs::write(
            d.path().join("placement.json"),
            serde_json::to_vec(&f).unwrap(),
        )
        .unwrap();
        let said = rt.block_on(async {
            let node = LocalNode::open_with(c, Default::default(), true)
                .await
                .unwrap();
            short_export(&node).err().map(|e| format!("{e:#}"))
        });
        let said = said.unwrap_or_default();
        assert!(said.contains("placement.json"), "{said}");
        assert!(said.contains("release before this one"), "{said}");
    }
}

/// an earlier change on a replica (the `DedupGap` model's `release`, crates/models/src/dedup_gap.rs): a
/// writer's batch past a gap reached this node as a peer's copy; its newer epoch's first copy
/// releases the stranded batch's ids here too, so after a failover this node does not drop the
/// writer's resend under the same ids.
#[cfg(test)]
mod model_dedup_gap {
    use super::*;

    fn keyed(epoch: u64, seq: u64, key: &[u8]) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: "p".into(),
            epoch,
        };
        Batch::encode_keyed(&log, seq, &[(seq, key, &b"v"[..])]).unwrap()
    }

    /// Why: an event acked and never read is lost. The replica recorded the stranded `y`'s id;
    /// the writer's epoch 2 reached it as a copy, then the writer's resend of `y` in epoch 2
    /// came to it as their origin: dropped as a duplicate of the copy no reader reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replica_releases_a_stranded_batch_s_ids_when_its_writer_s_newer_epoch_arrives() {
        let d = tempfile::tempdir().unwrap();
        let mut c = icecore_node::test_util::single(0, "a", d.path().into(), "tok".into());
        c.dedup_window_ms = Some(300_000);
        let node = Node::open(c).await.unwrap();
        for b in [keyed(1, 1, b"y"), keyed(2, 0, b"x")] {
            assert_eq!(
                node.replicate(b, true, (1, 0), None).await.status,
                AckStatus::Ok
            );
        }
        assert!(node.append(1, keyed(2, 1, b"y")).await.is_success());
        let (bs, _) = (node.local.store.read_cursor("s", &Cursor::new(), 1 << 20)).unwrap();
        let read: Vec<Vec<u8>> = (bs.into_iter().map(|b| Batch::parse(b).unwrap()))
            .flat_map(|b| b.keys().flatten().map(<[u8]>::to_vec).collect::<Vec<_>>())
            .collect();
        assert_eq!(read, [b"x".to_vec(), b"y".to_vec()]);
    }
}

/// What a node says its settle waits for (Replace rule `waits`): the masks it keeps, against
/// sets of ids.
#[cfg(test)]
mod props_waits {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    proptest! {
        /// Why: the leader replaces a node only while every other waits for that node alone,
        /// read from the ids a node's answer names: a mask read back wrong names another
        /// node, or none, and the leader replaces too soon or never. An id of 32 or more
        /// names no node (`peers_of` refuses one).
        #[test]
        fn a_mask_and_its_ids_name_the_same_nodes(m in any::<u32>(), more in 32u32..) {
            let named = ids(m);
            prop_assert!(named.windows(2).all(|w| w[0] < w[1]));
            prop_assert_eq!(named.len() as u32, m.count_ones());
            prop_assert_eq!(mask(&named), m);
            let mut with = named.clone();
            with.push(more);
            prop_assert_eq!(mask(&with), m);
            // (32 itself, the first id that is no node's)
            prop_assert_eq!(mask(&[32]), 0);
            prop_assert_eq!(mask(&[31]), 1 << 31);
        }

        /// Why: a node that settled waits for nothing; one that has not waits for what its
        /// passes did not hear, the peer it last waited for, and itself till it heard a peer.
        /// One missed is a node replaced while another still held the settle up, one added
        /// a replacement that never comes.
        #[test]
        fn a_node_waits_for_what_held_its_settle_up(
            settled in any::<bool>(),
            looked in any::<bool>(),
            me in 0u32..32,
            repair in any::<u32>(),
            hand_off in any::<u32>(),
            settle in proptest::option::of(0u32..32),
        ) {
            // (often a peer both wait for: one named twice is still named)
            let hand_off = if hand_off % 2 == 0 { repair } else { hand_off };
            let mut want: BTreeSet<u32> = ids(repair).into_iter().chain(ids(hand_off)).collect();
            want.extend(settle);
            if !looked {
                want.insert(me);
            }
            if settled {
                want.clear();
            }
            let got = ids(waits_of(settled, looked, me, repair, hand_off, settle));
            prop_assert_eq!(got, want.into_iter().collect::<Vec<_>>());
        }
    }

    /// Why: a stream's hand-off that a peer did not answer waits for that peer, and the
    /// node's error names it; one not done yet, or stopped by anything else, waits for the
    /// node itself (no single peer to replace); one done waits for nothing.
    #[test]
    fn a_hand_off_waits_for_the_peer_that_did_not_answer() {
        let peer = || Err(anyhow::anyhow!("refused").context(PeerFailed(5)));
        assert_eq!(hand_off_waits(&peer(), 2), 1 << 5);
        assert_eq!(format!("{:#}", peer().unwrap_err()), "node 5: refused");
        assert_eq!(hand_off_waits(&Err(anyhow::anyhow!("no node")), 2), 1 << 2);
        assert_eq!(hand_off_waits(&Ok(false), 2), 1 << 2);
        assert_eq!(hand_off_waits(&Ok(true), 2), 0);
    }
}

#[cfg(test)]
#[cfg(feature = "enterprise")] // (a cluster: the Community build runs one node)
mod props_relay {
    use super::*;

    /// Two nodes over TCP, stream "big" on one of them (one copy): the other relays its feeds.
    async fn two() -> (tempfile::TempDir, Vec<Arc<Node>>, Vec<std::net::SocketAddr>) {
        let dir = tempfile::tempdir().unwrap();
        let (mut held, mut addrs) = (vec![], vec![]);
        for _ in 0..2 {
            let s = tokio::net::TcpSocket::new_v4().unwrap();
            s.set_reuseaddr(true).unwrap();
            s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            addrs.push(s.local_addr().unwrap());
            held.push(s);
        }
        let domains = ["a", "b"];
        let mut nodes = vec![];
        for i in 0..2u32 {
            let path = dir.path().join(format!("n{i}"));
            let mut c = icecore_node::test_util::single(i, domains[i as usize], path, "tok".into());
            c.listen_tcp = Some(addrs[i as usize]);
            c.peers = vec![PeerConfig {
                id: 1 - i,
                domain: domains[1 - i as usize].into(),
                addr: format!("tcp://{}", addrs[1 - i as usize]).parse().unwrap(),
            }];
            let one = StreamConfig {
                copies: Some(1),
                ..Default::default()
            };
            c.streams.insert("big".into(), one);
            let node = Node::open(c).await.unwrap();
            node.spawn_listeners().await.unwrap();
            nodes.push(node);
        }
        drop(held);
        (dir, nodes, addrs)
    }

    /// Why: a node passed each feed of a stream it does not hold to one of the stream's nodes
    /// over a connection of its own, and each such connection had the stream's node's
    /// `CONN_OUT_BYTES` (64 MiB): 256 feeds of one client connection that read nothing took
    /// that node past 384 MiB (features/memory.feature). The feeds of one client connection
    /// share one link to a node (`relay_link`), each carried whole and in order, and the
    /// link goes with the client's connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn model_a_client_connection_s_relayed_feeds_share_one_link_to_a_node() {
        let (_dir, nodes, addrs) = two().await;
        let holder = (0..2).find(|&i| nodes[i].holds("big")).unwrap();
        let relay = 1 - holder;
        let t = Duration::from_secs(10);
        let sub = Subscribe {
            stream: "big".into(),
            cursor: vec![],
        };
        let body = Bytes::from(serde_json::to_vec(&sub).unwrap());
        // a client connection to the node that does not hold "big", with `n` feeds of it
        let open = async |n: usize| {
            let at = format!("tcp://{}", addrs[relay]).parse().unwrap();
            let c = crate::transport::connect(&at, t).await.unwrap();
            let hello = Hello {
                token: "tok".into(),
                node_id: None,
                incarnation: None,
                protocol: None,
            };
            let hello = serde_json::to_vec(&hello).unwrap().into();
            c.call(Kind::Hello, hello, t).await.unwrap();
            let mut feeds = vec![];
            for _ in 0..n {
                feeds.push(
                    c.subscribe(Kind::Subscribe, body.clone(), 16)
                        .await
                        .unwrap(),
                );
            }
            (c, feeds)
        };
        let (c, mut feeds) = open(8).await;
        let log = LogId {
            stream: "big".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let batch = |seq: u64| Batch::encode(&log, seq, &[(seq, &[seq as u8; 1000][..])]).unwrap();
        for seq in 0..4 {
            let f = Frame::new(Kind::Append, 1, encode_append(1, &batch(seq)));
            let ack = parse_frame_ack(&nodes[holder].handle(f, Ident::Client).await.unwrap());
            assert!(ack.unwrap().is_success());
        }
        for rx in &mut feeds {
            let mut got = vec![];
            while got.len() < 4 {
                let f = tokio::time::timeout(t, rx.recv()).await.unwrap().unwrap();
                if f.kind == Kind::Push && !f.body.is_empty() {
                    got.push(f.body);
                }
            }
            assert_eq!(got, (0..4).map(batch).collect::<Vec<_>>());
        }
        let links = |n: &Node| {
            let r = n.relays.lock();
            let mut held: Vec<usize> = (r.values())
                .map(|s| s.try_lock().map_or(0, |l| l.strong_count()))
                .collect();
            held.sort();
            held
        };
        let until = async |want: &[usize], why: &str| {
            let came = async {
                while links(&nodes[relay]) != want {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let came = tokio::time::timeout(t, came).await;
            assert!(came.is_ok(), "{why}: {:?}", links(&nodes[relay]));
        };
        until(&[8], "one link, held by the 8 feeds").await;
        assert!(
            links(&nodes[holder]).is_empty(),
            "the holder relays nothing"
        );
        // another client's feed takes a link of its own, and the first's, held, stays
        let (_c2, _f2) = open(1).await;
        until(&[1, 8], "a link a client connection").await;
        // the first client gone, its feeds end, and no feed holds its link
        drop((c, feeds));
        until(&[0, 1], "the link outlived its feeds").await;
        // the next link dialed takes the place of the one no feed holds
        let (_c3, _f3) = open(1).await;
        until(&[1, 1], "a link no feed holds is kept").await;
    }
}

/// A read's re-ask of the peers' lists (`Node::look`, Placement rule `config_agree`), against
/// a peer that answers slowly.
#[cfg(test)]
#[cfg(feature = "enterprise")]
mod props_reask {
    use super::*;
    use crate::rpc::read_frame;
    use bytes::BytesMut;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::AsyncWriteExt;

    /// Why (Placement rule `joint_fanout`, `Node::fan_also`): a node that has not settled sends
    /// an append to the stream's nodes by each list since too, past its targets by its list:
    /// never to a target again (the peer would be sent the batch twice), nor to itself, nor
    /// twice to one node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_fans_out_to_each_earlier_node_once_past_its_targets() {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().join("n0"), "tok".into());
        c.peers = (1..4)
            .map(|id| PeerConfig {
                id,
                domain: ["b", "c", "d"][id as usize - 1].into(),
                addr: format!("tcp://127.0.0.1:{}", 1 + id).parse().unwrap(),
            })
            .collect();
        let node = Node::open(c).await.unwrap();
        // from its config's list of four to {0, 1}: every stream is on both
        let m = node.members();
        let now: Vec<Member> = m.nodes.iter().filter(|n| n.id < 2).cloned().collect();
        assert!(node.adopt_list(1, now, m.rules.clone()).await.unwrap());
        let mut fanned = 0;
        for k in 0..32 {
            let stream = format!("session-{k}");
            let targets = node.targets(&stream);
            let also: Vec<u32> = (node.fan_also(&stream, &targets).iter())
                .map(|p| p.cfg.id)
                .collect();
            let was = placed_by(&stream, &m.nodes, &m.rules);
            let mut want: Vec<u32> = was.into_iter().filter(|&id| id >= 2).collect();
            want.sort();
            let mut got = also.clone();
            got.sort();
            assert_eq!(
                got,
                want,
                "{stream}: {also:?} past {targets:?}",
                targets = targets.iter().map(|p| p.cfg.id).collect::<Vec<_>>()
            );
            fanned += also.len();
        }
        assert!(fanned > 0, "no stream fans out");
    }

    /// Why: reads that come together to a node on its config's list that has not yet
    /// heard it agree each wait for one re-ask, and go by its answer: the peer is asked its
    /// list once, not once a read. A read that waited behind another's ask and asked again
    /// would dial every peer once more, and wait a down mark's time first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_that_wait_behind_a_re_ask_go_by_its_answer() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = l.local_addr().unwrap();
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().join("n0"), "tok".into());
        c.peers = vec![PeerConfig {
            id: 1,
            domain: "b".into(),
            addr: format!("tcp://{at}").parse().unwrap(),
        }];
        let node = Node::open(c).await.unwrap();
        assert!(
            node.looked.load(Ordering::Acquire),
            "a fresh node has looked"
        );
        // a peer that goes by the same list, and takes 300 ms to say so
        let m = node.members();
        let said = ControlResp::Placement {
            version: 0,
            nodes: m.nodes.clone(),
            rules: m.rules.clone(),
            settled: false,
            waits: vec![],
        };
        let said = Bytes::from(serde_json::to_vec(&said).unwrap());
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let (said, count) = (said.clone(), count.clone());
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while let Ok(Some(f)) = read_frame(&mut s, &mut buf).await {
                        let (kind, body) = match f.kind {
                            Kind::Hello => (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec().into()),
                            Kind::Control => {
                                count.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                (Kind::ControlResp, said.clone())
                            }
                            _ => (Kind::ControlResp, Bytes::new()),
                        };
                        let mut out = BytesMut::new();
                        Frame::new(kind, f.req_id, body).encode_into(&mut out);
                        if s.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let (first, second) = tokio::join!(node.look(true), async {
            tokio::time::sleep(Duration::from_millis(50)).await; // (behind the first's ask)
            node.look(true).await
        });
        assert!(first && second, "{first} {second}");
        assert_eq!(
            asked.load(Ordering::Relaxed),
            1,
            "the peer was asked once a read"
        );
    }
}
