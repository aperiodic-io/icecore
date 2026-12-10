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

proptest! {
    /// Why: a tenant's token must reach its own streams and nothing else. Against the rule
    /// spelled out: only a read or a write, only if the token has that, only of a stream
    /// under one of its prefixes, at a boundary (`/`, `.`, the name's end, or a prefix
    /// that ends in one: P1), never of the node's own streams.
    #[test]
    fn a_scoped_token_reaches_only_its_prefixes_to_read_or_write(
        prefixes in prop::collection::vec(prop_oneof!["[a_/]{0,3}", Just("_".to_string()), Just("_usage/".to_string())], 0..4),
        read: bool, write: bool,
        stream in prop_oneof!["[a_/]{0,5}", "_usage/[a/]{0,3}"], kind in 0..4,
    ) {
        let t = TokenConfig { append_bytes_per_s: None, token: "t".into(), prefixes: prefixes.clone(), read, write };
        let under = prefixes.iter().any(|p| {
            stream.len() >= p.len() && stream[..p.len()] == p[..]
                && (p.is_empty() || p.ends_with('/') || stream.len() == p.len() || stream.as_bytes()[p.len()] == b'/')
        });
        // (the node's own streams, and the usage ledgers: an earlier change)
        let own = (stream.len() >= 2 && &stream[..2] == "__") || stream.starts_with("_usage/");
        let (need, want) = match kind {
            0 => (Need::Read(&stream), read && under && !own),
            1 => (Need::Write(&stream), write && under && !own),
            2 => (Need::Reach(&stream), (read || write) && under && !own),
            _ => (Need::All, false),
        };
        prop_assert_eq!(t.allows(need), want);
        if let Some(prefix) = prefixes.first() {
            let s = Scope { prefix: prefix.clone(), read, write, class: Default::default() };
            let one = TokenConfig { prefixes: vec![prefix.clone()], ..t };
            prop_assert_eq!(key_allows(&s, need), one.allows(need));
        }
    }

    #[test]
    fn constant_time_eq_agrees_with_slice_equality(
        a in prop::collection::vec(any::<u8>(), 0..32),
        b in prop::collection::vec(any::<u8>(), 0..32),
        flip in 1u8..=255,
    ) {
        prop_assert!(constant_time_eq(&a, &a));
        prop_assert_eq!(constant_time_eq(&a, &b), a == b);
        // (a secret and a longer one it starts with: lengths are compared as digests)
        prop_assert!(!constant_time_eq(&a, &[&a[..], &b[..], &[flip]].concat()));
        if !a.is_empty() {
            let mut one = a.clone();
            one[0] ^= flip;
            prop_assert!(!constant_time_eq(&a, &one));
        }
        if a.len() >= 2 {
            let mut two = a.clone();
            two[0] ^= flip;
            two[1] ^= flip;
            prop_assert!(!constant_time_eq(&a, &two));
        }
    }
}

#[test]
fn every_request_about_one_stream_needs_that_stream_and_the_others_everything() {
    // Why: a request classified wrongly is a hole in every tenant's wall. Each kind of
    // control request, with what it must need (a new kind does not compile until `need`
    // names it).
    let (s, log) = ("acme/1".to_string(), || LogId {
        stream: "acme/1".into(),
        writer: "w".into(),
        epoch: 1,
    });
    let read = Need::Read("acme/1");
    let cases = [
        (
            Control::Read {
                stream: s.clone(),
                from_time_us: 0,
                limit: 1,
            },
            read,
        ),
        (
            Control::ReadCursor {
                stream: s.clone(),
                cursor: vec![],
                max_bytes: 1,
                times: false,
            },
            read,
        ),
        (
            Control::CursorAt {
                stream: s.clone(),
                time_ms: 0,
            },
            read,
        ),
        (
            Control::Commit {
                group: "g".into(),
                stream: s.clone(),
                cursor: vec![],
                generation: 0,
            },
            read,
        ),
        (
            Control::Position {
                group: "g".into(),
                stream: s.clone(),
            },
            read,
        ),
        (Control::Latest { stream: s.clone() }, read),
        (Control::Delete { stream: s.clone() }, Need::Write("acme/1")),
        (
            Control::DeleteOwned {
                stream: s.clone(),
                epoch: 1,
            },
            Need::Write("acme/1"),
        ),
        (Control::Nodes { stream: s.clone() }, Need::Reach("acme/1")),
        (
            Control::Streams {
                prefix: s.clone(),
                after: String::new(),
                limit: 1,
                local: false,
            },
            // (a list: every name the prefix can give, at a boundary)
            Need::List("acme/1"),
        ),
        (
            Control::FetchLog {
                log: log(),
                from_seq: 0,
                max_bytes: 1,
                times: false,
                end: None,
            },
            read,
        ),
        (Control::Status, Need::All),
        (Control::Repair, Need::All),
        (Control::Scrub, Need::All),
        (Control::Tenants, Need::All),
        (Control::Scope { token: s.clone() }, Need::All),
        (
            Control::Fetch {
                ids: vec![BatchId {
                    log: log(),
                    first_seq: 0,
                }],
            },
            Need::All,
        ),
        (
            Control::Inventory {
                from: 0,
                max: 1,
                incarnation: 0,
                format: 0,
                asker: 0,
            },
            Need::All,
        ),
    ];
    for (c, want) in &cases {
        assert_eq!(need(c), *want, "{c:?}");
    }
}

#[test]
fn a_token_reads_and_writes_unless_its_config_says_otherwise_and_an_older_config_still_reads() {
    // Why: a config is written by hand. Leaving `read` and `write` out must not make a
    // token that can do nothing, and a node config from before tokens must still load.
    let t: TokenConfig = serde_json::from_str(r#"{"token":"t","prefixes":["a/"]}"#).unwrap();
    assert_eq!(t, token("t", &["a/"], true, true));
    let t: TokenConfig =
        serde_json::from_str(r#"{"token":"t","prefixes":["a/"],"write":false}"#).unwrap();
    assert_eq!(t, token("t", &["a/"], true, false));
    let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
    let mut v = serde_json::to_value(&c).unwrap();
    for field in ["tokens", "peer_token"] {
        assert!(v.as_object_mut().unwrap().remove(field).is_some());
    }
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!((c.tokens, c.peer_token), (vec![], None));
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

proptest! {
    /// Why: a reader group's name is a tenant's to choose, and it is a label in `/metrics`,
    /// which every tenant's operator reads. Whatever the name, the label reads back as
    /// that name and the line ends where it should: a quote or a newline in a name must
    /// not end the label and start a series of the tenant's own making.
    #[test]
    fn a_label_reads_back_as_the_name_it_was_given(name in "[a\"\\\\\n}{ =1]{0,12}") {
        let line = format!("m{{l=\"{}\"}} 1", label(&name));
        prop_assert!(!line.contains('\n'), "one line");
        let (got, rest) = unescape(line.strip_prefix("m{l=\"").unwrap()).unwrap();
        prop_assert_eq!((got.as_str(), rest), (name.as_str(), "} 1"));
    }
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_commit_leaves_no_hole_in_the_node_s_log_of_positions() {
    // Why: the node numbers its own commits. A commit refused after its number was taken
    // left a sequence nobody wrote: every live feed of that log then held each later
    // commit for ever, waiting for it, and repair fetched the log again at every pass.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(alone(d.path())).await.unwrap();
    assert!(
        append(&node, Ident::Client, batch("acme/1", 0))
            .await
            .is_success()
    );
    let c = || cursor_of("acme/1", "w", 1, 1);
    let huge: WireCursor = (0..40_000).map(|i| ("w".repeat(250), i, 1)).collect();
    assert!(
        commit(&node, Ident::Client, "g", &"s".repeat(2_000), c())
            .await
            .is_err()
    );
    assert!(
        commit(&node, Ident::Client, "g", "acme/1", huge)
            .await
            .is_err()
    );
    commit(&node, Ident::Client, "g", "acme/1", c())
        .await
        .unwrap();
    commit(&node, Ident::Client, "h", "acme/1", c())
        .await
        .unwrap();
    let f = node.store.frontier(&node.pos_log);
    assert_eq!(
        (f.contiguous, f.high),
        (2, 2),
        "two commits, numbered 0 and 1"
    );
}

fn config(dir: &std::path::Path, peer_token: Option<&str>) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "admin".into());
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
async fn a_scoped_token_that_is_another_token_is_refused_at_the_open() {
    // Why: a tenant's token equal to the unscoped or the peers' token would be read as
    // that one, or the other way round: not confined, or not working.
    let d = tempfile::tempdir().unwrap();
    for (dup, why) in [
        ("admin", "twice"),
        ("peers", "twice"),
        ("acme", "twice"),
        ("", "empty"),
    ] {
        let mut c = config(d.path(), Some("peers"));
        c.tokens.push(token(dup, &["x/"], true, true));
        let e = Node::open(c).await.err().unwrap().to_string();
        assert!(e.contains(why), "{dup:?}: {e}");
    }
    Node::open(config(d.path(), Some("peers"))).await.unwrap();
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_config_that_would_not_confine_a_token_is_refused_at_the_open() {
    // Why: a config is written by hand, and its mistakes must fail closed. Each of these
    // read as a working config and gave a token, or anyone, more than was meant.
    let d = tempfile::tempdir().unwrap();
    let base = || config(d.path(), Some("peers"));
    type Change = Box<dyn Fn(&mut NodeConfig)>;
    let cases: Vec<(&str, Change)> = vec![
        (
            "an empty peers' token: anyone is a peer",
            Box::new(|c| c.peer_token = Some(String::new())),
        ),
        (
            "the peers' token is the clients': no separation",
            Box::new(|c| c.peer_token = Some(c.token.clone())),
        ),
        (
            "scoped tokens and no peers' token: the unscoped one makes a peer",
            Box::new(|c| c.peer_token = None),
        ),
        (
            "an empty unscoped token",
            Box::new(|c| c.token = String::new()),
        ),
        (
            "an empty prefix: every stream",
            Box::new(|c| c.tokens[0].prefixes = vec![String::new()]),
        ),
        (
            "a prefix that reaches the usage ledgers: every tenant's meter",
            Box::new(|c| c.tokens[0].prefixes = vec!["_".into()]),
        ),
        (
            "a prefix under the usage ledgers",
            Box::new(|c| c.tokens[0].prefixes = vec!["_usage/acme/".into()]),
        ),
    ];
    for (why, change) in cases {
        let mut c = base();
        change(&mut c);
        assert!(Node::open(c).await.is_err(), "{why}");
    }
    // a field's name mistyped: not a token that reads and writes after all
    let typo = r#"{"token":"t","prefixes":["a/"],"writes":false}"#;
    assert!(serde_json::from_str::<TokenConfig>(typo).is_err());
    // without scoped tokens the one shared token is the peers' too, as before
    let mut c = base();
    (c.tokens, c.peer_token) = (vec![], None);
    Node::open(c).await.unwrap();
}
