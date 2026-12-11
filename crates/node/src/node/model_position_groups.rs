//! A tenant's reader groups held to its class's `position_groups_max` (docs/MEMORY.md finding 11),
//! against a reference that takes the same steps: the tenant's groups, a set.

use super::*;
use icecore_wire::control::Class;
use proptest::prelude::*;
use std::collections::BTreeSet;

const QUOTA: u64 = 2;

fn key() -> Ident {
    Ident::Key(Presented {
        tenant: ([0; 32], 0),
        key: ([0; 32], 0),
        digest: [0; 32],
    })
}

/// A node whose keys are tenant "acme"'s, of a class of `QUOTA` reader groups.
async fn open(d: &std::path::Path) -> (Arc<Node>, Arc<fake_ext::Fake>) {
    let c = NodeConfig::single(0, "a", d.into(), "tok".into());
    let node = Node::open(c).await.unwrap();
    let scope = Scope {
        prefix: "acme/".into(),
        read: true,
        write: true,
        class: Class {
            position_groups_max: Some(QUOTA),
            ..Default::default()
        },
    };
    // a writer in each stream, which a tenant's position names (`names_its_writers`)
    for s in ["acme/s", "acme/s0", "acme/s1", "acme/s2"] {
        let log = LogId {
            stream: s.into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert!(
            node.append(1, Batch::encode(&log, 0, &[(1, b"x")]).unwrap())
                .await
                .is_success()
        );
    }
    let x = fake_ext::Fake {
        scope: Some(scope),
        ..Default::default()
    }
    .attach(&node);
    // (the commits land in this node's positions, as a cluster's do)
    x.stores_on.lock().replace(Arc::downgrade(&node));
    (node, x)
}

async fn commit(node: &Arc<Node>, ident: Ident, group: &str, stream: &str) -> Result<ControlResp> {
    let c = Control::Commit {
        group: group.into(),
        stream: stream.into(),
        cursor: vec![("w".into(), 1, 1)],
        generation: 0,
    };
    node.control(c, ident).await
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Why: a token that may only read can commit a position under any group name, and each
    /// is kept for good in a stream without an age limit (finding 11). A tenant's key commits
    /// under at most its class's `position_groups_max` groups across its streams; past it a new
    /// group is refused, saying so, while its groups commit on (another stream of the tenant's
    /// included) and the cluster's own token is not held to it.
    #[test]
    fn a_tenant_commits_under_its_quota_of_groups_and_its_groups_commit_on(
        ops in prop::collection::vec((0u8..4, 0u8..3, any::<bool>()), 1..14),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let d = tempfile::tempdir().unwrap();
            let (node, _x) = open(d.path()).await;
            let mut groups = BTreeSet::new();
            for (g, s, as_key) in ops {
                let (group, stream) = (format!("g{g}"), format!("acme/s{s}"));
                if !as_key {
                    // the cluster's token: not a tenant's, not counted against it
                    prop_assert!(commit(&node, Ident::Client, &group, &stream).await.is_ok());
                    groups.insert(group);
                    continue;
                }
                let r = commit(&node, key(), &group, &stream).await;
                if !groups.contains(&group) && groups.len() as u64 >= QUOTA {
                    let e = r.err().map(|e| format!("{e:#}")).unwrap_or_default();
                    prop_assert!(e.contains("reader groups"), "{} at {:?}: {}", group, groups, e);
                } else {
                    prop_assert!(r.is_ok(), "{} at {:?}: {:?}", group, groups, r.err());
                    groups.insert(group);
                }
            }
            Ok(())
        })?;
    }
}

/// Why: the count is of what the node holds when a commit asks, before the commit is applied:
/// commits of new groups in flight together may pass it together. The quota is passed by at
/// most as many as are in flight at once (the bound the spec states), and is never passed by a
/// commit that asks after they land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_in_flight_together_pass_the_quota_by_at_most_their_number() {
    let d = tempfile::tempdir().unwrap();
    let (node, _x) = open(d.path()).await;
    assert!(commit(&node, key(), "g0", "acme/s").await.is_ok());
    let at_once = 6;
    let tasks: Vec<_> = (1..=at_once)
        .map(|i| {
            let node = node.clone();
            tokio::spawn(async move {
                commit(&node, key(), &format!("g{i}"), "acme/s")
                    .await
                    .is_ok()
            })
        })
        .collect();
    let mut taken = 1;
    for t in tasks {
        taken += t.await.unwrap() as u64;
    }
    assert!(taken >= QUOTA, "the quota was not reached: {taken}");
    assert!(taken <= QUOTA - 1 + at_once, "past the bound: {taken}");
    // once they land, no new group is taken
    let after = commit(&node, key(), "g99", "acme/s").await;
    assert!(
        after.is_err(),
        "a group past the quota after the in-flight ones"
    );
}
