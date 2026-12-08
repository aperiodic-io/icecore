use super::*;

/// Why: an election is two commits of a vote at least, each an fsync of the control
/// plane's log. A config that does not name the timing gets elections long enough for a
/// loaded disk (`consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`);
/// one that names it gets what it names; and one whose elections are not above its
/// heartbeat, or do not rise, cannot elect a leader that stays, and does not start.
#[tokio::test]
async fn the_control_plane_s_timing_is_the_config_s_and_a_bad_one_is_refused() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    assert_eq!(
        (c.control_heartbeat_ms, c.control_election_ms),
        (250, (1000, 2000))
    );
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["control_heartbeat_ms"] = 300.into();
    v["control_election_ms"] = serde_json::json!([1500, 3000]);
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!(
        (c.control_heartbeat_ms, c.control_election_ms),
        (300, (1500, 3000))
    );
    let d = tempfile::tempdir().unwrap();
    for (heartbeat, election) in [(300, (300, 600)), (300, (200, 400)), (100, (900, 900))] {
        let mut c = NodeConfig::single(0, "a", d.path().join("n"), "t".into());
        (c.control_heartbeat_ms, c.control_election_ms) = (heartbeat, election);
        let e = LocalNode::open(c).await.err().unwrap().to_string();
        assert!(
            e.contains("control_election_ms") && e.contains("control_heartbeat_ms"),
            "{heartbeat} {election:?}: {e}"
        );
        assert!(
            !d.path().join("n").exists(),
            "a refused start wrote its directory"
        );
    }
}
