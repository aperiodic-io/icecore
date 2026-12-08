use super::*;

/// Why: the many-streams benchmark's appends/s rose 1.13-1.18x at 1,000 streams on a shared disk
/// with a 4 ms commit delay, and no lower at 4 writers or on tmpfs, where the wait is
/// capped by the fsync before (`wal::model::the_wait_is_the_delay_capped_by_the_fsync_before_once_a_
/// group_held_commit_siblings`): a config that does not name it gets it. One that does gets what it names, in
/// the WAL's config.
#[test]
fn a_config_that_does_not_name_the_commit_delay_waits_up_to_4_ms_after_groups_of_4() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    let s = c.storage();
    assert_eq!((s.commit_delay_us, s.commit_siblings), (4000, 4));
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    (v["commit_delay_us"], v["commit_siblings"]) = (0.into(), 9.into());
    let s = serde_json::from_value::<NodeConfig>(v).unwrap().storage();
    assert_eq!((s.commit_delay_us, s.commit_siblings), (0, 9));
}
