@scrub
Feature: An operator's scrub finds what a node's disk damaged and restores it from a peer
  A disk can flip or lose bytes a node wrote long ago, in a segment nothing reads. A read of
  such a batch then fails on that node, and nothing else notices: repair only fetches what a
  node lacks. An operator scrubs a node when they want to know (`icecore-node scrub`): it
  rereads every batch the node holds, says how many do not read, and takes each one back from
  a peer that holds the bytes this node acknowledged. A batch no peer holds stays as it is,
  damaged and said to be. A node that restarts with a damaged batch of a sealed segment in its
  dedup window starts: the window's rebuild skips the record, warns and counts it, and the
  batch's reads still fail until a scrub restores it. (Not a batch of a compacted stream, such
  as the readers' positions: its replay still refuses the start.)

  @enterprise
  Scenario: A batch damaged on one node's disk is found by a scrub and restored from a peer
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And a record of node 1's oldest sealed segment is damaged
    Then a scrub of node 1 finds 1 damaged batch and restores 1
    And a scrub of node 1 finds no damaged batch
    And every acknowledged batch is readable from node 1
    # (the copy that did not read is still on disk, in the dedup window: the restore is
    # what a restart reads and keeps)
    When node 1 is stopped
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And node 1 is started
    Then every acknowledged batch is readable from node 1
    And a scrub of node 1 finds no damaged batch

  @enterprise
  Scenario: A node restarted with a damaged batch in its dedup window starts, and a scrub restores the batch
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And a record of node 1's oldest sealed segment is damaged
    And node 1 is stopped
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And node 1 is started
    Then node 1's metrics count 1 record its dedup rebuild could not read
    And node 1's log warns of the batch its dedup rebuild skipped
    And a read from node 1 fails for 1 acknowledged batch, and no other
    And a scrub of node 1 finds 1 damaged batch and restores 1
    And every acknowledged batch is readable from node 1

  @community
  Scenario: A scrub of a node alone says what is damaged, and that no peer holds it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 1 copy
    And a record of node 0's oldest sealed segment is damaged
    Then a scrub of node 0 finds 1 damaged batch and restores none
    And a scrub of node 0 finds 1 damaged batch and restores none

  @enterprise
  Scenario: A scrub with every peer down says the peers were not asked, not that none holds the batch
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches of 4000 bytes with 3 copies
    And a record of node 1's oldest sealed segment is damaged
    And node 0 is stopped
    And node 2 is stopped
    Then a scrub of node 1 finds 1 damaged batch and restores none
    And a scrub of node 1 says it could not ask node 0 or node 2
