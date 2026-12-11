@dedup
Feature: Key-based dedup is the operator's choice
  A node drops an event whose dedup key it saw within `dedup_window_ms`, from any writer, and
  rebuilds that window from its log when it restarts. A config without `dedup_window_ms` (as
  `icecore-node init` writes it) leaves dedup off: every event is stored, the node holds no ids,
  and a restart rebuilds no window. An operator who wants dedup sets the window.

  @community
  Scenario: Without a dedup window, a keyed duplicate is stored twice, and a restart rebuilds no window
    Given a 1-node cluster with 4 MiB segments
    When the nodes log how far their recovery is every 1 ms
    And writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 2 events on node 0
    When node 0 is killed and restarted
    Then node 0's last start rebuilt no dedup window

  @community
  Scenario: With a dedup window set, a keyed duplicate is dropped, across a restart too
    Given a 1-node cluster with 4 MiB segments
    When the nodes log how far their recovery is every 1 ms
    And the operator sets "dedup_window_ms" to 300000 in node 0's config
    And node 0 is killed and restarted
    And writers "a" and "b" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 1 event on node 0
    When node 0 is killed and restarted
    Then node 0's last start rebuilt a dedup window
    When writers "c" and "d" each append an event with dedup key "t1" to stream "raw"
    Then stream "raw" holds 1 event on node 0

  # an earlier change (crates/models/src/dedup_read.rs): dedup at the write path is each node's, and best
  # effort. A producer whose append timed out at the stream's first node (here frozen) sends it to
  # the next, which may not hold the other writer's copy yet (it was away): the log holds the id
  # twice. The SDK's consumers deliver it once, whichever nodes they read, and one restarted
  # mid-window from its cursor too. The off-site archive holds it once: a restore gives it back
  # once.
  @enterprise @archive
  Scenario: Two writers of one dedup key stored twice by a failover: each consumer delivers it once, one restarted mid-window too, and the archive holds it once
    Given a 3-node cluster with 4 MiB segments, archived every second to a directory
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And the second node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the second node of stream "raw" is started
    And the first node of stream "raw" is frozen
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And the frozen nodes run again
    And repair has run on every node
    Then stream "raw" holds 2 events on node 0
    And two consumers of stream "raw" each deliver 1 event
    And a consumer of stream "raw" restarted after its first event delivers 1 event in all
    And within 30 seconds every node's metrics say the archive holds all it is to archive
    And the nodes' metrics count 1 copy of a dedup id the archive skipped
    When the cluster is lost, and its streams are restored into an empty one from the archive
    Then stream "raw" holds 1 event on node 0

  # an earlier change's review: a consumer's dedup window goes by when the nodes took each batch, not its own
  # clock. One restarted from a cursor that lags by more than the window reads back the window
  # before its cursor in the nodes' time, and skips the later copy.
  @enterprise
  Scenario: A consumer restarted long after its first event still delivers a dedup id stored twice once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And the second node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the second node of stream "raw" is started
    And the first node of stream "raw" is frozen
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And the frozen nodes run again
    And repair has run on every node
    Then stream "raw" holds 2 events on node 0
    And a consumer of stream "raw" restarted 17 seconds after its first event delivers 1 event in all

  # an earlier change's review: a batch's time is when it was accepted, carried with it to every node. A node
  # down while both copies were written takes them by repair, later than the window: it logs
  # each with when it was accepted, not when it took it. A consumer that moves to it skips the
  # other copy.
  @enterprise
  Scenario: A consumer that moves to a node that repaired both copies late still delivers a dedup id stored twice once
    Given a 3-node cluster with 4 MiB segments, where stream "raw" has 3 copies
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And the third node of stream "raw" is stopped
    And the second node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the second node of stream "raw" is started
    And the first node of stream "raw" is frozen
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And the frozen nodes run again
    And 17 seconds pass
    Then a consumer of stream "raw" that delivered its first event, then reads on from its third node alone once it is started and repaired, delivers 1 event in all, and skips 1

  # And on one node: node 2 takes the first copy as it is written and the second by repair,
  # long after. By when each was accepted they are a second apart: a consumer that
  # reads that node alone skips the second.
  @enterprise
  Scenario: A consumer reading a node that took one copy as written and the other by repair long after delivers a dedup id stored twice once
    Given a 3-node cluster with 4 MiB segments, where stream "raw" has 3 copies
    When the operator sets "dedup_window_ms" to 15000 in node 0's config
    And the operator sets "dedup_window_ms" to 15000 in node 1's config
    And the operator sets "dedup_window_ms" to 15000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And node 1 is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through node 0
    And stream "raw" comes to hold 1 event on node 2
    And node 2 is stopped
    And node 0 is frozen
    And node 1 is started
    And writer "b" appends an event with dedup key "t1" to stream "raw" through node 1
    And 17 seconds pass
    And the frozen nodes run again
    And node 2 is started
    And repair has run on every node
    Then a consumer of stream "raw" reading node 2 alone delivers 1 event, and skips 1

  # And an id sent again after the window is new to the write path: a consumer that reads both
  # at once, as one catching up does, delivers both.
  @community
  Scenario: An event sent again after the dedup window is delivered again, to a consumer that reads both at once
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 2000 in node 0's config
    And node 0 is killed and restarted
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And 3 seconds pass
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its first node
    Then stream "raw" holds 2 events on node 0
    And two consumers of stream "raw" each deliver 2 events

  # A burst (a market's open) past `dedup_max_entries` on one stream drops the oldest quarter of
  # the seconds of ids it holds, at the next batch: its window shortens instead of memory
  # growing, and a resend from before the cut is new to the write path. The node counts the ids
  # its cap took and says which stream's window shortened, as it does for the cross-stream cap.
  # (Before: the cut stepped from the window's start, 300 s back, through seconds that held no
  # id, about 20 batches before it dropped any, and the stream kept all 4,000; and it counted
  # none.)
  @community
  Scenario: A burst past a stream's dedup cap shortens its window at once, and the node counts and logs it
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_max_entries" to 1000 in node 0's config
    And node 0 is killed and restarted
    And stream "md" gets 4 batches of 1000 events with dedup ids of their own, a second apart
    Then node 0's metrics count at most 2000 dedup ids
    And node 0's metrics say the cap dropped dedup ids of a stream's window
    And node 0's log says "dedup: md past dedup_max_entries"

  # Batch identity, not dedup: an append that cannot reach its second copy has an unknown
  # outcome, and the producer sends the same bytes again once the peer is back. A byte-identical
  # retry is a duplicate: each node holds each event once. (Kept from the A/B standby's scenario
  # of its fill, with a plain producer.)
  @enterprise
  Scenario: A producer's batch of unknown outcome, sent again once its peer is back, is stored once on each node
    Given a 2-node cluster with 4 MiB segments
    When node 1 is stopped
    And a producer sends events 0 to 2 of stream "ab", and its sync fails with the outcome unknown
    And node 1 is started
    And the producer syncs
    Then stream "ab" holds events 0 to 2 once each on node 0
    And stream "ab" holds events 0 to 2 once each on node 1

  # A/B collectors were removed in peer protocol 4: a standby collector of a release before it
  # sends its events as their dedup hashes alone (frame kind 15), which the node refuses by name.
  @community
  Scenario: A hash-only append from an old standby collector is refused with an error that says why
    Given a 1-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And node 0 is killed and restarted
    And an old standby collector sends node 0 the hashes of events 0 to 5 of stream "ab"
    Then the node refuses it as a hash-only append that was removed
    And the old standby collector's next append of stream "ab" is stored on node 0

  # an earlier change (crates/models/src/seed.rs): each node hashes dedup ids by a secret of its own, drawn
  # at its start and never sent or stored, so no producer can craft two ids of one digest. A
  # replica records a batch's ids by its own hashes of its keys, and a restarted node rebuilds its
  # window from its log by its new secret: a retry within the window is dropped through a
  # failover to a node of another secret, and through a restart of every node (each with a new
  # one).
  @enterprise
  Scenario: Dedup ids hashed by each node's own secret are met through a failover and a restart of every node
    Given a 3-node cluster with 1 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the first node of stream "raw" is stopped
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And the first node of stream "raw" is started
    Then stream "raw" holds 1 event on its second node
    When node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And writer "c" appends an event with dedup key "t1" to stream "raw" through its first node
    Then stream "raw" holds 1 event on its first node

  # Rule `known` (crates/models/src/dedup_read.rs; the Jepsen suite's `dedup` under a pause of
  # every node): a consumer that no node told its stream's window yet waits for one. Before, it
  # read without the window when no node answered where the stream is, and delivered both copies.
  @enterprise
  Scenario: A consumer opened while every node is frozen delivers a dedup id stored twice once
    Given a 3-node cluster with 4 MiB segments
    When the operator sets "dedup_window_ms" to 300000 in node 0's config
    And the operator sets "dedup_window_ms" to 300000 in node 1's config
    And the operator sets "dedup_window_ms" to 300000 in node 2's config
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    And the second node of stream "raw" is stopped
    And writer "a" appends an event with dedup key "t1" to stream "raw" through its first node
    And the second node of stream "raw" is started
    And the first node of stream "raw" is frozen
    And writer "b" appends an event with dedup key "t1" to stream "raw" through its second node
    And the frozen nodes run again
    And repair has run on every node
    Then stream "raw" holds 2 events on node 0
    And a consumer of stream "raw" opened while every node is frozen, the nodes running again once it asked each of them, delivers 1 event
