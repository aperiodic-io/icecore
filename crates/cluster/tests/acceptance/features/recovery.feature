@recovery @community
Feature: A node says how far its recovery is, and a kill while it recovers costs the next start nothing
  A node that starts opens its log's segments, replays the log's index past its checkpoint,
  and rebuilds its compacted streams and its dedup window before it serves. On a large log
  that takes a while (docs/ARCHITECTURE.md, "Recovery"). Meanwhile its log says which phase it
  is in, how far, and how fast; its metrics port answers, so a liveness probe can tell a node
  that recovers from one that is dead and a readiness probe keeps traffic from it; and a node
  killed at any point of a start finds its checkpoint again at the next.

  Scenario: A node's log says how far each phase of its recovery is
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And the nodes log how far their recovery is every 1 ms
    And the operator sets "dedup_window_ms" to 300000 in node 0's config
    And node 0 is killed and restarted
    Then node 0's log says how far each phase of its recovery was
    And every acknowledged batch is readable from node 0

  Scenario: A node killed while it starts recovers from its checkpoint, not from the start of its log
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And retention has run on node 0
    And the nodes log how far their recovery is every 1000 ms
    And node 0 is killed 6 times while it starts
    And node 0 is started
    Then node 0's last start replayed the index of fewer than 3000 records
    And every acknowledged batch is readable from node 0

  Scenario: A recovering node answers its probes as alive and not yet serving, then as serving
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And node 0 is killed and started while its probes are watched
    Then node 0's probes said it was alive and recovering, then that it was serving
    And every acknowledged batch is readable from node 0
