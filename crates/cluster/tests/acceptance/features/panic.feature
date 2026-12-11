@panic @enterprise
Feature: A node whose core thread panics stops and comes back whole; a request that panics fails alone
  A panic on the WAL's thread, which commits the log, would leave a node that answers reads and
  refuses every write. The node aborts instead, its supervisor restarts it, and its start
  recovers the log; repair brings it what it missed. A panic in a request's task fails that
  request, and the node goes on serving. (The panics are the node's test faults, set in its
  environment: `ICECORE_PANIC_AT`.)

  Scenario: A node whose WAL thread panics aborts, and comes back whole on restart
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 2 copies
    And node 2 is restarted to panic on its WAL thread at its next write
    And the writer appends 20 more batches
    Then node 2 aborts within 30 seconds
    When node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes

  Scenario: A read that panics fails alone, and the node goes on serving
    Given a 3-node cluster with 1 MiB segments
    When node 0 is restarted to panic in a read of stream "boom"
    And a writer appends 20 batches of 4000 bytes to stream "session-1" with 3 copies
    Then a read of stream "boom" from node 0 fails, and node 0 still runs
    And node 0 holds exactly the writer's 20 batches
