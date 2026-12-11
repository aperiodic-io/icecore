@lostwrites
Feature: Nothing acknowledged is lost when machines lose power
  Killing a node's process loses nothing it wrote: the kernel still holds it. A machine that
  loses power loses every write its disk was not told to keep. These nodes run on a
  filesystem that does the same at each power cut (`lostwrites.c`: the bytes under every
  write that no fsync or fdatasync covered come back, and so do directory entries whose
  directory was not synced). Repair is off unless a step runs it, so that a copy a node lost
  is not quietly brought back by a peer.

  @community
  Scenario: Such a filesystem keeps what a process synced and loses the rest
    Given a filesystem that loses unsynced writes
    When a process writes, renames and removes files, syncing some, and the power is cut
    Then what it synced is there and nothing else of what it did

  @community
  Scenario: A node that loses power under load keeps every batch it acknowledged
    Given a filesystem that loses unsynced writes
    And a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 1 copy while node 0 loses power 5 times
    Then unsynced writes were lost
    And every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches
    
  @community
  Scenario: A node whose disk kept a part of its unsynced writes recovers, and keeps every batch it acknowledged
    Given a filesystem that loses unsynced writes, and keeps a part of them
    And a 1-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 1 copy while node 0 loses power 5 times
    Then unsynced writes were lost
    And every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches
    
  # The commit delay (`commit_delay_us`, 4 ms by default, and `commit_siblings`; PostgreSQL's
  # `commit_delay`): once a group commit held `commit_siblings` batches, the next waits for as
  # many to join it before its fsync, no longer than the fsync before took (this filesystem's
  # take 2 ms). Every ack still follows its group's fsync.
  @community
  Scenario: Writers at once wait for each other under the commit delay, and a power cut loses none of their batches
    Given a filesystem that loses unsynced writes
    And a 1-node cluster with 64 MiB segments
    When 64 writers each append 20 batches of 100 bytes with 1 copy
    Then node 0's metrics count waits of the commit delay
    When every node loses power and is started again
    Then every acknowledged batch is readable from node 0
    When the operator sets "commit_delay_us" to 0 in node 0's config
    And node 0 is killed and restarted
    And 64 writers each append 20 batches of 100 bytes with 1 copy
    Then node 0's metrics count no wait of the commit delay

  @enterprise
  Scenario: A cluster that loses power all at once keeps every acknowledged batch on the nodes that acknowledged it
    Given a filesystem that loses unsynced writes
    And a 3-node cluster with 1 MiB segments
    When a writer appends 300 batches or more of 4000 bytes with 2 copies while every node loses power 3 times
    And every node loses power and is started again
    Then unsynced writes were lost
    And every acknowledged batch is held by at least 2 nodes
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # Write caching (`flush_delay_ms`): a batch is acknowledged once written on its copies'
  # nodes, and its durability rests on those replicas until the deferred fsync. One node's
  # power cut therefore loses acknowledged batches on that node, and no batch from the cluster.
  @enterprise
  Scenario: With write caching, what a node acknowledged and lost in a power cut is still on its peers
    Given a filesystem that loses unsynced writes
    And nodes that acknowledge a write up to 200 ms before its fsync
    And a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 3 copies while node 1 loses power 5 times
    Then unsynced writes were lost
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # Power fails for more than one machine at once (a rack, a shared feed). A batch is
  # acknowledged only once written on all of its copies' nodes, so while one of them keeps
  # power, what the others lost is still there for repair to bring back.
  @enterprise
  Scenario: With write caching, two nodes that lose power at the same moment lose nothing the third still holds
    Given a filesystem that loses unsynced writes
    And nodes that acknowledge a write up to 200 ms before its fsync
    And a 3-node cluster with 1 MiB segments
    When a writer appends 600 batches or more of 4000 bytes with 3 copies while nodes 1 and 2 lose power 5 times
    Then unsynced writes were lost
    When repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # The trade write caching makes, seen: with one copy there is no replica for durability
  # to rest on, and a power cut takes back batches the node acknowledged. (This is also what
  # shows the filesystem above loses what a node did not sync.) Enterprise: a Community node
  # refuses write caching (features/community.feature).
  @enterprise
  Scenario: With write caching and one copy, a power cut loses batches the node acknowledged
    Given a filesystem that loses unsynced writes
    And nodes that acknowledge a write up to 2000 ms before its fsync
    And a 1-node cluster with 1 MiB segments
    When a writer appends 200 batches of 4000 bytes with 1 copy
    And every node loses power and is started again
    Then node 0 no longer holds every acknowledged batch
