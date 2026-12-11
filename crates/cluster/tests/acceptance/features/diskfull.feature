@storage @enterprise
Feature: A node whose disk fills up or fails an fsync stops, and comes back with everything
  A write or an fsync that fails is fatal (ack means durable): the log refuses every later
  write, and the node exits with status 70 so its supervisor restarts it. A full disk is such
  a failure. While the disk stays full the node does not stay up. Fenced at its log's roll,
  it does not start: its recovery seals the segment it was rolling, and that needs room.
  Fenced at a commit of its streams database (a failed write of it is as fatal), it has no
  roll to seal and may start, and its first write that needs room fences it again. What it
  acknowledges meanwhile went into space its segment already had, and is durable. The other
  nodes go on acknowledging. Once the
  disk has room, the node starts, recovers, and repair brings it what it missed. (The disks
  here are the shim of `lostwrites.c`: a write that would grow a file, and a new file, fail
  with ENOSPC while the disk is full; a write into a segment's preallocated space does not.)

  Scenario: A node whose disk fills up exits, does not stay up while full, and comes back whole
    Given a filesystem that can fill up
    And a 3-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 2 copies
    And node 2's disk fills up
    And the writer appends 300 more batches
    Then node 2 exits with status 70 within 30 seconds
    And node 2 does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room
    When the writer appends 20 more batches
    And node 2's disk has room again
    And node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # The fsync error of fsyncgate: the kernel may have dropped the pages, so a retry that
  # succeeds proves nothing. The node acknowledges nothing after it, exits, and recovers
  # from what is on disk.
  Scenario: A node whose fsync fails exits, does not start while it fails, and comes back whole
    Given a filesystem that can fail an fsync
    And a 3-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 2 copies
    And node 2's fsync fails
    And the writer appends 100 more batches
    Then node 2 exits with status 70 within 30 seconds
    And node 2 refuses to start, saying "Input/output error"
    When node 2's fsync works again
    And node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves

  # The node's streams database (streams.redb: its checkpoint, the owned streams' copies, the
  # placement) is on that disk too. redb latches a failed fsync, and every later commit and read
  # of the file fails: a node that went on would acknowledge writes it can never checkpoint. It
  # exits as for its log, and recovers from its log, which holds every write it acknowledged.
  Scenario: A node whose streams database's fsync fails exits, and starts again with every write
    Given a filesystem that can fail an fsync
    And a 3-node cluster with 1 MiB segments
    And node 2's config runs retention every 500 ms
    When a writer appends 20 batches of 4000 bytes with 3 copies
    And node 2's fsync of streams.redb fails
    Then node 2 exits with status 70 within 30 seconds
    When node 2's fsync works again
    And node 2 is started
    Then node 2 holds exactly the writer's acknowledged batches
    When the writer appends 20 more batches
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And the clients' history checks out against what every node serves
