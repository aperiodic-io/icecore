@storage @enterprise
Feature: A node refuses new writes before its disk fills, and takes them again once there is room
  The write gate (docs/ARCHITECTURE.md, "The write gate"): while the data directory's volume has
  less free than `disk_reserve_bytes` (two segments unless the config says), the node refuses
  clients' appends with the answer a client retries, before anything of them is stored, rather
  than write until the disk is full, which is fatal (diskfull.feature). Retention and deletes
  still run, and free the room that reopens it: here a delete, whose rewrite copies forward what
  the other streams keep in the segments it drops. (The disk here is the shim of `lostwrites.c`
  with a size: the volume is that many bytes, of which the data directory holds what its files
  take, and a write that would grow a file past it fails with ENOSPC.)

  Scenario: Writes are refused near a full disk, taken again once a delete frees room, and nothing acknowledged is lost
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    And node 0's disk holds 16 MiB, and it follows deletes within 2 seconds
    When a writer appends 100 batches of 60000 bytes to stream "scratch" with 1 copy
    And a writer appends 10 batches of 4000 bytes with 1 copy
    And a writer appends batches of 60000 bytes to stream "scratch" until node 0 refuses one, within 1000 batches
    Then node 0's metrics say its write gate is closed for its disk, and it is not fenced
    When stream "scratch" is deleted through node 0
    Then within 40 seconds node 0 takes a new writer's appends to stream "after", and its write gate is open
    When every node loses power and is started again
    Then every acknowledged batch of stream "s" is readable from node 0
    And every acknowledged batch of stream "after" is readable from node 0
    And the clients' history checks out against what every node serves

  Scenario: A volume that says no size leaves the write gate open for its disk, and the node says so
    A filesystem with no statfs (some FUSE ones) reports a volume of 0 bytes. Taken as a full
    disk it closed the gate for good, and the node took no append again (found by the Jepsen
    suite on LazyFS): a volume of no size is not known, the disk's half of the gate stays open,
    and the node says so in its metrics.
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    And node 0's volume reports no size
    When a writer appends 10 batches of 4000 bytes with 1 copy
    Then node 0's metrics say its write gate does not know its disk, and the gate is open
