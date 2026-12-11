@object_store @enterprise
Feature: A tiered class's streams leave the nodes' disks past their age limit, and read back from the object store
  An operator gives the nodes an object store (`object_store`) and marks a class to stay there
  past its age limit on the nodes (`tier: true`). One node of each stream puts its batches in the
  store as it takes them; once a stream is past the class's age limit every node drops from its
  disk what the store holds, and any node reads it back from there, byte for byte. Nothing
  leaves a node before the store holds it, and a deleted stream leaves the store.
  (These were packs.feature's promises, of the PCPK packs store it replaced: the design notes, U6.)

  @agents
  Scenario: A session past its age limit leaves every node's disk, and every node reads it back from the store
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte

  @agents
  Scenario: A node killed while a session leaves the disks loses nothing, and every node reads it from the store, one replaced by an empty one too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    And node 2 is stopped
    And 5 seconds pass
    And node 1 is killed and restarted
    And node 2 is started
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When node 0 is replaced by an empty one
    Then every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte

  @agents
  Scenario: With the store unreachable nothing is dropped, other streams go on, and the session leaves the disks once it is back
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the archive's store is unreachable
    And the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    And 6 seconds pass
    Then stream "acme/session-1" is still on the nodes' disks
    And within 30 seconds every node's metrics count failed passes of the archive, and how far it is behind
    When a writer appends 20 batches of 1000 bytes to stream "other/1" with 3 copies
    Then a cursor reads every batch of stream "other/1" from every node
    When the archive's store is back
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte

  @agents
  Scenario: With the store unreachable a session is not deleted, and is once the store is back
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the archive's store is unreachable
    And the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then a delete of stream "acme/session-1" through node 0 is refused, to be tried again
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When the archive's store is back
    And stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
    And within 30 seconds the object store's packs hold no chunk of stream "acme/session-1"

  @agents
  Scenario: A deleted session leaves the store and reads as deleted on every node, one that was down for the delete too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    When node 2 is stopped
    And stream "acme/session-1" is deleted through node 0
    Then within 30 seconds the object store's packs hold no chunk of stream "acme/session-1", and a mark of its delete
    When node 2 is started
    Then node 2 serves nothing of stream "acme/session-1" once it has the delete
    And stream "acme/session-1" holds no batch on any node

  Scenario: A plain stream's writer goes on past the age limit, and every node reads it all back, one replaced by an empty one too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 3 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 3 copies
    And 4 seconds pass
    And the writer appends 30 more batches
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When node 0 is replaced by an empty one
    And repair has run on every node
    Then within 30 seconds a cursor reads every batch of stream "logs/app" from every node

  @nightly @agents
  Scenario: Sessions go to an S3 store and back over the wire
    Given a 3-node cluster with 1 MiB segments, archived every second to the S3 stand-in
    And the nodes keep sessions under "acme/*" 4 seconds and tier them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then within 60 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
