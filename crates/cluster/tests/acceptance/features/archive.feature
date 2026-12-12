@archive @enterprise
Feature: Each stream is archived off-site once, to its tenant's destination, and an empty cluster is restored from the archive
  An operator gives the nodes an object store at another site, and may give a tenant one
  of its own. One of a stream's nodes archives it there within seconds of an
  acknowledgement, without an append ever waiting for the store, and another takes over
  when that node is gone: the store holds each batch once, not once a node, and a
  tenant's batches only where its record says. The nodes say in their metrics how far
  behind they are, by destination. After the cluster is lost, the operator restores an
  empty one from the store alone, all of it or one tenant: every archived batch under its
  identity, the tenants and their keys, and nothing of a deleted stream. An archive with
  an object missing or damaged is refused, not restored short.

  Scenario: Everything acknowledged reaches the archive once, through a node killed and a store that is away
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 300 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    When a writer appends 300 batches of 4000 bytes with 2 copies while node 1 is killed 3 times
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And a writer appends 200 batches of 4000 bytes to stream "plain/1" with 3 copies
    Then within 15 seconds every node's metrics count failed passes of the archive, and how far it is behind
    And a cursor reads every batch of stream "plain/1" from every node
    When node 2 is killed and restarted
    And the archive's store is back
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And every acknowledged batch is held by all 3 nodes

  Scenario: The node that archives a stream is killed, and another takes over within the bound
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is killed
    And the writer appends 200 more batches
    Then within 20 seconds another node has taken over, and the archive holds every acknowledged batch

  Scenario: The node that archives a stream is killed as it archives new batches, its pack being put or just landed: another takes over, and the archive holds every acknowledged batch once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 1000 more batches, and the node that archives its stream is killed as it archives them
    Then within 30 seconds another node has taken over, and the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node

  Scenario: The node that archives a stream is frozen past the bound: another takes over, and the frozen one, run again, puts nothing twice
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is frozen
    And the writer appends 200 more batches
    Then within 40 seconds the archive holds every acknowledged batch
    When the frozen nodes run again
    And 5 seconds pass
    Then the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node

  Scenario: Two tenants with a destination each: each store holds its tenant's batches alone, one that is away holds up no other, and one tenant is restored alone, then all of them
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory and to the destinations "eu" and "us"
    When the operator archives tenant "acme" to destination "eu"
    And the operator archives tenant "beta" to destination "us"
    And the operator creates tenant "acme" and issues it key "k1"
    And the operator creates tenant "beta" and issues it key "k2"
    Then the operator is refused when it archives tenant "beta" to destination "nowhere", which no node's config names
    And key "k1" appends 20 batches to stream "acme/session-1" and reads them from every node
    And key "k2" appends 20 batches to stream "beta/session-1" and reads them from every node
    And within 30 seconds every node's metrics say destination "eu" holds all it is to archive
    And within 30 seconds every node's metrics say destination "us" holds all it is to archive
    And destination "eu" holds the batches of tenant "acme" and of no other, once
    And destination "us" holds the batches of tenant "beta" and of no other, once
    When destination "us" is unreachable
    Then key "k1" appends 20 batches to stream "acme/session-2" and reads them from every node
    And key "k2" appends 20 batches to stream "beta/session-2" and reads them from every node
    And within 30 seconds every node's metrics say destination "eu" holds all it is to archive
    And within 15 seconds every node's metrics count failed passes of destination "us", and how far it is behind
    When destination "us" is back
    Then within 30 seconds every node's metrics say destination "us" holds all it is to archive
    When the cluster is lost, and tenant "acme" alone is restored into an empty one
    Then key "k1" reads 20 batches of stream "acme/session-1" from every node
    And key "k1" reads 20 batches of stream "acme/session-2" from every node
    And stream "beta/session-1" holds no batch on any node
    And key "k2" is refused by every node that is up within 15 seconds
    When the cluster is lost again, and all of it is restored into an empty one
    Then key "k1" reads 20 batches of stream "acme/session-2" from every node
    And key "k2" reads 20 batches of stream "beta/session-1" from every node
    And key "k2" reads 20 batches of stream "beta/session-2" from every node

  Scenario: A deleted tenant is not restored: not alone, not with the others, neither its keys nor its streams
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory and to the destinations "eu" and "us"
    When the operator archives tenant "acme" to destination "eu"
    And the operator creates tenant "acme" and issues it key "k1"
    And the operator creates tenant "beta" and issues it key "k2"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And key "k2" appends 5 batches to stream "beta/session-1" and reads them from every node
    And within 30 seconds every node's metrics say the archive holds all it is to archive
    When the operator deletes tenant "acme"
    Then key "k1" is refused by every node that is up within 15 seconds
    And within 15 seconds the archive holds that tenant "acme" is deleted
    When the cluster is lost, and tenant "acme" alone is restored into an empty one, where the nodes list no tenant
    Then key "k1" is refused by every node that is up within 15 seconds
    And stream "acme/session-1" holds no batch on any node
    When the cluster is lost again, and all of it is restored into an empty one, where the nodes list tenant "beta" alone
    Then key "k2" reads 5 batches of stream "beta/session-1" from every node
    And key "k1" is refused by every node that is up within 15 seconds
    And stream "acme/session-1" holds no batch on any node
    And the operator is refused another tenant "acme", as its id was a deleted tenant's

  Scenario: A tenant's part in the archive gives that tenant alone: one that also holds another tenant is refused
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    When the operator creates tenant "acme" and issues it key "k1"
    And the part of tenant "acme" in the archive is replaced by one that also holds tenant "mallory" with a key
    Then a restore of the tenants is refused, naming the part of tenant "acme"

  Scenario: A restore of the tenants from another store does not bring back a tenant the archive says is deleted
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator creates tenant "beta" and issues it key "k2"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When the operator keeps a copy of the archive
    And the operator deletes tenant "acme"
    Then within 15 seconds the archive holds that tenant "acme" is deleted
    When the cluster is lost, and all of it is restored into an empty one, its tenants from the copy, where the nodes list tenant "beta" alone
    Then key "k1" is refused by every node that is up within 15 seconds
    And stream "acme/session-1" holds no batch on any node

  Scenario: An empty cluster restored from the archive serves every acknowledged batch, a stream of no tenant's among them, its tenants' keys, and no deleted stream or revoked key, though the lost nodes were started again on empty disks first
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And key "k1" appends 5 batches to stream "acme/gone" and reads them from every node
    When stream "acme/gone" is deleted through node 0
    And the operator issues tenant "acme" key "k2"
    And the operator revokes key "k2" of tenant "acme"
    Then key "k2" is refused by every node that is up within 15 seconds
    When a writer appends 20 batches of 4000 bytes to stream "app/events" with 2 copies
    And a writer appends 2000 batches of 4000 bytes with 2 copies while node 1 is killed 3 times
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When every node's disk is lost, and the nodes are started again on their old config for 8 seconds
    And the cluster is lost, and an empty one of the same nodes is restored from the archive
    Then the restore took less than 120 seconds
    And every acknowledged batch is held by all 3 nodes
    And every acknowledged batch is readable from node 0
    And a producer's retry of a batch it was acknowledged before the loss stores nothing, and other bytes under its identity are refused
    And stream "acme/gone" holds no batch on any node
    And a cursor reads every batch of stream "app/events" from every node
    And key "k1" reads 5 batches of stream "acme/session-1" from every node
    And key "k1" appends 5 batches to stream "acme/session-2" and reads them from every node
    And key "k1" is refused stream "other/session-1" on every node
    And key "k2" is refused by every node that is up within 15 seconds
    And within 30 seconds every node's metrics say the archive holds all it is to archive

  Scenario Outline: A restore refuses an archive with a chunk <how>, and says which sequences it cannot read
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 50 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 50 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When a chunk in the archive is <how>
    Then a restore of an empty node fails and names the sequences it cannot read, and restores the rest only when told to go on

    Examples:
      | how     |
      | damaged |
      | missing |

  Scenario: What retention drops while the store is away is counted, and no append waits for the store
    Given a 3-node cluster with 1 MiB segments and 4 MiB retention, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And the writer appends 3000 more batches
    And retention has run on every node
    And the archive's store is back
    Then within 60 seconds every node's metrics say the archive holds all it is to archive
    And the nodes' metrics count sequences the archive never held
    And the newest 100 batches are readable from node 0

  # Packs: a pass puts one object a scope of every log's new chunk, and the marks of what it
  # decided (icecore-models archive_pack, results/archive-packing.md).
  Scenario: A packed archive holds a pass's chunks of many streams in few objects, and an empty cluster restored from it serves every acknowledged batch, though a node was killed
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    When 60 writers each append 10 batches of 1000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And the archive holds the writers' chunks in packs, fewer than the writers, and no object of a writer log's own
    When node 1 is killed and restarted
    And 60 writers each append 10 batches of 1000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the cluster is lost, and all of it is restored into an empty one, where the nodes list no tenant
    Then every acknowledged batch is held by all 3 nodes

  Scenario: A stream deleted from a packed archive is not restored, and the others are
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, archived every second to a directory
    When a writer appends 20 batches of 4000 bytes to stream "app/events" with 2 copies
    And a writer appends 20 batches of 4000 bytes to stream "app/gone" with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When stream "app/gone" is deleted through node 0
    Then within 15 seconds stream "app/gone" holds no batch on any node
    And within 30 seconds every node's metrics say no delete is left to follow in the archive
    When the cluster is lost, and all of it is restored into an empty one, where the nodes list no tenant
    Then stream "app/gone" holds no batch on any node
    And a cursor reads every batch of stream "app/events" from every node

  @object_store
  Scenario: A tiered stream leaves every node's disk past its age limit, and every node reads it whole from the store, the one that does not put it too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 2 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 3 copies
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  @object_store
  Scenario: The node that puts a tiered stream is killed: another takes over, goes on putting it, and every node still reads it whole
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 2 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 2 copies
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    When the node that archives the writer's stream is killed
    And the writer appends 30 more batches
    Then within 30 seconds no node that is up holds any of the first 60 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: A node restarted behind its peers takes what they put, and puts no pack of its own
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 2 copies
    Then within 30 seconds the archive holds every acknowledged batch
    When node 2 is stopped
    And the writer appends 50 more batches
    Then within 30 seconds the archive holds every acknowledged batch
    When node 0 is stopped
    And node 1 is stopped
    And node 2 is started
    Then within 30 seconds node 2 has looked at what the archive holds and archives its streams, having put no pack
