@community @object_store
Feature: A Community node puts its streams in an object store as it takes them
  An operator gives a Community node an object store (`object_store` in its config). Within
  seconds of an acknowledgement, without an append ever waiting for the store, the node puts
  each stream's new batches there, a pack of many streams a pass, and records what each pack
  holds only once it reads it back. Killed, it goes on from what it recorded and what the
  store holds, putting nothing twice, as it does after a PUT the store tore or did not answer.
  A busy stream goes to packs of its own (`split_stream_bytes`), so its age limit removes them
  whole and leaves the other streams' as they were. Uploads keep to `upload_bytes_per_sec`, so
  a backlog does not slow appends. A delete and retention reach the store as marks, and
  the packs are rid of a deleted stream's bytes. A backup of the stopped node holds its disk,
  and says the store is not in it.

  A stream the operator tiers (`tier: true`) stays in the store past its age limit on the node,
  for good or as long as `remote_retention_ms` says: the node drops from its disk only what the
  store holds, and serves the rest from the store, byte for byte as it took it. A stream not
  tiered is mirrored: its retention on the node goes on whether the store answers or not.

  Scenario: Every acknowledged batch reaches the store's packs, byte for byte
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And a writer appends 200 batches of 1000 bytes to stream "other" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A node killed while it puts goes on when it restarts, with no batch missing or put twice
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 600 batches of 4000 bytes with 1 copy while node 0 is killed 3 times
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A PUT the store tears, and one whose answer it loses, are put again, and the packs hold every batch once
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store on the S3 stand-in every second
    When a writer appends 100 batches of 4000 bytes with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the writer appends 100 more batches
    And the S3 stand-in tears the next PUT of a pack
    And the writer appends 100 more batches
    And the S3 stand-in loses the answer to the next PUT of a pack
    And the writer appends 100 more batches
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A busy stream's batches go to packs of its own, so its age limit leaves the other streams' packs as they were, and they read whole
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments, where stream "busy" keeps 2 seconds
    And node 0 puts its streams in an object store every second
    And node 0 puts a stream with 2 KiB in a pass's pack in a pack of its own
    When a writer appends 20 batches of 1000 bytes to stream "quiet" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the object store is unreachable
    And a writer appends 20 batches of 1000 bytes to stream "calm" with 1 copy
    And a writer appends 200 batches of 4000 bytes to stream "busy" with 1 copy
    And the object store is back
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store holds stream "busy" in packs of its own, and the other streams' in packs they share
    When 3 seconds pass
    And the writer appends 50 more batches
    Then within 30 seconds the object store's packs hold a mark of where stream "busy" begins, and no chunk below it
    And the packs the other streams share are as they were
    And a cursor reads every batch of stream "quiet" from every node
    And a cursor reads every batch of stream "calm" from every node

  Scenario: With an upload limit, appends keep their latency while a backlog uploads, and the node says its uploads waited
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0's uploads keep to 16 KiB a second
    When the object store is unreachable
    And a writer appends 1500 batches of 4000 bytes with 1 copy
    And the object store is back
    And 8 producers append batches of 1000 bytes with 1 copies for 5 seconds, each trying node 0 first
    Then 99 of every 100 of their appends were acknowledged within 250 milliseconds
    And node 0's metrics say its uploads waited for their rate
    And within 60 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: A delete reaches the store as a mark, and the packs are rid of the deleted stream's bytes
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 50 batches of 1000 bytes to stream "gone" with 1 copy
    And a writer appends 50 batches of 1000 bytes to stream "kept" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When stream "gone" is deleted through node 0
    Then within 30 seconds every node's metrics say no delete is left to follow in the archive
    And within 10 seconds the object store's packs hold no chunk of stream "gone", and a mark of its delete
    And the object store's packs hold every acknowledged batch byte for byte, each once

  Scenario: Retention reaches the store as a mark, and the packs are rid of what it dropped
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments, where stream "aged" keeps 2 seconds
    And node 0 puts its streams in an object store every second
    When a writer appends 50 batches of 1000 bytes to stream "aged" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When 3 seconds pass
    And the writer appends 50 more batches
    Then within 30 seconds the object store's packs hold a mark of where stream "aged" begins, and no chunk below it

  Scenario: The operator backs up a stopped node that has an object store: the file holds its disk, and says the store is not in it
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When a writer appends 300 batches of 4000 bytes with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When node 0 is stopped
    Then the operator backing up node 0 to "node-0.backup" is told "the node's object_store is not in this backup"
    When node 0's data directory is wiped
    And the operator restores node 0 from "node-0.backup"
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches

  Scenario: A tiered stream read from the start after its age limit on the node is served whole from the store, and listed
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    And a list of the streams under "logs" through node 0 names "logs/app" or is refused

  # streampacks.feature's first two promises, of the PCPK packs store it replaced: a writer
  # goes on past the age limit while what is past it leaves the disk, through kills.
  Scenario: A tiered stream's writer goes on past the age limit while what is past it leaves the disk, through kills, and a cursor reads it all back
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 3 seconds pass
    And the writer appends 30 more batches
    And node 0 is killed and restarted
    Then within 30 seconds node 0 holds none of the first 60 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: A tiered stream reads whole across a compaction of its pack, the node killed, and the node replaced empty
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "other" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    When stream "other" is deleted through node 0
    Then within 30 seconds the object store's packs hold no chunk of stream "other", and a mark of its delete
    And a cursor reads every batch of stream "logs/app" from every node
    When node 0 is killed and restarted
    Then a cursor reads every batch of stream "logs/app" from every node
    When node 0 is stopped
    And node 0's data directory is wiped
    And node 0 is started
    Then a cursor reads every batch of stream "logs/app" from every node

  Scenario: With the store unreachable a tiered stream stays on the node, and a mirrored one goes by its age limit
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "plain" 2 seconds
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When the object store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "plain" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "plain" on its disk
    And node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When the object store is back
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: Restarted with the store unreachable, a node reads a tiered stream it holds from its disk
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When the object store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  Scenario: With the store unreachable a tiered stream's delete is refused, to be tried again, and a mirrored one's goes through
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it
    When a writer appends 30 batches of 1000 bytes to stream "plain" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    When the object store is unreachable
    Then a delete of stream "logs/app" through node 0 is refused, to be tried again
    And a cursor reads every batch of stream "logs/app" from every node
    When stream "plain" is deleted through node 0
    Then stream "plain" holds no batch on any node
    When the object store is back
    And stream "logs/app" is deleted through node 0
    Then stream "logs/app" holds no batch on any node
    And within 10 seconds the object store's packs hold no chunk of stream "logs/app", and a mark of its delete

  Scenario: A tiered stream kept in the store for a time loses its oldest batches there, and a read says where it begins
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps stream "logs/app" 2 seconds and tiers it, the store keeping it 6 seconds
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds node 0 holds none of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 4 seconds pass
    And the writer appends 30 more batches
    Then within 20 seconds a cursor from the start reads stream "logs/app" from node 0 beginning past its first batch, every batch from there on

  # The PCPK packs store is gone (the design notes, O3): a config written for it is
  # refused by name, never started as one without it. The archive, merged into the object store
  # (U5), is read as it for one release (below), never beside it.
  Scenario: A node is refused at its start with the packs store of a release before, with its archive beside its object store, with a tiered stream and no store, and with a store's retention for a stream not tiered
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When node 0's config names the packs store of a release before, in place of its object store
    Then node 0 refuses to start, saying "packs: the packs store is gone; name the store as object_store and the class tier: true"
    When node 0's config names the archive of a release before, beside its object store
    Then node 0 refuses to start, saying "archive and object_store both name the store"
    When node 0's config tiers stream "logs/app" with no object store
    Then node 0 refuses to start, saying "tier: that takes retention_ms and the node's object_store"
    When node 0's config keeps stream "logs/app" in the object store for a time, and does not tier it
    Then node 0 refuses to start, saying "remote_retention_ms takes tier"

  # A rolling upgrade restarts a node on the config the release before ran: its `archive` is read
  # as the object store it now is, for one release, and the node says to rename it.
  Scenario: A node reads the archive of a release before as its object store, and says to rename it
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    When node 0's config names the archive of a release before, in place of its object store
    And node 0 is started
    Then node 0's log says "archive: read as object_store; rename it, the next release refuses it"
    When a writer appends 50 batches of 1000 bytes to stream "kept" with 1 copy
    Then within 30 seconds node 0's metrics say the object store holds all it is to hold
    And the object store's packs hold every acknowledged batch byte for byte, each once
