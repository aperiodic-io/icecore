@community
Feature: A single node keeps the promises a cluster keeps
  Community Icecore is one node with one copy of each batch. What a cluster promises a client
  about its own reads, writes, deletes and restarts, one node promises as well, through its
  own kill and restart instead of a peer's. Each scenario here is a cluster scenario's
  promise on a node of its own, configured as an operator of one node writes it: no peers,
  no tokens, no control plane.

  Scenario: The Community binary keeps its edition in any build: its init writes one copy, and its node serves
    Given a 1-node cluster with 1 MiB segments
    Then the Community binary's init writes a config of 1 copy, and the node it configures answers a status request
    And the Community binary serves a config that does not say how many copies, and answers a status request

  @cursor
  Scenario: A reader reads on past more starts of a writer than a position names, across the node killed and restarted
    Given a 1-node cluster with 1 MiB segments
    When writer "crash-looping" of stream "churn" starts 2500 times, an event each start, while a reader of group "g" reads along
    And node 0 is killed and restarted
    And writer "crash-looping" of stream "churn" starts 1700 times, an event each start, while a reader of group "g" reads along
    Then no poll of the reader was refused, and it read each start's event once
    When the reader commits
    Then an event writer "crash-looping" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit

  # Replaces the 3-node scenario of tail.feature: the node a cursor is sent to refuses it alone.
  @tail @tail-cursor
  Scenario: A node takes no cursor of more writer logs than a reader has
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 1 copy
    Then a tail and a read of stream "acme/session-1" from a cursor of 4096 writer logs are taken by node 0
    And a tail and a read of stream "acme/session-1" from a cursor of 4097 writer logs are refused by node 0

  @delete
  Scenario: A deleted stream's name works again for a writer that starts after the delete, across a restart
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 1 copy
    And stream "session-1" is deleted through node 0
    Then stream "session-1" holds no batch on any node
    When a writer that starts after the delete appends 10 batches of 1000 bytes to stream "session-1" with 1 copies
    Then every node serves exactly the new writer's 10 batches of stream "session-1"
    When node 0 is killed and restarted
    Then every node serves exactly the new writer's 10 batches of stream "session-1"

  @delete
  Scenario: Only a delete request deletes: a client cannot write a node's delete records
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "session-1" with 1 copy
    Then a client's own delete record for stream "session-1" is refused by every node
    And a cursor reads every batch of stream "session-1" from every node
    When node 0 is killed and restarted
    Then a cursor reads every batch of stream "session-1" from every node

  @storage
  Scenario: A node whose disk fills up exits, does not stay up while full, and comes back whole
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's disk fills up
    And the writer appends up to 300 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room
    When node 0's disk has room again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  # Its spare segments' space reserved by `fallocate`, not zeros (`fallocate_spares`, false by
  # default, as in the scenario before): a full disk still fails the roll, not a group commit.
  @storage
  Scenario: A node that reserves its spare segments with fallocate exits when its disk fills up, and comes back whole
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    When the operator sets "fallocate_spares" in node 0's config
    And node 0 is killed and restarted
    And a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's disk fills up
    And the writer appends up to 300 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 does not stay up while its disk is full: it refuses to start, or exits with status 70 at its first write that needs room
    When node 0's disk has room again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  @storage
  Scenario: A node whose fsync fails exits, does not start while it fails, and comes back whole
    Given a filesystem that can fail an fsync
    And a 1-node cluster with 1 MiB segments
    When a writer appends 20 batches of 4000 bytes with 1 copy
    And node 0's fsync fails
    And the writer appends up to 100 more batches, while they are acknowledged
    Then node 0 exits with status 70 within 30 seconds
    And node 0 refuses to start, saying "Input/output error"
    When node 0's fsync works again
    And node 0 is started
    And the writer appends 20 more batches
    Then every acknowledged batch is held by all 1 nodes
    And the clients' history checks out against what every node serves

  @dormant
  Scenario: Streams that come faster than their segment fills leave RAM all the same
    Given a 1-node cluster with 4 MiB segments, where idle streams leave RAM, with 256 KiB for streams in RAM
    When 2000 streams each get a batch of 300 bytes with 1 copies
    Then node 0 holds at least 1500 streams only on disk
    And every acknowledged batch is readable from node 0
    When node 0 is killed and restarted
    Then every acknowledged batch is readable from node 0

  @extents @agents
  Scenario: A session's requests take a tenth of their bytes and come back whole, through the node's restart
    Given a 1-node cluster with 8 MiB segments
    When the SDK sends a session of 200 requests to stream "acme/session-1" as an extents producer
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And stream "acme/session-1" holds less than a tenth of the bytes the session sent
    When node 0 is killed and restarted
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And an extents SDK reader that stops inside the session and resumes from its position reads every request of stream "acme/session-1" once
    And a reader without the SDK's state gets request 150 of stream "acme/session-1" from a node, byte for byte

  @extents @agents
  Scenario: An extents producer whose append fails stops, and a new producer's requests are read
    Given a 1-node cluster with 8 MiB segments
    When the SDK sends a session of 20 requests to stream "acme/session-3" as an extents producer
    And stream "acme/session-3" is deleted through node 0
    Then the extents producer's next request fails, and it refuses every request after it
    When the SDK sends a session of 20 requests to stream "acme/session-3" as an extents producer
    Then an extents SDK reader reads the session's requests from stream "acme/session-3", byte for byte

  @extents @agents
  Scenario: A class of sessions keeps a request with its bytes and closes a session gone idle
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" keeps 12 seconds as an extents class
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    Then the extents producer's next request fails, and it refuses every request after it
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    And retention has run on every node
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte

  # Every tenant of a node shares its log and its group commit. The streams under a name's first
  # part (`acme/...`) are one tenant's, and the groups are filled a tenant at a time, a share of
  # bytes each: a tenant with more queued than a group holds waits for its own backlog, and the
  # tenant beside it does not. A node's log, not a cluster's: a node passes an append on to the
  # stream's nodes over its one connection to each, first come first served, so on three nodes a
  # small writer's append waits behind a neighbour's frames there (and a client's hedges to the
  # other nodes hid it: spec/README.md, Not verified).
  # (a retention bound: on a tmpfs the writers fill the ~1,336 segments a log's manifest holds,
  # 1.3 GiB of 1 MiB segments, within the 4 s, and the node is fenced at the next roll. 160
  # writers of 100 KiB, each on a connection of its own: 16 MiB queued, more than a group
  # holds. Counted, not timed: while the small writer waits, how many of the neighbour's
  # appends are acknowledged, fewer than the neighbour's writers if it is not behind their
  # backlog. @disk: on a disk, whose fsyncs make the log the bottleneck; on a tmpfs a runner
  # short of CPU is bound by its intake, where no tenant has turns)
  @fair @disk
  Scenario: A small writer is acknowledged ahead of a neighbour's backlog of several groups
    Given a 1-node cluster with 1 MiB segments and 256 MiB retention
    When 160 writers append batches of 100 KiB under "big/" through node 0 for 4 seconds, beside one writer of 500 bytes under "small/"
    Then the writer under "small/" was acknowledged ahead of the backlog of the writers under "big/"

  # The Community gateway serves the tokens the operator writes in its config, each with its
  # prefixes; a tenant's rate, quotas and usage ledger are the Enterprise gateway's (icecore-tenancy).
  @http @agents
  Scenario: The Community gateway refuses a tenant's rate and usage, saying they are the Enterprise gateway's
    Given a 1-node cluster with 1 MiB segments
    When the operator starts the Community gateway with tenant "acme"'s token at 64 KiB a second
    Then the gateway refuses to start, saying "append_bytes_per_s", and nothing listens on its HTTP port
    Given the Community gateway where tenant "acme" holds a token for "acme/"
    Then the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"
    And a usage request as tenant "acme" is answered 404, saying "Enterprise"

  # The HTTP door's token is the one the operator writes in the gateway's config.
  @http @agents
  Scenario: A session posted whole is stored once and read back whole
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 40 requests to stream "acme/session-1" as tenant "acme"
    Then a client with no SDK reads the session's requests from stream "acme/session-1" as tenant "acme", each whole
    And an event stream of stream "acme/session-1" as tenant "acme" carries the session's requests from the start
    And stream "acme/session-1" holds less than a tenth of the bytes the session sent
    And an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    When the gateway is killed and restarted
    Then a client with no SDK reads the session's requests from stream "acme/session-1" as tenant "acme", each whole

  @http @agents
  Scenario: A session the client encoded is stored once however often its requests are sent
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with the codec posts a session of 40 requests to stream "acme/session-2" as tenant "acme", each twice with its key
    And the gateway is killed and restarted
    And the client with the codec posts the session's requests to stream "acme/session-2" as tenant "acme" again with their keys
    Then a client with no SDK reads the session's requests from stream "acme/session-2" as tenant "acme", each whole
    And stream "acme/session-2" holds less than a tenth of the bytes the session sent

  @http @http-page @agents
  Scenario: A read answers with a bounded page however little its events take in the store
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts one request of 3 MiB 12 times to stream "acme/session-1" as tenant "acme"
    Then stream "acme/session-1" holds less than a tenth of the bytes the session sent
    And a client with no SDK reads the requests from stream "acme/session-1" as tenant "acme" in pages of less than 20 MiB

  @http @http-body @agents
  Scenario: A client that sends a head and no body does not hold another append
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", holding 1 MiB of requests and waiting 2 s for a body
    When a client sends the head of a 1 MiB append to stream "acme/idle" as tenant "acme" and no body
    Then the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"
    And the client that sent no body is answered 408

  @large
  Scenario: An event of 64 MiB round-trips, through the node's restart, and a reader resumes inside the next
    Given a 1-node cluster with 8 MiB segments
    When the SDK sends events of 65000, 3000, 1 KiB to stream "session-1" as a chunked producer
    Then a chunked SDK reader reads those events from stream "session-1", byte for byte
    And a reader that is not chunked sees more than 100 events in stream "session-1"
    When node 0 is killed and restarted
    Then a chunked SDK reader reads those events from stream "session-1", byte for byte
    And a chunked SDK reader that stops after its first poll and resumes from its position reads every event of stream "session-1" once

  @metrics
  Scenario: Readers of a class's streams are one series, however many sessions there are
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" retains 2 MiB
    When 5 sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 5 positions under class "acme/*"
    And the number of series in node 0's metrics is noted
    When 20 more sessions of 20 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 25 positions under class "acme/*"
    And node 0's metrics have as many series as noted

  @metrics
  Scenario: A reader's position expires with its stream's age limit, across a restart
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" keeps 5 seconds
    When 3 sessions of 5 batches are written under "acme/" and a reader group commits a position in each through node 0
    Then node 0's metrics count 3 positions under class "acme/*"
    And within 20 seconds no node holds a position of the reader group in a stream under "acme/"
    When node 0 is killed and restarted
    Then within 20 seconds no node holds a position of the reader group in a stream under "acme/"

  @storage
  Scenario: A batch larger than the segments is refused at once, and the node goes on
    Given a 1-node cluster with 1 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is refused within 20 seconds
    When a writer appends 20 batches of 1000 bytes with 1 copy
    Then every acknowledged batch is held by all 1 nodes

  @storage
  Scenario: A batch stored under larger segments is acknowledged again once the segments are smaller
    Given a 1-node cluster with 2 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is acknowledged within 20 seconds
    When every node is stopped and started again with 1 MiB segments
    Then a batch of 1100000 bytes with a dedup key and 1 copies is acknowledged within 20 seconds
    And a batch of 1100001 bytes with a dedup key and 1 copies is refused within 20 seconds

  # One node serves a tiered session from the store: a kill while the session waits for its
  # age limit, a second kill once it left the disk, and the delete (tiered.feature's first,
  # second and fifth scenarios).
  @object_store @agents
  Scenario: A session past its age limit leaves the disk, reads back from the store through restarts, and a delete leaves the store
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And node 0 is killed and restarted
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When node 0 is killed and restarted
    Then every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
    And within 30 seconds the object store's packs hold no chunk of stream "acme/session-1", and a mark of its delete

  # tiered.feature's third and fourth scenarios on one node.
  @object_store @agents
  Scenario: With the store unreachable nothing is dropped or deleted, other streams go on, and both complete when it is back
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the object store is unreachable
    And the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    And 6 seconds pass
    Then stream "acme/session-1" is still on the nodes' disks
    And within 30 seconds every node's metrics count failed passes of the archive, and how far it is behind
    And a delete of stream "acme/session-1" through node 0 is refused, to be tried again
    When a writer appends 20 batches of 1000 bytes to stream "other/1" with 1 copy
    Then a cursor reads every batch of stream "other/1" from every node
    When the object store is back
    Then within 30 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node
    And within 30 seconds the object store's packs hold no chunk of stream "acme/session-1", and a mark of its delete

  @object_store @nightly @agents
  Scenario: Sessions go to an S3 store and back over the wire
    Given a 1-node cluster with 1 MiB segments
    And node 0 puts its streams in an object store on the S3 stand-in every second
    And node 0 keeps sessions under "acme/*" 4 seconds and tiers them
    When the SDK sends a session of 40 requests to stream "acme/session-1" as an extents producer
    Then within 60 seconds no node that is up holds stream "acme/session-1"'s session on its disk
    And every node serves the same batches of stream "acme/session-1", which an extents SDK reader reads as the session's requests, byte for byte
    When stream "acme/session-1" is deleted through node 0
    Then stream "acme/session-1" holds no batch on any node

  # Replaces the 3-node scenario of stop.feature: a node's recovery and its signal are its own.
  @stop
  Scenario: A node sent SIGTERM while it recovers its log exits with status 0, and recovers whole
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 1 copy
    And node 0 is stopped
    Then node 0 sent SIGTERM while it recovers its log exits with status 0 within 5 seconds
    When node 0 is started
    Then node 0 holds exactly the writer's 40 batches

  @storage
  Scenario: A low-volume stream keeps its own retention while the node cap turns over
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "low" retains 2 MiB
    When a writer appends 300 batches of 2000 bytes to stream "low" with 1 copy
    And a writer appends 8000 batches of 2000 bytes to stream "high" with 1 copy
    And retention has run on every node
    Then the oldest batch of stream "high" is gone from every node
    And a cursor reads every batch of stream "low" from every node

  @storage
  Scenario: A session stream keeps its class's retention while the node cap turns over
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "acme/*" retains 2 MiB
    When a writer appends 300 batches of 2000 bytes to stream "acme/session-1" with 1 copy
    And a writer appends 8000 batches of 2000 bytes to stream "other/session-2" with 1 copy
    And retention has run on every node
    Then the oldest batch of stream "other/session-2" is gone from every node
    And a cursor reads every batch of stream "acme/session-1" from every node

  @tls
  Scenario: A certificate replaced on disk is served without a restart
    Given a 1-node cluster with 1 MiB segments, where the nodes serve TLS
    When a writer appends 10 batches of 1000 bytes to stream "session-1" with 1 copy
    And the nodes' certificate is replaced on disk
    Then every node serves the new certificate to its next connection
    When a writer appends 10 batches of 1000 bytes to stream "session-2" with 1 copy
    Then a cursor reads every batch of stream "session-2" from every node
