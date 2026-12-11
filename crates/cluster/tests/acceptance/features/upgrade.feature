@upgrade @enterprise
Feature: A cluster is upgraded and rolled back node by node, with clients writing and reading
  An operator replaces the node binary on one machine at a time. Nodes of the previous
  release and of this one then serve one cluster together, for as long as the rollout takes,
  and a release that misbehaves is taken back the same way. Nothing a client was told is
  stored may be lost, served twice or held back on the way there or on the way back. A release
  that changes a format on disk is not taken back across it: the previous release refuses the
  node's data, loudly, and changes none of it (this one, segment format 2: an earlier change).
  (The previous release is the latest tag. While nothing is tagged it is a pinned commit,
  main before segment format 2, which is the one that refuses format 2: `origin/main`
  serves it now, and a rollout over it would cross nothing. `scripts/previous-node.sh` builds it
  and holds the pin, to replace by tagging a release.)

  Scenario: A node of this release serves beside nodes of the previous one, and a rollback of it is refused
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 3 copies
    And node 1 is restarted on this release
    And the writer appends 40 more batches
    Then a cursor reads every batch of stream "s" from every node
    When node 1 is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release
    And the writer appends 40 more batches
    Then a cursor reads every batch of stream "s" from every node

  # A zstd batch (PCZ3, the SDKs' default) is new in this release: a node of the previous one
  # refuses it loudly, stores nothing of it, and takes it once restarted on this release. So an
  # upgrade goes nodes first, then readers, then producers (docs/ARCHITECTURE.md, "Upgrading and
  # rolling back").
  Scenario: A zstd batch is refused by a node of the previous release and taken once it is upgraded
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    Then a zstd batch to stream "z" with 1 copy is refused by node 0, which serves nothing of it
    When node 0 is restarted on this release
    Then a zstd batch to stream "z" with 1 copy is acknowledged by node 0, which serves it

  # A batch's identity is (stream, writer, epoch, first sequence) on either release: a
  # producer's retry of a batch it sent before the rollout is a duplicate after it, and after a
  # rollback is refused, and a reader group's saved position is where the group left it.
  Scenario: A retried batch stays a duplicate and a saved position holds, through an upgrade and a refused rollback
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 3 copies
    And reader group "ui" commits a position in the writer's stream at batch 25 through node 0
    And node 1 is restarted on this release
    Then a retry of batch 10 of stream "s" is acknowledged by node 1
    And reader group "ui"'s position in the writer's stream on node 1 is at batch 25
    And a reader resuming from reader group "ui"'s position reads batches 25 to 39 of the writer's stream from node 1
    When the writer appends 20 more batches
    And reader group "ui" commits a position in the writer's stream at batch 50 through node 1
    And node 1 is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release
    Then a retry of batch 45 of stream "s" is acknowledged by node 1
    And a retry of batch 45 of stream "s" with other bytes is refused by node 1
    And reader group "ui"'s position in the writer's stream on node 1 is at batch 50
    And a reader resuming from reader group "ui"'s position reads batches 50 to 59 of the writer's stream from node 1
    And a cursor reads every batch of stream "s" from every node

  # A stream's summary is written as the oldest version that says it all: a writer that
  # stopped, its newest batch older than the segment it ends in, needs nothing newer.
  Scenario: A stream one of whose two writers stopped is read after a rollback of a node is refused
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    And a writer appends 40 batches of 1000 bytes with 3 copies
    And a writer appends 1200 batches of 1000 bytes with 3 copies
    And retention has run on node 1
    And node 1 is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release
    Then every writer's acknowledged batches are read once each from every node

  # Repair asks a peer for its inventory in the binary format, which both releases speak.
  # Each repairs from the other: a node of either release that was down catches up from the
  # rest.
  Scenario: A node of this release and nodes of the previous one repair each other
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When node 1 is restarted on this release
    And node 1 is stopped
    And a writer appends 40 batches of 1000 bytes with 2 copies
    And node 1 is started
    And node 2 is stopped
    And the writer appends 40 more batches
    And node 2 is started
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes

  @nightly
  Scenario: Every node is rolled to this release under writes and reads, and a rollback of one is refused
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When each node in turn is restarted on this release while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
    When node 2 is restarted on the previous release, which refuses its log loudly and changes nothing, and then on this release
    And the writer appends 40 more batches
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node

  # A feed's request of this release names a stream and a cursor alone, where the previous
  # release asks for `from_start` beside them: a reader (a client, a gateway, a node carrying
  # the feed) upgraded before the stream's nodes must still be taken by them.
  Scenario: A tail is read through nodes of either release while the cluster rolls
    Given nodes of the previous release
    And a 4-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the node that does not store stream "acme/session-1" is restarted on this release
    And a reader tails stream "acme/session-1" from its start through a node of the previous release
    Then the reader has received the writer's first 10 batches, each once and in order
    And a feed of stream "acme/session-1" opened on a node that does not store it carries every batch, and the next one appended

  # an earlier change's review: an SDK of this release asks a read for the nodes' times, and a node of the
  # previous release that does not store the stream passes the request to the stream's holder
  # as it came. The holder, of this release, answers it without them on that node's connection
  # (whose hello says no protocol with times): the node of the previous release cannot read the
  # answer that has them, and would lose its connection to the holder, every request on it with
  # it.
  Scenario: A read that asks for the nodes' times is answered through a node of the previous release that does not store its stream
    Given nodes of the previous release
    And a 4-node cluster with 1 MiB segments
    When a writer appends 10 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the nodes that store stream "acme/session-1" are restarted on this release
    Then a read of stream "acme/session-1" that asks for the nodes' times, sent to a node of the previous release that does not store it, is answered with every batch, twice

  # An audit record is built again by whichever node leads the control plane (the Audit model,
  # Same). A leader of the previous release stores a record on itself, one of the two nodes of
  # the tenant's audit stream, and leaves it pending while the other does not answer (frozen);
  # a leader of this release builds it again, the same bytes, and it is stored once on both
  # (review of an earlier change: in batch format 2 it was other bytes under the record's id, a conflict,
  # and dropped). The control plane's elections set which node leads when. From the commit this
  # release comes from, not the pinned previous release: a control plane of nodes of both needs
  # one version of its messages (the build of that commit is why it is nightly).
  @nightly
  Scenario: An audit record left pending by a leader of the previous release is stored once by a leader of this one
    Given nodes of the commit this release comes from
    And a 3-node cluster with 1 MiB segments, where stream "acme/_audit" has 2 copies, where the nodes keep the control plane, where the nodes keep an audit log
    When the operator creates tenant "acme" and issues it key "k1"
    And the cluster is restarted with the control plane's elections at 6000 to 8000 ms on the node that does not store tenant "acme"'s audit stream, and at 1000 to 2000 ms on the others
    And the node that stores tenant "acme"'s audit stream and does not lead the control plane is frozen
    And the operator issues tenant "acme" key "k2"
    Then the metrics of the node that leads the control plane say an audit record is pending
    When the node that leads the control plane is killed
    And the node that does not store tenant "acme"'s audit stream is restarted on this release, with the control plane's elections at 1000 to 2000 ms
    And the frozen node is restarted
    Then the node of this release leads the control plane
    When the killed node is started
    Then key "k2" reads its audit stream from every node within 60 seconds: "create_tenant, issue_key k1, issue_key k2"
    And the metrics of every node say no audit record is pending
    And the metrics of every node say no audit record was dropped

  # streams.redb 11 (the design notes §6.1): a node of the previous release kept
  # its owned streams' copies in owned.redb and the list of nodes it adopted in placement.json.
  # A node of this release carries both into streams.redb at its first start, once, and removes
  # the files: what each owner was promised and the list the node goes by outlive the upgrade
  # and every restart after it. (The previous release takes a promise from this release's SDK,
  # not its owner's batches: the owner here is fenced, and writes once upgraded.)
  Scenario: Owned streams and the adopted list of nodes are read back after an upgrade and a restart
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When agent "first" takes stream "session-1" over
    And the operator gives every node the list of all 3 nodes
    And the cluster has settled
    Then every node's data directory holds owned.redb and placement.json
    When node 0 is restarted on this release
    And node 1 is restarted on this release
    And node 2 is restarted on this release
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    Then no node's data directory holds owned.redb or placement.json
    And every node's metrics say it goes by list 1 and hands off no stream
    And the operator's owner command shows every node of stream "session-1" fenced at agent "first", holding nothing
    When agent "second" takes stream "session-1" over
    And agent "second" appends 10 events to stream "session-1"
    Then agent "first"'s next append to stream "session-1" is refused, as another owner took over
    And agent "second" reads every acknowledged event of stream "session-1" at its number, 10 of them

  # streams.redb 12: a node of the previous release kept each compacted stream's snapshot in
  # compact/<hex>.snap (PCS2). A node of this release carries each into streams.redb at its first
  # start, once, and removes the file: the newest value of every key outlives the upgrade and
  # every restart after it, and the log replayed past the snapshot is still newer than it.
  Scenario: A compacted stream's newest values are read back after an upgrade and a restart
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments, where stream "state" is compacted
    When a writer puts 0 = 10, 1 = 11, 0 = 12 to stream "state", a batch each
    And retention has run on every node
    Then every node's data directory holds a snapshot file of stream "state"
    When a writer puts 2 = 20 to stream "state", a batch each
    And node 0 is restarted on this release
    And node 1 is restarted on this release
    And node 2 is restarted on this release
    And node 0 is killed and restarted
    And node 1 is killed and restarted
    And node 2 is killed and restarted
    Then no node's data directory holds a snapshot file of stream "state"
    And node 0 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20
    And node 1 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20
    And node 2 answers the newest values of stream "state" as 0 = 12, 1 = 11, 2 = 20

  # Placement format 4 (crates/models/src/mesh_b.rs, the reader across a move): a node of this
  # release reads the previous release's placement (format 3; an earlier list in it reads as a
  # config list, which places nothing, so a node mid-move is new to its streams till it
  # settles), and a node restarted with what it held answers no read with nothing more till it
  # heard a peer. Reads stay whole through the upgrade, and the node is caught up again soon.
  Scenario: A node upgraded in a cluster that adopted a list reads whole, and is caught up again within seconds
    Given nodes of the previous release
    And a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes
    And the cluster has settled
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 2 copies
    And node 1 is restarted on this release
    Then node 1 says it has heard its peers since it started, within 10 seconds
    And a consumer of stream "session-1" reading while the cluster settles is caught up only once it delivered every acknowledged batch
    And a cursor reads every batch of stream "session-1" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  # A Core cluster upgrades to Enterprise in place (its control log is an Enterprise one of no
  # tenant, byte for byte), but the way back is refused while the log holds a tenant: a Core node
  # cannot serve the tenant's command, so its control plane stops, saying so, instead of going on
  # without what the operator thinks it enforces (the Editions model, rules `halt` and `refuse`).
  # The Enterprise node opens the same directory again as it was.
  Scenario: A Core node stops at the control log of a cluster that holds a tenant, saying so, and the Enterprise node opens it again
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And node 0 is restarted on the Core build
    Then node 0's log says "needs the Enterprise edition" within 60 seconds
    When node 0 is restarted on the Enterprise edition
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
