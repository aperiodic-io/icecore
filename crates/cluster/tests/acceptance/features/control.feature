@control @enterprise
Feature: Tenants and their keys are the cluster's own state
  An operator creates a tenant and issues it a key through any node. The nodes keep tenants
  and keys among themselves: the key opens the tenant's streams, and nothing else, on every
  node, with no node restarted and no file edited. Revoked, it stops on every node within
  seconds, one that was down when it was revoked included, and a live feed that was open
  with it ends. A node that cannot reach the others cannot learn of a revocation: it stops
  taking keys by itself.

  Scenario: A key issued through one node works on every node and stops everywhere once revoked
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And key "k1" is refused stream "other/session-1" on every node
    And the operator's command lists tenant "acme" with 1 keys
    And the operator creates tenant "acme" again and is told it exists
    And the metrics of every node say a leader of the control plane is known and its copy is confirmed within the lease
    And the metrics of every node say its control plane waits for no commit
    When the holder of key "k1" opens a live feed of stream "acme/session-1" on every node
    And node 0 is killed
    And the operator revokes key "k1" of tenant "acme"
    Then key "k1" is refused by every node that is up within 15 seconds
    And the operator revoking key "k1" of tenant "acme" again is told the first time may have done it
    And the operator creates tenant "acme" again and is told it exists
    And the feeds on the nodes that are up end, refused, within 15 seconds
    When the killed node is started
    Then key "k1" is refused by every node that is up within 15 seconds
    And the operator is refused a second key "k1" for tenant "acme"
    When the operator issues tenant "acme" key "k2"
    Then key "k2" appends 5 batches to stream "acme/session-2" and reads them from every node
    And key "k1" is refused by every node that is up within 15 seconds
    When node 0 is killed
    And node 1 is killed
    And node 2 is killed
    Then the operator creating tenant "bolt" is told that the outcome is not known

  # A producer keeps many batches in flight (128 of one event each here). A key revoked
  # mid-window refuses the batches that reach a node after it; one stored before it may lie past
  # a refused one, or have had an attempt whose outcome was unknown: the producer tells each batch
  # acked (and then it is read), refused, or of an outcome unknown, never acked and missing.
  Scenario: A key revoked while its producer has batches in flight leaves no batch acked and missing
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When key "k1" sends events to stream "acme/feed" through the SDK, one a batch, while the operator revokes it from tenant "acme"
    Then every event it was told acked is read once from stream "acme/feed", in order, and it was told the others refused or of an outcome unknown, some refused

  # an earlier change (crates/models/src/dedup_gap.rs): a batch told refused may be stored past the refused
  # batch's gap, where no reader reads it. Its events sent again under their dedup ids, in the
  # writer's newer epoch, are no duplicates of that copy: a node releases the ids of a writer's
  # batches past a gap when its newer epoch arrives.
  Scenario: Events told refused when their key was revoked mid-window, sent again under their dedup ids with a new key, are each read once
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, where the nodes keep a dedup window
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When key "k1" sends events with dedup ids to stream "acme/feed" through the SDK, one a batch, while the operator revokes it from tenant "acme"
    And the operator issues tenant "acme" key "k2"
    Then key "k2" appends 5 batches to stream "acme/session-2" and reads them from every node
    When key "k2" sends the events told refused to stream "acme/feed" again under their dedup ids
    Then every event it was told acked or sent again is read once from stream "acme/feed"

  Scenario: A node cut off from the others stops taking keys by itself, and takes them again when it is back
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When every node but node 2 is frozen
    Then key "k1" is refused by node 2 within 20 seconds
    And the metrics of node 2 say its copy is older than the lease
    And node 2's log says "the control plane does not answer"
    When the frozen nodes run again
    Then key "k1" appends 5 batches to stream "acme/session-2" and reads them from every node
    And the metrics of every node say a leader of the control plane is known and its copy is confirmed within the lease

  Scenario: A deleted tenant's keys stop, and its id and the streams it left are no other tenant's
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When the operator deletes tenant "acme"
    Then key "k1" is refused by every node that is up within 15 seconds
    And the operator is refused another tenant "acme", as its id was a deleted tenant's
    And the operator's command lists streams "acme/session-1"

  @agents
  Scenario: A tenant's key opens the service's gateway, and stops there once it is revoked
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    And a client with no SDK posts a session of 5 requests to stream "acme/session-1" with key "k1"
    Then a client with no SDK reads the session's requests from stream "acme/session-1" with key "k1", each whole
    And a client with no SDK is refused stream "other/session-1" with key "k1"
    When the operator revokes key "k1" of tenant "acme"
    Then the service's gateway answers 401 to key "k1" within 15 seconds
    When the operator issues tenant "acme" key "k2"
    And a client with no SDK posts a session of 5 requests to stream "acme/session-2" with key "k2"
    Then a client with no SDK reads the session's requests from stream "acme/session-2" with key "k2", each whole

  @agents
  Scenario: A gateway that cannot have a key checked says so, and does not call the key bad
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    And a client with no SDK posts a session of 5 requests to stream "acme/session-1" with key "k1"
    And every node but node 2 is frozen
    Then the service's gateway answers 503 to key "k1" within 40 seconds, and 401 at no time
    When 40 clients with no SDK present key "k1" at once
    Then each of them is answered 503
    And the metrics of node 2 say it was asked about a key fewer than 10 times meanwhile
    When the frozen nodes run again
    Then the service's gateway takes key "k1" again within 30 seconds
    And a client with no SDK reads the session's requests from stream "acme/session-1" with key "k1", each whole

  @agents
  Scenario: A key issued just before the nodes are cut apart is one that cannot be checked, not a bad one
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    And every node but node 2 is frozen
    Then the service's gateway answers 503 to key "k1" within 40 seconds, and 401 at no time
    When the frozen nodes run again
    Then the service's gateway takes key "k1" again within 30 seconds

  @agents
  Scenario: A tenant's rate changed by an operator holds at the gateway, with nothing restarted
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    And a client with no SDK posts a session of 5 requests to stream "acme/session-1" with key "k1"
    And the operator has tenant "acme" append at most 1 bytes a second
    Then the service's gateway answers 429 to an append to stream "acme/session-1" with key "k1" within 20 seconds
    When the operator has tenant "acme" append at most 1073741824 bytes a second
    Then the service's gateway answers 200 to an append to stream "acme/session-1" with key "k1" within 20 seconds

  Scenario: A tenant's streams are kept by the class an operator gives the tenant
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator has tenant "acme" keep its streams 3 seconds
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    When 6 seconds pass
    Then key "k1" reads nothing of stream "acme/session-1" from any node

  @agents
  Scenario: A tenant at its quota of streams starts no other until it deletes one
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme"
    And the operator lets tenant "acme" hold 1 stream
    And the operator issues tenant "acme" key "k1"
    And a client with no SDK posts a session of 2 requests to stream "acme/session-1" with key "k1"
    Then the service's gateway answers 507 to an event posted to stream "acme/session-2" with key "k1" within 30 seconds
    And the service's gateway answers 200 to an event posted to stream "acme/session-1" with key "k1" within 30 seconds
    When a client with no SDK deletes stream "acme/session-1" with key "k1"
    Then the service's gateway answers 200 to an event posted to stream "acme/session-2" with key "k1" within 30 seconds

  @agents
  Scenario: A tenant at its quota of stored bytes is refused appends until it deletes
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator lets tenant "acme" store 100 bytes
    And a client with no SDK posts a session of 5 requests to stream "acme/session-1" with key "k1"
    Then the service's gateway answers 507 to an event posted to stream "acme/session-2" with key "k1" within 30 seconds
    And a client with no SDK reads the session's requests from stream "acme/session-1" with key "k1", each whole
    When a client with no SDK deletes stream "acme/session-1" with key "k1"
    And a client with no SDK deletes stream "acme/session-2" with key "k1"
    Then the service's gateway answers 200 to an event posted to stream "acme/session-2" with key "k1" within 30 seconds

  Scenario: A tenant at its quota of reader groups commits under no other, and its groups commit on, across a restart
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator lets tenant "acme" commit under 2 reader groups
    Then key "k1" appends 2 batches to stream "acme/s" and reads them from every node
    When key "k1" commits a position of stream "acme/s" under group "g1" through node 0
    And key "k1" commits a position of stream "acme/s" under group "g2" through node 0
    Then key "k1" is refused a commit of stream "acme/s" under group "g3" through node 0, told "holds 2 of 2 reader groups"
    When node 0 is killed and restarted
    Then key "k1" is refused a commit of stream "acme/s" under group "g3" through node 0, told "holds 2 of 2 reader groups"
    When key "k1" commits a position of stream "acme/s" under group "g1" through node 0

  Scenario: A tenant at its quota of stored bytes commits no position through the service's gateway
    A commit is a record on every node of its stream: the gateway admits it as it admits an
    append, through its SDK door as through HTTP.
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 2 batches to stream "acme/s" and reads them from every node
    When key "k1" commits a position of stream "acme/s" under group "g1" through the service's gateway
    And the operator lets tenant "acme" store 100 bytes
    Then the service's gateway answers 507 to an event posted to stream "acme/s" with key "k1" within 30 seconds
    And key "k1" is refused a commit of stream "acme/s" under group "g1" through the service's gateway, told "bytes: delete streams"

  Scenario: A node whose control-plane directory is lost under writes rejoins as a learner, and no tenant or key is lost
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator creates 30 tenants while node 2's control-plane directory is emptied and the node started again
    Then node 2's log says "rejoined the control plane as a voter" within 30 seconds
    And the metrics of node 2 say it does not rejoin the control plane
    And the operator's command lists every tenant it was told it created
    When node 0 is killed
    And the operator creates tenant "bolt" and issues it key "k2"
    Then the operator's command lists every tenant it was told it created
    And the operator's command lists tenant "acme" with 1 keys

  Scenario: The control plane's timing is the operator's, and the cluster fails over with it
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When every node is restarted with the control plane's heartbeat at 300 ms and its elections at 1500 to 3000 ms in its config
    And the operator creates tenant "acme"
    And the node that leads the control plane is killed
    Then the operator creates tenant "bolt" within 30 seconds
    And the operator's command lists every tenant it was told it created
    When node 0 is stopped
    And node 0's config has the control plane's elections at 200 to 400 ms
    Then node 0 refuses to start, saying "control_election_ms"

  # A node's part of the control plane is its log on its disk (control/state.redb). redb
  # latches a failed fsync and the library retries nothing: the node's part stops for good,
  # and the others go on without it. The node says so and is not ready; its copy of the
  # tenants and keys goes past its lease, so it takes no key, as a node cut off takes none,
  # and it still holds and serves the cluster's own appends. A restart takes its part again.
  Scenario: A node whose control plane's fsync fails stops its part, says so, and takes no key
    Given a filesystem that can fail an fsync
    And a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And node 2's fsync of state.redb fails
    And the operator creates tenant "beta" and issues it key "k2"
    Then within 30 seconds the metrics of node 2 say its control plane stopped
    And node 2's /health answers 503 "control plane stopped" and its /live 200
    And key "k1" is refused by node 2 within 30 seconds
    When a writer appends 20 batches of 4000 bytes with 3 copies
    Then every acknowledged batch is held by all 3 nodes
    When node 2's fsync works again
    And node 2 is killed
    And node 2 is started
    Then within 30 seconds the metrics of node 2 say its control plane runs
    And node 2's /health answers 200 "ok" and its /live 200
    And key "k2" appends 5 batches to stream "beta/session-1" and reads them from every node
