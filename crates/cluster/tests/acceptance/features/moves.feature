@moves @enterprise
Feature: The list of a cluster's nodes changes while the cluster holds data
  An operator adds nodes to a cluster, or takes one out, by giving every node a new list of the
  nodes (`icecore-node place`). Streams then move: a node that is no longer one of a stream's
  nodes hands it to the stream's new nodes and gives it up once they hold all of it. Nothing
  acknowledged is lost or becomes unreadable on the way, and clients go on writing.

  Scenario: Two nodes added to a cluster of three take streams from it, and the others give them up
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-2" with 3 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-3" with 3 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-4" with 3 copies
    And 2 nodes are added to the cluster
    And the operator gives every node the list of all 5 nodes
    And the cluster has settled
    Then stream "session-1" is stored on exactly 3 nodes
    And stream "session-2" is stored on exactly 3 nodes
    And stream "session-3" is stored on exactly 3 nodes
    And stream "session-4" is stored on exactly 3 nodes
    And a node that was added stores one of the streams
    And a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-4" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  Scenario: Clients write while streams move, and a node killed on the way finishes after it restarts
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 2 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-2" with 2 copies
    And 2 nodes are added to the cluster
    And the operator gives every node the list of all 5 nodes
    And node 0 is killed and restarted
    And the writer appends 20 more batches
    And the cluster has settled
    Then stream "session-1" is stored on exactly 3 nodes
    And stream "session-2" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-2" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  # Placement rule config_agree (crates/models/src/mesh_b.rs, MC_move_join): a node added with a
  # config naming the cluster's nodes goes by a list they do not, till the operator gives one.
  Scenario: A node added to the cluster says it is behind, not caught up, till the operator gives the list that adds it
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 10 batches of 1000 bytes to stream "session-1" with 2 copies
    And a writer appends 10 batches of 1000 bytes to stream "session-2" with 2 copies
    And a writer appends 10 batches of 1000 bytes to stream "session-3" with 2 copies
    And a writer appends 10 batches of 1000 bytes to stream "session-4" with 2 copies
    And 1 node is added to the cluster
    Then node 3 says it is behind on, or reads, each of the streams "session-1", "session-2", "session-3", "session-4", and holds nothing more of none
    When the operator gives every node the list of all 4 nodes
    And the cluster has settled
    Then a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-4" from every node

  Scenario: A node added to the cluster that reaches none of the nodes its config names says so in its log
    Given a 3-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 1 is stopped
    And node 2 is stopped
    And 1 node is added to the cluster
    Then node 3's log says "hears none of the others" within 10 seconds

  # Placement EndCoversAckedMoved (crates/models/src/mesh_b.rs, MC_move_end): the Jepsen suite's
  # dedup found a consumer caught up without a batch acknowledged before a move, which the nodes
  # the stream left still held. A node new to a stream says "behind" till it settles.
  Scenario: A consumer reading while its stream moves to added nodes is caught up only once it has every acknowledged batch
    Given a 3-node cluster with 1 MiB segments
    When node 2 is stopped
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 2 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-2" with 2 copies
    And node 2 is started
    And 2 nodes are added to the cluster
    And the operator gives every node the list of all 5 nodes
    Then a consumer of stream "session-1" reading while the cluster settles is caught up only once it delivered every acknowledged batch
    And a consumer of stream "session-2" reading while the cluster settles is caught up only once it delivered every acknowledged batch
    When the cluster has settled
    Then a cursor reads every batch of stream "session-1" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  # Placement rules joint_ack (MC_move_end_single_ack) and joint_fanout (MC_move_fanout): while a
  # stream's old and new nodes share fewer than its copies, an append goes to both, so that a
  # reader going by either list finds it, and is acknowledged with no wait for a settle (the
  # nodes settle here only when the scenario says).
  Scenario: A stream moved entirely to new nodes takes writes throughout the move, and keeps every acknowledged write
    Given a 5-node cluster with 1 MiB segments, where only a scenario's repair runs
    When the operator gives every node the list of nodes 0, 1 and 2
    And the cluster has settled
    And a writer appends 20 batches of 1000 bytes to stream "session-1" with 2 copies
    And the operator gives every node the list of nodes 3 and 4
    And the writer appends 10 more batches while the stream's nodes settle, each acknowledged at once
    And the cluster has settled
    Then stream "session-1" is stored on exactly 2 nodes
    And a consumer of stream "session-1" reading while the cluster settles is caught up only once it delivered every acknowledged batch

  Scenario: A node taken out of the cluster hands off what it holds and keeps none of the streams
    Given a 5-node cluster with 1 MiB segments
    When a writer appends 20 batches of 1000 bytes to stream "session-1" with 3 copies
    And a writer appends 20 batches of 1000 bytes to stream "session-2" with 3 copies
    And a writer appends 20 batches of 1000 bytes to stream "session-3" with 3 copies
    And the operator gives every node the list of the nodes other than node 4
    And the cluster has settled
    Then node 4 stores none of the streams
    And stream "session-1" is stored on exactly 3 nodes
    And stream "session-2" is stored on exactly 3 nodes
    And stream "session-3" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "session-1" from every node
    And a cursor reads every batch of stream "session-3" from every node

  Scenario: A list that names two copies for a class of streams puts them on two nodes, whatever the nodes' configs say
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 30 batches of 1000 bytes to stream "scratch/a" with 2 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And 2 nodes are added to the cluster
    And the operator gives every node the list of all 5 nodes, with 2 copies of the streams "scratch/*"
    And the cluster has settled
    Then stream "scratch/a" is stored on exactly 2 nodes
    And stream "session-1" is stored on exactly 3 nodes
    And a cursor reads every batch of stream "scratch/a" from every node
    And every node's metrics say it goes by list 1 and hands off no stream

  Scenario: The operator is told which node did not take the list, and that node takes it from the others when it is back
    Given a 3-node cluster with 1 MiB segments
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And a writer appends 30 batches of 1000 bytes to stream "session-2" with 3 copies
    And 2 nodes are added to the cluster
    And node 4 is stopped
    And the operator gives the list of all 5 nodes while node 4 is down
    And node 4 is started
    And the cluster has settled
    Then stream "session-1" is stored on exactly 3 nodes
    And stream "session-2" is stored on exactly 3 nodes
    And every node's metrics say it goes by list 1 and hands off no stream

  Scenario: The operator is refused a new list while two nodes have not settled, and is told what forcing it can lose
    A list given while the cluster still moves streams under the one before can make a takeover
    of an owned stream number over acknowledged events: the command waits for every node but
    one to settle (as the control plane replaces one node at a time), and says so.
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node the list of all 5 nodes
    And the cluster has settled
    And node 3 is stopped
    And node 4 is stopped
    Then the operator giving the list of the nodes other than node 4 is refused, as nodes 3 and 4 have not settled
    When the operator forces the list of the nodes other than node 4
    Then the command says a takeover of an owned stream may lose acknowledged events
    And every node up goes by list 2

  # (an earlier change) acme/session-1 is on nodes 1, 3 and 4 of the four nodes other than node 2, and
  # with 4 copies on nodes 1, 3, 4 and 2 of all five
  Scenario: A tenant's stream is back on all its nodes after the operator changes the list twice while its nodes are down
    Given a 5-node cluster with 1 MiB segments
    When the operator gives every node the list of the nodes other than node 2
    And the cluster has settled
    And a writer appends 20 batches of 1000 bytes to stream "acme/session-1" with 3 copies
    And the cluster has settled
    And node 1 is stopped
    And node 3 is stopped
    And node 4 is stopped
    And the operator gives the list of nodes 0 and 2, with 4 copies of the streams "acme/*", while nodes 1, 3 and 4 are down and have not settled, forcing it
    And the operator gives the list of all 5 nodes, with 4 copies of the streams "acme/*", while nodes 1, 3 and 4 are down and have not settled, forcing it
    And node 1 is started
    And node 3 is started
    And node 4 is started
    And the cluster has settled
    Then stream "acme/session-1" is stored on exactly 4 nodes
    And a cursor reads every batch of stream "acme/session-1" from every node
    And every node's metrics say it goes by list 3 and hands off no stream
