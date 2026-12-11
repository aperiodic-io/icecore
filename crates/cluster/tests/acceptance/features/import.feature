@import @enterprise
Feature: A Community node's data is taken into a cluster, and back out to a Community node
  An operator outgrows one Community node: they stop it, start the Enterprise node on the same
  config and data directory, add nodes and give every node the list with three copies of every
  stream. Later they take the cluster's data back to one Community node: they stop a node that
  holds every stream, export it with the Enterprise node's command line (the operator's, with
  the node's config: the authority a Community node's backup asks for) and restore the file
  into an empty Community node. Each way every acknowledged batch is served byte for byte, a
  producer's retry stays a duplicate (and other bytes under its identity a conflict), and a
  reader group's saved position is where it was. An export that would not be the cluster's
  whole, or of a directory that holds no log, is refused.
  (the design notes, delivery step 2.)

  Scenario: A Community node is taken into a cluster of three, and the cluster is exported back to a Community node
    Given nodes of the Community edition
    And a 1-node cluster with 1 MiB segments
    When a writer appends 40 batches of 1000 bytes with 1 copy
    And reader group "ui" commits a position in the writer's stream at batch 25 through node 0
    And node 0 is restarted on the Enterprise edition
    Then a cursor reads every batch of stream "s" from every node
    When 2 nodes are added to the cluster
    And the operator gives every node the list of all 3 nodes, with 3 copies of the streams "*"
    And the cluster has settled
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
    And a retry of batch 10 of stream "s" is acknowledged by node 2
    And a retry of batch 10 of stream "s" with other bytes is refused by node 2
    And reader group "ui"'s position in the writer's stream on node 2 is at batch 25
    And a reader resuming from reader group "ui"'s position reads batches 25 to 39 of the writer's stream from node 2
    When the writer appends 20 more batches
    And reader group "ui" commits a position in the writer's stream at batch 50 through node 1
    And the cluster has settled
    And node 0 is stopped
    And node 1 is stopped
    And node 2 is stopped
    And the operator exports node 2 to "cluster.backup" with the Enterprise node
    And node 0's data directory is wiped
    And the operator restores node 0 from "cluster.backup"
    And node 0 is started on the Community edition
    Then a cursor reads every batch of stream "s" from every node
    And node 0 holds exactly the writer's acknowledged batches
    And a retry of batch 45 of stream "s" is acknowledged by node 0
    And a retry of batch 45 of stream "s" with other bytes is refused by node 0
    And a cursor reads every batch of stream "s" from every node
    And reader group "ui"'s position in the writer's stream on node 0 is at batch 50
    And a reader resuming from reader group "ui"'s position reads batches 50 to 59 of the writer's stream from node 0

  # The Community node restored from the file is then the data: an export of a node that holds
  # only some of the streams is refused unless the operator says so, and one of a directory
  # that holds no log (a wrong config) is refused rather than written empty.
  Scenario: The export of a node that is not the cluster's whole is refused, unless the operator says so
    Given a 3-node cluster with 1 MiB segments
    When the operator gives every node the list of all 3 nodes, with 2 copies of the streams "*"
    And a writer appends 30 batches of 1000 bytes with 2 copies
    And the cluster has settled
    And node 2 is stopped
    Then the operator's export of node 2 with the Enterprise node is refused, saying "does not give this node every stream", and writes no file
    When the operator exports node 2 to "partial.backup" with the Enterprise node though it is not the cluster's whole
    And node 2's data directory is wiped
    Then the operator's export of node 2 with the Enterprise node is refused, saying "holds no log", and writes no file
