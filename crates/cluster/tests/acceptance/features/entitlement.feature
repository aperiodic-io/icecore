@enterprise @entitlement
Feature: The Enterprise edition goes by a signed entitlement and gates only paid expansion
  The operator mounts the vendor's signed entitlement file and names it in every node's config.
  It names the customer, an expiry, and the most tenants the cluster may have (its node count is
  kept in the file and not enforced: a cluster of any size is Core). The nodes read it at start
  and again on a timer, and say in their metrics how long it has left. Once it has expired, or
  with no valid one, a new tenant is refused with a clear error. Writes, reads, a node joining,
  the tenants that exist and their keys go on as before. A file the nodes can no longer read
  leaves them on the last valid one.

  Scenario: The vendor signs an entitlement with the command line and the nodes go by it
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the vendor signs an entitlement for 1 tenants and 3 nodes that expires in 3600 seconds with its key
    And the nodes go by the vendor's entitlement
    Then the vendor signing an entitlement that expired 10 seconds ago is refused, told "expired already"
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And every node's metrics say its entitlement has more than 3000 seconds left within 15 seconds
    And the operator creating tenant "bolt" is refused, told "allows 1 tenants"

  Scenario: An expired entitlement keeps serving and refuses a new tenant
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the nodes go by an entitlement for 2 tenants and 3 nodes that expires in 3600 seconds
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And every node's metrics say its entitlement has more than 3000 seconds left within 15 seconds
    When the entitlement is replaced by one for 2 tenants and 3 nodes that expired 10 seconds ago
    Then every node's metrics say its entitlement has expired within 15 seconds
    And every node's log says "new tenants are refused" within 15 seconds
    And the operator creating tenant "bolt" is refused, told "expired"
    And key "k1" appends 5 batches to stream "acme/session-2" and reads them from every node
    When the operator issues tenant "acme" key "k2"
    Then key "k2" appends 5 batches to stream "acme/session-3" and reads them from every node

  Scenario: A node with no entitlement infrastructure reachable keeps its last policy
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the nodes go by an entitlement for 2 tenants and 3 nodes that expires in 3600 seconds
    When the entitlement file can no longer be read
    Then every node's log says "entitlement not read" within 15 seconds
    When the operator creates tenant "acme" and issues it key "k1"
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And every node's metrics say its entitlement has more than 3000 seconds left within 15 seconds
    When node 0 is killed and restarted
    Then key "k1" appends 5 batches to stream "acme/session-2" and reads them from every node

  Scenario: An expired entitlement does not refuse a node joining, and the cluster keeps its data
    Given a 3-node cluster with 1 MiB segments
    And the nodes go by an entitlement for 2 tenants and 5 nodes that expired 10 seconds ago
    When a writer appends 30 batches of 1000 bytes to stream "session-1" with 3 copies
    And 1 nodes are added to the cluster
    Then the operator giving every node the list of all 4 nodes is taken by all of them
    And every node's metrics say its entitlement has expired within 15 seconds
    When the cluster has settled
    Then a cursor reads every batch of stream "session-1" from every node

  # Expiry gates growth, never data: a node restarted after the entitlement expired starts,
  # and every batch acknowledged before and after the expiry is served by every node.
  Scenario: A node killed and restarted after the entitlement expired loses no acknowledged batch
    Given a 3-node cluster with 1 MiB segments
    And the nodes go by an entitlement for 2 tenants and 3 nodes that expires in 3600 seconds
    When a writer appends 30 batches of 1000 bytes with 3 copies
    And the entitlement is replaced by one for 2 tenants and 3 nodes that expired 10 seconds ago
    Then every node's metrics say its entitlement has expired within 15 seconds
    When the writer appends 30 more batches
    And node 0 is killed and restarted
    Then every node's metrics say its entitlement has expired within 15 seconds
    When the writer appends 30 more batches
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
