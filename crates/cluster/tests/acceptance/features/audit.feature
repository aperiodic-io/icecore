@control @audit @enterprise
Feature: A tenant reads what was done to it in its audit stream
  With the audit log on, every action of the control plane on a tenant (created, a key issued
  or revoked, its class and retention set, deleted) and every delete of one of its streams is
  recorded once in the tenant's stream "<tenant>/_audit", in the order the cluster took them.
  The tenant reads it with its own keys and cannot write or delete it. A node killed while the
  actions are taken, and started again, adds no record twice and loses none.

  Scenario: An operator revokes a key, and the tenant reads that in its audit stream
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane, where the nodes keep an audit log
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator issues tenant "acme" key "k2"
    Then key "k2" appends 5 batches to stream "acme/session-1" and reads them from every node
    When node 0 is killed
    And the operator revokes key "k1" of tenant "acme"
    And the operator has tenant "acme" keep its streams 3600 seconds
    And key "k2" deletes stream "acme/session-1" through node 1
    And the killed node is started
    Then key "k2" reads its audit stream from every node within 20 seconds: "create_tenant, issue_key k1, issue_key k2, revoke_key k1, set_class, stream_deleted acme/session-1"
    And key "k2" is refused an append to stream "acme/_audit" and its delete on every node
    And the metrics of every node say no audit record is pending
    And the metrics of every node say only a node that led the control plane appended audit records

  Scenario: Without the audit log, nothing is recorded and the tenant's stream named so is its own
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator revokes key "k1" of tenant "acme"
    And the operator issues tenant "acme" key "k2"
    Then key "k2" appends 5 batches to stream "acme/session-1" and reads them from every node
    And key "k2" reads nothing of stream "acme/_audit" from any node
    And key "k2" appends 5 batches to stream "acme/_audit" and reads them from every node
