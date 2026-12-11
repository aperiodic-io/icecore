# Run against nodes built without the `agents` feature (ci.yml's shard of nodes without it): `@no_agents`
# keeps them out of the shards, whose nodes have it. `@tenants`: the public exports leave them out
# (scripts/core-strip.toml), with the tenants.
@enterprise @no_agents
Feature: A node built without agents refuses agent settings and requests, by name
  A node built without the `agents` feature (the design notes §4.3) has no
  extents class, so a config or a tenant's class that asks for one is refused, by the setting's
  name, before the node writes anything, and an agent request is answered as one it does not
  know: never served as a plain class, never read as another request.

  Scenario: A node without agents refuses a config with an extents class, before it writes anything
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 0's config asks for an extents class "acme/*", with a data directory that does not exist yet
    Then node 0 refuses to start, saying "extents is not in this build"
    And node 0's data directory does not exist

  Scenario: A node without agents answers a request for an extents event as a request it does not know
    Given a 1-node cluster with 1 MiB segments
    Then a client asking node 0 for one event of stream "acme/session-1" is told the request is unknown
    When a writer appends 200 batches of 2000 bytes with 1 copy
    Then every acknowledged batch is readable from node 0

  # the design notes §7.1.2: no format names a brand, so a node without agents opens the data
  # directory a node with them wrote (shared features) and serves it unchanged: every batch, and a
  # reader's committed position. (A fork is the client's and the gateway's: on a node it is an
  # owned stream like any, which the build without agents serves.)
  Scenario: Nodes without agents serve the data directories nodes with agents wrote, unchanged
    Given nodes of the build with agents
    And a 3-node cluster with 1 MiB segments
    When a writer appends 200 batches of 2000 bytes with 3 copies
    And writer "w" of stream "churn" starts 20 times, an event each start, while a reader of group "g" reads along
    And the reader commits
    And node 0 is restarted on the build without agents
    And node 1 is restarted on the build without agents
    And node 2 is restarted on the build without agents
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
    And an event writer "w" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit

  # the design notes §7.1.3: a cluster's nodes are replaced by the build without agents one at a
  # time, under writes and reads, and one is rolled back. No acknowledged batch is lost, an
  # identical retry stays a duplicate, and a committed position resumes.
  Scenario: Each node is replaced by the build without agents under writes, then one is rolled back
    Given nodes of the build with agents
    And a 3-node cluster with 1 MiB segments
    When writer "w" of stream "churn" starts 20 times, an event each start, while a reader of group "g" reads along
    And the reader commits
    And each node in turn is restarted on the build without agents while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a retry of batch 3 of stream "s" is acknowledged by node 0
    And a cursor reads every batch of stream "s" from every node
    And an event writer "w" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit
    When node 2 is restarted on the build with agents while a writer appends with 2 copies
    And repair has run on every node
    Then every acknowledged batch is held by all 3 nodes
    And a cursor reads every batch of stream "s" from every node
