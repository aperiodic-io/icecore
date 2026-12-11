@agents @gateway @enterprise
Feature: Tenants reach the cluster through the gateway and nothing else
  A tenant is given the gateway's address and a token. Its SDK talks to the gateway as it
  would to a node: it appends, reads, lists and deletes the streams under its prefix. The
  gateway holds nothing: a node may die behind it and the gateway itself may be killed, and
  what was acknowledged is still read back. The nodes themselves do not know the tenant.

  Scenario: A tenant's sessions survive a node's death and the gateway's restart
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 20 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" lists streams "acme/session-1" under "acme/" through every node
    And no node takes the token of tenant "acme" itself
    When node 1 is stopped
    And the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-2" with 2 copies
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2" under "acme/" through every node
    When node 1 is started
    And the gateway is killed and restarted
    Then the tenant "acme" reads 20 batches of stream "acme/session-1" from every node
    And the tenant "acme" reads 10 batches of stream "acme/session-2" from every node

  Scenario: A tenant follows more streams than its feeds would hold, with one feed, past a node's death
    A tenant's feeds are 4,096 at most, one a stream: a feed of several streams is one for any
    number of them. When the node it is on dies it ends, and the tenant opens it again with
    the streams it holds.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 5000 streams under "acme/follow-" with one feed
    Then a batch appended to each of 50 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 50 of those streams reaches the tenant's feed

  # `feed_wake_batch_ms`: a feed of several streams woken from idle waits a little before it
  # reads, so one pass takes every member that woke meanwhile.
  Scenario: A tenant's feed of several streams that waits after each wake still gets every batch, past a node's death
    Given nodes whose feeds of several streams wait 300 ms after a wake before they read
    And a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" follows 500 streams under "acme/follow-" with one feed
    Then a batch appended to one of those streams reaches the tenant's feed no sooner than 300 ms after its append began
    And a batch appended to each of 100 of those streams reaches the tenant's feed
    When the node the tenant's feed is on is killed
    Then the tenant's feed ends, and opened again with its streams it holds them all
    And a batch appended to each of 100 of those streams reaches the tenant's feed

  Scenario: A gateway whose config gives a tenant's token twice does not start
    One token is one tenant, with one rate and one ledger: a gateway checks its tokens once,
    for whichever doors it opens, and one with only its HTTP door refuses them as one with
    both does.
    Given a 3-node cluster with 1 MiB segments
    When the operator starts the service's gateway with only its HTTP door and tenant "acme"'s token given twice
    Then the gateway refuses to start, saying "a tenant's token is given twice", and nothing listens on its HTTP port

  Scenario: The gateway refuses what is not the tenant's
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When a writer appends 5 batches of 500 bytes to stream "other/session-9" with 2 copies
    Then the tenant "acme" is refused an append to stream "other/session-1" and nothing is stored
    And the tenant "acme" is refused a read and a live feed of stream "other/session-9"
    And the tenant "acme" is refused the status of every node and a live feed of every stream
    And the tenant "acme" is refused a list of the streams under "other/"
    When the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-1" with 2 copies
    Then the tenant "acme" commits a position in stream "acme/session-1" at its writer's batch 2, and is refused one that names a writer the stream does not have

  Scenario: A delete a node took and did not answer is said unknown, and not sent to another node
    A delete forgets the writers a stream has when it is applied. Sent again after a node took
    it, it would also forget a writer that started in between, whose batches were acknowledged.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    When the tenant "acme" appends 10 batches of 500 bytes to stream "acme/session-1" with 3 copies
    Then the tenant "acme" reads 10 batches of stream "acme/session-1" from every node
    When the node the gateway asks first about stream "acme/session-1" is frozen
    Then the tenant "acme"'s delete of stream "acme/session-1" is said to be of unknown outcome
    And every node but the one the gateway asks first about stream "acme/session-1" still serves its 10 batches
    When the frozen nodes run again
    Then within 30 seconds stream "acme/session-1" holds no batch on any node

  Scenario: A tenant claiming an owned stream through the gateway is refused
    An owner counts a majority of the stream's nodes, and the gateway is one door to them all:
    through it an owner would count one node's promise as a majority's. The gateway refuses
    the owner's requests, before any node takes one.
    Given a 3-node cluster with 1 MiB segments
    And a gateway where tenant "acme" holds a token for "acme/"
    Then the tenant "acme" taking stream "acme/session-1" over is refused, as the gateway serves no owned stream, and no node took a promise

