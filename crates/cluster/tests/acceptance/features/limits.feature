@limits @enterprise
Feature: A tenant's appends are held to its rate, and no one else's
  A token may carry an append rate. Over it, the tenant's appends wait their turn; past what an
  append may wait they are refused before anything is stored, with an answer the client
  retries. Nothing acknowledged is lost, and a writer without a limit is not held. The rate is
  one for the cluster: one node counts it, whichever gateway or node the appends come by.

  Scenario: A tenant over its rate is slowed, then refused and retried, and loses nothing
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When the tenant "acme" appends 16 batches of 10000 bytes to stream "acme/session-1" through node 0, one at a time
    Then that took at least 800 ms
    And node 0's metrics count appends under "acme/" that waited for its rate
    When the tenant "acme" appends 150 batches of 1000 bytes to stream "acme/session-2" through node 0, all at once
    Then node 0's metrics count appends under "acme/" that were refused for its rate
    And the tenant "acme" reads 16 batches of stream "acme/session-1" from every node
    And the tenant "acme" reads 150 batches of stream "acme/session-2" from every node

  Scenario: A writer without a limit is not held while a tenant is over its rate
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When the tenant "acme" appends 150 batches of 1000 bytes to stream "acme/session-1" through node 0, all at once
    And a writer appends 100 batches of 1000 bytes to stream "other/session-9" with 2 copies
    Then node 0's metrics count appends under "*" that neither waited for nor were refused for a rate
    # (acknowledged on 2 nodes: the third has it once its copy arrives or repair brings it)
    When repair has run on every node
    Then a cursor reads every batch of stream "other/session-9" from every node

  @gateway @agents
  Scenario: A tenant's rate at the gateway is one, whichever door its appends come by
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/" at 1 KiB a second
    When the SDK appends 8 KiB of random bytes to stream "acme/session-1" through the service's gateway as tenant "acme"
    Then the HTTP door answers 429 to a append of stream "acme/session-2" as tenant "acme"

  Scenario: A tenant appending through two nodes at once is held to its one rate, with a node down
    Given a 3-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" at 40 KiB a second and peers have their own token
    When node 2 is killed
    And the tenant "acme" appends batches of 1000 bytes through nodes 0 and 1 at once for 4 seconds
    Then what was acknowledged in those seconds is at most 40 KiB a second with its burst, and at least half of that

  @gateway @agents
  Scenario: A tenant appending through two gateways at once is held to its one rate, with a node down
    Given a 3-node cluster with 1 MiB segments
    And two of the service's gateways where tenant "acme" holds a token for "acme/" at 16 KiB a second
    When node 0 is killed
    And clients with no SDK post events of 1 KiB as tenant "acme" through both gateways at once for 4 seconds
    Then what was acknowledged in those seconds is at most 16 KiB a second with its burst, and at least half of that
