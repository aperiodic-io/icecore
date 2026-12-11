@list @enterprise
Feature: A tenant lists its streams
  A tenant has a stream per session and no other record of them. It asks any node for the
  streams under its prefix and gets every one that holds something, in order, wherever in the
  cluster each is stored: not another tenant's, and not one it deleted.

  Scenario: A tenant lists its sessions through any node, with a node killed
    Given a 5-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-2" with 2 copies
    And the tenant "acme" appends 3 batches of 500 bytes to stream "acme/session-3" with 2 copies
    And a writer appends 5 batches of 500 bytes to stream "other/session-9" with 2 copies
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2, acme/session-3" under "acme/" through every node
    And the tenant "acme" is refused a list of the streams under "other/"
    When a node that stores stream "other/session-9" is killed
    Then the tenant "acme" lists streams "acme/session-1, acme/session-2, acme/session-3" under "acme/" through every node that is up
    When the killed node is started
    And the tenant "acme" deletes stream "acme/session-2" through node 0
    Then the tenant "acme" lists streams "acme/session-1, acme/session-3" under "acme/" through every node
    And the operator's command lists streams "acme/session-1, acme/session-3, other/session-9"

  @list-down
  Scenario: A list through a node that missed a session is whole or refused, never short
    Given a 3-node cluster with 1 MiB segments
    When node 2 is stopped
    And a writer appends 3 batches of 500 bytes to stream "acme/session-1" with 2 copies
    And node 2 is started
    And node 0 is stopped
    And node 1 is stopped
    Then a list of the streams under "acme/" through node 2 names "acme/session-1" or is refused

  # The session leaves RAM before its age limit (its segment sealed by the writer's batches),
  # so a node lists it from its summary on disk, by the age the tenant's class gives it.
  @list-expired
  Scenario: A tenant's session past the age its class keeps is not listed, idle on disk
    Given a 3-node cluster with 1 MiB segments, where idle streams leave RAM, where the nodes keep the control plane
    When the operator creates tenant "acme" and issues it key "k1"
    And the operator has tenant "acme" keep its streams 15 seconds
    Then key "k1" appends 5 batches to stream "acme/session-1" and reads them from every node
    And the operator's command lists streams "acme/session-1"
    When a writer appends 1100 batches of 1000 bytes to stream "s" with 3 copies
    And 17 seconds pass
    Then the operator's command lists streams "s"
