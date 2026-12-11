@prober @enterprise
Feature: The prober tells an operator whether a tenant can use the service
  An operator runs the prober (deploy/prober/probe.sh) every minute, as a tenant with its
  own key: it appends an event through the HTTP door, reads it back, reads its usage and
  deletes its stream. It passes while the service serves tenants, a node down included, and
  says in one line what failed when it does not; what it writes for the metrics collector is
  what the alert reads.

  @agents
  Scenario: The prober passes with a node down and fails on a key the door does not know
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    Then the prober passes as tenant "acme"
    When node 1 is killed
    Then the prober passes as tenant "acme"
    And the prober fails as tenant "bolt", saying in one line that the door answered 401
