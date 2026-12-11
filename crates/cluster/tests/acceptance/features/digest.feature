@agents @digest @http @enterprise
Feature: A tenant proves a stream's history has not changed
  A tenant saves a stream's digest: a SHA-256 chain a writer log over its events, and a root
  over the chains (the design notes). Later, `icecore verify` reads the events itself and
  recomputes the chains, trusting nothing the service says of them. The stream may have grown
  since: what the digest covers must still be its start.

  Scenario: A digest saved verifies after the stream grows and a node is killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 40 requests to stream "acme/audit" as tenant "acme"
    And tenant "acme" saves the digest of stream "acme/audit", covering 40 events
    And a client with no SDK posts a session of 100 requests to stream "acme/audit" as tenant "acme"
    And node 1 is killed
    Then the CLI verifies stream "acme/audit" against the saved digest as tenant "acme"

  Scenario: A digest does not verify once the history it covers is changed
    A client with the codec names its own writer log, so the same log can be posted to a
    second stream with one event changed: the digest names no stream, and finds the log, all
    its events, and one of them not what it covered.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with the codec posts a session of 40 requests to stream "acme/audit" as tenant "acme", each twice with its key
    And tenant "acme" saves the digest of stream "acme/audit", covering 40 events
    And the client with the codec posts the session's requests to stream "acme/forged" as tenant "acme" with request 7 changed
    Then the CLI verifies stream "acme/audit" against the saved digest as tenant "acme"
    And the CLI does not verify stream "acme/forged" against the saved digest as tenant "acme", saying "the first 40 events are not those covered"
    And the CLI does not verify stream "acme/audit" against the saved digest with a head edited as tenant "acme", saying "the first 40 events are not those covered"
