@from-time @http @enterprise
Feature: A client with no SDK reads a stream from a time
  A client asks for what happened since a time, as the SDKs can (`Start::Time`): a read or an
  event stream `?from_time=` (microseconds since 1970) starts at the first event a node stored
  at or after it, and reads on from its positions as from a cursor's.

  @agents
  Scenario: A read and an event stream from a time give what came after it, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 10 requests to stream "acme/t" as tenant "acme"
    And the time is noted
    And a client with no SDK posts a session of 5 requests to stream "acme/t" as tenant "acme"
    And node 1 is killed
    Then a client with no SDK reads the session's requests from stream "acme/t" from the noted time as tenant "acme", each whole
    And an event stream of stream "acme/t" from the noted time as tenant "acme" carries the session's requests
    And the HTTP door answers 400 to a read of stream "acme/t" from time "yesterday" as tenant "acme", saying code "bad_request"

  @agents
  Scenario: A read from a time before what retention kept starts at the first event kept
    Given a 3-node cluster with 1 MiB segments, where stream "acme/*" keeps 6 seconds as an extents class
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the time is noted
    And a client with no SDK posts a session of 10 requests to stream "acme/old" as tenant "acme"
    And 7 seconds pass
    And a client with no SDK posts a session of 5 requests to stream "acme/old" as tenant "acme"
    And retention has run on every node
    Then a client with no SDK reads the session's requests from stream "acme/old" from time 0 as tenant "acme", each whole
    And a client with no SDK reads the session's requests from stream "acme/old" from the noted time as tenant "acme", each whole
    When the time is noted
    And a client with no SDK posts a session of 3 requests to stream "acme/old" as tenant "acme"
    Then a client with no SDK reads the session's requests from stream "acme/old" from the noted time as tenant "acme", each whole
    And an event stream of stream "acme/old" from the noted time as tenant "acme" carries the session's requests
