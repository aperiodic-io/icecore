@agents @owned @http @enterprise @fork
Feature: A client forks an owned stream through the gateway
  A tenant's client forks a session's owned stream A at a sequence number `at` into a new
  owned stream B (`POST /v1/streams/<A>/fork {"at": n, "to": B}`). The gateway copies A's
  first `at` committed events into B, each at its number, writes a fork event naming A and
  `at` at sequence number `at`, and holds B's owner for the client, whose own events go on at
  `at + 1`. Asked again after a crash, the fork goes on where the copy got to and gives the
  same B; asked again once it finished, it finds B whole and leaves its owner be. Only an
  owned stream is forked, only within one tenant, and only to a stream that is no other's.

  Scenario: A fork reads as the stream's first events, then its fork event, then its own
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/a" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 5 events to stream "acme/a" over HTTP
    And client "fork" forks stream "acme/a" at 3 to stream "acme/b" over HTTP as tenant "acme"
    And client "fork" appends 2 events to stream "acme/b" over HTTP
    And client "first" appends 1 event to stream "acme/a" over HTTP
    Then forking stream "acme/a" at 3 to stream "acme/b" over HTTP as tenant "acme" finds it whole
    And forking stream "acme/a" at 2 to stream "acme/b" over HTTP as tenant "acme" is answered 409, saying code "conflict"
    And forking stream "acme/a" at 9 to stream "acme/c" over HTTP as tenant "acme" is answered 409, saying code "beyond_end"
    When client "fork" appends 1 event to stream "acme/b" over HTTP
    Then a reader of stream "acme/b" reads the first 3 events of stream "acme/a", the fork event, and 3 more

  Scenario: The gateway killed mid-fork, then the fork asked again, gives the same stream
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When agent "writer" takes stream "acme/big" over
    And agent "writer" appends 1600 events of 4 KiB to stream "acme/big"
    And client "fork" forks stream "acme/big" at 1500 to stream "acme/copy" over HTTP as tenant "acme", and the gateway is killed and restarted while it copies
    Then a reader of stream "acme/copy" reads a prefix of the fork of the first 1500 events of stream "acme/big", as far as the node that copies it got
    When client "fork" forks stream "acme/big" at 1500 to stream "acme/copy" over HTTP as tenant "acme", and claims it if the node finished it
    And client "fork" appends 1 event to stream "acme/copy" over HTTP
    Then a reader of stream "acme/copy" reads the first 1500 events of stream "acme/big", the fork event, and 1 more

  Scenario: A fork to or from another tenant's stream is refused
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenants "acme" and "bolt" hold tokens for "acme/" and "bolt/"
    When client "first" claims stream "acme/a" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 2 events to stream "acme/a" over HTTP
    Then forking stream "acme/a" at 1 to stream "bolt/b" over HTTP as tenant "bolt" is answered 403, saying code "forbidden"
    And forking stream "acme/a" at 1 to stream "bolt/b" over HTTP as tenant "acme" is answered 403, saying code "forbidden"
    And no node holds a stream under "bolt/"

  Scenario: A fork of a plain stream, and a fork to one, are refused
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 3 requests to stream "acme/plain" as tenant "acme"
    And client "first" claims stream "acme/a" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 2 events to stream "acme/a" over HTTP
    Then forking stream "acme/plain" at 1 to stream "acme/b" over HTTP as tenant "acme" is answered 409, saying code "not_owned"
    And no node holds a stream under "acme/b"
    And forking stream "acme/a" at 1 to stream "acme/plain" over HTTP as tenant "acme" is answered 409, saying code "exists"
    And a client with no SDK reads the session's requests from stream "acme/plain" as tenant "acme", each whole

  Scenario: A tenant forks a stream with the CLI and is told the fork's owner, or why not
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/a" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 5 events to stream "acme/a" over HTTP
    And the CLI forks stream "acme/a" at 3 to stream "acme/b" as tenant "acme", told the fork's epoch and its next sequence number 4
    Then the CLI forking stream "acme/a" at 3 to stream "acme/b" as tenant "acme" is told it is whole
    And the CLI forking stream "acme/a" at 9 to stream "acme/c" as tenant "acme" is refused, saying "409 Conflict"
    And a reader of stream "acme/b" reads the first 3 events of stream "acme/a", the fork event, and 0 more
