@agents @http @enterprise
Feature: A client with no SDK sends and reads a session over HTTP
  A tenant with `curl` or a script has no SDK and no codec. It posts each request of its
  session whole to the service's gateway and reads them back whole; the gateway is the
  session's writer and stores what each request adds, so the session takes a fraction of
  the bytes that were sent. What it wrote, the SDK reads, and the gateway holds nothing a
  restart loses. A client with the codec sends what each request adds, and retries it.

  Scenario: A session posted whole is stored once and read back whole
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 40 requests to stream "acme/session-1" as tenant "acme"
    Then a client with no SDK reads the session's requests from stream "acme/session-1" as tenant "acme", each whole
    And an event stream of stream "acme/session-1" as tenant "acme" carries the session's requests from the start
    And stream "acme/session-1" holds less than a tenth of the bytes the session sent
    And an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    When the gateway is killed and restarted
    Then a client with no SDK reads the session's requests from stream "acme/session-1" as tenant "acme", each whole

  Scenario: A session the client encoded is stored once however often its requests are sent
    A client with the codec sends what each request adds, under a key that names its batch.
    An answer lost on the way, or a gateway that died, is followed by the same request: it
    finds the event stored and stores it no second time.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with the codec posts a session of 40 requests to stream "acme/session-2" as tenant "acme", each twice with its key
    And the gateway is killed and restarted
    And the client with the codec posts the session's requests to stream "acme/session-2" as tenant "acme" again with their keys
    Then a client with no SDK reads the session's requests from stream "acme/session-2" as tenant "acme", each whole
    And stream "acme/session-2" holds less than a tenth of the bytes the session sent

  Scenario: The HTTP door refuses what is not the tenant's
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a writer appends 5 batches of 500 bytes to stream "other/session-9" with 2 copies
    Then the HTTP door answers 401 to a read of stream "acme/session-1" with no token
    And the HTTP door answers 403 to a read of stream "other/session-9" as tenant "acme"
    And the HTTP door answers 403 to a append of stream "other/session-9" as tenant "acme"
    And the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"

  Scenario: Every refusal says a code a client can branch on
    A refusal's body is `{"error", "code"}`: the words are for people, the code is one rule,
    so a client tells an idempotency-key conflict from the other 409s to come.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a writer appends 5 batches of 500 bytes to stream "other/session-9" with 2 copies
    Then the HTTP door answers 403 to a read of stream "other/session-9" as tenant "acme", saying code "forbidden"
    And the HTTP door answers 401 to a read of stream "acme/session-1" with no token, saying code "unauthorized"
    And the HTTP door answers 409 to a conflicting append of stream "acme/session-1" as tenant "acme", saying code "conflict"

  @http-page
  Scenario: A read answers with a bounded page however little its events take in the store
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts one request of 3 MiB 12 times to stream "acme/session-1" as tenant "acme"
    Then stream "acme/session-1" holds less than a tenth of the bytes the session sent
    And a client with no SDK reads the requests from stream "acme/session-1" as tenant "acme" in pages of less than 20 MiB

  @http-body
  Scenario: A client that sends a head and no body does not hold another append
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", holding 1 MiB of requests and waiting 2 s for a body
    When a client sends the head of a 1 MiB append to stream "acme/idle" as tenant "acme" and no body
    Then the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"
    And the client that sent no body is answered 408

  Scenario: A tail ends whole at its lifetime, and comes back from its last id with no gap and no duplicate
    A tail holds a place among its tenant's and the gateway's, read or not. It ends at
    `tail_max_ms`, and the client that comes back with its last id, as an `EventSource` does,
    goes on from there.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", ending tails at 3 s
    When a client with no SDK posts a session of 10 requests to stream "acme/session-8" as tenant "acme"
    Then a client that tails stream "acme/session-8" as tenant "acme" has its tail end whole within 10 seconds, and coming back with its last id gets the 3 events appended since, each once

  Scenario: A token's prefix reaches its streams at a boundary, and the gateway warns of one with no separator
    A prefix that ends in neither `/` nor `.` reaches the stream of its name and the names that
    go on from it with one: `acme` reaches `acme/...`, never `acme-corp/...`.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme"
    When a writer appends 5 batches of 500 bytes to stream "acme-corp/session-9" with 2 copies
    Then the HTTP door answers 403 to a read of stream "acme-corp/session-9" as tenant "acme"
    And the HTTP door answers 200 to a append of stream "acme/session-1" as tenant "acme"
    And the gateway's log warns that token prefix "acme" reaches past its name

  Scenario: A client that takes nothing of its answer is dropped, and the door serves on
    A tail, an export, an event stream or a proxied answer: a client that takes none of its
    bytes for `write_timeout_ms` gives back its connection and the places it held.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", dropping a client that takes nothing for 2 s
    When a client with no SDK posts a session of 120 requests to stream "acme/session-9" as tenant "acme"
    Then a client that tails stream "acme/session-9" as tenant "acme" and takes nothing for 6 seconds has its connection dropped before the stream's end
    And the gateway's log says "dropped a client that took nothing"
    And an event stream of stream "acme/session-9" as tenant "acme" carries the session's requests from the start
