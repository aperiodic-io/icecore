@agents @owned @http @enterprise
Feature: A client with no SDK owns a stream over HTTP
  A tenant's client claims a session's stream through the service's gateway, which takes it
  over as the stream's owner on the client's behalf and holds that owner. The client's
  appends say its claim's epoch (`Icecore-Owner-Epoch`) and take the stream's next sequence
  numbers, 0, 1, 2 and on. A newer claim fences it. A gateway that does not hold the owner of
  the client's epoch (restarted, or another one) never appends under it: it answers 409
  `reclaim`, and the client claims again, holding every event acknowledged before.

  Scenario: A client claims a stream and its events take the next sequence numbers, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-1" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 5 events to stream "acme/session-1" over HTTP
    And client "first" appends 3 encoded events to stream "acme/session-1" over HTTP
    And node 2 is stopped
    And client "first" appends 5 events to stream "acme/session-1" over HTTP
    And client "second" claims stream "acme/session-1" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s next event to stream "acme/session-1" takes sequence number 13

  Scenario: An append answered is read at once by any reader, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    Then each of client "first"'s next 20 events to stream "acme/session-9" over HTTP is read at once by 2 readers as tenant "acme"
    When node 2 is stopped
    Then each of client "first"'s next 10 events to stream "acme/session-9" over HTTP is read at once by 2 readers as tenant "acme"

  Scenario: A second claim fences the first
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-2" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 4 events to stream "acme/session-2" over HTTP
    And client "second" claims stream "acme/session-2" over HTTP as tenant "acme", holding every event acknowledged
    Then client "first"'s next append to stream "acme/session-2" over HTTP is answered 409, saying code "fenced" and client "second"'s epoch
    When client "second" appends 2 events to stream "acme/session-2" over HTTP
    Then client "first"'s next append to stream "acme/session-2" over HTTP is answered 409, saying code "fenced" and client "second"'s epoch

  Scenario: A restarted gateway answers reclaim, and a claim again holds every event acknowledged
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-3" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 6 events to stream "acme/session-3" over HTTP
    And the gateway is killed and restarted
    Then client "first"'s next append to stream "acme/session-3" over HTTP is answered 409, saying code "reclaim"
    When client "first" claims stream "acme/session-3" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 2 events to stream "acme/session-3" over HTTP
    Then client "first"'s next event to stream "acme/session-3" takes sequence number 8

  Scenario: An append that expects another sequence number is refused, and stores nothing
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-4" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 3 events to stream "acme/session-4" over HTTP
    Then client "first"'s append to stream "acme/session-4" over HTTP expecting sequence number 2 is answered 409, saying code "seq_mismatch" and next sequence number 3
    And client "first"'s append to stream "acme/session-4" over HTTP expecting sequence number 3 is answered 200
    When client "second" claims stream "acme/session-4" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s next event to stream "acme/session-4" takes sequence number 4

  Scenario: A deleted stream's owner is told it is deleted
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-5" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 3 events to stream "acme/session-5" over HTTP
    And stream "acme/session-5" is deleted over HTTP as tenant "acme"
    Then client "first"'s next append to stream "acme/session-5" over HTTP is answered 404, saying code "deleted"
    When client "second" claims stream "acme/session-5" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s next event to stream "acme/session-5" takes sequence number 0

  Scenario: Everyone reads and tails back an owned stream's events, plain and encoded, over two claims and with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-6" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 3 events to stream "acme/session-6" over HTTP
    And client "first" appends 2 encoded events to stream "acme/session-6" over HTTP
    And client "second" claims stream "acme/session-6" over HTTP as tenant "acme", holding every event acknowledged
    And client "second" appends 2 encoded events to stream "acme/session-6" over HTTP
    And client "second" appends 1 events to stream "acme/session-6" over HTTP
    And node 2 is stopped
    Then a read of stream "acme/session-6" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order
    And a tail of stream "acme/session-6" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order

  Scenario: A claim is told the stream's checkpoint and the handoff left last, with a node down
    A client writes a checkpoint of its state, then hands the stream off with a note. The next
    claim, by whoever claims, is told both, and everyone reads both back as events.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 2 events to stream "acme/session-9" over HTTP
    And client "first" writes a checkpoint to stream "acme/session-9" over HTTP
    And client "first" appends 1 events to stream "acme/session-9" over HTTP
    And client "first" hands stream "acme/session-9" off to "reviewer" over HTTP, noting "over to you"
    And node 2 is stopped
    And client "second" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s claim of stream "acme/session-9" was told its checkpoint and client "first"'s handoff to "reviewer", noting "over to you"
    And client "first"'s next append to stream "acme/session-9" over HTTP is answered 409, saying code "fenced" and client "second"'s epoch
    And a read of stream "acme/session-9" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order
