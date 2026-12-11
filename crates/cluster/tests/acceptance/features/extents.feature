@agents @extents
Feature: A session's re-sent context is stored once
  Every request of an agent repeats the conversation so far. An extents producer stores each
  request as a zstd frame with the request before it as its prefix, and an extents reader puts
  the requests back together. The broker stores the result as any events: they replicate, repair
  and survive a restart as such, and its retention trims them as such.

  @enterprise
  Scenario: A session's requests take a tenth of their bytes and come back whole, through a node's restart
    Given a 3-node cluster with 8 MiB segments
    When the SDK sends a session of 200 requests to stream "acme/session-1" as an extents producer
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And stream "acme/session-1" holds less than a tenth of the bytes the session sent
    When node 1 is killed and restarted
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte
    And an extents SDK reader that stops inside the session and resumes from its position reads every request of stream "acme/session-1" once
    And a reader without the SDK's state gets request 150 of stream "acme/session-1" from a node, byte for byte

  @community
  Scenario: Retention that cuts a session's stream leaves its reader whole requests, from the next reset on
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention, where stream "acme/*" retains 1 MiB
    When the SDK sends a session of 600 requests to stream "acme/session-2" as an extents producer that resets every 8 requests
    And retention has run on node 0
    Then an extents SDK reader of stream "acme/session-2" reads the session's newest requests whole, from a reset on, passing over fewer than 8
    And a reader without the SDK's state gets request 599 of stream "acme/session-2" from a node, byte for byte
    And a node answers that request 0 of stream "acme/session-2" is gone

  @enterprise
  Scenario: An extents producer whose append fails stops, and a new producer's requests are read
    Given a 3-node cluster with 8 MiB segments
    When the SDK sends a session of 20 requests to stream "acme/session-3" as an extents producer
    And stream "acme/session-3" is deleted through node 0
    Then the extents producer's next request fails, and it refuses every request after it
    When the SDK sends a session of 20 requests to stream "acme/session-3" as an extents producer
    Then an extents SDK reader reads the session's requests from stream "acme/session-3", byte for byte

  @enterprise
  Scenario: A class of sessions keeps a request with its bytes and closes a session gone idle
    Given a 3-node cluster with 1 MiB segments, where stream "acme/*" keeps 12 seconds as an extents class
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    Then the extents producer's next request fails, and it refuses every request after it
    When the SDK sends a session of 30 requests to stream "acme/session-1" as an extents producer that resets every 8 requests
    And 7 seconds pass
    And retention has run on every node
    Then an extents SDK reader reads the session's requests from stream "acme/session-1", byte for byte

  @community
  Scenario: A session stored in the codec's format version 1 is refused by its version, never read as other bytes
    Given a 1-node cluster with 8 MiB segments
    When stream "acme/old-session" holds a request an SDK of format version 1 stored
    Then an extents SDK reader of stream "acme/old-session" is refused, naming format version 1, and gets no request
    And a node refuses request 0 of stream "acme/old-session", naming format version 1

  @community
  Scenario: A session that rebuilds to more than a node rebuilds for one request is refused by the node, not decoded
    Each request is a few KiB as stored and 15 MiB as rebuilt. A node decodes at most 64 MiB for
    one request, as it reads at most 64 MiB of it stored; a larger session is read with the SDK.
    Given a 1-node cluster with 8 MiB segments
    When the SDK sends 5 requests of 15 MiB of zeros to stream "acme/zeros" as an extents producer that never resets
    Then a reader without the SDK's state gets request 3 of stream "acme/zeros" from a node, byte for byte
    And a node refuses request 4 of stream "acme/zeros", told "an arena that rebuilds to over 67108864 bytes"
