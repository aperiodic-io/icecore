@storage @enterprise
Feature: A compacted stream's newest values are bounded
  A compacted stream keeps every key's newest value in a node's RAM, and writes it whole to its
  snapshot. An operator caps the bytes of keys and values one compacted stream may hold
  (`compacted_stream_bytes_max`). Past it a put that would grow the map is refused before
  anything is stored, and the node's log says why; a put that does not grow it is taken. A
  stream already past a lower cap (an upgrade) still serves every value. The newest values of
  a stream too large for one answer are not sent: the node says to read the stream from a
  consumer.

  Scenario: A compacted stream at its cap refuses a new key and takes an overwrite of no more bytes
    Given a 1-node cluster with 1 MiB segments, where stream "state" is compacted, where a compacted stream holds at most 4 bytes
    When the SDK puts key 0 = 10 to stream "state"
    And the SDK puts key 1 = 11 to stream "state"
    Then the SDK is refused a put of key 2 = 12 to stream "state"
    And node 0's log says "past compacted_stream_bytes_max (4)"
    When the SDK puts key 0 = 20 to stream "state"
    Then the SDK reads the newest values of stream "state" as 0 = 20, 1 = 11

  Scenario: A stream past a cap lowered across a restart still serves its values, and only growth is refused
    Given a 1-node cluster with 1 MiB segments, where stream "state" is compacted
    When the SDK puts key 0 = 10 to stream "state"
    And the SDK puts key 1 = 11 to stream "state"
    And the SDK puts key 2 = 12 to stream "state"
    And the operator sets "compacted_stream_bytes_max" to 4 in node 0's config
    And node 0 is killed and restarted
    Then the SDK reads the newest values of stream "state" as 0 = 10, 1 = 11, 2 = 12
    And the SDK is refused a put of key 3 = 13 to stream "state"
    When the SDK puts key 0 = 20 to stream "state"
    Then the SDK reads the newest values of stream "state" as 0 = 20, 1 = 11, 2 = 12

  Scenario: The newest values of a stream too large for one answer say to read it from a consumer
    Given a 1-node cluster with 16 MiB segments, where stream "state" is compacted
    When stream "state" gets 100 keys with values of 65536 bytes
    Then asking node 0 for the newest values of stream "state" is answered "read the stream from a consumer"
