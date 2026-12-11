@agents @dev @community
Feature: One command runs a node and its door on a developer's machine
  A developer with no cluster and no config runs `icecore-gateway dev` in a directory. It keeps
  a Community node's data under `./.icecore`, serves the HTTP door on a loopback address, and
  prints the variables the quickstart reads: the door's URL and a key for the streams under
  `dev/`. What it acknowledged is still there after the process is killed and run again, with
  the same key. It serves beyond the machine only when told to with `--listen`.

  Scenario: icecore-gateway dev serves the quickstart and keeps what it acknowledged across a kill
    When the developer runs "icecore-gateway dev" in an empty directory
    Then it prints the door's URL on a loopback address, a key for the streams under "dev/" and the viewer's link
    And every dev block of the quickstart runs as it is printed, against what it printed
    When a client with no SDK appends 5 events to stream "dev/session-1" with the printed key
    And the developer's "icecore-gateway dev" is killed and run again in the same directory
    Then it prints the same key as before
    And a client with no SDK reads the 5 events from stream "dev/session-1" with the printed key
    And the HTTP door answers 403 to a read of stream "acme/session-1" with the printed key

  Scenario: icecore-gateway dev refuses an address beyond the machine without --listen
    When the developer runs "icecore-gateway dev" on address 0.0.0.0 in an empty directory
    Then it refuses to start, saying "Add --listen to serve beyond this machine", having written nothing
    And nothing listens on the port
    When the developer runs "icecore-gateway dev --listen" on address 0.0.0.0 in an empty directory
    Then a client with no SDK appends 5 events to stream "dev/session-1" with the printed key
