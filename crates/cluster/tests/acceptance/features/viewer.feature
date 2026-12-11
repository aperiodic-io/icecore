@agents @viewer @http @enterprise
Feature: A page follows a stream through a share link
  A tenant shares one stream as a read-only link, for a week at most. A page with the link and
  no token reads, tails and digests exactly that stream through the service's gateway, from an
  origin the operator lists in `cors_origins`. The link reads nothing else and writes nothing,
  and it is refused once it expires, or once the key that gave it is revoked: a page that
  follows it is told so. A link names its key by the digest of its secret, never the
  secret. A new `share_secret` refuses every link at once, the emergency stop. The gateway
  keeps no record of a link: one given before a restart reads after it.

  Scenario: A share link follows its stream from a page, through the gateway's restart and a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 3 requests to stream "acme/session-1" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3600 seconds as link "l"
    Then a page from "https://app.example" loads the viewer
    When a page from "https://app.example" follows stream "acme/session-1" with link "l"
    And a client with no SDK posts a session of 2 requests to stream "acme/session-1" as tenant "acme"
    Then the page has 5 events of stream "acme/session-1", and the gateway allowed its origin
    When the gateway is killed and restarted
    And node 2 is stopped
    Then a page from "https://app.example" reads 5 events of stream "acme/session-1" with link "l"

  Scenario: A share link reads nothing but its stream, and writes nothing
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 1 requests to stream "acme/session-1" as tenant "acme"
    And a client with no SDK posts a session of 1 requests to stream "acme/session-10" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3600 seconds as link "l"
    Then link "l" is refused 403 reading stream "acme/session-10"
    And link "l" is refused 403 tailing stream "acme/session-2"
    And link "l" is refused 403 digesting stream "acme/session-10"
    And link "l" is refused 403 posting to stream "acme/session-1"
    And link "l" is refused 403 deleting stream "acme/session-1"
    And link "l" is refused 403 claiming stream "acme/session-1"
    And link "l" is refused 403 sharing stream "acme/session-1"
    And a page from "https://app.example" reads 1 events of stream "acme/session-1" with link "l"
    And a page reads the digest of 1 events of stream "acme/session-1" with link "l"

  Scenario: A share link is refused once it expires, and a page following it is told so
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 1 requests to stream "acme/session-1" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3 seconds as link "l"
    And a page from "https://app.example" follows stream "acme/session-1" with link "l"
    Then a page from "https://app.example" reads 1 events of stream "acme/session-1" with link "l"
    And the page's tail of 1 events ends, saying why, within 30 seconds
    And link "l" is refused 401 reading stream "acme/session-1"

  Scenario: A share link a key gave holds none of its secret, dies with the key, and dies with the secret
    Given a 3-node cluster with 1 MiB segments, where the nodes keep the control plane
    And the service's gateway with no tenant's token of its own, giving share links and answering pages from "https://app.example"
    When the operator creates tenant "acme" and issues it key "k1"
    And a client with no SDK posts a session of 2 requests to stream "acme/session-1" with key "k1"
    And key "k1" shares stream "acme/session-1" for 3600 seconds as link "l"
    And key "k1" shares stream "acme/session-1" for 3600 seconds as link "m"
    Then link "l" shows nothing of key "k1"'s secret
    And a page from "https://app.example" reads 2 events of stream "acme/session-1" with link "l"
    When a page from "https://app.example" follows stream "acme/session-1" with link "l"
    And the operator revokes key "k1" of tenant "acme"
    Then the page's tail of 2 events ends, saying why, within 40 seconds
    And link "l" is refused 401 reading stream "acme/session-1"
    When the operator gives the gateway a new share_secret and restarts it
    Then link "m" is refused 401 reading stream "acme/session-1"

  Scenario: A preflight from a listed origin is allowed, and one from another origin is not
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    Then a preflight from "https://app.example" is answered 204, allowing that origin
    And a preflight from "https://evil.example" is answered 403, allowing no origin
