@encryption @community
Feature: A node that must keep its data on an encrypted volume refuses any other
  Encryption at rest is the volume's: LUKS (dm-crypt) on bare metal, an encrypted
  StorageClass on Kubernetes (deploy/). An operator who sets `require_encrypted_volume` in a
  node's config is told at the start, and the node does not start, if its data directory is
  not on a dm-crypt device; it never writes a byte there first. Off by default.

  Scenario: A node told to require an encrypted volume does not start on a plain one, and starts once told not to
    Given a 1-node cluster with 4 MiB segments
    When a writer appends 20 batches of 1000 bytes with 1 copy
    And node 0 is killed
    And the operator sets "require_encrypted_volume" in node 0's config
    Then node 0 refuses to start, saying "is not on an encrypted volume"
    When the operator removes "require_encrypted_volume" from node 0's config
    And the killed node is started
    Then every acknowledged batch is held by all 1 nodes
