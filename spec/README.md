# Formal verification

What is checked, with which tool, to what bound, and what is left out. Every check runs in CI
on each pull request (`icecore-models`, the Rust model checker of `private:crates/models`, in the `tla`
job; Kani in `kani`, a crate's proofs again when the files they reach change, and all of them in
`nightly.yml`; the property and model tests in `test`), with bigger bounds in
`nightly.yml`, which runs when someone dispatches it, not on a schedule; `formal-coverage` fails a pull request whose changed code no property or model
test runs (below). The TLA+ specs and TLC went in an earlier change: each protocol model is a Rust model in
`private:crates/models`, named here by the model and its file (`Retire` in
`private:crates/models/src/store.rs`), and `private:scripts/spec-paths.py check` fails on any path this file cites
that the tree lacks.

**What the public tree holds.** The protocol models (`private:crates/models`) and the Enterprise node
(`crates/cluster`: replication, repair, placement, the control plane, tenants, the archive) are
private. The public export names each path it does not hold `private:` (`private:scripts/brand-export.sh`):
those rows record what is checked, and the public tree cannot run them. What it runs: the property
and model tests (`props`, `model` modules) of `crates/storage`, `crates/node`, `crates/wire` and
the clients, the Kani proofs in `crates/storage` and `crates/node`, and the fuzz targets in `fuzz/`.

| Part | Tool | Why this tool | Where |
|---|---|---|---|
| Crash recovery of one segment, group commit, write caching | `icecore-models` | Exhaustive interleavings of writes, writeback in any order, power loss and media damage; small state spaces, no infrastructure | `SegmentLog` (`private:crates/models/src/storage.rs`) |
| Segment roll, directory fsyncs, the two-slot manifest | `icecore-models` | A power loss between any two steps of a multi-file protocol | `SegmentRoll` (`private:crates/models/src/storage.rs`) |
| The write gate: new writes refused before the disk is full, repair, retention and deletes not | `icecore-models` (`WriteGate`), proptest | Appends, replicates, repair and retention interleave with a disk another writer fills; the gate's admission against a reference | `private:crates/models/src/gate.rs`, `gate::props`, `node::props_gate`, `node::tests::model_acked::under_the_write_gate_*` |
| Decoders of records, manifest slots and index files | Kani | Bounded proofs over every byte pattern, at the code itself | `#[cfg(kani)] mod proofs` in `crates/storage/src/{record,log}.rs` |
| A manifest is whole (TigerStyle R1, paired): segment ids strictly increasing, generations never decreasing (the open adopts a missed segment of the generation before the next one), both below the next ones, every segment but the last sealed, each sealed one ending where the next begins | proptest, unit | Refused on open as `Corrupt` (`open_manifest`: bytes from disk, damage its checksum missed, never an assertion), asserted before every write (`write_manifest`: what the log made itself); each of seven damages of a real log's manifest refused, a damaged one never written, and every write of every storage test checked | `log::props_manifest::{a_manifest_that_is_not_whole_is_refused_on_open, the_log_never_writes_a_manifest_that_is_not_whole, a_log_that_adopts_a_segment_of_the_generation_before_opens_again}` |
| The Enterprise entitlement: what a node allows with a valid, expired, missing or unreadable file; its file's decoder | `icecore-models` (`Entitlement`), proptest, Kani | A file changes under a running node at any time; the decoder reads bytes an operator mounts | `private:crates/models/src/entitlement.rs`, `entitlement::props`, `node::props_entitlement`, `#[cfg(kani)] mod proofs` in `private:crates/cluster/src/entitlement.rs` |
| Leaderless appends at k of n, failure domains, retries, conflicts, repair, dedup, write caching, `Client::end` | `icecore-models` | The protocol's failure modes are interleavings of messages, power losses and disk losses across nodes | `Replication` (`private:crates/models/src/mesh_a.rs`) |
| Reader-group positions and compacted streams across nodes; cursor reads with failover | `icecore-models` | Commits and batches reach nodes in any order | `Positions`, `Resume` (`private:crates/models/src/consumers.rs`) |
| A reader's cursor bounded across writer starts: a writer's epochs folded into one entry, older epochs fenced | `icecore-models`; proptest against the store (`store::tests::model_fence`: the fence of a writer beside two others, one of them next to it in order, so its lookup is of its own logs only: an earlier change); a model test of the SDK past `MAX_CURSOR_LOGS` starts | 3 nodes, 2 epochs of a writer sending at any time, 1 batch each (2 nightly) | `CursorBound` (`private:crates/models/src/cursor.rs`) |
| A reader's cursor bounded across writers that never come back: a log retention took all of on every node, by a round of answers per node and one more, dropped unfenced (`Forget`) | Rust model checker (`private:crates/models`, `cursor.rs`); proptest of the SDK's `forget` (Rust, and its Go port) | 3 nodes, 2 copies, 2 epochs, 1 batch each, retention on each node; a node starting with nothing on 2 nodes | `private:crates/models/src/cursor.rs` |
| Live subscriptions: the start point, per-log order, held batches, per-stream watch and damage stop | `icecore-models` (`LiveFeed`, `TailWatch`) | Batches become durable out of order around the moment a feed starts; per-stream `Store::watch` with interleaved streams and disk damage | `private:crates/models/src/livefeed.rs` (`LiveFeed` (`private:crates/models/src/livefeed.rs`)) |
| A compacted stream's map capped at `compacted_stream_bytes_max`, and `Latest` past one frame | model test, acceptance | `node::model_compacted_cap`: client puts, peers' copies and repair (fenced or not), and byte-identical retries in any order, against a reference map of each key's value. A put that would grow the map past the cap is refused; one that does not grow it, a retry and a copy are taken; the map serves what the reference holds, past the cap too (failed first: growth taken; then a retry of a put whose key shrank since was refused, now taken by `restorable`). `latest_past_one_frame_says_to_read_the_stream_from_a_consumer`. `features/compacted-cap.feature`: refusal and overwrite; a cap lowered across a restart, the stream past it serving and refusing only growth; `Latest` past a frame. Not verified: puts in flight together may pass the check together (it is before the batch is applied), a few over the cap; a value's pinned batch is not counted. | `crates/node/src/node.rs` (`Compact`), `crates/node/src/node/append.rs` (`compacted_full`), `crates/node/src/node/rpc.rs` (`Latest`), `crates/cluster/src/node/replicate.rs` (`append_timed`) |
| A tenant's reader groups held to its class's `position_groups_max` (control-plane state format 8) | model test, property test, acceptance | `node::model_position_groups::a_tenant_commits_under_its_quota_of_groups_and_its_groups_commit_on`: a tenant's key and the cluster's token commit under groups across the tenant's streams in any order, against a reference set; a new group past the quota is refused saying so, a held one commits on, the cluster's token is not held to it (failed first: every group taken). `commits_in_flight_together_pass_the_quota_by_at_most_their_number`: 6 new groups at once from one under the quota land at most 6 over it, and none after. `tenants::a_snapshot_that_is_not_one_is_refused` (the lowest format that holds a state) and `a_list_takes_its_room_once_and_an_older_snapshot_reads_without_one` (the format sequence): 8 once a class sets it, refused by a reader of 7, a format 7 state read as it is. `features/control.feature`: a quota of 2, the third group refused, across a node's kill and restart, a held group committing on. Not verified (stated): each node counts its own positions, so commits of new groups in flight together, here or on other nodes, pass the quota by as many as are in flight. | `crates/node/src/node/status.rs` (`groups_room`), `crates/node/src/node/rpc.rs` (`Control::Commit`), `crates/wire/src/control.rs` (`Class::position_groups_max`), `private:crates/cluster/src/tenants.rs` (`State::format`) |
| A feed's batches held behind gaps capped at `max_held_batches_per_feed` | property test, acceptance | `node::props_many_feed::a_feed_ends_past_its_held_batches_and_sends_none_out_of_order`: a writer leaves a gap and writes on while another's batches wake the feed; it holds up to the cap, sends nothing of the gapped log, and past the cap ends with an error naming it (failed first: it held on); opened again while the gap stays, it holds afresh from none and goes on until the cap's worth more, so no loop of opens. `features/feed-gaps.feature`: a cap of 4, the feed ends saying why, and the node logs it. A feed of one stream reads each log in sequence from the store and holds none. No protocol model: one feed's own bound, an end the client already handles. | `crates/node/src/node/feed.rs` (`max_held_batches_per_feed`) |
| A stream's writer logs capped at `max_writer_logs_per_stream` for a client's append | model test, acceptance | `node::model_writer_logs`: client appends, peers' copies and repair (`store_local`, fenced or not), and byte-identical retries in any order, against a reference set of the stream's live logs. A client opens logs up to the cap and is refused past it; a log held takes more; a retry of what is stored is a duplicate; a copy is never refused (failed first: a third log was taken at a cap of 2). `features/writer-logs.feature`: a cap of 2, a new writer refused and logged, a retry taken, across a kill and restart. No protocol model: one node's admission of one batch, checked before any side effect. Not verified: appends that open logs at once may pass the check together (it is not under `begin_local`'s lock), a few over the cap. | `crates/node/src/node/append.rs` (`logs_full`), `crates/node/src/store/write.rs` (`opens_past`), `crates/cluster/src/node/replicate.rs` (`append_timed`) |
| A status cut at `STATUS_LOGS` logs, saying how many there are (`logs_total`, peer protocol 10) | proptest, unit, acceptance | `proto::props_status`: `logs_total` round-trips, an answer without it (a node of 9) reads as 0, and a status of `STATUS_LOGS` frontiers at the longest names, every character escaped, fits `MAX_FRAME_BYTES`. `node::status::props`: a node names the first logs in order up to its cap and counts them all (failed first: no `logs_total`). `features/dormant.feature`: 5000 writer logs, a restart, then a status of the first 4096 and 5000. No protocol model: one answer, no interleaving. | `crates/wire/src/proto.rs` (`Status`, `STATUS_LOGS`), `crates/node/src/node/status.rs` |
| A feed's request without a position (log mode: of every stream, or one stream from its start or from now by the node's log; deleted with `PEER_PROTOCOL` 6) | proptest, unit, acceptance | `proto::props::a_feed_s_request_names_a_stream_and_a_cursor_or_is_refused`: any stream and cursor round-trip through `Subscribe::decode` (an older client's `from_start` beside them too), and the same request without its stream, without its cursor or with a null stream is refused, saying what a feed needs. `node::props_damage::a_feed_without_a_stream_and_a_cursor_is_refused`: the node answers each such body with one error frame and nothing else (failed first: the node served the log feed and never answered). `features/tail.feature`: every node of a cluster refuses them, and a tail from a cursor still reads. No protocol model: the request is refused at its decode, before any step of a feed, so there is no interleaving to check; the cursor feed it leaves is `CursorFeed`'s. | `crates/wire/src/proto.rs` (`Subscribe`) |
| A live feed of a set of streams, added to and removed from while it runs (modelled before it is built) | Rust model checker (`private:crates/models`, `multifeed.rs`) | 2 streams, 3 batches each, 3 adds and removes, a wire of 4 (4 batches, 5 ops nightly). Each rule turned off fails: arming before reading (`NothingMissed`), an add arming and waking the feed (`NothingMissed`), the start fixed at the add (`InOrder`), and a send that checks the member's generation, not only its membership (`InOrder`) | `private:crates/models/src/multifeed.rs`. The code is `LocalNode::many_feed`, checked against it by `props_many_feed` (node). The linger after a wake (`feed_wake_batch_ms`) needs no change to the model: it only puts the feed's next step later, among the writes, adds and removes the checker already interleaves at any point; `props_many_feed` runs with it on (1-19 ms) and off, and `a_feed_woken_from_idle_waits_its_linger_and_reads_what_woke_meanwhile` checks the wait itself |
| A feed of a set of streams on a node that holds only some of them, the rest carried for it by their nodes (modelled before it is built) | Rust model checker (`private:crates/models`, `multirelay.rs`) | 2 streams on 2 peers, 2 batches each, 3 adds and removes, one peer gone, pipes and the reader's wire of 3 (3 batches, 5 ops nightly). Each peer is a `MultiFeed` that answers each change at once. Each rule turned off fails: a stream's changes kept on its first pipe while that pipe lives (`InOrder`), a remove told when the peer's answer is passed on (`NoneAfterRemove`), and the reader's feed ended when a pipe ends (`Delivered`) | `private:crates/models/src/multirelay.rs`. The gateway's frames door (`Gateway::feed_many`) is this relay with one pipe, which a stream's changes always take: its members outside the tenant's prefixes never reach a node. Not modelled: a key revoked (each frame is checked before it is passed on, as `relay_feed` does: `props_control`) |
| Replicates coalesced per peer (`Kind::ReplicateMany`, the batched-appends plan, item 4; modelled before it is built) | `icecore-models` (`ReplicateMany`) | One origin and one peer, 2 batches, 2 retries or hedges (two copies of a batch can meet in one frame), 2 faults among a peer refusing one batch of a frame, a peer crash (its unsynced writes, the link and its frames and answers gone) and a frame timed out at the origin; window 1 (nightly: window 2, 3 retries, 3 faults). Also a frame's sender (the replicate that found nothing out to the peer) dropped mid-frame. Invariants `NoLostAck` (a credited peer ack is a durable copy), `DuplicateNotConflict` and `NoSpuriousFail` (a replicate fails only by its own frame's fault or its own caller's cancel). Each rule turned off fails: a batch credited from its own ack alone (`NoLostAck`), the answer sent once every batch of the frame has its outcome (`NoLostAck`), a copy of an unsynced batch answered once that write is durable (`NoLostAck`), a frame's batches reserved one after another (`DuplicateNotConflict`), a frame whose sender is dropped going on in a task (`NoSpuriousFail`). Not modelled: version negotiation (a peer of a version before it closes the link on kind 13, which fails each batch on it as `Unknown`: a liveness question, tested by `features/upgrade.feature`); a slot given back by a sender dropped mid-frame (liveness, tested by `node::peer::model_replicate_many`) | `private:crates/models/src/replicate_many.rs` |
| Replicates coalesced per peer at the code: the frame and its acks, the peer protocol a hello answer says, the peer's serve arm, the origin's coalescer | proptest, proptest model-based, Kani | The codec round-trips; cut short it is refused or a frame of the batches before the cut; a damaged byte is refused or read as exactly the bytes it now is; an answer of another count of acks is refused whole (`proto::props`). Kani: the decoder's parse never panics and takes only its form, every batch non-empty, in order, covering the frame (`proto::proofs`, 14 bytes, 19 s). The peer against the model's reference (`node::tests::model_replicate_many`): frames of random batches, byte-identical copies in one frame and across frames, other bytes under a held identity; each ack is the reference's, confirms its batch's identity, each batch counts as a replicate in `icecore_requests_total`, and the node holds exactly the reference's batches; a frame naming another origin than the connection's peer is refused whole. The origin against a scripted peer over TCP (`node::peer::model_replicate_many`): each replicate gets ack i of its frame, those waiting while a frame is out go together in the next, a short answer or a closed link fails every batch of the frame, and a peer whose hello says a peer protocol below this one's (none, 1 or 2) is refused at the hello, naming it, and sent nothing (`a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`). `features/mesh.feature` (a peer killed mid-frame loses no acknowledged batch), `features/upgrade.feature` (a node of this release beside nodes of the previous one, which speak frames too). Not verified: a peer's crash in the code tests (the scenario's kills and the model's crash cover it); the window of one frame per peer as a bound on latency (a measurement, `private:results/replicate-many.md`) | `proto::props`, `proto::proofs` (`crates/wire`), `node::tests::model_replicate_many`, `node::peer::model_replicate_many` (`crates/cluster`) |
| A compacted stream's newest values as a client reads them (`Client::latest`, Rust and Go), from nodes each holding the puts that reached it | `icecore-models` (`Latest`), proptest, unit, model-based (testkit), acceptance, Go tests | 3 nodes, 3 puts of 2 keys and a delete (a floor), each acknowledged on 2 copies and its last copy late or never; every read the rules allow (every set of nodes, answering in every order). Invariants `NewestAcked` (every key reads its newest acknowledged put above the floor, or a newer one; a delete not acknowledged yet may hide what it deletes) and `NotResurrected` (nothing below an acknowledged floor). Each rule off fails: a read asks `N - COPIES + 1` nodes (`quorum`; off is the client before CI run 47244843651, one node, the stream's preferred: `MC_latest_one_node`), keeps each key's newest by the order its node answers with it (`ordered`; off, the first answer's value: `MC_latest_unordered`), and drops what is below the highest floor among the answers (`floors`; off, a node behind the delete gives back what it took: `MC_latest_no_floor`, the review of an earlier change). The code: a node's `Latest` answers each entry's order, (time, writer, epoch, seq), the order it keeps its newest by (`node::props_snapshot::a_latest_answer_gives_each_value_s_order`, failed first); `ControlResp::Latest`'s `order` is always sent, and the node's floor (`Store::floor`, `a_latest_answer_gives_each_value_s_order` after a delete), peer protocol 5 (`proto::props::a_latest_answer_always_says_its_order_from_protocol_5`, failed first: an empty answer left it out; the Go golden fixture). The SDK's merge against a reference, each key's newest over every answer above the highest floor, in any order, the smaller value of two of one order (`props_latest`, `clients/rust`, failed first without the floor and the tie-break), the nodes it needs asked at once and the next for each that fails (`the_nodes_a_read_of_the_newest_values_needs_are_asked_at_once`, failed first: 305 ms of two 150 ms answers), and `Client::latest` over three fake nodes with the node behind anywhere (failed first with one node asked); Go alike (`TestTheNewestValuesHoldAPutOneNodeMissed`, `TestTheNewestValuesDropWhatADeleteTookAndBreakTiesBySize`, `TestTheNodesAReadOfTheNewestValuesNeedsAreAskedAtOnce`, each failed first). On real nodes: `model::the_newest_values_hold_a_put_one_node_missed` (`clients/rust/tests/model.rs`, testkit: each node stopped across a put and started with no repair; failed first, the CI signature) and `features/mesh.feature`: the same, each node in turn, its repair turned off by the operator (failed first for the stream's preferred node); through the gateway (failed first with the door's forward); a value deleted while a node was down does not come back (failed first without the floor, for the nodes a read asks). The gateway's frames door, one node to a tenant's SDK, answers `Latest` with the same merge of the stream's nodes (`frames::model_latest::the_newest_values_through_the_door_hold_a_put_one_node_missed`, failed first: it forwarded to its preferred node); the HTTP door serves no newest values. An answer without its order (a node of 4, during an upgrade) is taken alone, as before. Limits: a read asks `N - min(N, 2) + 1` nodes, which meet every 2 that acknowledged a put: a put acknowledged on fewer copies (a cluster of one keeps one; a producer's `copies` is two at most) is not covered beyond what one node holds. During an upgrade, an answer of a node of 4 (no order) is taken alone, the read of one node. Not verified: values written by different writers whose clocks disagree (the order is the node's own; the model gives each put its own) | `private:crates/models/src/latest.rs`, `props_latest` (`clients/rust`), `node::props_snapshot`, `frames::model_latest` (`crates/gateway`), `clients/rust/tests/model.rs`, `features/mesh.feature` |
| A node's link to a peer, shared by its concurrent requests: a failed request clears the link only if it is still that link and dead | `icecore-models` (`PeerLink`), a deterministic interleaving test at the code | 2 requests, 3 links dialled, links that stall or close at any point. Invariants `LiveLinkKept` (a link not dead is never cleared) and `FailedLinkNotReused`. Each rule turned off fails: a failed request clears the link (`FailedLinkNotReused`), only if it is still that link (`LiveLinkKept`), only if it is dead (`LiveLinkKept`); both off is `Node::forward`'s clear before an earlier change. Abstracted: a link that answers others and then stalls is live until dead (the code's `heard` check). The code: `node::peer::props::a_closed_link_is_cleared_after_its_failed_request_unless_another_replaced_it`, through `peer_raw` and `forward`, with a link replaced while the request waits | `private:crates/models/src/peer_link.rs` |
| Appends coalesced per node (`Kind::AppendMany`, the batched-appends plan, item 5; modelled before it is built) | `icecore-models` (`AppendMany`) | One client and two nodes, 2 appends, 2 retries or hedges (the same append in frames to both nodes, or twice in one frame), 2 faults among an append of a frame that errs, a node crash (its writes not yet durable at their copies gone, with its frames and answers), a dropped connection mid-frame (a partial frame: never served, the node's writes going on, their answer lost) and a frame timed out at the client; window 1 (nightly: window 2, 3 retries, 3 faults). Invariants `NoLostAck` (an acknowledged append is durable), `DuplicateNotConflict` and `AnswerPerAppend` (one ack per append of a frame, ack i for append i). Each rule turned off fails: an append settled by its own ack alone (`NoLostAck`), an append that errs answered `Unknown` in its place (`AnswerPerAppend`), the answer sent once every append of the frame has its outcome (`NoLostAck`), a copy of an append not yet durable answered once that write is (`NoLostAck`), each append of a frame reserved as its own `Append` (`DuplicateNotConflict`). Not modelled: version negotiation (a node whose hello answer says an older protocol is refused at the hello: `client::model_append_many`), and the per-append checks (token, quota, rate), which are the `Append` arm's for both kinds (the code tests below) | `private:crates/models/src/append_many.rs` |
| Appends coalesced per node at the code: the frame, the protocol a hello answer says to a client, the node's and the gateway's serve arms, the Rust and Go clients' coalescers | proptest, proptest model-based, Kani, Go tests | The codec round-trips; cut short it is refused or the appends before the cut; a damaged byte is refused or read as exactly the bytes it now is (`proto::props`); a batch's crc of bytes too short to hold one is 0 (a tenant's 1-byte append panicked the node's and the gateway's request task). Kani: the decoder's parse never panics and takes only its form (`proto::proofs::append_many_parts_take_only_their_form`, 12 bytes, 12 s). The node against a reference node sent each append alone (`node::model_append_many`): frames of random appends to a tenant's streams, another tenant's, the node's own, junk, byte-identical copies in a frame and across frames, other bytes under a held identity, as the unscoped and a scoped token; each ack's status is the reference's in its place, the counts and the held batches are the reference's, a cut frame is refused whole; a client's hello is answered with the protocol over a connection. The gateway's frames door against a reference door (`frames::model_append_many`): each ack the status the same append gets alone through the tenant's checks. The Rust client against a scripted node over TCP (`client::model_append_many`): each append is acknowledged by the ack naming its own batch, the first `window` go at once and alone, those waiting go together in the next frame, an `Unknown`, a short answer or a closed connection has each append of the frame retried, and a node whose hello says a peer protocol below this one's is refused at the hello, naming it, and the append fails with that error, not failed over (`a_node_whose_hello_says_an_older_protocol_is_refused_naming_it`; the Go SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`). The Go SDK against a fake node (`many_test.go`) and the golden frame (`go_fixtures.rs`); its connection's writer against a reference that writes each frame alone in the order begun, from several goroutines at once, read back in random chunks: each frame once, byte-identical, a goroutine's in its order, and every request answered at the connection's close (`TestPropsWriterSendsEachFrameOnceInOrderAndCloseAnswersAll`); its completions, from the connection's reader and its one deadline timer, against a reference that counts each append's answers: appends of several writers on one connection, with a window of 1 to 8 frames, to a node that answers late, with an error, an ack too few or never, closed midway or not, are each answered exactly once, a writer's reach the node in its order, and each frame's slot is freed whether answered, timed out or closed (`TestPropsEveryAppendIsAnsweredOnceInWriterOrder`). `features/mesh.feature` (a node killed mid-frame loses no acknowledged append, and each is read once from every node), `features/upgrade.feature` (nodes of this release and the previous one, both speaking frames). Not verified: the window as a bound on latency (a measurement, `private:results/append-many.md`); the gateway's appends to its nodes, which go one at a time | `proto::props`, `proto::proofs`, `client::model_append_many` (`crates/wire`), `node::model_append_many` (`crates/node`), `frames::model_append_many` (`crates/gateway`), `clients/go/many_test.go`, `clients/go/writer_test.go`, `clients/go/completion_test.go` |
| A peer's inventory for a node's repair skipping a log the node acknowledged, by replicate, up to its frontier (the 50k list's (c); modelled before it is built) | Rust model checker (`private:crates/models`, `repairskip.rs`) | One log of 4 batches written at A and replicated to B, under write caching (and synced), replicates lost, B crashed twice losing its unsynced tail, repair's fetch failing after A answers, repair following A's log a page (1 or 2 records) at a time from a position B's checkpoint keeps (5 batches, 3 crashes nightly). A page judged by its own records (`skip_by_page`) holds, as does an earlier change's rule of the log's high. Each rule turned off fails `Hidden`: skip only on acknowledgements of every sequence up to the high, a request carrying B's incarnation that resets A's record of an older one, an acknowledgement counted only for the incarnation that sent it, a checkpoint that keeps B's position only with what it holds synced, and a page judged by its own records, not by an LSN outside it. `from_b`: the log written at B and replicated to A, whose log holds what it took in the order it took it; A records B's replicates as it records acknowledgements, under the incarnation B's hello said on the link (`Hello::incarnation`), and skips the log for B on them alike: holds (4 batches, 2 crashes; 5 and 3 nightly), and fails `Hidden` with a replicate recorded under the incarnation A heard of last (one on the way as B restarts), with A's record outliving B's restart, and with B's checkpoint keeping a position past what it synced; `contiguous_acks` is not needed this way (B holds all it sent in an incarnation) and its config passes; fails `Hidden` with B sending a batch on before it holds it (`send_held`). Releases, both ways: B gives the log's stream up and gets it back in the same process, repairing from A's start; holds with B's identity in A's records renewed at a release (`release_renews`: its incarnation and the streams it has given up), and fails `Hidden` without (1 release and 1 crash, for the PR job's memory). Lost replies: an acknowledgement lost on the way to A (`lose_acks`), A's count below target for B (`under`), B's record of what it took by replicate and A's confirm from B's frontier (which B's inventory leaves out when all it holds of the log it took from A): holds with A sending B again a batch it still counts (`resend`: 3 batches, 1 crash; 4 nightly), and fails `Overcounted` without (nothing on the way, B holds a batch A counts, and no step clears it) | `private:crates/models/src/repairskip.rs`. The code (`Acked`, `Node::acked_by`, `Node::acked_whole`, `Store::inventory`'s `skip`) is checked against the model's reference by `model_acked` in `crates/cluster/src/node/tests.rs`: its record covers a run exactly when the peer acknowledged every sequence of it in that incarnation, the acks in any order (a set, as the model's `acked` bits: one range lost its lower run to an ack past a gap, and named the log for good: `acks_out_of_order_close_their_hole`), an inventory leaves out a log only for the peer and incarnation that acknowledged all of it, and a page judges a log by its own records and the next page names what the asker lacks. `an_inventory_leaves_out_what_the_asker_sent_itself_in_its_incarnation`: a replica taken from the asker, at the incarnation its link's hello said, is left out of its inventory, and named to another incarnation, another peer, and for a hand-off's copy. `props_move::a_node_that_gives_its_streams_up_and_gets_them_back_is_repaired_whole` (`crates/cluster/tests/cluster.rs`): a node that gives its streams up and gets them back, with no hand-off naming them anew, holds them whole after repair (`release_renews`); `props_delete::a_batch_its_origin_refuses_is_sent_to_no_peer`: a batch its origin refuses under a closed epoch reaches no peer, one that missed the newer epoch included (`send_held`). `model_acked::a_batch_whose_reply_was_lost_is_sent_again_and_stops_counting_under_target`: a peer that took and recorded a replicate whose reply was lost is sent it again at its sender's next repair pass, and the duplicate's ack clears the count and the log's name in the sender's inventory (`resend`, `Node::resend_unconfirmed`); `mesh.feature`'s lost-reply scenario checks, on real nodes, that the count returns to 0 after a reply lost to a frozen peer (that path the peer's frontier clears too: the harness injects no link fault, so no scenario reaches a reply lost after the peer recorded the batch). Not checked: that the acknowledgement's tag (the asker this node last heard from the peer when it sent) is never newer than the one that took the batch, which rests on learning it from the peer; that a sender holds what it sent, which rests on `Node::append` writing (or storing, for a reserve that was not new) before it fans out and a failed write fencing the log (an `Invalid` append error the origin did not check first would not fence it, and the replica's record would then hide the batch from the origin's repair until it restarts) |
| Wire codecs: batches (every format), acks, append and replicate bodies, log keys, compacted-stream snapshots, repair's inventory answer (binary; JSON refused) | proptest | The bytes come from the network or the disk; Kani does not finish them (below) | `mod props` in `crates/wire/src/proto.rs` and `crates/node/src/node/props.rs` |
| A client's batch carries an identity a node can keep (findings 10 and 11): a client's batch under the last epoch (`u64::MAX`, which no delete's floor reaches) or whose header names a CRC other than its own as its identity (which every node would take for a retry of that batch, or a conflict with it) is refused before it is acknowledged (`client_refuses`); a peer's is not checked again | proptest, unit, acceptance | any epoch (the last, the one before it, small ones) and a forged identity or none, keyed and compressed batches: refused exactly under the last epoch or a forged identity, with its identity, and never for a peer; `features/storage.feature` (a 1-node cluster, both editions). Not verified: logs written under the last epoch before this refusal stay undeletable (a versioned `__floors` change, deferred). The identity is 64 bits from an earlier change (below, `Identity`); a batch of a format before 3 keeps its CRC-32 identity | `node::props::a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity` |
| Batch identity 64 bits wide: a retry is matched by its id and its identity, and other bytes under the id are a conflict, however their CRC was forged; a dedup rewrite keeps the identity; old-format batches and records keep theirs across the upgrade | `icecore-models` (`Identity`), proptest, Kani, acceptance | One id, contents of one forged CRC and one whose own identity is 0, each in the old format or the new, a dedup rewrite, an upgrade. Invariants `DifferentIsConflict` (other bytes are never a duplicate, unless both are of the old format) and `RetryIsDuplicate`. Each rule off fails: `wide` (the 64-bit hash, `MC_identity_narrow`), `keep` (a rewrite carries the identity, `MC_identity_renamed`), `whole` (a batch whose own identity is 0 is kept whole, `MC_identity_zero`), `legacy` (an old-format batch keeps its CRC as its identity, `MC_identity_rehashed`); 187 states. The code: `proto::props::two_batches_of_one_crc_are_two_identities` (failed first: two batches of one forged CRC had one identity), the record's 64-bit tag and format 2's read (`record::tests`, Kani `record::proofs`), the log of format 2 read and appended in 3 (`log::model_format`), the Go SDK's format-2 read. An ack names the identity folded to 32 bits (`ack_crc`): the node decides at 64 (`Store::reserve`), and the ack's word only tells acks apart, so acks stay 10 bytes and no peer protocol changes. `features/formats.feature`: other bytes under a batch's id with its CRC are a conflict, before and after a restart, and the batch again a retry. The nodes' own records are the bytes the release before wrote, which their peers of that release take in a rollout: a reader's position in format 2 (`Batch::encode_keyed_v2`), a delete's floor and an audit record in format 1 (`Batch::encode_v1`), pinned to that release's bytes (`proto::props_golden::a_node_s_own_records_are_the_bytes_of_the_release_before`, `tenants::model_audit::an_audit_record_s_batch_is_the_bytes_of_the_release_before`). An audit record is built again by whichever node leads (the Audit model, Same), so a record a leader of the release before left pending and a leader of this one builds again must be the same bytes: in format 2 it was a conflict and dropped (review of an earlier change; `features/upgrade.feature`, "An audit record left pending by a leader of the previous release is stored once by a leader of this one", @nightly, from the commit this release comes from: the pinned previous release's control-plane messages are another version, and nodes of the two make no control plane). Not verified: two batches of the old format under one id with one CRC stay one (an old client's, or a node's own record, which the node builds as the release before did; the release's SDKs write format 3). A dedup id across an SDK upgrade: an SDK before sent its 8-byte xxh3, this release's sends the id, so a retry across the switch is stored twice (docs/ARCHITECTURE.md, Upgrading: drain the producer or wait out the window) | `private:crates/models/src/identity.rs`, `proto::props`, `record::tests`, `record::proofs`, `log::model_format`, `features/formats.feature` |
| The nodes' dedup seed: each node hashes dedup ids by a secret of its own, drawn at its start and held in memory alone; a replica and a repair record a batch's ids by their own digests of its keys, and a start rebuilds the window from the log by the new secret; no producer crafts two ids of one digest | `icecore-models` (`Seed`), proptest, acceptance | Two nodes of two secrets, the honest id `K` sent twice and two ids `X`, `Y` crafted to collide under the public seed, a crash and a restart (a new secret). Invariants `NoWrongDrop` (no event dropped as a duplicate of an id never stored) and `OnceStored` (a retry within the window is stored once through a crash, a restart and a failover). Each rule off fails: `secret` (the stream's name as the seed, `MC_seed_public`), `local` (a replica records its own digests of the keys, not the origin's, `MC_seed_origin_digests`), `rebuild` (a start rebuilds the window by its new secret, `MC_seed_no_rebuild`); 60 states. One seed on every node is no rule: no digest leaves its node. The code: `dedup::props_seed::two_nodes_hash_the_same_id_differently` and `a_secret_is_fixed_only_before_it_is_drawn` (the test hook, `fix_secret`; both failed first: no secret), the SDKs send ids as they are (`props_dedup_id`, failed first; Go's `DedupKey`), and what a process indexes ids by in its memory alone (a consumer's window, the batches in flight, the archive's and an export's ids, a door's record names) is seeded by a secret of the process (`proto::id_digest`). `features/dedup.feature`: a retry met through a failover to a node of another secret and a restart of every node. Not verified: below | `private:crates/models/src/seed.rs`, `dedup::props_seed`, `props_dedup_id` (`clients/rust`), `features/dedup.feature` |
| What a node acknowledges reads, and a read claims only what it read (finding 12): a client's compressed batch whose block does not decompress to its length is refused before it is acknowledged (`Batch::readable`; parsing does not decompress); a read by event time (`Store::read`) whose stream's index, or a batch's events, do not read is an error, not a partial list with the whole coverage | proptest, unit, acceptance | `readable` against `visit_events` and `try_events` over damaged blocks (any byte flipped, a block of a shorter buffer) and the good one; at the node, a client's damaged batch refused and nothing stored, a good one taken; at the store, an absorbed segment's index cut to nothing fails the read; `features/storage.feature`. Not verified: the compacted stream's replay (`Store::lsns`) and a cursor read's walk still log an index that does not read and go on with what they have (deferred: neither claims a coverage) | `proto::props::visit_events_refuses_damaged_compressed_blocks`, `props_tokens::a_client_s_compressed_batch_that_does_not_decompress_is_refused`, `store::props_tail::a_read_whose_index_does_not_read_is_an_error` |
| Pooled zstd contexts (audit §1.1): a PCZ5 batch's block and an archive chunk compressed and read with the thread's contexts (`proto::zstd_compress`, `zstd_decompress`) instead of a fresh one each call | proptest | A context reused across calls must leave nothing of one call in the next: each frame is byte for byte a fresh one-shot context's at `ZSTD_LEVEL`, and each side reads the other's, so batches and chunks written before pooling read after it and the other way; a capacity short of a frame's content is refused. Not verified: memory a context holds between calls (a few MiB a thread, no bound tested) | `proto::props::pooled_zstd_is_one_shot_zstd_both_ways` |
| Cold reads coalesced, and the object store's two lanes (audit §7.1): concurrent reads of one chunk in one lane make one ranged GET (`obj::Inflight`, `Uploader::get_cold`: keyed by the lane too, so a cursor's read never waits in the export's); a cursor's cold reads take `obj::FOREGROUND`'s room, every other call (a pass, compaction, the archive, the export) `obj::BACKGROUND`'s, the wait for room within the call's deadline (`obj::bounded`) | proptest (model-based), unit | `obj::model_inflight`: callers ask for keys, fetches answer with a value or an error, callers are woken or give up, in any order, against a reference: a key has one fetch while a caller waits for it and none otherwise, the fetches made are the reference's, a caller woken has its own fetch's answer (an error alike) or none yet, a fetch every caller gave up on is dropped. Each of its rules turned off fails it (the drop when all give up, the end of a fetch once its answer is taken). At the uploader, two cursors' cold reads of one chunk make one GET and both get it, and they go while every background permit is held, a pass and an export's read of the same chunk waiting meanwhile; a call that finds no room fails at its deadline (`obj::props::a_call_that_finds_no_room_fails_at_its_deadline`). Not verified: the lanes' sizes (64 and 32, fixed: no bench of an S3 store); sequential readahead is not built: no cold-replay bench exists to show it gains | `obj::model_inflight`, `obj::props`, `tier::props_tier::cold_reads_of_one_chunk_make_one_get_and_go_while_background_calls_wait` |
| RPC frame reader | proptest, libFuzzer | Any byte stream, cut into any reads | `rpc::props`, `fuzz` (`frame`) |
| A frame's room in the budget before its body (finding 3): a node's and a gateway's connections read a frame's length, take room for it in the shared budget (`Meter`, `inflight_bytes`), then read its body within `deadline(BODY_WAIT, len)`; a body past a read's 64 KiB holds half the budget's room too while it is on its way | model tests at the code, acceptance | A frame waits for room before a byte of its body is reserved (its connection's buffer stays at a read's size); a body that trickles past its deadline fails the read and frees its room; stalled bodies hold half the budget at most and a small frame finds room in the rest; `features/memory.feature` (`@stress`): 200 connections that said hello each 15 MiB into a 16 MiB frame, the node in 256 MiB, peaks at 55 MiB and answers (main's node does not take the connections). Not verified: fairness between tenants inside the budget (one tenant's stalled bodies hold half of it for a deadline; per-tenant shares are not built: accepted risk) | `rpc::props::model_admitted_*` |
| A relayed feed within its client's room (docs/MEMORY.md, the relayed feed's row): a node that carries a feed of a stream it does not hold reads each frame of it off its link to the stream's node only once the frame has room in the client connection's `CONN_OUT_BYTES` (`RpcClient::feed_admitted`), and the feeds of one client connection share one link to a node (`relay_link`), which gives them one connection's room there, not one each | model tests at the code, acceptance | An admitted feed holds no more than its meter however far its reader lags, and every frame comes whole and in order, giving its room back; a client connection's feeds through a node take one link, held by its feeds, gone with them. Before: 256 feeds of one connection that read nothing killed the stream's node at 384 MiB, and with a link of their own, without the meter, the relaying node (`features/memory.feature`, failed first). Not verified: a feed of several streams (`relay_many`) still dials a pipe a feed, a connection's room each at the members' nodes (docs/MEMORY.md); a relayed feed this node ends for a refused key goes on at its node until its client's connection closes (`Limitation:` at `relay_link`) | `rpc::props::model_an_admitted_feed_holds_no_more_than_its_meter`, `node::props_relay::model_a_client_connection_s_relayed_feeds_share_one_link_to_a_node`, `features/memory.feature` (`@memory @enterprise`) |
| Three real nodes and a client under network faults, crashes and restarts from a two-layer disk: appends with retries, tenants created on the control plane, repair, what every node serves after it; a seed replays | Deterministic simulation (turmoil, its `unstable-fs`), `icecore_cluster::history::check` | The bugs between nodes are interleavings of messages, timeouts and crashes; one seed fixes them all, so a failure replays | `private:crates/cluster/tests/sim.rs`, `crates/storage/tests/sim_disk.rs` (below) |
| The real threads of the WAL's hand-off (callers, the gate, the WAL thread's groups, rolls and retention) and of the storage tail cache (the appender's publish, readers, a clear) | shuttle (random and PCT schedules) | The code `WalGate` and the log's publish order abstract: N appenders pipelining, retention and a reader on the real log; a thousand schedules a scheduler on a PR, twenty thousand nightly | `wal::model_shuttle`, `log::model_shuttle` |
| The segment log's read APIs through appends, rolls, retention, lost index files and reopens | proptest, model-based | The code against a list of records, after every step | `model` in `crates/storage/tests/log.rs` |
| A sealed segment with no record never made, and an older build's dropped: an empty active segment smaller than `segment_size` (a restart with a larger one) grows in place for a group it cannot hold rather than roll (`Log::grow_empty`); the open drops an empty sealed segment, the manifest first and its file then, and sweeps a segment file the manifest does not list below its next id. Not in `icecore-models`: the growth has no step a crash can split that matters (the scan reads a longer file's zeros as its end), and the open's drop is retention's order (manifest, then the file, `begin_drop`/`DropFiles::finish`) | proptest, unit, acceptance | 1 to 40 records of 1 to 2 KiB after a restart with larger segments, the active segment sealed or not: no empty segment in the manifest, the readers' segments, `stats` or on disk, each record found at its segment's base, none retired by age; an older build's empty sealed segment after 0 to 2 records and before 1 to 3, its file left by a crash or not; the store's reads of a writer's 40 batches after it, absorbed; `features/oversize.feature` across two restarts | `log::props_empty_segment::{an_empty_active_segment_grows_for_a_group_it_cannot_hold, an_open_drops_an_older_build_s_empty_sealed_segment}`, `store::tests::an_empty_sealed_segment_hides_none_of_the_batches_after_it` |
| The store's identity and frontier rules | proptest, model-based | | `store::model` |
| Dormant streams: eviction, wakes, checkpoints racing changes, crashes and the restart from a checkpoint | `icecore-models` | Interleavings of a checkpoint taken under the lock and written without it, evictions, changes and power losses | `Dormant` (`private:crates/models/src/store.rs`) |
| Dormant streams at the code: every query of a store that puts its streams out of RAM, fails checkpoints and reads, and crashes, against one that keeps them | proptest, model-based | A twin store is the reference: what RAM held is what must come back | `store::model_dormant` |
| Retired writer logs: a log that holds nothing leaves RAM for a record of its own, through checkpoints racing appends, failed writes, crashes and a stream given up | `icecore-models`, proptest | Interleavings of a checkpoint collected under the lock and written without it; at the code, the twin store above | `Retire` (`private:crates/models/src/store.rs`), `store::model_dormant` |
| Summaries and the checkpoint on disk | proptest | Round trips, every damage refused, any bytes, a number in one LEB128 form only, a commit read back after a reopen | `summary::props` |
| Repair following a peer's log (`Control::Inventory`) through peer crashes that lose an unsynced tail and reuse its LSNs, follower crashes and lost disks, and the list of nodes changing under it | `icecore-models`, proptest | A cursor into another node's log is only as good as that log's history, and as the lists it was reached under | `Inventory` (`private:crates/models/src/mesh_a.rs`), `store::props_rejoin`, `props_move`, `store::props_inventory` (a page: a run of records from the cursor, at most so many records and logs) |
| The WAL: group commit, ack order, a failed fsync | proptest, model-based | Grouping and the fsync rule at the code | `wal::model` |
| A failed write of the node's database (`streams.redb`: the checkpoint, the owned streams' copies, the placement, `REMOTE`, the compacted streams' snapshots) is fatal, as the log's fsync is | unit, acceptance | A commit whose fsync fails (a redb backend that fails `sync_data`, the real commit path) sets the log's fatal flag: the node acknowledges nothing after and its `until_fault` exits 70 (`node::props_restart::a_failed_commit_of_the_streams_database_fences_the_node`, failed first: the checkpoint failed and the node went on). `features/diskfull.feature`: the shim fails only `streams.redb`'s fsyncs, the node exits 70 and restarts holding every batch it acknowledged. Nothing trusts a checkpoint whose commit failed: every caller of `checkpoint` returns before it drops a segment, trims or evicts, and `end_checkpoint` marks its streams changed again. Not modelled in `icecore-models` (no step of a protocol changes: a fault ends the node as the log's does). The control plane's `state.redb` is not fenced: its failed commit is the raft library's storage error, which stops this node's part of the control plane for good (the core is opened once, at `Node::listen`, and kept in a `OnceLock`: nothing opens it again in the process, so nothing retries after the failed fsync) while the node serves its streams on; `icecore_control_stopped` is 1 and `/health` answers 503 (`node::tests::props_control_stopped`, failed first: no such gauge; `features/control.feature`: the shim fails node 2's `state.redb` fsyncs, its part stops, it says so and serves on, and a restart takes its part again) | `node::props_restart`, `features/diskfull.feature` |
| A tenant's appends at a node's log (`Fair`, byte-fair turns of `QUANTUM`): a tenant with more queued than a group holds waits for its own backlog, and the tenant beside it does not | proptest model-based, unit, acceptance | `wal::model_fair`: every item out once, a tenant's in its order, groups that fit and are full, two tenants with a backlog within a quantum and a batch of each other; `wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog` (and `_and_a_step`) at the writer. `features/single-node.feature` (`@fair`): 160 writers of 100 KiB under one tenant (16 MiB queued, more than a group holds), each on a connection of its own, beside one writer of 500 bytes under another; while the small writer waits for an acknowledgement (its median), fewer of the many's appends are acknowledged than they are writers: it is not behind their backlog. Counted, not timed, and on a disk (`@disk`, CI's on-disk step): on two cores shared with four busy loops, 12 runs each, 20 to 30 with the turns on, 254 to 2,730 with them off (`QUANTUM` = 2^40); a ratio of waits there, 0.11 to 0.18 against 1.4 to 17. On a tmpfs a runner short of CPU is bound by its intake, where no tenant has turns: there a ratio of waits came to 0.56 with the turns on (CI: 0.55 and 0.78), and the count to 93 against 119 with them off. Over one shared connection the many's waits were that connection's queue, and the check held with the turns off. Not verified: the path between nodes. A node passes an append on to the stream's nodes over its one connection to each, first come first served, and a client hedges an append to another node after 25 ms; on three nodes, with hedging off and the turns on, the small writer waited 0.58 to 0.81 of the many's (1.0 to 2.2 with them off), and with hedging on the turns made no difference that could be measured. Tenant-fair turns between nodes are product work, to be modelled first | `wal::model_fair`, `wal::model` (`crates/node`), `features/single-node.feature` |
| The WAL's write-caching gate: callers write under the log's lock, a roll or retention diverts them to the WAL thread | `icecore-models` | Its bugs are interleavings of worker threads and the WAL thread over two locks and a queue | `WalGate` (`private:crates/models/src/wal.rs`) |
| The segment cleaner: each stream's own retention under the node cap, through slow batches and restarts | proptest | After every pass: the log within the cap, every log the newest suffix of what was written to it (no hole, once, byte for byte), a stream within its own retention (and within one batch of it unless the cap cut it) | `node::props_cleaner` |
| Stream classes: which config a stream has; the cleaner's properties with the streams' retention from classes | proptest | The lookup against the rule spelled out (own entry, else the longest class prefix); the cleaner's invariants do not depend on how a stream got its retention | `node::props_classes`, `node::props_cleaner` (`classes`) |
| A tenant's class as an append reads it, without a copy or a key: after every CreateTenant, SetClass and DeleteTenant | proptest | Against the keyed lookup it replaced (the control plane's state, the audit stream plain), on the append's path and the keyed one; and that the append's allocates nothing | `node::tests::props_class` |
| A stream's own retention: what a trim forgets by age and by bytes, of batches in RAM, absorbed, out of RAM and copied forward, and that a trim with nothing to forget reads no index | proptest, model-based | A read asks for a trim before it is served: it must be exact, and free when nothing is due | `store::model_trim` |
| The cleaner's copy against a batch forgotten meanwhile by another task (a read's trim, a delete) | `icecore-models` | An interleaving across the await of the copy's write | `Cleaner` (`private:crates/models/src/store.rs`) |
| A writer log's floor across a node-cap drop, its stream in RAM or not, its copies (an earlier pass's, a retention gone since), batches that landed late, a retry or repair after, and what a cursor reads | `icecore-models`, proptest model-based | An interleaving of the pass's steps with an eviction; at the code, every writer goes through `reserve`, against a reference of what is held and forgotten | `LogFloor` (`private:crates/models/src/store.rs`), `store::model_floor` |
| How much a node told to bound its copies writes again: no more than it takes in, and a cap's worth; and, with copies in segments of their own and the freest dropped (not built), no more than it takes in with nothing cut | `icecore-models` | A cap of 8 events in segments of 2 with a stream retaining 7 (9 segments taken in; 14 for the freest), and a cap of 24 with a stream retaining 6 (16 segments), any mix of new events, one restart | `CopyBound` (`private:crates/models/src/store.rs`) |
| A tenant's append rate across the cluster: one counter between faults, whichever gateway or node an append comes through; a rate that changes keeps what was counted | `icecore-models` (`TenantRate`), proptest, cluster tests | 3 nodes, appends at any node with either of two rates, 3 crashes or restarts. A switch per rule (`forward`, `shared_order`, `keep_on_rate`), each off fails `OneCounter`; `MC_rate_partition` fails it too, and is the stated tolerance (a node up but slow to answer is passed over and a second counts). The rate itself is one `Limiter`'s (`node::model_limiter`); at the code, two gateways and two nodes held to one rate with a node down | `private:crates/models/src/rate.rs`, `node::model_limiter`, `props_gateway` in `private:crates/tenancy/tests/gateway_frames.rs` |
| Owned streams (B1/B2), modelled before they are built: dense sequence numbers from one owner, a takeover from a majority that fences the one it supersedes, a delete during a takeover | `icecore-models` (`OwnedStreams`) | 3 nodes, 3 owners giving out 2 sequence numbers (a delete: 1), and 4 owners giving out 1 (nightly: Figure 8's bound). A switch per rule (`fence`, `majority_tail`, `stamp_epoch`, `truncate_losers`, `delete_refuses`), each off fails `NoLostAck` or `DeletedStaysDeleted`. Same-epoch resume (the design notes decision 3, O2): a second owner of epoch 1 rebuilt from a majority's copies with no promise, its rules `identity_conflict` (batch identity) and `expect_seq` (`Icecore-Expect-Seq`). With no takeover after it (1 owner and the resumer, 2 sequence numbers) it holds, and fails `NoLostAck` with `identity_conflict` off; `expect_seq` off still holds (it orders a client's retries, which `NoLostAck` does not see). With a takeover after it (`MC_owned_resume`, 2 owners and the resumer, 1 sequence number) it fails `NoLostAck` with every rule: an unacknowledged entry of the first owner on one node and the resumer's acknowledged entry on two rank alike (the log of epoch 1, length 1), and the next owner can keep the first. Kept as the counterexample. Decided (O2): a miss never resumes; it answers 409 `reclaim` and the client claims at a new epoch (`reclaim`: the second gateway promises as an owner of a new epoch), and `MC_owned_reclaim` holds at the counterexample's bound. The gateway (F1-5, `gateway`): each claim's client is served by the gateway's owners, and `FencedStaysFenced` (nothing acknowledged to a client after a newer claim owns the stream) holds with the rule `epoch_key` (owners keyed by (stream, epoch): 3 claims, 2 sequence numbers, `MC_owned_gateway`) and fails with it off (keyed by the stream, the newest claim's owner acknowledges a client it superseded: `MC_owned_gateway_stream_key`, 2 claims, 1 number). Retention (F1-2, `retention`): `Trim(n)` takes a node's oldest entry, held as retention's; an owner hands a node behind only what some node still holds, or its own entries. `CatchUp` (an owner no newer owner fenced can bring every node to its length, a safety stand-in for the takeover finishing) holds with the rule `skip_trimmed` (the node told where the source's retention left the log takes what lies below as held: 3 owners, 2 sequence numbers, `MC_owned_retention`, with `NoLostAck`) and fails with it off (`MC_owned_retention_no_skip`, 2 owners, 1 number: the entry at A and B, C down, both trim, the next owner can bring C up from nowhere). Restarts (`restarts`): `Restart(n)` forgets a gap the node's catch-up took as gone unless it went to disk with the log before anything saw it (`gone_durable`); with the rule it holds (3 owners, 1 number, `MC_owned_retention_restart`), and without it `NoLostAck` fails along CI's trace, whether the gap never goes to disk (`MC_owned_retention_gone_forgotten`: the restarted node's copy of owner 2's log, length 0, outranks owner 1's of length 1) or goes in a step after it was seen (`MC_owned_retention_gone_unpersisted`, `Persist(n)`: what a takeover's promise read meanwhile). A catch-up's source is a node not deleted, and a skip past its trim goes to the run's end at most, as `Owner::sync` does (`owned::model_owned` walks the code against it); `CatchUp` is asked only while no node is deleted (a delete under way can leave an owner an entry only the deleted node held; the delete then refuses it everywhere). Found by it: with a delete and retention, `NoLostAck` failed (`MC_owned_retention_delete_unheld_rank`, 3 owners, 2 numbers, nightly): a node takes a newer owner's runs before it holds their inherited prefix (`Owner::sync`'s first request), its catch-up's source goes (deleted there; a crash or a partition does the same), and its copy, ranked by the newer epoch and holding less, outranked an older copy holding an acknowledged entry at the next takeover (reproduced on real nodes: `a_copy_that_took_a_newer_log_without_its_prefix_never_outranks_an_acknowledged_entry`, `crates/cluster/tests/owned.rs`, which failed first). Rule `rank_held`: a copy ranks by the epoch of the last run that starts at or below what it holds, then by what it holds (the SDKs' `best`, Rust and Go; the node's promise hands its runs cut there, so an owner of an older release ranks it the same). `split_adopt` makes a node take an owner's runs apart from the entries it fills one at a time (`AdoptRuns`, `Fill`), so a lost source is a fill never taken: with the rule `MC_owned_split` (3 owners, 1 number) and `MC_owned_split_large` (2 numbers, 39.1M states, nightly) hold, and without it `MC_owned_split_unheld_rank` fails `NoLostAck`; `MC_owned_retention_delete` holds at 1 number (2 with the rule on are beyond a runner's memory). Split adopt with what else changes a fill, 3 owners and 1 number unless said: a delete (`MC_owned_split_delete`, 17.3M states; a deleted copy takes no fill and is no source), retention (`MC_owned_split_retention`, 2.9M; a fill past a source's trim; 2 numbers nightly, `MC_owned_split_retention_large`, 180.6M), each with `rank_held` off failing `NoLostAck`; restarts (`MC_owned_split_restart`, 3.0M; a fill's gap, failing `NoLostAck` with `gone_durable` off) and checkpoints (2 owners, 2 numbers, `MC_owned_split_checkpoint`, 18.8M; failing `CheckpointKept` with `ckpt_held` off). Not checked: split adopt with a delete at 2 numbers (beyond memory). `rank_held` does not replace `gone_durable`: `gone_forgotten`'s config still fails with it on. The code is built (the node's side in `icecore-node`, `owned`; the owner in the Rust SDK) and held to the model by the rows below. What an owner's client is told (`told`, found by the Jepsen suite, jepsen/README.md `owned`): `Refuse(o)` tells the client of an owner's last entry, not known acknowledged, that it was refused, and `RefusedNotAcked` (no entry told refused is ever acknowledged) holds with the rule `refuse_unheld` (refused only when none holds it, each node having refused it or been sent nothing, down: the wire client's `NotSent`, a dial that failed before any byte of the request was written; the model's `Refuse(o)` takes no copy holding the entry and one refusing: 3 owners, 1 number, `MC_owned_told`, 866k states; 2 numbers nightly, `MC_owned_told_large`) and fails with it off, as the SDKs were (one node refusing while fewer than a majority took it was a refusal: `MC_owned_told_one_refusal`, 2 owners, 1 number: owner 1's entry on node A, owner 2 promised by A and B, owner 1 told refused, owner 2 acknowledges A's copy). The SDKs' `not_taken` (Rust) and `notTaken` (Go) are the rule, held to it by `owned::props::an_append_one_node_took_and_the_others_refused_is_no_refusal` and `TestAnAppendOneNodeTookAndTheOthersRefusedIsNoRefusal`, and, a node down (owned.feature's fenced and deleted owners), `an_append_the_others_refused_while_a_node_is_down_is_refused` and `TestAnAppendTheOthersRefusedWhileANodeIsDownIsRefused` (a node closing before its hello is sent nothing; one silent once sent is unknown), each of which failed first. Not modelled: a node's error as more than one that takes no adopt, and `Malformed`; `run_told` has no delete, so a `Deleted` refusal is unchecked here (a delete held at a majority puts its floor in every later takeover's quorum). Not verified here: `match_seq_num`, and repair beyond an owner's own log Reads (F1-1): a reader of any node, `ReadsOnlyLog` (only acknowledged entries, each at its number); with `reads_committed` (a node serves its runs log only as far as an owner told it was acknowledged) it holds at 3 owners and 2 sequence numbers (`MC_owned_reads`), and with reads following the runs log alone it fails (`MC_owned_reads_log_only`, O8). The code is built (the node's side in `icecore-node`, `owned`; the owner in the Rust SDK) and held to the model by the rows below. An idle owner (`idle`): `Quiet` stops every step but the newest owner's catch-up, and a node's `Adopt` not taken before it is the fault (an append request that failed at the node, the node down, a tell lost); `IdleReadsEverywhere` (with no step left, every node the owner may write to reads what it knows acknowledged) holds with `catch_up_idle` (`Owner::tell` brings a node behind up, and tells it the mark, in the background until it holds them: `MC_owned_idle`, 3 owners, 2 numbers, 39.2M states) and fails without it (the owner as it was, `MC_owned_idle_no_catch_up`: CI's `model_fork`, run 47320982289). The code: `model_owner::a_node_down_for_an_idle_owner_s_append_comes_to_read_it` (failed first), `features/owned.feature` (a node down for an owner's append reads it once it is back, failed first). Limit: the model's catch-up is unbounded, while the code's stops after `TELL_TRIES` rounds (about half a minute): a node back after a longer idle reads short until the owner's next request (not verified: a bound the model does not take). A superseded tell stops at its next batch, and the owner's drop stops them all (`model_owner::one_catch_up_at_most_runs_under_a_stream_of_appends`, failed first: 30 catch-ups of one node at once, review of an earlier change). Not verified here: `match_seq_num`, and repair beyond an owner's own log. Not modelled: a takeover above a delete's floor (a new stream of the name), where a node that missed the delete hands the deleted log first and the owner takes the others' after it (`Owner::takeover`'s floor): the model's delete is terminal. The code's case: a node that took that log, carrying its checkpoint but not its mark, stored a copy `decode` refused, and the takeover lost its majority (`model_owner::a_takeover_after_a_delete_a_node_missed_finds_its_quorum`, failed first); `Copy::accept` carries the mark through a checkpoint it carries (`props_owned::a_copy_that_takes_a_newer_log_reads_back`, failed first) | `private:crates/models/src/owned.rs` |
| An owned stream's owner on a node (complexity audit S5): an SDK asks any node (`Kind::Owner`), that node runs the owner (`icecore_node::owner`), the node dies or restarts and forgets its owners, a request or its answer is lost, and the client sends again to that node or another | `icecore-models` (`OwnerRpc`), proptest, Kani, acceptance | 2 coordinating nodes, a client's 2 events, a rival claimant, a log of 3, 3 claims (94k states). The owned protocol under the coordinator is `OwnedStreams` above, run by the same code (moved from the SDKs): its configs hold of an owner on a node. Here the stream is one log, a fence and an acknowledged prefix, as `Forks` takes it. Invariants `NoLostAck`, `OnceOnly` (an event acknowledged at one number at most), `OkIsAcked`, `RefusedNotAcked`, `FencedStaysFenced`. A switch per rule, each off fails: `fence` (`NoLostAck`), `epoch_key` (`FencedStaysFenced`), `no_resume` (a node holding no owner of the request's epoch answers `reclaim` or `fenced`, never rebuilds it: `NoLostAck`), `expect_seq` (`OnceOnly`), `ok_after_majority` (`OkIsAcked`), `unknown_not_refused` (`RefusedNotAcked`), `claim_holds` (`OkIsAcked`). A fork's copier on a node is `Forks`' `Start(c)` (a retry after the copier died, the old one in flight). The frame: `props_owner` (a head reads back, the tail byte for byte, a head cut short is refused) and the Kani proof `an_owner_head_lies_inside_its_frame`. At the code: the cluster's `model_owner` and `model_fork` walks (`crates/cluster/tests/owned.rs`) drive the moved owner through the SDK's calls; acceptance: the node running an owner killed mid-append, mid-takeover and mid-fork, and a 5 MiB event | `OwnerRpc` (`private:crates/models/src/owner_rpc.rs`); `proto::props_owner`; `owned.feature` |
| An owned stream while the list of nodes changes (found by the Jepsen suite, `owned` under `membership`, run 48233758237: `own/0`'s seq 189 to 191, acknowledged and read, were on no node once the list had shrunk and grown, the owners' log going on past them) | `icecore-models` (`OwnedLists`) | Five nodes, the stream on three by the list, states one under which node is which (`canonicalize`); one owner log of 2 entries: `Append(S)`, `CatchUp(n, m)` (`Owner::sync` from the node that answers the fetch, any of the stream's nodes by a stale view: `n` takes `m`'s batch, or holds as gone everything from where it holds the log up to `m`'s next batch, or the log's end with none), `Tell(n)` (a new log: the node counts what it holds afresh), `Repair(n)`, `Trim(n)` (retention: the oldest batch and all below it go, aged, which `AckKept` does not count), `List(on)`, `Release(n)` (`Node::hand_off_stream`: `Control::Lacks` by `Store::has`, which a range held as gone answers, the hand-off, the copy after it, `Store::release`), `Takeover(S)` (a majority of the stream's nodes, the third down, the owner starting at the largest held they say; at any time, the move under way or not), `Settle(n)` (`repair_pass` with every peer followed, then `record_handed_off`: of a stream it holds some of and is new to, a majority's copies of the stream's nodes by each list it went by since it last settled, any two of three answering), lists given only under `gate` (every node but so many settled under the list before, and given up what it left). `AckKept` (an acknowledged entry retention did not age is stored on some node), `HeldStored` (what a node says it holds of the log it stores or holds as gone) and `OwnerKeeps` (a takeover starts past every acknowledged entry retention did not age, and once the move is over past every acknowledged entry: an owner never numbers over one) hold with every rule (`MC_owned_lists`, every node settled before a list, 1.9M states; one node down and unsettled nightly, `MC_owned_lists_one_down`, the log's length 1, 51M states, 29 min: length 2 runs past 2 h). `cargo test` runs it at length 1 with each failing config but the ungated one (`owned::tests`, for the mutants). Each off fails: `release_forgets` off, as built (a node that gave the stream up kept its copy and held cache: back on a list it said it held the log, was taken as the best copy and as a source), `HeldStored` (`MC_owned_lists_claims_kept`); `source_says` off, as built (a node answered an owner's fetch at a number it neither held nor held as gone with the batches past it, which `Owner::sync` takes for the source's retention: the node caught up held the hole as gone and had it for a hand-off, and the last holder gave the entry up), `AckKept` (`MC_owned_lists_silent_gap`); `whole_range` off (an earlier change's first version: the fetch's number alone checked; a node holding 0 as gone by its retention and nothing at 1 answers a fetch at 0 with none, and the node caught up holds 1 as gone), `AckKept` (`MC_owned_lists_point_gone`); `handoff_copy` off, as built (a node that got the stream by hand-off alone had no copy and said it held none; with the node the list kept down, a takeover of two such nodes started at 0), `OwnerKeeps` (`MC_owned_lists_handoff_untold`); `handoff_gone` off (the copy without how far the giver holds the log: a batch the giver's retention took leaves the node handed to holding the log only to there, below entries acknowledged), `OwnerKeeps` (`MC_owned_lists_handoff_no_gone`); `gained_refuses` off, as built (the list moved the stream to nodes that held none of it yet, and a takeover of two of them, the node the list kept down, started at 0), `OwnerKeeps` (`MC_owned_lists_gained_promises`); `settle_pulls` off (a node new to the stream that settled says 0 of what repair brought it), `OwnerKeeps` (`MC_owned_lists_settle_without_copies`); ungated, `gate` `None` (a node that settled off the stream's list retires a list it never read, and pulls the next from nodes that never caught up), `OwnerKeeps` (`MC_owned_lists_ungated`); a node keeps every list since it last settled, as the code does, though with `gate` the one before alone is enough (kept that way, `MC_owned_lists_one_down` held: 116,639 states at length 1), so the model has no switch for it; OwnerKeeps counts an aged entry only once the move is over (`tests::an_aged_entry_counts_once_the_move_is_over_and_not_before`: no config's counterexample reaches that arm alone). The code: `LocalNode::released` (the copy keeps its fence alone; the held cache, the mark and the checkpoint's pin go), called by `hand_off_stream` under the lock no list is adopted under, before `Store::release` (a copy that failed to store, or a crash between, leaves the batches it vouches for) (`props_move::a_node_that_gave_an_owned_stream_up_says_it_holds_none_of_it`, failed first; `props_owned::a_copy_given_up_keeps_its_fence_alone_through_a_reopen`); `serve_control`'s `FetchLog` refuses a client's fetch of an owner log unless every number from it up to the first batch answered, or `FetchLog::end` (the end the owner takes as gone to; an owner before it names none, and the node vouches for its log's end alone), is held or held as gone (`Store::past_gone`) (`model_owner::a_fetch_at_a_number_the_node_does_not_hold_is_refused_to_an_owner`, `model_owner::a_fetch_inside_a_gone_range_that_ends_at_a_hole_is_refused_to_an_owner`, each failed first); a peer's fetch (repair's, an older node's without `times`) is answered with what is here, and a client's fetch of an owner log is not passed on (`passes_on`) to another node, whose answer the owner would take for this one's (failed first in the `props_move` test); `hand_off_stream` hands each of the stream's nodes, after the batches and before the release, `LocalNode::handed_copy`: `Control::Own` of the log the node took, at its epoch, with no batch, `gone` how far it holds the log (bounded as `Copy::go` bounds an owner's word) and its mark; a node fenced at a newer owner, or with the stream deleted, keeps its own, and any other refusal fails the hand-off, which the next pass tries again (`props_move::a_takeover_from_the_nodes_a_hand_off_reached_keeps_every_entry`, failed first: the nodes handed to said `[]` to 0, and the takeover started at 0; on real nodes `owned.feature`'s "A takeover after the stream's nodes moved keeps every event, with the node the move kept down", failed first: the new owner read nothing of the 10 events). an earlier change's second half: `PlacementFile::since` (placement format 3; one of format 2, a release before the N-1 one, is refused naming its format, as is an unknown one) keeps the lists since the node last settled, `adopt_list` adds the one it went by and `record_handed_off` clears them (`props_since::a_placement_keeps_the_lists_since_the_node_last_settled`); `Node::owned_control` refuses a promise of a node new to the stream by one of them (`gained`), and answers a peer's look (`Control::Owned`) though the list leaves it out; `repair_pass`, every peer followed, runs `Node::pull_copies` before it counts the list followed: of each owned stream the node holds some of and is new to, the copies of a majority of the stream's nodes by each list (`placed_by`, `props_since::a_list_places_a_stream_on_as_many_of_its_nodes_whatever_their_order`), the best by its last run and held taken as `Own` with `gone` its held bounded by `Copy::go`, and the mark (`ControlResp::Copy`'s new `acked`, left out when 0: `a_copy_says_what_was_acknowledged_only_when_it_is_not_0`) (`props_move::a_takeover_while_the_stream_moves_waits_for_the_new_nodes_and_keeps_every_entry`, failed first: the takeover from the two new nodes started at 0; it also restarts them before they settle, and a placement that kept no lists failed it; on real nodes `owned.feature`'s "A takeover while the stream moves waits for its new nodes, and then keeps every event", failed first: the new owner took the stream over at 0); `icecore-node place` refuses a list while more than one node has not settled or did not answer (`unsettled`, a props test in the CLI), `--force` gives it and says what it can lose (`moves.feature`'s "The operator is refused a new list while two nodes have not settled, and is told what forcing it can lose", failed first: the list was given). Not verified: lists given before the cluster settled (`--force`, or a list from elsewhere): a takeover would have to read a majority of every list not yet retired, and lists retire only once every node has settled (RAMBO's reconfiguration), a change of the client and the wire; not done, `MC_owned_lists_ungated` keeps the counterexample. An entry retention took on every node of a stream while it moves: a node new to the stream holds none of it, knows nothing of it to pull, and a takeover before the move is over may number from 0 again (nothing acknowledged is lost: all of it went; once the move is over the hand-off's copy carries the numbering). Liveness: a node new to a stream refuses a takeover until its first repair pass with every peer followed after the list (a peer of the list that is down holds it up until it is back or a list leaves it out: the model's `Settle` is atomic and asks less), and for good while a majority of the stream's earlier nodes under one of those lists stay unreachable (runbooks/replace-a-node.md). Tests that took a stream over right after a list now let the new nodes settle first (an earlier change's and an earlier change's `props_move` tests). Not modelled: owner epochs and takeovers (`OwnedStreams`), a hand-off to a node that is not one of the stream's (the model's list is adopted at every node at once). Not closed: an owner before an earlier change names no `end`, and a node with no batch past a gone range vouches to its own log's end, past which the owner may take entries it never had as gone; a takeover that counts a node's held between its release and the forget (`owned_control` checks `holds` once) is answered the old count, and its fetches there are refused (liveness, not safety) | `private:crates/models/src/owned.rs` |
| Owned streams at the code, a node's side: a node's copy (its fence and the runs of owner logs it took), its answer to a promise and to an owner's log, the delete's floor; its record on disk | proptest model-based, proptest, Kani | The model's `Replica` is `owned::Copy`: its `Promise` is `Copy::promise`, its `Adopt` is `Copy::accept`, its `Delete` the stream's floor. Along random walks of the model's steps (4 owners, 2 sequence numbers, a delete) every node's copy holds what the model's does, and refuses what the model refuses; each rule taken out of the code fails it (`stamp_epoch` and `truncate_losers` also as figure 8). An owner at or above the floor carrying a deleted entry is refused, and so are runs that are not a log (unit tests: the model's owners are all below the floor, and its runs are well formed). The record round-trips and refuses any damage; Kani: `decode` never panics and takes only a log of its version (two runs). The code is in `icecore-node` (`owned`), so a Community node answers an owner as a majority of 1 (`node::props_edition`: promise, an owner's batch, a superseded owner fenced across a restart, no plain append to an owner log; `features/community.feature`). Not verified: the directory's fsync after `owned.redb` is created (no crash test reaches it). What retention took of an owned stream is held (F1-2): `Copy::trimmed_to` against a walk of the numbers one at a time (`props_owned`), up to each owner log's contiguous end, which counts what retention took and not a batch the node never held below its trim (the review's finding: a node that took 2 past its gap before 0 lost 2 to retention and kept 0, and said it held 1; `a_batch_a_node_never_held_below_what_retention_took_is_not_held` failed first). A node whose two runs' logs retention took answers how far it held them, and takes the next number; a node behind told where the source's retention left the log (`Control::Own`'s `gone`, `Store::gone_below`; the model's `skip_trimmed`) holds what it lacked below as gone, keeps what it held, and takes the next batch; a `gone` past what the owner inherited (below its own run) or knows acknowledged (`acked`), or at u64::MAX, is refused `Malformed` and changes nothing (since an earlier change not even the log the request named: `Copy::go` refuses in the same update as `accept`, which then stores nothing; before, the log was stored and the request then refused), and a record whose gone point `go` would refuse reads as nothing (`a_record_whose_gone_point_go_would_refuse_reads_as_nothing`; Kani bounds it too) (the review's finding: one panicked the node's store, and any made a node say it held numbers no node had; `a_gone_past_what_the_owner_inherited_or_knows_acknowledged_is_refused` failed first; the model's owner is honest, so this bound is checked here alone) (`props_edition`; `features/owned.feature`: a takeover after retention turned the log over, a node restarted, numbers on; a node down while retention ran brought up by the next takeover with another node down). A promise, and a read of the copy (`Owned`: a fork's look, the owner command), hand the runs the node holds to; an owner's request is answered them whole, its catch-up going by what the node holds (`Copy::runs_held`, rule `rank_held`: `node::props_edition::a_promise_hands_the_runs_the_node_holds_to`, failed first with the runs whole, and again for `Owned`), and `model_owned` ranks each copy as the model does after every step, with the counterexample's steps as an example (`a_copy_short_of_its_newer_run_never_outranks_an_acknowledged_entry`: owner 3 lost seq 1 with the last run's epoch). Its walks also send `Owner::sync`'s first request alone (`Sync(o, n)`, the models' `AdoptRuns` with no `Fill`), so they reach a copy short of its runs with no delete or retention: with the code's rank taken by the last run, both walks fail the rank's comparison within 14 steps. Not reached by the walks: the loss itself, which needs a zombie's late write besides (the example has it). `model_owned` takes retention's steps too (the model's `Trim(n)` and `skip_trimmed`): a node's oldest batch goes, its owner log gone from 0 to past it (the frontier's `forget`), and an owner brings a node behind past what a source's retention took as `Owner::sync` does (`Copy::go`, the store's `gone_below`); along walks with and without a delete each copy holds what the model's does, and a reader reads only acknowledged entries, at least what the model's node serves past its trim (`copies_take_the_models_steps_under_retention`: `trimmed_to` broken fails it). Narrower than the model's `reach` as the code is: no source is a deleted node (the model's `reach` lets one's trim count, though it holds nothing of the logs below the floor), and past a source's trim only to its run's end (`fetch_bound`), the owner then handing its own entries as batches; so a catch-up's trim in the model bounds what a reader cannot read, rather than saying it exactly. Not verified there: `Copy::gone` across a restart (the walk has none; the frontier of the gap counts it held meanwhile: `what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up` covers it). Not verified: `Owner::read` from below what retention took (it finds nothing there and fails). What a node takes as gone is on disk before anything says it: in the copy's own record (`Copy::gone`, record version 4), in the same write as the log it took, and `held_copy` counts from it (model rule `gone_durable`; first built as a checkpoint after the mark was seen, which a concurrent takeover's promise could read before it was on disk: the review of an earlier change, `MC_owned_retention_gone_unpersisted`, and `what_a_node_answers_it_holds_survives_a_crash_during_a_catch_up`, which failed first with "answered 4 held, 1 after the crash"): this row said once that a crash forgetting it was safe, as the node would say less than it holds, which no owner takes for more; but a takeover ranks a copy by its log's owner before its length, so a copy of the newest owner's log that forgot its gap outranked an older copy holding more, and the next owner numbered below what was acknowledged (CI's case of `model_owner` on an earlier change, pinned as `a_takeover_after_retention_and_kills_numbers_on_from_what_was_acknowledged`; `a_node_behind_holds_what_the_source_s_retention_took_as_gone` now restarts with no checkpoint of its own, and failed first). The owner's side is the SDK's (below) | `owned::model_owned`, `owned::props_owned`, `owned::proofs` (`crates/node/src/owned.rs`), `node::props_edition` |
| Owned streams' readers (F1-1): what any node serves of an owned stream, on each read path | proptest model-based, unit, acceptance | The model's `served` is `Copy::visible_end` (the end of an owner log's run, no further than the node's mark, which its owner sets with `Control::Own`'s `acked` and which carries over to a log holding what it covered, `owned::carry`): along `model_owned`'s walks every node reads acknowledged entries only, each at its number, and as many as the model's node serves (`ReadsOnlyLog`; failed first with the runs alone, the design as first written). The SDK's owners over three nodes (`model_owner`): after every step of owners taking over in turn, zombies writing, a node killed and deletes, a reader of each node up reads acknowledged events only. `node::props_edition`: a cursor read (one past a superseded batch larger than its room), a feed by the log (a backlog the mark frees at once; past what retention took) and one from a cursor, a read by time and its coverage, a fetch of a batch (a peer's too) and of an event; a takeover not yet held hides nothing; the mark survives a restart (the copy's record; a record of version 1, with no mark, or 2 is refused naming its version: `props_owned::a_record_of_version_1_or_2_is_refused_naming_its_version`) and does not carry to a new stream after a delete; `FetchLog` of an owner log needs write (and the gateway refuses it). `features/owned.feature`: a zombie owner's batch on a node that was down during the takeover is read from no node, across a node killed. A live feed (`many_feed`) places where it stands in each owner log as it joins (`Node::owner_gate`), so what a mark moved after the join frees is sent however late its first read (found by CI: placed at the first read, an ack between the add and the read was taken as where the feed joined, and the backlog it freed was never sent; `props_many_feed::a_feed_of_several_sends_what_a_mark_moved_before_its_first_read_frees` holds the answer for room so the ack lands in that window every run, and failed first). Modelled since: `private:crates/models/src/multifeed.rs`, `OwnerJoin` (an owner log, `Ack` moving the mark, the join split into `ReadNext` and `ReadMark`; invariant `Freed`, every batch the mark frees after the live start reaches the feed once): `MC_ownerjoin` holds, `MC_ownerjoin_place_at_read` (the place taken at the first read) and `MC_ownerjoin_next_first` (the mark read after the live start: the review of an earlier change, an ack between the two reads) fail `Freed`. The code reads the marks before the live start (`Node::owner_logs`, then `owner_gate`), and a log it did not place then from its run's start. Not modelled: more than one owner log in a feed, and a takeover's new run (placed from its start, which errs towards sending). Not verified: `Latest` on an owned stream (compaction of owned streams is not built); the cold read of a packed owned stream (`LocalNode::readable`: packs of owned streams are not built); a node that missed a delete serves the stream until repair brings it, as any stream's |
| Owned streams at the node's door: an owner's requests (`Control::Promise`, `Own`, `Owned`) to three nodes over TCP; the batches of owner logs a node stores, how far it holds its log, a delete's floor above every owner a node promised; no plain append to an owner log | proptest model-based, proptest | Any steps of five owners (promises, appends, resends of an older owner's entries, a batch of a log its runs do not name) and deletes, against `owned::Copy` (held to the model above) and the batches each node was sent: every answer (fence, runs, how far held, refusal) is the reference's, and a delete's floor is above every fence and owner log (the review's finding: a floor from the writers held alone left an owner taking over above it). Found by it: a node still counted as held a batch its stream's delete forgot. The writer a batch's header names (`Batch::writer_of`), against `parse`. Not verified: a node of the stream down during a delete (its fence is not counted; the model's delete is acknowledged at a majority, whose fences are); an owned stream under retention (the walk trims nothing: the rows above and below do) | `model_owned_requests_answer_as_the_copies_do` (`crates/cluster/tests/owned.rs`), `proto::props` |
| Owned streams' owner, the SDK's (`icecore_client::owned::Owner`): takeover from a majority's copies, dense appends acknowledged at a majority, a node behind caught up, a node that missed a delete passed over | proptest model-based, examples, acceptance | Walks of owners taking over in turn, appends by any of them (superseded ones included), a node killed and started again (one at a time), deletes, and retention on every node up taking all it holds of the stream (F1-2), on three in-process nodes over TCP: the model's `NoLostAck` (every later owner holds each acknowledged event at its number; no number acknowledged twice) and `DeletedStaysDeleted` (no owner from before a delete is acknowledged after it), and a superseded owner refused at its next batch. Each owner rule taken out fails it (`majority_tail`, acknowledgement at a majority, `stamp_epoch`'s ranking, the log cut where its copy holds it, the catch-up of a node behind). Found by it, each pinned as an example: a node that missed a delete handed a new owner what it forgot, and the takeover never finished; a node behind held the append's own batch past its gap, and the owner gave up on it; a node down while the others' retention took what it lacked could be brought up from no node, and with another node down the takeover never finished (the review of F1-2: `a_takeover_brings_up_a_node_that_was_down_while_retention_ran` failed first; the owner now tells it where the source's retention left the log, the model's `skip_trimmed`, as the Go SDK does, `TestANodeBehindIsToldWhatTheSourcesRetentionTook`). `features/owned.feature`: a superseded owner stops at its next batch; no number lost or given twice across takeovers with nodes killed; a delete during a takeover deletes, for an owner with entries and for one with none yet (fails with the delete's fences left out). Through the gateway an owner is refused (`Control::Promise` and `Own`, before any node is asked: `frames::props::an_owner_s_requests_are_refused_before_any_node_is_asked`), and the SDK says the refusal as it is (`owned::props::a_refused_takeover_is_said_as_the_refusal`): the gateway is one door to all the stream's nodes and answers `Nodes` with itself, so an owner counted one node's promise as a majority's, which is the model's `majority_tail` off (`NoLostAck` fails); reproduced before the fix at the real processes, 5 acknowledged events lost by the next owner once the gateway's first node froze. `features/gateway.feature`: a tenant claiming an owned stream through the gateway is refused, and no node took its promise. Not verified: two owners' takeovers at once (the walk takes steps one at a time; the model has them interleaved); a reader that is not the owner (none is built: `Owner::read` reads the owner's log); the Go SDK's owner (its own row); the Python and TypeScript SDKs are clients of the gateway's owner (F1-6, the row on owned streams over HTTP) | `model_owner` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `features/owned.feature` |
| An owner's read from any sequence number (`Owner::read`; `fetch_log`'s `holding`): from the batch that holds it, its events before it let go (a node answers from the batch that holds a sequence number, and the read kept only the batches that start at it or past it) | proptest model-based (three nodes over TCP), proptest model-based (a node over loopback), acceptance | `crates/cluster/tests/owned.rs`, `model_owner_read::an_owner_reads_from_any_sequence_number`: any batches and takeovers, a read from every sequence number with any most, against a reference read of the events appended (failed first: "holds nothing at 1"). `durable::model`'s `a_read_from_an_offset_inside_a_batch_reads_from_there` (failed first: 503) and `features/durable-streams.feature`'s read from an offset inside a batch (failed first: 200 with the batch's events past it, the one holding the offset dropped). `model_owner_read::a_read_leaves_out_a_superseded_owner_s_batch_past_its_run`: a superseded owner's batch only a minority took, past its run's end in the new owner's log, is never read from the node that holds it (fails with `fetch_log`'s run-end bound made an or: the review of an earlier change). Sync and forks keep the batches from a sequence number on (`holding: false`): their sequence numbers are where a copy's batches start | `crates/cluster/tests/owned.rs`, `durable::model`, `features/durable-streams.feature` |
| Owned streams' control events (F1-4): a checkpoint, whose number a node keeps and its retention keeps the log from, handed to a takeover; a handoff, advisory; their payloads typed in every SDK | `icecore-models` (`OwnedStreams`), proptest, proptest model-based, Kani, unit, acceptance, Go tests | Modelled first (`ckpts`, `handoffs` in `private:crates/models/src/owned.rs`): an entry may be a checkpoint or a handoff; `CheckpointOnLog` (a node's and an owner's checkpoint is one the stream acknowledged, at its number) and `CheckpointKept` (retention never took a node's checkpoint) hold under retention and takeovers (2 owners and 2 numbers, `MC_owned_checkpoint`; 3 owners and 1, `MC_owned_checkpoint_three`; 3 and 2 runs out of a runner's memory), each failing with its rule off: `ckpt_acked` (a node takes a checkpoint only from an owner that knows it acknowledged: `MC_owned_checkpoint_unacked`), `keep_checkpoint` (retention stops at the node's checkpoint: `MC_owned_checkpoint_trimmed`), `ckpt_held` (a node takes or keeps a checkpoint only where its retention left it). The model found `ckpt_held`'s need: the owner tells the checkpoint a request after the one that stored it, and a node's retention may take it in between (`MC_owned_checkpoint_trimmed_first` keeps the counterexample). `Claimable` (a majority promises a new owner whoever a handoff named) holds (`MC_owned_handoff`) and fails with `handoff_advisory` off (a design guard: decision 6). At the code: `Copy::mark` and `Copy::accept` against their rules over any copy, told checkpoint, mark and trim (`props_owned`), the record (version 4) round-trips and refuses damage, a version 3 record (the N-1 release's) reads with no gone point, one of 1 or 2 is refused naming its version; Kani: `decode` takes only versions 3 and 4 at their lengths, a checkpoint below the mark (`owned::proofs`). A node alone (`node::props_edition::a_node_keeps_an_owned_stream_s_checkpoint_through_retention`): retention keeps the log from the told checkpoint across a restart, a takeover is handed it, one retention took before the tell is not taken (failed first with the bound and with `ckpt_held` each taken out). The SDK's owners (`model_owner`'s walk, with checkpoints and handoffs among its steps, retention, kills and deletes): a takeover's checkpoint is one acknowledged since the last delete and reads; a handoff left last is the next owner's last word; `a_claim_reads_the_checkpoint_retention_kept_and_the_handoff_left_last` (failed first without the bound: "node 1 holds nothing at 2"). The wire field is additive (`Control::Own`'s and `ControlResp::Copy`'s `ckpt`, absent as none: `proto::props`). `ControlEvent` round-trips and refuses what is not one, a fork's bytes unchanged (`owned::props`, `clients/rust`); the gateway's routes and the claim's answer (`http::model::a_checkpoint_and_a_handoff_reach_the_next_claim`, `http::props`); TS and Python against a Community node (`control.test.js`, `test_control.py`); Go against fake nodes. `features/owned.feature` (a checkpoint survives retention and a restart, the next owner with a node down reads on from it; a handoff reaches a reader of every node and the next owner, not the one named), `features/owned-http.feature` (a claim is told both, a node down). The look that a node still holds a told checkpoint and the pin of retention to it are one step under the store's lock, which retention (`trim_stream`, the cap's `cut`) holds as it reads the bound and trims (`Store::pin`): `store::model_shuttle::a_checkpoint_the_node_took_is_one_it_holds`, random and PCT schedules of a retention pass (its own, and the cap's cut) against the owner's request, failed first with the bound read before the trim's lock and a look that did not pin (the review of an earlier change: the model's `MC_owned_checkpoint_trimmed_first` inside one node). A checkpoint suspends retention for its stream: the cap's cut stops at it and goes on to other streams (`node::props_classes::the_cap_cuts_no_owned_stream_past_its_checkpoint_and_goes_on_to_others`, failed first: cut to 35 past a checkpoint at 10); the bound is one number a stream, so a writer's log beside the owner's is kept from it too; and an owned stream that checkpoints rarely grows past its class's retention (O3). An owner is refused on a class that is not plain (a pack, a compacted class), whose retention cuts by its own path (`props_edition::an_owner_is_refused_a_stream_whose_class_retention_cuts_another_way`, failed first: the promise was accepted; `features/owned.feature`). A request pins retention only for a told checkpoint the copy does not hold already (`Copy::mark`'s `keeps`, its own checked by `still`: `props_owned::a_checkpoint_is_taken_below_the_mark_where_it_is_held`, failed first), and retention is told the checkpoint stored (`Store::keep`) after the copy's write, under `Copies::writes`, held from the write's start, only if it changed or a pin was taken: in the order of the writes, so a request stored before never sets the bound back over a later one's (`props_owned::retention_is_told_the_checkpoint_stored_once_and_in_the_order_of_the_writes` checks the skip; the order is by construction: a threaded test did not catch it broken, the commits stagger the threads). A copy's write and fsync are on a blocking thread, a request that stores nothing answered on the worker from a read (`node::props_edition::an_owner_s_write_holds_no_worker_while_the_disk_is_slow`, failed first with the worker ticking 0 times; `props_owned::a_request_that_stores_nothing_is_answered_without_waiting_on_the_disk`). An ordinary owner event whose payload is `{"type":"checkpoint",...}` (or `handoff`, `fork`) is typed by readers as a control event (`ControlEvent::parse` reads payloads), though the nodes take no checkpoint from it. Not verified: that a claim is handed the *latest* checkpoint (the tell goes to the nodes in the background: an owner that dies before a majority heard it leaves the one before, safe as the log from there is kept; the models check only that it is acknowledged and kept); a checkpoint an owner writes with `append` rather than `checkpoint` is typed by readers but not kept by the nodes; the Go SDK's owner against real nodes (CI's `go-client` runs its integration tests; its new methods have fake-node tests only); `ControlEvent::parse` under Kani (serde_json, as `Batch`'s JSON, is beyond it: proptest covers it) | `private:crates/models/src/owned.rs`, `owned::props_owned`, `owned::proofs`, `node::props_edition`, `model_owner` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `http::model`, `features/owned.feature`, `features/owned-http.feature` |
| `icecore-node owner <stream>`: each node's copy of an owned stream as the operator reads it (`Control::Owned`, `Control::Floor`), in lines and `--json` | unit, acceptance | A copy is shown as the node has it (fence, runs, events held); one is deleted when its floor is above its fence, and one taken over at the floor since is not; a node that did not answer says why (`props::owner_shows_each_node_s_copy_and_says_which_are_deleted`). `features/owned.feature`: after a takeover every node is fenced at the second owner with both runs; after a delete with a node down, the nodes that answer say deleted and the one down says it did not answer. Not verified formally: formatting only, no protocol (the CLI is outside the formal gate, `private:scripts/formal-gate.py` EXEMPT) | `icecore-node`'s `props`, `features/owned.feature` |
| Deleting a stream: an epoch floor that replicates as a record, through batches in flight, crashes, a node down during it and a lost disk | `icecore-models` | Its failure modes are interleavings: a batch reserved before the floor and durable after, a restart replaying what was deleted, a stale peer handing the stream back | `Delete` (`private:crates/models/src/mesh_a.rs`) |
| Deleting a stream at the code: what a delete forgets and refuses, against a reference, through the floors' stream, streams leaving RAM and restarts; the floor's choice | proptest, model-based | The model's rules are the store's `reserve`, `settle` and `open`; a twin store checks them with dormant streams | `store::model_delete`, `store::model_dormant`, `node::props_delete` |
| A/B collectors removed (an earlier change's standby, which sent its events' dedup hashes alone and in full only what the active collector missed; unusable): peer protocol 4, and a node refuses a hash-only append (frame kind 15) by name | proptest, acceptance | Kind 15 reads only as `Kind::HashOnly`, the old want (16) is reserved (refused by name, never another kind: a node of protocol 3 still sends it), and a node of protocol 3 was still a peer of 4 (`proto::props`; from 5 the oldest taken is 4); a node answers a frame of kind 15, whatever its body and req_id, with an error that names the removal, counts it under `icecore_requests_total{kind="hash_only"}`, and stores nothing (`props_hash_only`); an old standby's hash-only append over TCP is refused and the connection's next append is stored (`features/dedup.feature`). The model `ab_dedup` (`AbDedup`, `AbLoss`), the SDKs' `Standby` and their tests went with the feature | `proto::props::a_hash_only_append_reads_as_its_removed_kind_and_the_old_want_as_none`, `node::props_hash_only` |
| Exact delivery by dedup id over a log that may hold an id twice (modelled before it is built). Write-path dedup stays per node and best effort, so two producers' copies of an event (two batch identities, one dedup id) may both be stored: a failover, a node restarted in the window. A consumer keeps the ids it delivered and skips a later copy (rule `window`); a restarted one first indexes the ids its committed cursor is past (`rebuild`), read from a node that holds everything its commit covers (`whole`: each writer log up to the cursor's position; on one that does not, it reads another of the stream's nodes or waits for repair). The archive skips a copy of an id it uploaded (`index`) within the window of the copy it kept, by when their nodes took them, whichever came first (`gap`: a pass meets logs in no order of time), its index rebuilt from the archive at a takeover (`from_archive`). A consumer delivers the id from one copy at most over what its commit covers and what it delivered since (`OnceDelivered`), at least once (`AtLeastOnce`), and two copies a window or more apart both (`DeliveredBoth`); the archive holds it once (`ArchiveOnce`, `ArchiveSome`), and two events of one key a window or more apart both (`ArchiveBoth`; `MC_dedup_read_index_by_now`, the index letting ids go by a clock that runs back from one log to the next, fails it: an earlier change's review) | `icecore-models` (`dedup_read/DedupRead`) | Two nodes holding the copies in their own orders (a copy created on either, arriving on the other at any time after: a replicate, or a repair after a long absence, after an archive pass too); a consumer that reads either node by a per-log cursor, moves, commits, restarts from its commit; an archive on either node, passing what its node holds in any order of its logs, taken over at any time, any put failing; each copy carrying its accept time to every node it reaches, by a clock that ticks to 2 against a window of 2: 193,984 states over 14 configs (pinned by `dedup_read::tests`). Each node holds a copy by when it was accepted (`carried`; off, `MC_dedup_read_stamped_on_arrival`, `OnceDelivered`: each node stamping a copy when it takes it, a repair late, lets the copy through, compared with the other as another node took it or as the same node did, `dedup_read::tests` replays both: an earlier change's review), and the window skips a copy within the window of the one it holds, whichever came first (`window gap`; off, `MC_dedup_read_window_since`, `DeliveredBoth`: two copies a window apart, read out of order, deliver one). Each rule off fails: `window` (`OnceDelivered`: a consumer that moves, or reads a node holding both, delivers both), `known` (`MC_dedup_read_window_unknown`, `OnceDelivered`: a consumer reads only once a node said the stream's window, and waits while none answers where the stream is; the code read without it, found by the Jepsen suite's `dedup` under a pause of every node), `rebuild` (`OnceDelivered`), `whole` (`MC_dedup_read_rebuild_partial`, `OnceDelivered`: restarted on a node that lacks the copy it delivered, its rebuild finds nothing and it delivers the other; an earlier change's review), `index` (`ArchiveOnce`: a copy arriving after a pass), the index lost at a takeover (`MC_dedup_read_index_lost`) or rebuilt from the new node's own log (`MC_dedup_read_index_from_log`: the new node may lack the copy the old one uploaded, and uploads the other). **Why not at the node's read path**: a stream has no total order (each node serves its writer logs in its own durable order, and repair changes it), a consumer moves between nodes, and a copy may be stored after the other was served, so no rule a node applies alone is exact for a live reader; only the reader knows what it was given. **Past a commit**: a consumer that restarts delivers again what it delivered past its commit, as for any event, and may deliver it as the other copy. **Bounds**, each expected to fail: an id the consumer's window dropped (`dedup_max_entries`) is delivered again (`MC_dedup_read_window_expired`, `OnceDelivered`), and one the archive's index no longer holds (a copy later than it is kept) is uploaded again (`MC_dedup_read_index_expired`, `ArchiveOnce`); the code counts both. A put that fails (`Fail`) is put again by its log's retry, though its ids are indexed: the index holds which copy it kept and skips only another (`identity`; by the id alone, `MC_dedup_read_index_by_id`, the retry skips its own copy and the archive holds none, `ArchiveSome`, which holds once no retry is pending). Not verified: more than one id or two nodes; an archive pass and its upload are one step, so a takeover's rebuild of the index sees every put the old archive made, which the code relies on the Archive model's `Deadline` for (archive/Archive: a takeover waits out the old archive's last put); readers other than the SDK consumers (the HTTP door and the TypeScript and Python SDKs read per request, with no reader state: best effort). At the archive's code: `Dest::archive_log` puts a copy of an id its index holds under another copy with its event dropped (`Batch::without`), and `Dest::index` rebuilds the index from the archive's chunks at the first look of an archive epoch; `model_archive::the_archive_holds_a_dedup_id_once_though_the_log_holds_it_twice` and `a_node_that_takes_the_archive_over_skips_a_copy_of_an_id_the_archive_holds` (each failed first, packed and not), `a_chunk_put_again_after_a_torn_put_keeps_its_own_ids` (fails with an index by id alone), `props_ids::the_index_skips_only_a_copy_within_the_window_of_one_it_kept` (every skip within the window of a kept copy, over times in any order), `an_archive_that_meets_a_later_event_first_keeps_an_earlier_one_of_its_id` (failed first: an earlier change's review), and `features/dedup.feature`'s failover scenario (a restore gives the id back once). At the code: the node's `ControlResp::Nodes` says its window and cap (`dedup`), and the gateway's frames door passes its nodes' on; the Rust and Go `Consumer` keep a window (`window`), wait while no node said it (`known`: `props_placement::a_consumer_no_node_told_its_window_waits_rather_than_deliver_both_copies` and the Go SDK's `TestAConsumerNoNodeToldItsWindowWaitsRatherThanDeliverBothCopies`, each failed first, and `features/dedup.feature`'s consumer opened while every node is frozen), read back what a resumed cursor is past (`rebuild`) from a node whose end covers every log of the cursor, else wait (`whole`); `props_placement::a_consumer_delivers_a_dedup_id_once_though_the_log_holds_it_twice`, `props_placement::a_consumer_resumed_past_a_dedup_id_skips_its_later_copy`, `props_placement::a_consumer_resumed_where_its_copy_is_missing_waits_rather_than_deliver_the_other` (each failed first), `props_seen::the_window_lets_an_id_through_once_while_it_holds_it` and the Go SDK's `TestTheWindowLetsAnIDThroughOnceWhileItHoldsIt` (the window against a reference), `TestAConsumerDeliversADedupIDOnceThoughTheLogHoldsItTwice`, and `features/dedup.feature`'s failover with the stream's first node frozen, two consumers and one restarted mid-window | `private:crates/models/src/dedup_read.rs`, `props_placement::a_consumer_delivers_a_dedup_id_once_though_the_log_holds_it_twice`, `props_placement::a_consumer_resumed_past_a_dedup_id_skips_its_later_copy`, `props_placement::a_consumer_resumed_where_its_copy_is_missing_waits_rather_than_deliver_the_other`, `props_seen::the_window_lets_an_id_through_once_while_it_holds_it` |
| A delete request on its way to the nodes (finding 9): applied once, or said unknown. A delete forgets the writers there are when it is applied, so one sent again after a node took it forgets a writer that started in between | `icecore-models` (`deletes/Asked`), proptest model-based, cluster test, acceptance | One request, three nodes, two writers starting and appending meanwhile, the request or its answer lost, a dial that fails. Rule Once (a request a node may have applied goes to no other node; the outcome is unknown) off fails `Kept`. At the code, `MeshClient::once` (the frames gateway's delete, the Rust SDK's `Client::delete`, so the HTTP door's) against the model's rule with nodes that refuse the dial, answer, stay silent or close; a node passing a delete on (`Node::forward`, `once`) through a proxy that loses the holder's answer; `features/gateway.feature` with the gateway's first node frozen. The SDK resolves an unknown outcome by the stream's floor (`Control::Floor`), asked of another node, through the same proxy. Not verified: a delete id carried to make a resend safe (not built: the caller is told the outcome is unknown, and the HTTP SDKs do not resend a delete) | `private:crates/models/src/deletes.rs`, `client::props::model_once_sends_a_request_to_one_node_at_most`, `props_placement::a_delete_passed_on_goes_to_one_of_the_stream_s_nodes_at_most`, `props_placement::the_sdk_tells_a_delete_whose_answer_was_lost_took_effect_by_the_stream_s_floor` (`crates/cluster/tests/cluster.rs`) |
| A stream's nodes in a cluster of more nodes than copies: only they store it, and an ack's copies are among them; and the list of nodes changing under it, each node learning of it in its own time | `icecore-models` | Batches reach nodes from clients, peers and repair, through crashes and a lost disk: which paths must refuse a stream that is not the node's is a question about all of them at once. A move's failure modes are interleavings of nodes on different lists: who may vouch, and what may be given up | `Placement` (`private:crates/models/src/mesh_b.rs`) |
| Giving a stream up at the code: gone by identity, feed, read and to the cleaner, taken again whole, through checkpoints and crashes; moves on a five-node cluster against the model's invariants | proptest, model-based | The model's Release is the store's `release`; its rules (Recompare, Quiesce) are checks under the store's lock. The cluster test takes the model's steps in any order | `store::model_release`, `props_move` in `crates/cluster/tests/cluster.rs` |
| A node that stays unreachable taken out of the list with no operator: who decides, when, and what the other nodes see | `icecore-models`, proptest model-based | Decisions made from stale answers by nodes that each think they lead, interleaved with deaths, restarts, cut-offs and the lists' pull: which rules keep a list from shrinking past a stream's copies, losing two nodes in a step or coming back to a node it left. At the code, `replacement` and `Command::Replace` on a simulated cluster against the model's invariants | `Replace` (`private:crates/models/src/mesh_b.rs`), `node::model_replace`, `tenants::model` |
| The end of a stream for a client that reaches it through nodes that do not hold it | `icecore-models` | Whether two answers are two nodes' is a question about who answers for whom | `End` (`private:crates/models/src/mesh_b.rs`) |
| A reader's empty poll (caught up: the Rust and Go SDKs' `Consumer::poll`, and every reader built on it, the gateway's reads and a fork's look at the stream it would take over) | model test at the code, Go integration test, acceptance | The claim an empty poll makes is the end's (`EndCoversAcked`: the answers of any n - copies + 1 of the stream's nodes hold a copy of every acknowledged batch, copies = min(n, 2)): caught up only when that many answered and none had more, else the poll says how many answered. Found from a Go SDK fork that took over a plain stream (owned_test's `ForkExists`, CI on an earlier change): the poll took one empty answer, from a node that missed the batch, for the end, the two that held it not answering. `sdk::model_poll::a_poll_is_caught_up_only_when_enough_of_the_stream_s_nodes_answered` (failed first: an empty poll with the batch on the two nodes down) and the Go SDK's `TestAPollIsCaughtUpOnlyWhenEnoughOfTheStreamsNodesAnswered` (failed first: 0 events, no error); `features/mesh.feature` (a reader with only the node that missed a batch is told, and reads it once another node is back; failed first with the old poll). Not verified: a producer that asks for one copy (`copies` = 1 on a stream of several nodes): its batch can be on a node that does not answer, and a poll of the others' n - 1 is caught up past it, as `Client::end` is | `sdk::model_poll` (`crates/cluster/tests`), `clients/go/integration_test.go`, `features/mesh.feature` |
| A stream's nodes at the code: the choice (one per failure domain, the same from any order of the list, a node added moves no stream between the others), and a five-node cluster against the model's invariants | proptest, model-based | The choice is a pure function every node and version must agree on; the cluster test takes the model's steps (appends through any node, repair) | `placement::props`, `props_placement` in `crates/cluster/tests/cluster.rs` |
| Scoped tokens: what a token reaches, what each request needs, who a connection is | proptest | The scope rule against the rule spelled out (the node's own `__` streams and the usage ledgers `_usage/` reached by no token); the handshake against a table of every token as a client and as a peer, with and without a peers' token | `node::props_tokens` |
| A tenant's reader position through the frames gateway (finding 2): it names only writer logs its stream has, as a node holds a scoped token's commit to; the gateway sends it under the nodes' own token, which a node holds to nothing | model test at the code, acceptance | `names_its_writers` is the one rule, at the node (a scoped token, a key) and at the gateway (a tenant, from the stream's ends as its nodes answer them): through a gateway, a writer and a read-only tenant each commit their writer's position and are refused a writer the stream does not have, another epoch of its writer and a stream nobody wrote; `features/gateway.feature`. Not verified: a budget of group names a tenant may hold (none is built; each commit is still a name's length and its stream's writers, kept until its stream's age limit, `LocalNode::expire_positions`; a stream with none keeps it: accepted risk) | `props_gateway::a_tenant_s_requests_reach_its_streams_through_the_gateway_and_nothing_else_does` (`private:crates/tenancy/tests/gateway_frames.rs`) |
| A stream's class is decided once (simplification review §3): its own entry or longest class in the config, else its tenant's class in the control plane (`classed`, with where it comes from, `ClassKey`), for the appends, the passes, the listing and the scrape; a tenant's class's readers are one series however many streams (the design notes) | proptest, acceptance | any config of exact names and prefix classes, a name, and a tenant's class or none: the config's precedence first, else the tenant's under `<tenant>/*`, a stream's own entry no class; `features/metrics.feature` (a tenant's class's sessions under one series as they grow from 5 to 25). Not changed: `icecore_stream_*`'s `count` label keeps its own lookup (a compatibility decision); a node counts a tenant's stream under its class once it has learnt the tenants' classes (`plane.asked`) | `node::props_classes::a_stream_is_kept_by_the_config_first_then_its_tenant_s_class` |
| The Community edition (`icecore-mesh` without `enterprise`): what it refuses before it writes, and one copy by default | proptest (deterministic) | Each Enterprise setting refused by name and taken by Enterprise; a cluster's `control`/`placement.json`, and the placement `streams.redb` holds, refused; with `--no-default-features`, `Node::open` refuses before the data directory exists, and `target_copies` defaults to 1 (CI's `acceptance-community` runs them on that build); `init --nodes` over 1 and `restore --tenant` refused | `node::props_edition` |
| The binary picks the edition, not the build's features (simplification review §1): the Community binary's `init` writes one copy, a config file that does not say how many copies takes its binary's edition's default (`NodeConfig::parse`: three for Enterprise, one for Community), and a node started by the Community binary (`LocalNode::start`) answers Enterprise-only requests as Community, also in a workspace build that unifies `enterprise` into `icecore-node` | proptest, unit, acceptance | either edition, a config with 1 to 5 copies or none, and a damaged file; a node started by `LocalNode::start` in an `enterprise` build refusing a peer's replicate as Enterprise-only; `features/single-node.feature` with the Community binary of both builds (the pure one in `acceptance-community`, the `enterprise` one beside the node's in the shards: `private:scripts/acceptance-bins.sh`). Not changed: `NodeConfig::single` and a config read by serde alone keep this build's default (a library caller's), and the `--no-default-features` lib lane stays | `node::props_edition::a_config_without_copies_takes_its_binary_s_default`, `a_node_on_its_own_serves_as_the_community_edition_whatever_the_build` |
| Metrics and positions that do not grow with the sessions: which series a scrape has, and when a reader's position expires | proptest, model-based | The series against the rule spelled out (per class, per named stream, per token); positions against a reference of commit times and age limits, through restarts | `node::props_metrics` |
| Operating metrics (the design notes): a stream's ingest counted after dedup and under its config key, every append timed under the answer its client got, each group commit timed with the bytes it made durable | proptest, model-based | Against a model of the node (which identities it holds, which keys each stream has seen): the counters per key, their sum against what the node holds, the outcomes; the fsync count against `icecore_fsyncs_total`, its bytes against the log's growth, with and without write caching | `node::props_metrics` |
| Histogram buckets | proptest | Each `le` bucket counts exactly the values at or below its bound, for any values, bounds and their neighbours included | `metrics::props` |
| Dedup memory by owner: indexed and recorded ids, and what the indexes hold on to | proptest, model-based | The split after every check, record and tick; the memory against what the maps have room for; nothing after a sweep of idle streams | `dedup::model` |
| Copies below target: a batch counted from before it is sent until each peer confirms it by its reply or by holding it when repair reads its log | `icecore-models`, examples | Lost replicates and lost replies interleaved with the origin's repair reading the peer's log from a cursor | `UnderReplicated` (`private:crates/models/src/mesh_a.rs`), `model_metrics` in `tests/cluster.rs` |
| A token's append rate: what is admitted, what waits, what is refused | proptest | For any appends at any times, what is admitted carries no more over any stretch than the rate allows plus one burst; a refusal charges nothing; a writer at its rate never waits | `node::model_limiter` |
| TLS: which addresses parse and how they are dialed; who a node serves; a certificate replaced on disk | proptest, examples | An address keeps its scheme, host and port and nothing else parses (property); 3 nodes over TLS, a plain client, another CA and another name refused, half a pair not served (examples: the handshake itself is rustls's) | `transport::props`, `props_tls` in `tests/cluster.rs` |
| Events larger than a batch: the SDK's chunk codec and the reader's reassembly | proptest, model-based | Any events round-trip in chunks of any size; a reader from any position yields exactly the events that begin at or after it and resumes at an event's start; whatever chunks are missing it yields only events that were sent, in order; on a cluster against the events sent | `icecore-client`: `props`, `model` |
| A producer's retry of an event beside its first copy in flight | `icecore-models` | The node keeps the copy of a dedup id that reaches it first, and batches in flight reach it in any order: `MC_retry` (4 batches, 2 ids, 3 in flight) keeps `FirstSentIsKept` (of the copies that did not fail) with the rule of `Producer::flush` (a batch repeating an id in flight waits), `MC_retry_pipelined` fails it without, and `MC_retry_forgets` fails it for a producer that forgot every id in flight when one batch failed (a review found it; `a_failed_batch_frees_its_own_ids_and_no_others`). In code: the client's model test `events_larger_than_a_batch_come_back_whole_once_and_in_order` (a nightly run of 2,000 cases found it). Not modelled: two producers of one stream sending the same id, where the first to arrive is kept by design; a failed batch of unknown outcome that reaches the node after its retry (no producer can order that) | `Retry` (`private:crates/models/src/client.rs`) |
| A hedged append: one batch sent to the next node while the first has not answered (`MeshClient::append`) | Rust model (`private:crates/models`), model test | Attempts that arrive, are answered, or are given up on and arrive later, at any nodes in any order, the batch spreading between nodes, and the append deadline passing at any step with attempts in flight (an outcome unknown; that it is said by the deadline, not an attempt's `rpc_timeout` after it, is timing the model has no clock for: `client::props::an_attempt_in_flight_does_not_outlast_the_append_deadline`): `client/MC_hedge` keeps `AckedOnce`, `HedgeNeverConflicts` and `RefusedStoresNothing`; `client/MC_hedge_encoded_again` (each attempt encoded anew) fails `AckedOnce`, and on one node (`_one_node`) `HedgeNeverConflicts`, `MC_hedge_refuses_in_flight` (a refusal said while another attempt flies) and `MC_hedge_forgets_silence` (a refusal said after an attempt given up on) fail `RefusedStoresNothing`. The mesh side, two attempts of a batch at any two of 3 nodes at once, crashes and a lost disk: `mesh/MC_append_hedged` (one batch; two batches outgrow 15 GB). The code against a reference that tries the nodes in turn: `client::props::a_hedged_append_settles_as_the_nodes_tried_in_turn_say`. Which node is next is the model's free choice (any node, any order), so a producer's, hedged among the stream's nodes and failed over to the client's others once none of those flies (`MeshClient::append_to`, `tries` in `clients/rust`), keeps the same invariants; that it is that order: `client::props::a_hedge_goes_to_the_next_node_it_is_told_to_try`, `client::props::a_slow_stream_s_node_is_not_hedged_to_another_but_one_down_is_failed_over`, `props::an_append_is_hedged_among_the_stream_s_nodes_or_all_if_none_say` | `private:crates/models/src/client.rs` (`hedge`), `private:crates/models/src/mesh_a.rs` |
| The dedup window and its cap; an idle stream's index swept | proptest, model-based | Against a map of each id's last-kept second | `dedup::model` |
| Restarts: a compacted stream's newest values, a rebuild beside an older node's `floors` file refused, naming it; a restart within the dedup window holds the hot budget and indexes only streams with ids, and wakes a stream over the budget once, not once a record | proptest | | `node::props_restart` |
| One log a directory: a second open of a segment log's directory, in the same process or another, refused before it reads or changes anything; the holder goes on; a successor opens it once the holder is dropped or its process ends; a second node on a data directory refuses to start, and a node opened again in one process waits for the one before; a node shut down in place (`Node::shutdown`) lets its directory and ports go at once, whoever still holds it, and takes no write after, nor answers a request on a connection it took before | proptest (model-based), examples | Two handles opening, appending and dropping in any order against a model of who holds the directory and what was appended (the codebase audit of 2026-11-27, finding 2: two handles both acknowledged LSN 1). Not in a protocol model: the lock is the operating system's, with no protocol of the log's | `props_lock` in `crates/storage/tests/log.rs`, `node::props_restart`, `node::model_append_many::a_stopped_node_answers_nothing_on_a_connection_it_took_before`, `features/storage.feature`, the restarts in `crates/cluster/tests/cluster.rs` |
| Recovery: the index replay in chunks of any size, with late, twice-logged and replaced batches, from nothing and from a checkpoint; what a start says of its phases; its probes; a start killed at any step | proptest, model-based, examples | A replay that absorbs segments on the way against one that keeps the log in RAM and against the live store  An absorb leaves the store's lock free at least a third of its length, sampled from another thread (`model_replay::absorb_leaves_the_store_s_lock_free_between_slices`, an earlier change: one lock grant a slice stalled appends for the whole absorb). Not verified: what an append waits through a pass, a timing (measured by `crates/cluster/tests/copy_forward.rs`, `private:results/copy-forward.md`; no acceptance scenario on the debug binary tells it apart) | `store::model_replay`, `store::props_recovery`, `node::props_recovery`, `summary::props`, `props` in `crates/storage/tests/log.rs` |
| The whole path (SDK, mesh client, RPC, node, store, WAL) on a 3-node cluster, one node down then repairing | proptest, model-based | Reads, resumes, ends and latest values against what was acked | `crates/cluster/tests/sdk_model.rs` |
| Deletes followed to every copy: a node's disk and the archive rid of a deleted stream's bytes within the bound, through nodes down for the delete, crashes, restarts, stores that do not answer and an archiver taken over; at the code, a node given batches, deletes, passes at a clock of its own and restarts, against what each delete doomed and what the disk's files hold; the staircase of what is doomed against every delete kept; the checkpoint's new field round-tripped and refused damaged | `icecore-models`, proptest (model-based) | A bound in time over interleavings of passes, repair, crashes and failures; at the code, a search of every file of the node's directory | `Followed` (`private:crates/models/src/deletes.rs`), `FollowedDisk` (`private:crates/models/src/deletes.rs`), `node::model_followed`, `store::props_doomed`, `summary::props`, `node::model_archive` |
| The off-site archive and a restore: one node of a stream's list archiving it at a time, taken over when its heartbeat in the store is stale, through a store that loses a PUT or its answer or tears an object, crashes, retention, a delete, a destination per tenant, and a restore of what the store holds | `icecore-models`, proptest (model-based), libFuzzer | Its failure modes are interleavings of a pass with retention, a crash and the store's faults; the restore is against a real node's log | `Archive` (`private:crates/models/src/archive.rs`), `RestoreTenants` (`private:crates/models/src/archive.rs`), `node::model_archive`, `archive::props` (the chunk codec's in `crates/node`), `tenants::model`, `fuzz` (`archive`: a chunk) and `private:crates/cluster/fuzz` (`archive_control`: the control plane's parts) |
| The archive packed across logs: each archiver puts one object a pass holding its logs' new chunks and the marks of what it decided (a log's delete, its retention floor; on each chunk where the log began and its generation), and one compactor rewrites objects judging from the store alone (private:results/archive-packing.md; modelled before it is built) | Rust model checker (`private:crates/models`, `archive_pack.rs`) | Two archivers of 2 logs of 2 batches: appends, retention on the log's nodes, a batch replaced by other bytes from a sequence on (the log's next generation), a delete on the log's nodes, a move of a log between the archivers (its new archiver resumes from the store); objects of chunks and marks (4 in the store, in any order, the two logs interchangeable), a torn PUT, a crash that loses an archiver's memory and its compaction in flight, compaction in two steps (read an object, then put its rewrite and delete it), an object dropped whole, the store's sweep of torn objects. pr: each fault alone with a move: 1 tear (7.3M states, 25 s), 1 crash (1.5M, 5 s), 1 replace (8.9M, 28 s); nightly: each pair of faults without a move (4.5M, 25M, 5.9M states; 115 s). Invariants `Lost` (a log the store has held no delete of, archived as its archiver counts it past what a restore of the store alone gives back, without a hole, from where its nodes begin it), `Resurrected` (a restore gives back a log the store has held the delete of), `Ambiguous` (a restore takes an older generation of a sequence than the store holds). Each rule turned off fails: a log counted archived only once its object reads back whole (`Lost`), an archiver new to a log counting only objects that read whole (`Lost`), compaction deleting the old object only once the new one reads back whole (`Lost`), compaction judging from the store's marks alone, not the log's nodes (`Lost`), a restore leaving out a log the store holds the delete of (`Resurrected`), an object dropped whole only once every chunk in it is dead (`Lost`), a mark kept while another object holds a chunk of its log below it (`Resurrected`), a restore taking the newest generation of each sequence (`Ambiguous`), one compactor of an object (`Resurrected`: two of one object); each object compacted by the node that put it (`owners`, the code's) holds too: pr with a move (1.0M states) and a crash (2.1M), nightly with a tear (10.2M) and a replace (12.6M); and the design before marks, each object compacted by the node that put it by what it knows of its logs (`per_owner`), fails once a log moves (`Ambiguous`; it holds without the move). Not modelled: takeover of a log between archivers within a list, per log as the Archive model has it and unchanged; the compactor's own takeover (the first fresh node, as the control plane's state, under the Archive model's Deadline) | `private:crates/models/src/archive_pack.rs`. Not built yet: no code to check against it |
| The archive's code (packs, its only objects): the pack's format, the writer of chunks and marks, a node's resume from the packs' indexes, a restore over packs | proptest, model test, Kani, acceptance | `icecore_node::archive`: a pack's index round-trips and refuses damage, a flipped byte, a cut, another version, another length (`props`); the judge of what is live (`Stored`: dead, taken, needed) agrees with `archive_pack`'s `dead`, `chosen` and `needed` sequence by sequence (`model_pack`); `parse_index` never panics and accepts only chunks in order within the pack (Kani, `icecore-cluster` `archive::proofs`, an index of 54 bytes: one chunk of a log with empty names, or marks). Real nodes over a `file://` store (`model_archive`): one pack a pass for every log, a restore from packs alone; a delete and a trim as marks (a restore leaves the deleted log out and starts the trimmed one at its floor, also for a quiet log by the look at everything); a replaced batch restored as it is now; a torn and an unanswered pack counting for nothing; an object of a writer log's own (an archive before packs) refused by a restore. `features/archive.feature`: a packed archive restored after a node killed, a deleted stream left out, a chunk damaged or missing refused Compaction (`icecore_node::tier`, `Packer::compact` and `Packs::kept`, moved there in U3 with `put_pack`, `read_index` and `get_packed`, which the archive's `Dest` now uses as a `Packer`): `model_archive::the_first_fresh_node_compacts_the_packs_of_one_that_is_gone`, `archive::model::a_chunk_a_later_pack_of_the_node_s_holds_is_compacted_away` (`dedupe`), `archive::model::the_first_fresh_node_finds_a_tomb_for_a_gone_node_s_pack_within_a_pass` (`owners`), and the Core uploader's `tier::model_tiered` (below) | Not verified: (U5, below: the archive now compacts with `compact_grace_ms`, `Packer::reap`) |
| One object store for cold tiering and the archive (the design notes, U0; modelled before it is built): a `tier: true` log kept in `PCAP` packs past local retention and read online by a ranged GET of the pack its node's `REMOTE` table names, while compaction rewrites packs under live readers | Rust model checker (`private:crates/models`, `tiered.rs`) | One log of one node: appends, local retention (`Floor`) and remote retention (`RemoteFloor`), a delete with the store up or not, a replacement that empties the node's `REMOTE` table (and, the log all off its disk, what it knows of the log) then its adopt from the store; packs of a chunk and the marks of their put (3 in the store), a torn PUT, an upload's read-back, compaction in two steps (rewrite put, then `REMOTE` moved and the old pack deleted), a cold read in two steps (look-up, then the GET). pr: 3 batches, 1 tear, 1 replacement (1.6M states, 2 s); nightly: 4 batches, 2 tears, 2 replacements (38.7M, 62 s). Invariants `NoDataLoss` (every sequence acknowledged, not deleted and above the remote floor is on the node's disk or in a pack that reads whole), `Readable` (a cold read of such a sequence returns it), `NoResurrect` (no read returns a sequence deleted). Each rule turned off fails: a chunk recorded only once its pack reads back whole (`NoDataLoss`), a replaced node adopting only packs that read whole (`NoDataLoss`), local retention of `tier: true` trimming only below what the store confirms (`NoDataLoss`), compaction cutting `tier: true` chunks at `RemoteFloor` and tombs, not `Floor` (`NoDataLoss`), a cold read looking its sequence up again on a 404 (`Readable`), a `tier: true` delete reading the store first and refused while it is down (`NoResurrect`), compaction deleting the old pack only once the rewrite reads back whole (`NoDataLoss`). A node new to the log or restarted behind what its peers put adopts the store before its pass (`adopt_first`, an earlier change's rule: off, a pass puts a chunk a whole pack holds already, `NoStalePack`, `MC_tiered_no_adopt_first`). The model's own find: a read that looks up again only once fails `Readable` (`MC_tiered_retry_once`: two compactions within one read delete the rewrite the retry took), so a read looks up again while the look-up names another pack. Not modelled: `by_record`, `owners`, `marks_kept`, `dedupe` (`ArchivePack`'s, two logs and two compactors); `tier: false` (`Archive` and `ArchivePack` as they are); the grace window before an old pack's delete (only makes the race rare) | `private:crates/models/src/tiered.rs` |
| Cold reads and the tier policy against the real code (the design notes, U4; the Tiered model's rules on a node alone): `tier: true` local retention only below the contiguous end `REMOTE` confirms (`tier_gate`, `tier::trim_tiered`), a tier log's floor mark and chunks' `begin` its remote floor from `remote_retention_ms`, never past the node's own floor (`remote_floor`, `tier::remote_floor`), a cursor read below what the node holds served from the chunk `REMOTE` names by a ranged GET, looked up again while the look-up names another pack and the scope adopted once when it names the same (`reads`, `read_retry`, `Uploader::read_cold`, `LocalNode::read_tier_cold`), reads only once a look at the store went through on the node's disk, recorded there (`Uploader::adopted`, `Db::adopted`; in a cluster once every archive destination looked at everything), so a node restarted with the store away reads what it holds and one replaced empty looks first, a tier stream's delete asking the store for its epochs and refused while it does not answer (`ask_on_delete`, `Uploader::epochs`); `Class::tier` and `remote_retention_ms`, the control snapshot's format 7 | proptest (model-based), property tests, acceptance | `tier::model_tier_reads`: the real node and uploader over a `file://` store with a tier stream kept for good, one kept an hour and a half in the store and a mirrored one, appends, passes now and two hours on, torn PUTs, the store down and back, deletes, retention past every batch, cursor reads from the start, a read held after its look-up while a delete's compaction runs, restarts and the node replaced empty; after every step every acknowledged batch of a tier log not deleted is on the disk or in a row that reads whole, and a read serves per log what was acknowledged, byte for byte, from the first batch but what remote retention may take, nothing of a deleted log (24 cases a run). Its counterexample from an earlier change's mutants baseline (a delete after a torn PUT, the store up, refused: a delete's look at its scope compacted, and the torn rewrite failed the look) is kept as `a_delete_after_a_torn_put_with_the_store_up`; a scope's look now leaves a failed compaction to the next pass. Each rule turned off in the code fails it: the gate (data lost), the remote floor (a read short), the cold read itself, the read before the first look (a replaced node reads nothing); the Ask and the read's look again are the property tests' below. Its finds: a replaced node's read looked at `REMOTE` before the store (now `adopted` first); a look only when a log needs the store (a review's suggestion) misses a log only the store holds once the replaced node holds a newer one (now the look recorded on the disk); a feed read only the logs with news cold, never a log only the store holds (now every log `REMOTE` names). `tier::props_tier::a_cold_read_looks_again_while_compaction_moves_its_chunk` (two compactions within one read, and the grace window), `a_replaced_node_deletes_above_the_epochs_the_store_holds` (`ask_on_delete`: refused with the store down, then a floor above the store's epochs, nothing read again), `a_look_at_one_scope_is_not_a_look_at_the_store`, `a_tier_log_is_trimmed_only_to_its_first_hole_in_remote_and_not_while_it_does_not_read`, `a_cold_read_serves_nothing_of_a_log_deleted_before_or_during_it`, `a_tier_stream_on_the_disk_reads_with_the_store_away` (and restarted with the store away; a node replaced empty says try again), `a_tier_stream_off_the_disk_is_listed_until_deleted` (ListStreams), `a_batch_durable_while_a_pass_syncs_waits_for_the_next` and `a_stream_deleted_again_during_a_pass_waits_for_the_next` (what a pass settles, each held at a test gate mid-pass), `a_look_at_one_scope_leaves_the_live_ratio_of_the_store`, `a_cold_read_the_store_does_not_answer_says_try_again`, `a_row_naming_a_pack_gone_is_pointed_at_the_copy_the_store_holds`; `node::model_tier_events::a_tier_session_s_events_are_rebuilt_from_the_object_store` (an extents event from its log's chunks, `LocalNode::tier_pack`, and refused with the store away); `node::props_config::a_tier_class_takes_an_age_limit_and_a_store_and_nothing_that_drops_first` (the refusals, `remote_retention_ms` without `tier` too), `node::props_config::a_timed_read_of_a_tier_stream_from_the_store_says_no_time_for_its_batches`; `tenants::model` (format 7, `TENANT_BYTES` grown for the field: its find, a class at its longest past its room). `features/object_store.feature` (`@community`): a tiered stream read whole after local retention, across a compaction, a kill and the node replaced empty; the store down: the tiered stream kept on disk and the mirrored one trimmed, a tiered delete refused and a mirrored one not; remote retention's read beginning past the first batch; a node restarted with the store away reading a tiered stream from its disk; a tiered stream off the disk listed; the config refusals | Not verified: Enterprise here (the U5 row below) | `tier::model_tier_reads`, `tier::props_tier`, `features/object_store.feature` |
| The Enterprise archive on the Core uploader, one `object_store` config (the design notes, U5): the archive's owner pass is the uploader (`Dest` a `Packer`, `Uploader::record`, `commit`, `take`, `moved`, `compact_marked`), its resume state the `REMOTE` rows recorded after read-back, compaction with `compact_grace_ms`; every node records `REMOTE` rows for the tier logs it holds from its peers' packs (`refresh_tier`) and trims and reads them cold by the tier rules; a node behind its peers adopts before it puts and puts none of its own (`adopt_first`); `Ids` off for tier streams; `object_store.takeover_ms` and `destinations` Enterprise-only, refused by name on Community | proptest (model-based), model tests, property tests, Rust model checker, acceptance | `node::tests::model_archive::model_tiered` (real cluster nodes over a `file://` store, 3 nodes): `a_tier_stream_on_three_nodes_reads_whole_from_any_node` (proptest, appends, passes, trims, any node's cursor read whole against what was acknowledged), `a_node_behind_its_peers_takes_their_pack_and_puts_none_of_its_own`, `a_cold_read_on_a_node_that_does_not_put_follows_a_compaction_under_it`, `a_tier_stream_s_chunks_are_its_batches_whatever_the_dedup_window` (`Ids` off); `a_tenant_s_tier_stream_reads_from_its_own_destination_on_any_node` (`Uploader::get_cold`; a node replaced empty's delete finds the epoch in the tenant's destination, `Uploader::epochs`), `a_tier_class_asked_of_a_node_with_no_object_store_is_refused` (and of a node with its own `retention_ms`), `model_archive::a_stream_deleted_again_during_a_pass_waits_for_the_next`, `a_deleted_tier_log_gets_one_tomb_from_the_node_whose_packs_hold_it` (`Dest::owns`), `a_node_restarted_with_the_store_away_reads_what_it_holds` (`Db::adopted` set by the archive's passes); `tier::props_tier::compaction_leaves_another_destination_s_pack_alone`; `node::tests::an_enterprise_node_archives_by_its_object_store_and_puts_nothing_twice`; `tier::props_config::the_enterprise_fields_round_trip_and_a_community_node_refuses_each_by_name`; `node::props_config::an_archive_section_is_refused_naming_object_store` (an `archive` section, read as its `object_store` by the release before alone, refused by name in place of it or beside it; `null` read as absent; failed first: it was read) and `a_config_that_still_names_the_packs_store_is_refused_by_name` (`null` and `pack: false` read as absent); `tiered.rs` `adopt_first` (above). `features/archive.feature` (`@object_store`): a tier stream on 3 nodes trimmed and read from the store by every node, the owner killed and another taking over, a node restarted behind its peers putting no pack; `features/community.feature`: `object_store.takeover_ms` and `object_store.destinations` refused by name; `features/object_store.feature`: an `archive` of the release before refused by name, in place of the object store and beside it; `features/delete.feature`: a tiered session's delete | Not verified: tenants' destinations (`destinations`) under the Tiered model, whose one store stands for them (a delete asks every destination, tested above; a qualified pack name is read but not adopted again on a 404); the model's one log of one node stands for each node's own (peers' interleaved rows are tested, not model-checked) | `node::tests::model_archive::model_tiered`, `tiered.rs`, `features/archive.feature` |
| One object-store sync loop (the design notes §6.2; modelled before the merge, and each loop as it was checked against the model): a node alone's passes and a cluster destination's are one loop, `tier::Sync` (each log, `Sync::log`; the packs it fills, `Sync::flush`; the compaction its marks call for and the reap, `Sync::finish`), with `tier::Owner` the policy (`Alone`; icecore-cluster's `Own` for a `Dest`), and one look at the packs' indexes (`Uploader::view`); stream splitting (§7.2): a stream with `split_stream_bytes` in a pass's pack goes to a pack of its own, `PCAP` 3's `SPLIT` flag, never put again for space (`Pending::split`, `Packer::compact`), `PCAP` 2 read as shared; the upload limit (§7.2): `obj::Uploads` on `Bucket::put_object`, `upload_bytes_per_sec` past `upload_burst_bytes`, lifted while the disk write gate is closed (`Uploader::lift`), the tenants' GCRA `Limiter` with its burst and wait as fields | Rust model checker (`private:crates/models`, `sync.rs`), proptest (model-based), property tests, Kani, acceptance | `SyncLoop`: one log of up to two nodes over one destination (node 0 first of the list, node 1 taking over when its heartbeat lapses), appends, a delete, local retention below what a node's `REMOTE` confirms, remote retention, packs of a chunk and the marks of its put (4 slots), a pass's PUT then its read-back, a torn PUT, a PUT whose answer is lost, a crash mid-pass (the PUT lands, its record does not), a look (packs cut short removed by a writer, the whole packs taken into `REMOTE`), compaction in two steps, a cold read on either node, heartbeats, the look's end, a lapse. pr: 2 batches, one each of tear, loss, crash and lapse (10.6M states, 45 s). Invariants `NoLoss`, `NoEarlyDelete` (no pack removed while its remover's `REMOTE` names it for a live sequence off the disk), `Idempotent` (no pass puts a chunk of a sequence a whole pack holds), `OneWriter`, `Deleted` (a delete not settled while the store holds the log's bytes and no tomb), `Readable`. Each rule turned off fails: `confirm` (`NoLoss`), `look_first` and `look_after_fail` (`Idempotent`), `deadline` and `handover` (`OneWriter`), `settle_by_count` (`Deleted`), `moved_first` (`NoEarlyDelete`), `look_on_miss` (`Readable`). The loops as they were: the destination's kept every rule (`MC_sync`); the node alone's lacked `look_after_fail` and fails `Idempotent` (`MC_sync_core_before`: a PUT whose answer was lost put again), its fix's test failing first (`tier::props_tier::a_put_whose_answer_is_lost_is_looked_for_not_put_again`). The merge's other finds, each a test that failed first: the node alone's look kept `REMOTE` rows of a pack whose index no longer reads (`rows_of_a_pack_whose_index_does_not_read_go_at_the_look_and_are_put_again`); the destination's loop took a log trimmed whole before any chunk held it for one held at a hole, noted again every pass (`tier::model_tiered`, its counterexample kept in `proptest-regressions/tier.txt`). Splitting: `tier::props_split` (a scope's items split by stream at the bound, each once, in order), `archive::props::a_pack_says_whether_it_is_split_and_a_pack_of_format_2_still_reads` (and refuses a flag it does not know), `tier::props_tier::a_hot_stream_s_expiry_leaves_the_quiet_streams_pack_as_it_is`, `clients/fixtures/archive.json` (`PCAP v3`, `PCAP v3 split`, `PCAP v4 refused`; `PCAP v2` reads as it did), Kani `archive::proofs::any_pack_head_is_refused_or_holds` (`walk_head`, any 10 bytes). The limit: `node::model_limiter::uploads_keep_to_their_rate_past_one_burst_and_are_never_refused`, `tier::props_tier::uploads_wait_for_their_rate_and_not_while_the_disk_is_short`. The code review's finds, each a test that failed first: a pack's PUT waited for the upload limit after the look was asked, so its turn could come after the look stopped holding (`deadline`; now asked once the turn comes, heartbeats and the control state past the limit: `archive::model::a_pack_whose_turn_comes_after_the_look_is_not_put`); a log with a batch durable past the pass's sync was taken for done (`a_log_with_a_batch_past_the_pass_s_sync_is_not_done_with`); a delete's compaction waited for the pass's end, lost when a later PUT failed (now at each flush: `a_delete_s_packs_are_compacted_though_a_later_put_of_the_pass_fails`); `upload_bytes_per_sec: 0` refused at the start (`the_object_store_s_config_is_read_strictly_with_its_defaults`). `features/object_store.feature`: a torn PUT and a lost answer put again, every batch once (the S3 stand-in's fault knobs); a busy stream's packs its own, its age limit leaving the others' as they were; appends' p99 under an upload limit while a backlog uploads, and the wait in `/metrics`; `features/archive.feature`: the archiver frozen past the bound, another taking over, the frozen one run again putting nothing twice | Not verified: the export's own pass (`export::Exporter::pass`) stays a loop of its own (its lease is the destination's look, `Dest::first`, and its PUTs wait for the upload limit; the ExportTakeover model is its); the model's one log stands for each log of a pass, and a pass's logs run one after another under one look; the limit's lift is checked at a pass's start, not under each PUT | `private:crates/models/src/sync.rs`, `tier::props_tier`, `tier::props_split`, `features/object_store.feature`, `features/archive.feature` |
| The derived Parquet + Delta Log export (E1; `crates/node/src/export.rs`, the `export` feature): a node alone writes each export class's events (`StreamConfig::export`) as Parquet files under `topic=/dt=[/hr=]` and commits them, with each writer log's watermark (`txn`), in a hand-written Delta log (protocol, metaData, add, remove, txn), `PutMode::Create` a version; reads below `Wal::sync`'s LSN, a tier class's trimmed sequences from `PCAP` (`Uploader::read_cold`), a `tier: false` class's counted as skipped; the window by accept time over the files' ids, rebuilt from the files in the window at a start; a deleted stream's files and expired ones removed, then deleted after `compact_grace_ms`; a trace-codec stream decoded (`clients/codec`'s reader, resumed at its chain's reset); E2: promoted typed columns and a partition key (`Identity` or `Hash(N)`) from the dedup key, a JSON pointer or a stored span's attribute, the key's value sanitised into its directory (`key_value`, `key_dir`), `max_open_partitions` a commit, overflow to `_other`; `tier.rs`, trim and cold reads unchanged | Rust model checker, proptest (model-based), property tests, Kani, acceptance | The `Export` model below (M0). `export::model_export::the_export_takes_the_reference_s_steps`: a real node alone over a `file://` table, keyed appends whose ids repeat (the write path's dedup off), deletes, a commit failing after its files were put (orphans), the node restarted, passes; after every pass no row twice, no id twice, only rows the reference holds, and at the end exactly its rows (24 cases a run). Breaking `rebuild` or `deletes` in the code fails it. `export::props`: a partition value round-trips and only its own escape reads; a file's path reads back as its partition and a damaged one as none or as its own; a Delta log replays to what was committed; a damaged commit (cut, an add not its path's partition or untagged, a newer protocol, another partitioning, a bad line) refused whole; a Parquet file round-trips (promoted columns, nulls) and a cut one is refused; a first commit with no protocol is refused; the calendar; the window, a window apart at its edge either way; E2: a key value's directory neither traverses nor collides (with another value, the overflow's or Hive's null) and a hashed key is one of its buckets, a value is taken where its source says or is null, column names checked and fixed for a table. The model test's table has a key from the dedup key, a promoted column and `max_open_partitions` 1: every row's column is its payload's and its partition its key's or `_other`. Kani: `export::proofs`, a byte at a time, as `escape` and `unescape` take it (`escaped`, `unescaped`): a byte's escape holds no `/`, reads back, and starts with `%` exactly when it is one (prefix-free, so a value's directory is its own); the decoder never panics on any 4 bytes and reads only what `escaped` writes. Run with `--features export` (ci.yml's and nightly.yml's `kani`); the first harnesses, over whole strings, ran CBMC out of memory (UTF-8 validation and allocation), so the strings are `props`'. `features/export.feature` (`@community`): DuckDB's `delta_scan` reads the topic under its partitions; a node killed mid-export resumes with every event once; a deleted stream leaves the table and the directory; a dedup id once although the log holds it twice, across a restart; a cardinality bomb (500 symbols, 4 partitions a commit) in `_other` with its prices, no commit putting more than 4 key partitions and 5 files; a trace-codec session as its requests (the build with the codec) | Not verified: tenant deletes in code (a node alone has no tenants; the model's delete stands for a tenant's, each of its streams' floor; Enterprise destinations are E3); a Parquet file damaged inside (no page checksum is written: a cut is refused, a flipped byte may read); Kani on the Delta log's JSON (serde_json: not within Kani's reach); the DuckDB scenario was run in CI only | `export::model_export`, `export::props`, `features/export.feature` |
| E3: a cluster's export: each stream's archiver exports it (`Dest::first`, the last look), to its tenant's table, another node taking over when it dies | Rust model checker, proptest (model-based), acceptance | The `ExportTakeover` model below: two nodes, the lease moving, an old owner still committing, a crash (a pass ended before it commits) and a delete; `Once`, `NoLoss`, `NoResurrect`, each rule off failing one, and with no lease at all it holds. `export::model_export::two_nodes_exporting_one_log_keep_each_event_once`: two real nodes holding one log export to one table at random, the reference each event once after every pass and every event at the end. `a_stream_another_node_exports_waits_and_is_read_once_this_node_does`, `archive::model::a_stream_s_exporter_is_its_archiver_by_the_last_look` (cluster). `features/export-cluster.feature`: the exporter of a stream killed mid-export on a 3-node cluster, another finishing, each event once | Not verified: a tenant's own bucket (its table is a scope under the export's url: a control-plane record of an export destination is not built) | `export::model_export`, `archive::model`, `features/export-cluster.feature` |
| E5: compaction and Delta checkpoints. Each pass merges a partition's files under `target_file_bytes` into one once it holds `compact_files` (10), the smallest first up to `target_file_bytes`, in one commit that removes them and adds it (`Exporter::compact`, `merge`): its rows less those of a log deleted below or past retention, dropped if a delete came while it was written, committed by `PutMode::Create` only while every file it merges is live in the version it lands on (refused: the versions missed are read, the watermarks checked as a commit's). Every `checkpoint_interval` (10) commits, a Parquet checkpoint of the table (`checkpoint`: protocol, metaData, watermarks, live files, removed ones) and `_last_checkpoint` naming it; the node's own replay starts from the newest checkpoint listed, whatever `_last_checkpoint` says (a writer of an older version may have put it last, or its checkpoint may be gone: review of an earlier change) (`Table::of_checkpoint`, its actions applied as a commit, `apply`'s checks). A purged file's tombstone leaves the table, and a checkpoint holds those within `compact_grace_ms` alone (review of an earlier change: they grew without bound). A merge that dropped rows is `dataChange: true` | Rust model checker, proptest (model-based), property tests, acceptance | The `ExportCompact` model below: compaction racing commits, crashes and a takeover; `Once`, `NoLoss`, `NoResurrect`, each rule off failing one. `export::model_export::the_export_takes_the_reference_s_steps` gains `compact_files: 2`, `checkpoint_interval: 2`, a pass that fails after its merged file is put (a crash mid-compaction: the file an orphan), one whose compaction a delete overtakes (`Faults::overtaken`: dropped) and the log's commits behind its checkpoint deleted (Delta's log cleanup): after every pass no row twice, only rows the reference holds, at most one file a partition; at the end exactly its rows, and `_last_checkpoint` there once the table passed version 2. `export::props::a_checkpoint_reads_back_as_the_table_it_was_made_of` (files, removed ones, watermarks, partitions, schema; a cut one refused). `a_merge_of_files_another_node_merged_is_dropped`: a node's compaction refused because another node merged its files meanwhile reads the versions it missed and drops its merge (`live_check`). `features/export.feature`: a node killed 6 times at a random moment of passes that each compact leaves each event once and each partition one file; DuckDB's `delta_scan` and the restarted node read the table from its checkpoint after the commits up to it were deleted | A checkpoint's add has no `modificationTime` (0) or stats; old commits and checkpoints are never deleted by the node (a reader starts from `_last_checkpoint`; Delta's log cleanup, or a bucket lifecycle rule, may delete them). A merged file under `target_file_bytes` is merged again with the next ones (a row rewritten about every `compact_files` commits of its partition; `Limitation:`). Not verified: Kani on the checkpoint and `_last_checkpoint` decoders (the `parquet` crate's reader and serde_json: not within Kani's reach; the props round-trip them and refuse a cut checkpoint); that a kill of the scenario lands inside a compaction (its moment is random within passes that each compact: the model test's fault puts the merged file and stops, every time) | `export::model_export`, `export::props`, `features/export.feature` |
| The Core uploader and the `REMOTE` index (the design notes, U3): a node alone (`object_store`) puts its streams' durable batches in `PCAP` packs a scope a pass (`tier::Uploader::pass`), records each chunk in `REMOTE` in `streams.redb` only once its pack reads back (`confirm`, `Uploader::flush`), adopts the store's packs whose index reads and whose chunks decode at its first pass and an hour apart (`reads`, `Uploader::adopt`: a replaced node, a PUT whose answer a crash took), marks a delete and a retention floor in its next pack and drops the rows they make dead, and compacts the packs holding those logs, `REMOTE` moved to each rewrite before the old pack goes `compact_grace_ms` later (`compact_confirms`, `Uploader::moved`, `Packer::reap`) | proptest (model-based), property tests, acceptance | `tier::model_tiered`: the real node and uploader over a `file://` store, appends to 3 streams, passes, a torn PUT, a lost answer, the store down and back, deletes, retention past every batch, restarts, against a reference of what was acknowledged: after every step every row of `REMOTE` names a pack that reads whole and holds the row's sequences byte for byte as acknowledged, and after a pass that went through every batch the node holds of a log not deleted is in a row and no deleted log has one (24 cases a run; 200 by hand). Without the read-back it fails at once (a torn pack recorded). Its finds, each fixed: a log appended before a restart and never put waited in no dirty set (the look at everything now visits every log the node holds); a pass that looked at everything and then failed counted the look done (logs it alone finds waited an hour). `summary::props_remote`: a row and a pack's name round-trip and refuse damage and a cut, a look-up returns the row covering its sequence and none past the log's chunks or of another log whose stream's name begins with this one's (its find: a range unbounded at its end read into the next log's rows), a newer row's format refused by name. `tier::props_tier`: the passes `until_fault` starts put a batch within an interval (a failed one said, the next going on), and a node restarted before it put is behind until its first look; a torn PUT records nothing and the next pass puts it again; a replaced node adopts only a pack whose index reads and a chunk that decodes, removes a pack cut short and leaves an object that is no pack, and fails its look when the store lists and does not answer a GET; a row names its own chunk in a pack of several logs, adopted and rewritten; a log held at a gap is put up to it, and a full pack is put first; a pack mostly dead by a retention mark is put again, `REMOTE` moved at once and the old pack kept for `compact_grace_ms`; a row moves to the copy `dedupe` leaves (its find: the row went with the older pack); a tomb's pack goes at the look once nothing it kills is left; the config's defaults. `features/object_store.feature` (`@community`, the Community binary): every acknowledged batch in the packs byte for byte once, the node killed 3 times while it puts, a delete and retention as marks with their chunks compacted away, a backup of the stopped node saying the store is not in it | Not verified: (cold reads, remote retention and `tier: true`: the row below); adopt checks a pack's size by its name and its index, and each chunk it records by decoding it, not the pack whole; (a PUT whose answer is lost without a crash now sends the node to look at everything before its next PUT: the SyncLoop row, `look_after_fail`) | `tier::model_tiered`, `tier::props_tier`, `summary::props_remote`, `features/object_store.feature` |
| The cluster as clients see it, under faults: no acknowledged event lost, nothing refused read, no event stored or delivered twice, writer logs dense and in order, owned streams fenced and acknowledged once per position, committed positions never skipping, in both durability modes | Jepsen 0.3.16 and Elle (list-append at serializable), the suite's own checkers | Real node processes (5 or more, the Leader0 and the full build) under partitions, SIGKILL with un-fsynced writes lost (LazyFS), pauses, clock skew and jumps, a full disk, membership changes and whole-cluster restarts; what a model or a test in one process cannot reach: the real network, filesystem and clocks together. Bounded by run time (the standard suite: 300 s a test), not exhaustive | `jepsen/README.md`, `jepsen/src/jepsen/leader0/workloads.clj`; "Jepsen" below |

<!-- agents -->
And of the agent features (the HTTP door and its SDKs, extents, appendable messages and the
conventions built on owned streams):

| Part | Tool | Why this tool | Where |
|---|---|---|---|
| E3: the `otel_traces` export kind (the gateway's stored spans, now with their resource and `version: 2`, partitioned by `service_name` and the hour, sorted by start, a Bloom filter on `trace_id`), and the events the gateway stores encoded exported decoded | proptest, model test, acceptance | `spans_export_as_an_otel_traces_table` stores its spans encoded, as the gateway does, and a class without `extents` is refused; `otlp::props::a_span_s_resource_reaches_its_stored_event` (gateway). `a_class_without_extents_exports_the_events_the_gateway_stored_encoded` and `props::an_encoded_event_says_so_and_a_plain_one_does_not`: a log is decoded when its events carry the codec's head, whatever its class. `features/export-cluster.feature`: OTLP spans queried by DuckDB by trace id and service; the gateway scenario reads the events back as sent. Not verified: the OTLP scenario's SDK and DuckDB run in CI only (a stand-in OTLP/JSON exporter showed the table's rows and partitions locally) | `export::model_export`, `otlp::props`, `features/export-cluster.feature` |
| E4: all of a trace in the gateway. `POST /v1/traces` keeps every span attribute, its events and links (the nine GenAI attributes `KEPT` were the only ones), and `POST /v1/logs` takes OTLP log records (protobuf or JSON, gzip), each in its trace's stream (its conversation's if it names one itself, as the SDKs do not), joined to its span by its trace and span ids (an all-zero id is none). A span keeps `MAX_EVENTS` events and as many links, the rest dropped and counted (`droppedEventsCount`, `droppedLinksCount`), and a request decodes to `MAX_VALUES` values at most (an earlier change's review). A stored record is version 3 (`span_json`, `log_json`; versions 1 and 2 still read): the GenAI attributes of `TYPED` as fields, every other attribute within `MAX_ATTRIBUTES` (a span's own, its events' and links' together; past it dropped and counted in `droppedAttributesCount`), message content from every source (`Content`: `gen_ai.{input,output}.messages` as a string or an array, the message, choice and operation-details events of a span or a log record, `gen_ai.prompt`/`gen_ai.completion` and their indexed form) as one list in and one out, stored there alone, what it came with kept where it came (an event of content with its time and other attributes, a log body's other keys); the resource one copy per request group within `MAX_RESOURCES` (an earlier change's review). The `otel_traces` table's columns carry it: `span_attributes` and `resource_attributes` as Parquet maps (`Kind::Map`), the GenAI fields typed (by `Source::Otlp`, from a version-3 field or a version-1/2 attribute), messages, events and links as JSON, a log record's signal, time, severity, event and body | proptest (round-trips), model test at the code, Kani, acceptance | `otlp::props::json_and_protobuf_decode_to_the_same_spans` (every attribute, event and link, either encoding), `log_records_decode_the_same_from_json_and_protobuf` (and a cut request refused or whole), `messages_from_each_source_are_stored_as_one_list_in_and_one_out` (seven sources, each through both encodings: the same messages, the content not kept again where it came from), `content_of_no_known_shape_is_kept_where_it_was_sent`, `the_genai_attributes_are_fields_of_their_own_and_every_other_attribute_is_kept`, `a_span_s_attributes_past_their_cap_are_dropped_and_counted` (to the byte), `a_log_record_or_link_of_bad_ids_is_not_taken`, `a_span_s_events_and_links_past_their_bound_are_dropped_and_counted` (to 300 of each, either encoding), `a_request_of_more_values_than_its_bound_is_refused` (at the bound and one past), `an_id_of_zeros_is_none`; `otlp::proofs::an_id_that_may_be_none_is_none_its_length_or_refused` (Kani: every length to 17 bytes, all zeros none); `otlp::model::an_exporter_s_log_records_fill_their_streams_once` (door and node: a lost answer's retry stores none twice, a record of no trace in `partialSuccess`); `export::props::a_parquet_file_round_trips_and_a_cut_one_is_refused` (with a map column: null, empty, null values), `a_span_s_attribute_is_taken_by_its_key` (version 3's fields), `spans_export_as_an_otel_traces_table` (versions 1, 2 and 3 and a log record in one table), `an_otel_traces_table_made_before_e4_is_refused_by_name`. `features/otlp.feature`: the Python SDK's span with more attributes, an event and a link, and its log record (no conversation of its own, as the SDK writes it), through a network that loses every second answer, each once, the span in the conversation's stream and the log record in its trace's, found by the span's id; `features/export-cluster.feature`: the same read by DuckDB from the `otel_traces` table (map, typed, JSON columns) | A call's messages are its span's and its log records' (joined by `spanId`): a log record is its own event, as spans and log records are exported apart. A log record of no trace and no conversation is not stored. Not verified: the whole decoder under Kani (as before: the parts every byte goes through are proved, `varint`, `fields`, `maybe_id`); an E3 table (`span_attributes` a string) is refused by name, not migrated; OTLP/JSON is parsed whole before `MAX_VALUES` counts it (serde_json's tree). Review of an earlier change found events and links unbounded (a span of a million took 1.6 GB), no bound on a request's decoded values, the content events' other attributes and times dropped with their content, the promise of a log record beside its span that the SDKs do not keep (the scenario's script had given it the conversation), an all-zero id taken for a trace, and an E3 table refused as any mismatch: each has its test above, all failing first but the scenario's (the routing was already the trace's: the promise and the script were wrong). The log records' decoders were written with their tests, which passed at once; the route's model test failed first (no stored log record) | `otlp::props`, `otlp::props_route`, `otlp::proofs`, `otlp::model`, `export::props`, `export::model_export`, `features/otlp.feature`, `features/export-cluster.feature` |
| E5: the `otel_traces` export as two tables a scope, `<scope>/spans` and `<scope>/messages`. A span's `input_messages` and `output_messages` are `list<string>`: each message's hash (`messages`, `hash_of`: BLAKE3-128 of its role, length-prefixed, and its content, the message less its role as JSON with its keys sorted), in order; its payload keeps only what no column holds. `messages` holds each distinct message once a partition (its topic, the conversation's stream, and day): `hash`, `role`, `content`, `first_seen_ns`, `conversation_id`. A commit writes a span's new messages first (`commit_messages`: those its partition's live files do not hold, less the files the same commit removes, `known`), refused it reads the versions missed and the pass goes if one touched a partition of its topics; then the spans. Spans sorted by conversation and start, messages by conversation and first seen; `content` zstd 19 in 8 MiB pages, the hash and content without a dictionary; Bloom filters on `trace_id`, `conversation_id` and `hash`, sized to their file (the `parquet` crate's default, a million values, was most of a megabyte a filter); compaction and checkpoints as the shared E5 row | Rust model checker, proptest (model-based), property tests, acceptance, bench | The `ExportCompact` model below: two tables, a span's messages committed first (`msg_first`), the messages a partition holds from its live files (`live_set`), a refused messages commit going on only if no missed version touched its topic (`topic_check`), a delete below some spans only with the messages surviving spans name written again by the commit that removes their file (`carry`, review of an earlier change), a spans commit refused if another writer committed to the messages table since (`recheck`); `MsgOnce`, `NoDangling`. Review of an earlier change: `a_delete_below_some_spans_keeps_the_messages_the_others_name` (a delete record below epoch 2 while epoch 2's span names a message of epoch 1's file), `an_idle_scope_s_messages_expire` (the messages table's removes commit though no span comes), `an_e4_table_where_e5_writes_is_refused`, `props::a_message_is_named_by_its_role_and_content` (a role of another type, null, none and the empty one are four messages), `what_waits_is_counted_with_its_messages`; each failed with its fix undone. `export::model_export::the_trace_tables_take_the_reference_s_steps`: a conversation whose calls send their history, passes, restarts, a pass failing between the messages' commit and the spans' (`fail_commit`), one failing mid-compaction, a delete of the conversation's stream (later calls naming its messages again): after every pass each span once, each message once a partition and every hash a span names in its partition; at the end every call rebuilt from its hashes, in order. `two_nodes_exporting_two_conversations_keep_each_span_and_message_once`: two real nodes, each exporting both conversations (a takeover's overlap: refused messages commits find their topic touched) or its own (refused commits go on), compacting, the reference after every pass and every call rebuilt at the end. `a_compaction_whose_files_another_node_merged_is_dropped` (both tables), `compaction_never_merges_what_a_delete_took` (`compact_files: 0`; both merges overtaken by a delete; a deleted stream's files compacted before a commit removes them: none added). `the_trace_tables_are_sorted_and_filtered_for_their_queries` (the sort, the Bloom filters, a file under 16 KiB, a delete emptying both tables), `spans_export_as_an_otel_traces_table` (hashes in place of E4's JSON). `export::props::a_message_is_named_by_its_role_and_content`, `a_messages_file_round_trips_and_a_cut_one_is_refused`. `features/export-cluster.feature`: the Python SDK's conversation of 12 calls, each sending the conversation so far; DuckDB rebuilds each call by joining its spans' hashes to the messages table (by topic, day and hash), which holds each of its 25 messages once. `private:bench/traces-export/run.py`, `private:results/traces-export.md`: the corpora through the real gateway and export, the bytes on the store against the OTLP request bodies (a goal, no gate): 58.9× SWE-agent, 57.2× its OTLP spans, 161.8× OpenHands, 12.9× Toucan, 6.2× Claude Code against protobuf; SWE-agent's gap to about 100× is the spans table's per-file footers, a file a conversation (`topic` partitions) | Not verified (review of an earlier change): the carry reads the spans versions it missed just before its messages commit; a spans commit of another exporter landing between that read and the messages commit (two exporters of one stream, a takeover's overlap, with a delete below some of its spans) can still leave a hash naming nothing, the model taking the read and the commit as one step. A message is written once a topic and day: one seen again on a later day is written again (a span joins its messages in its own partition), and two conversations share none. Its file is kept a day past the newest span that first named one of its messages (`Limitation:`: a span of the day accepted later than that names it after its file expired, where retention is under a day). The partitions' hashes are held 16 B a message for a partition written within a day (`Limitation:`), read again from its files after. A span of version 1 or 2 keeps its messages in its attributes too (they were attributes then). Not verified: Kani on the messages file's decoder (the `parquet` crate's reader: not within Kani's reach; the props round-trip it and refuse a cut file); the E4 table at `<scope>` is left as it was (E5 writes `<scope>/spans`) | `export::model_export`, `export::props`, `features/export-cluster.feature`, `private:bench/traces-export` |
| The HTTP door's check of a stranger's encoded event (`extents::check`) | Kani | Every byte pattern of up to 16 bytes and any sequence: it never panics, ends, and takes only an event of this version of at least its smallest form | `#[cfg(kani)] mod proofs` in `clients/codec/src/lib.rs` |
| A2A tasks over streams: a message makes one task, a write is decided on the task as read and lands at the sequence number the read ended at, the inbox after the task (modelled before it is built) | `icecore-models` (`A2aTasks`), proptest, model tests | A client's retries, crashes between the two writes, a worker and a cancel deciding on the same read: interleavings | `private:crates/models/src/a2a.rs`; `a2a::props`, `a2a::model` in `crates/agents/src/a2a.rs`; a write's scope is checked before the task is read (`a2a::model::another_tenant_learns_nothing_of_a_task`, failed first: another tenant's cancel said a held task had ended; `features/a2a.feature`) |
| The OTLP door's protobuf decoder of an exporter's spans (`otlp::decode_protobuf`) | Kani, proptest | Every byte pattern: of up to 10 bytes, `varint` reads what a reference reads; of up to 8, `fields` never panics and takes no byte past the message. Every byte the decoder reads goes through these two; what it makes of them, and longer inputs, are the props below | `#[cfg(kani)] mod proofs` in `crates/otlp/src/lib.rs` |
| The codec behind the SDKs' C ABI (`clients/codec`) | proptest, a fixture, unit | The ABI's bytes against the encoder's for any session, parks and a sequence that goes back; the fixture the TypeScript and Python SDKs check their bytes against, decoded back by the Rust decoder; every export given what C allows (a NULL handle, NULL bytes with a length, a length over `MAX_EVENT_BYTES` or `isize::MAX`) is a no-op or a refusal, from Rust and through ctypes (`clients/python/tests/test_codec_abi.py`). Not verified: Kani of the ABI (it takes the host's pointers, which no proof can check; the codec's `check` and `frame` have their proofs, the row above); Miri past the first encode (libzstd is C: nightly's `codec-unsafe` runs the ABI's encoding paths under AddressSanitizer alone, and Miri on its NULL handles and allocations); a panic inside the encoder, which aborts (`panic = "abort"`) rather than unwinds | `abi::props` in `clients/codec/src/abi.rs`; `clients/{typescript,python}` codec tests |
| The door's room for an HTTP body (`Http::body`): taken for the whole length, at once, when the first part of the body comes, not when its head does, so a client that sends a head and no body holds no room and a body that has begun never waits for room holding some; 503 if no room came within `body_timeout`, 408 if the body did not | Rust model checker (`private:crates/models`, `door_room.rs`), model tests at the code, proptest, acceptance | `DoorRoom`: heads that send no body, honest senders whose bodies come a part a step, and a ready request; room first come first served; every timeout due at its tick in any order with the other steps due then (two timers of one length a moment apart), and a step that can be taken taken before time moves on. `NotStarved` (a request whose body comes is never refused) holds with rule `FirstPart`, for two heads of the whole budget (`MC_door_room`) and for two senders of three quarters of it (`MC_door_room_senders`). Each other rule fails it: room at the head for the length said (`MC_door_room_room_for_length`: an earlier change's CI, `single-node.feature`'s head-and-no-body scenario answered its append 503), the same with a wait for room twice `body_timeout` (`MC_door_room_wait_longer`: heads queued ahead hold the room one after the other), and room part by part (`MC_door_room_per_part`: two bodies each hold part and wait for the rest, an earlier change's review). Room a request needs once its body is in (`extra`: what a gzip body may inflate to, `otlp::post`; an AG-UI post's events, `agui::post`) is taken in the body's one admission (`Http::body`'s `more`) or covered by it (`Http::owned_as` and `append_as_held` take none again): `MC_door_room_extra` holds, `MC_door_room_extra_after` (taken after, holding the body's, as those routes did) fails `NotStarved`; `otlp::model::two_gzip_exports_that_fit_one_at_a_time_are_both_stored` and `agui::model::two_posts_that_fit_one_at_a_time_are_both_stored` (each failed first with 503, a ready append beside them). `http::model::a_head_with_no_body_holds_no_room_a_ready_append_needs` (failed first on main: the door held the whole room for the head) and `two_bodies_that_fit_one_at_a_time_are_both_served` (failed first part by part: 503); the Durable Streams route's append takes its room the same way (`durable::model::a_head_with_no_body_holds_no_room_a_ready_append_needs`, failed first: it took the room at the head); a Durable Streams fork gives its body's room back before its copy, whose batches each take room as an append's (`durable::model::a_fork_whose_body_and_copy_fit_one_at_a_time_is_created`, failed first: held through the copy, 503), and takes it again for its own append once the copy is done (`a_fork_s_own_append_waits_for_room_in_a_full_door`, failed first: stored with the door full); `rpc::props::a_meter_s_limit_is_its_budget_within_what_it_counts`; `features/single-node.feature` (`@http-body`). Not verified: a sender that sends a part and stalls holds the whole length until its `body_timeout`, as a head did on main (the node's half of the room for bodies on their way, `Meter::unread`, is not the door's); the routes that take room for a body already read (`Http::room`) are unchanged | `door_room.rs`, `http::model`, `otlp::model`, `agui::model`, `durable::model`, `rpc::props` |
| Owned streams over HTTP (F1-5): the gateway's claim and owned append (`Http::claim`, `Http::owned_append`), its owners keyed by (stream, epoch) (`Owners`), each owner refusal's status and code | proptest model-based, proptest, examples, acceptance | `model_owners`: any claims (epochs in any order, as claims at once finish), requests and failures, with room for fewer streams than claimed, against a reference: a request is served only by the owner claimed at its very epoch while it has not failed or been put out (the model's `epoch_key`; never one rebuilt, O2), `fenced` below the newest epoch the door knows (a newer claim, a fence the nodes named, or an owner put out, whose epoch is kept), else `reclaim`; a tenant's owners are held to `open_streams` and a claim puts out only its own tenant's; an owner a request holds is never put out. An append dropped mid-flight (its client gone) poisons the SDK's `Owner` before it sends (found by review: it left the owner free to append other bytes at the same number, a second log of the epoch as `MC_owned_resume`; `model::an_append_cancelled_mid_flight_leaves_the_owner_to_take_over_again` failed first), and a request behind a poisoned owner is `reclaim` (`model::a_request_behind_an_unknown_outcome_is_told_to_reclaim`). A claim counts against the tenant's rate and quotas (`model::a_tenant_s_claims_count_against_its_rate`). `props::an_owner_s_refusal_says_its_code_and_epoch`: a fence is 409 `fenced` with the newer epoch, a delete 404 `deleted` with its floor, through the owner's context, anything else 503; routes round-trip `/claim`. `model::a_tenant_owns_a_stream_through_the_door` (a node over loopback): claim, appends at dense numbers, `Icecore-Expect-Seq` (409 `seq_mismatch`), an encoded event checked, a newer claim through this door and through another fences (409 `fenced`), a door restarted or another answers 409 `reclaim`, a claim again holds every acknowledged event, a delete 404 `deleted`. `features/owned-http.feature`: claim and append with a node down, a second claim fences the first, a restarted gateway answers `reclaim` and a claim again holds every event, `Icecore-Expect-Seq` refused and nothing stored, a deleted stream. An owner's event is at most what a node's `Control::Own` takes (one 16 MiB frame, the batch in JSON numbers: about 3.75 MiB, `most_owned`), held at its bound and one byte past it (413). An owned stream holds one shape of event, the raw payload every owner stores (the Rust and Go SDKs' and this door's): an encoded owned append is decoded at the door against its client's arena (the encoded events since its last reset; one whose arena starts at a plain event, before one or before the claim is 400, one that decodes past `most_owned` 413), and every reader reads an owner's log raw (`Consumer`, the door's extents reader included). `model::an_owned_stream_s_events_are_read_and_tailed_back_whoever_wrote_them`: a read and a tail through the door give back plain and encoded events as appended, an SDK owner that takes the stream over reads the same, and the door reads and tails what an SDK owner wrote (failed first: the door's extents reader passed every owner event over, a read gave none). An event the door's reader cannot decode is refused, as a read's 502 and a tail's last message, never passed over with the position moving on (`model::an_event_the_door_cannot_decode_is_refused_not_passed_over`; failed first: a read answered 200 with no events and a cursor past it). `features/owned-http.feature` reads and tails one back over two claims, with a node down. A 200 is read-your-writes: an owned append or control event is answered once its owner's tell reached the nodes (`Http::owner_answer`, `Owner::telling`, best effort within `TOLD_WAIT`), since a node serves an owner's events only to its mark (F1-1) and `Owner::append` tells it in the background; `model::an_owned_append_answered_is_read_at_once_from_any_connection` (40 appends and checkpoints, two readers at once after each; failed first 3 runs of 3, a reader one event short) and `features/owned-http.feature` (each of 30 events read at once by two readers over TCP, with a node down; failed first at the second event) check it (found by CI: the TypeScript SDK's resumable stream read nothing after its owner's first append). The A2A and AG-UI doors' own waits went with it. Not verified: two claims at once through one door (the older is answered `fenced` if it finishes second; no test interleaves them); an event under that bound that a node's WAL segment does not fit (`too_large`, small segments) is refused by the nodes as `Malformed`, answered 503, and the client claims again (the SDK's `Owner` is poisoned by it: a limit of the owner, not of the door); the checkpoint, handoff and owner routes (not built: F1-4) | `http::model_owners`, `http::props`, `http::model` (`crates/gateway/src/http/`), `features/owned-http.feature` |
| The HTTP door's helpers for routes that act for a tenant (`Http::append_as`, `read_as`, `wait_past`), and the routes made of the same pieces | proptest model-based (a node over loopback), examples | `model::a_tenant_s_appends_and_reads_on_its_behalf_keep_the_door_s_rules`: scope (403), `MAX_EVENT` (413, `props::an_event_of_the_most_bytes_is_taken_and_one_more_is_not`), quota (507), rate (429), no room (503), no node (503, 502), nothing refused metered, a read and its position metered, a wait ending on an append, its time or a pause with no node, the retry by a new writer after a delete under it; `model::a_tail_sends_what_is_stored_and_then_each_new_event` | `http::model`, `http::props` |
| An HTTP tail's lifetime (`Config::tail_max_ms`): it ends whole at its age, before a read, and a tail from its last id goes on with no event lost or twice; 0 lets tails last | examples (a node over loopback), acceptance | `http::model::a_tail_ends_at_its_lifetime_and_its_last_id_goes_on_from_there`, `a_tail_lives_an_hour_unless_the_config_says_otherwise`; `http.feature` "A tail ends whole at its lifetime" | Not modelled: a tail that ends mid-event is resumed from the last whole message's id, which the cursor's reads already guarantee (`Consumer`) |
| An A2A Agent Card's URL: the configured `public_url` whatever the Host; without one, the Host only if it is a host and a port alone (no userinfo, path, query); a `public_url` that is no http(s) URL with a host is refused at the start | examples (a node over loopback), acceptance | `a2a::model::the_card_names_the_public_url_or_a_host_and_port_alone`; `a2a.feature` "An agent's card names the gateway's public URL" and "A gateway with no public URL names a Host in a card only if it is a host and a port" | Not verified: the Host's own name (any host and port a client sends is named back to that client) |
| The HTTP door's browser-facing headers: the viewer's CSP names its script and its styles by hash and nothing `unsafe`; `cors_origins` with `*` answers `Access-Control-Allow-Origin: *`, never a page's origin; a share in `Icecore-Share` reads as `?share=` does, its stream alone | examples (a node over loopback), a headless Chromium load of the viewer under the CSP (0 violations, styles applied; not in CI) | `http::model::a_page_of_a_listed_origin_calls_the_door_and_another_does_not`, `a_share_link_reads_and_tails_its_stream_alone` | Not verified in CI: the browser's own reading of the CSP |
| A token's or a key's prefix reaches a stream only at a boundary (`node::reaches`): a prefix ending in `/` or `.` (or empty) by `starts_with`, any other `P` only `P`, `P/...`, `P....`; a list (`Need::List`) only where every name it could give is reached; a token and a key agree. Stream names at the HTTP door hold no control character and no `..` segment | proptest against a reference rule; the node's and the cluster node's model tests against the rule spelled out | `node::props::a_prefix_reaches_a_stream_only_at_a_boundary` (256 cases), `node::props_tokens::a_scoped_token_reaches_only_its_prefixes_to_read_or_write`, `cluster node::tests::every_request_through_the_node_is_refused_exactly_when_its_token_does_not_reach_it`, `http::props::a_name_with_a_control_character_or_a_dot_dot_segment_is_no_stream_here`; `http.feature` "A token's prefix reaches its streams at a boundary" | |
| The HTTP door's connections against clients that read nothing (P0.6): a write that makes no progress for `write_timeout_ms` fails and drops the connection (`icecore_node::stalled::Stalled`, the node's native port's too, below), and a proxied answer whose copy let go of an agent left behind cuts its connection (`conn::Cut`) | tokio paused-time model, examples (a node and a provider over loopback) | `stalled::model::a_write_no_one_takes_fails_in_its_time_and_one_taken_slowly_goes_on` (`crates/node/src/stalled.rs`): write, flush and shutdown to a client that takes nothing fail in their time; a reader that takes a byte within each `after` is kept; reads are never timed. `proxy::model::a_client_that_never_reads_is_dropped_and_gives_back_its_place` and `an_agent_that_stops_reading_does_not_hold_the_recording_up`: the door's place comes back, the recording is whole, an agent left behind gets no last chunk | `crates/node/src/stalled.rs`, `crates/gateway/src/conn.rs`. Not verified: a client that takes a byte just within each `write_timeout_ms` keeps its connection (an idle timeout, not a rate floor); hyper's own `header_read_timeout` bounds a request's head |
| The node's native port against clients that read nothing, too many clients, and a flood of admin reads (the QueenMQ audit of an earlier change, 2.3 and 2.4): a connection whose answers make no progress for `write_timeout_ms` is dropped (its writer fails through `Stalled`, and its reader ends with it); past `max_conns` a new connection is closed at once, and a peer's gives its place back after its hello; `Control::Status` and `/metrics` take one of `ADMIN_READS` places and run on a blocking thread, holding it to the walk's end (a scrape cut short at `METRICS_WAIT` too), and data reads and the probes take none | model tests at the code (a node over an in-memory pipe and loopback), acceptance | A client that sends requests and reads none of the answers is dropped no sooner than its timeout and well within ten of it; one that read its answers and then sends nothing is kept past three; with a cap of 2 the third connection is closed before its hello is answered, and room comes back once one leaves; with a cap of 2, three peers are served and two clients still are; with every admin place held a status and a scrape wait, while a read and `/live` are answered; a scrape cut short holds its place until its walk ends; `features/connections.feature` (a 3-node cluster, the node's timeout 1 s, 50 unread reads; a node of cap 4 still scraped). Not verified: a connection is a peer's only once its hello says so, so connections that send none (each let go within 5 s, 10 s with TLS) can keep a peer's redial out meanwhile (a reserve for peers by address: not built, `Limitation:` at `LocalNode::listen`); the metrics port's own bound is `METRICS_CONNS` and `METRICS_WAIT` (`node::props_recovery`) | `node::model_conns` |
| A panic on a core thread, or at a poisoned lock, ends the process; a request's task does not (the QueenMQ audit of an earlier change, 2.5): the binaries' panic hook aborts on the WAL's thread (`icecore-wal`) and the spares' (`icecore-prealloc`), and on a `PoisonError`; the control plane's core, a task of tokio's, is watched by its metrics (`consensus::core_panicked`: a core that ends without saying why, or says it panicked) and aborts the process (`panics::abort_if`) | unit, model tests in a child process, acceptance | `panics::props`: the rule (`is_fatal`) over thread names and messages; the hook in a child process: a panic on a thread named `icecore-wal` and a poisoned lock end it with SIGABRT, a tokio task's panic does not. `consensus::props`: `core_panicked` over a core that stopped, said it panicked, ended saying nothing, and runs; `consensus::model::a_panic_in_the_core_aborts_the_process`: a real core made to panic (`Raft::external_request`) ends its child process with SIGABRT. `features/panic.feature`: a node whose WAL thread panics (`ICECORE_PANIC_AT`, the `test-util` fault) aborts and comes back whole after repair; a read that panics fails alone. Not verified: the hook's own lines (`panics.rs` is process setup to the formal-coverage gate: an abort writes no coverage); a panic on another blocking thread of the node's (redb's commits, the seal's, which reports its own) fails its caller, as before | `crates/node/src/panics.rs`, `consensus::props`, `consensus::model` |
| Share links, CORS and the viewer (`share`, `Http::shared`, `Http::preflight`, `GET /ui`; IDEAS #8) | proptest, proptest model-based, acceptance | `share::props`: a share reads as signed until the second it expires; one changed in any byte, cut short, or signed under another secret reads nothing; junk (and junk shaped as two base64url parts) never panics and reads nothing; an origin is allowed when listed exactly or by `*`. A link past `MAX_SHARE` (8 KiB) reads nothing, refused before it is decoded, and every link the door gives fits. `http::model::a_share_link_reads_and_tails_its_stream_alone`: a link reads and tails exactly its stream, metered to its tenant; refused (403) on a stream its own is a prefix of, any write, claim, share, list or usage; 401 changed, expired, under another secret, or at a door with no secret; a week at most; only a tenant that reads a stream shares it; a secret under 32 bytes refused at open. `http::model::a_tail_by_a_share_link_ends_when_the_link_expires`; `http::model::a_link_s_tails_take_no_place_of_its_tenant_s` (`LINK_TAILS` of their own, a place given back). `gateway_tenants::model_share::a_link_a_key_gave_holds_no_secret_and_dies_with_the_key` (a node with its control plane): its claims name the key by tenant, id and the digest of its secret (`share::KeyOf`), never the secret; it is refused (401) and its open tail ended once the nodes say the key is revoked (`Control::ScopeOf`, `Keys::tenant_of`); a gateway with a new secret refuses it. `share::props::a_link_names_its_key_by_digest_and_never_by_its_secret`; `http::model` refuses a link whose key the nodes do not take, that names it badly, or names another tenant's key than the link's (401, before any node is asked), and answers 503 with no node to ask; `model_share` refuses a link naming a key that reads nothing (401). The claims are signed, not encrypted: whoever holds a link reads the key's tenant, id and SHA-256, which is never taken as a credential; a tenant's `ScopeOf` is refused at the frames door (`frames::model_append_many::a_tenant_s_scope_of_is_refused_at_the_door`) as at a node (`props_tokens`). The page's CSP (its script's hash), `Referrer-Policy`, `nosniff`; `Vary: Origin` on every answer of a door with origins; `no-store` on a link's read. `http::model::a_page_of_a_listed_origin_calls_the_door_and_another_does_not`: preflight 204 or 403, the origin on every answer to a listed page only, `*`. `features/viewer.feature`: a page follows a stream live by its link, through the gateway's restart and a node down; refusals; expiry, which ends a page's open tail; a key's link, which holds none of its secret, is refused once the key is revoked (a page's open tail ended), and every link once the secret is changed; preflights. Not verified: the page's script (`ui.html`; no browser in CI: `/ui` is checked to be served, and the routes it calls are the ones above); revocation of one link alone before it expires (none: a new `share_secret` revokes every link at once, a `Limitation:` in `share`); a config token's links do not die with the token (it is no key); across an upgrade (the design notes): links given before it name no key and outlive their key's revocation until they expire, a gateway of the release before refuses (401) links that name one, and while every node is of the release before, links that name a key answer 503 (a node before `ScopeOf` refuses it, and is passed over: `props::a_node_before_scope_of_is_passed_over_and_with_none_after_it_no_node_can_say` in `private:crates/tenancy`; the mix itself is not run, `upgrade.feature` has no gateway); a Kani proof of `share::verify` (it runs `ring`'s HMAC and `serde_json`, which Kani does not finish: the property tests take its place) | `crates/gateway/src/share.rs`, `http::model`, `features/viewer.feature` |
| Durable Streams' idempotent producers and expiry on an owned stream (IDEAS #1), modelled before they are built: a producer's `(Producer-Id, Producer-Epoch, Producer-Seq)` as batch identity, two gateways each holding its own table of what the log says and taking the stream over from each other, a producer retrying any batch with the same or other bytes, a gateway crashing, the clock, and a stream deleted once its TTL has passed since its last write | `icecore-models` (`DurableProducers`) | 2 gateways, a producer of 2 epochs, 3 sequence numbers and 2 byte strings, a log of 3 batches, 3 ticks and a TTL of 2. Invariants `NoDuplicate` (each batch identity stored once), `AckedStored` (a batch answered 200 or 204 since the last delete is stored with the bytes it was sent with), `Dense` (a producer's batches in epoch order, each epoch's from 0 with no gap) and `NoLiveDelete` (a delete only once the TTL has passed since the last write, whichever gateway wrote). A switch per rule, each off failing: `rescan` (a takeover builds the table from the whole log: `NoDuplicate`), `redecide` (an append refused by a takeover takes the stream over and decides again: `NoDuplicate`), `stamp_in_batch` (the identity in the same owner append as the events, a crash between them: `NoDuplicate`), `compare_bytes` (a stored identity's other bytes are a conflict: `AckedStored`), `in_order` (403 for an older epoch, 409 for a gap: `Dense`), `fresh_answers` (an answer that appends nothing is made from the log taken over again, not the table a gateway holds: a stale duplicate after a delete, `AckedStored`) and `fenced_delete` (a gateway takes the stream over and reads it, one step, then deletes it, another, with other gateways and crashes between: as the owner it took over as, `Control::DeleteOwned`, refused once another gateway took the stream over since; off, `Control::Delete`, a write another gateway was acknowledged between the two steps is deleted with the stream, `NoLiveDelete`; found by the review of an earlier change at the gateways). The test pins each config's states explored. The owned protocol under it is `OwnedStreams` (above), taken as given; the node's fence check and its delete's record are one step here (see the next row) | `private:crates/models/src/durable.rs` |
| The Durable Streams protocol at the gateway (`/v1/stream/{name}`, `durable`): PUT, POST, GET (catch-up, long-poll, SSE), HEAD, DELETE over an owned stream the gateway owns; offsets, the producer table, the stream's config at sequence number 0, closure, TTL and expiry, ETags | proptest, proptest model-based, examples, acceptance | `durable::props`: an offset (`%020d` of the sequence number) sorts as its number and comes back as it, any other string is a sentinel (`-1`, `now`) or refused; the producer table (`Producers::decide`) answers each request after any history as a reference table of PROTOCOL.md 5.2.1 with batch identity (403 with the epoch, 204 with the highest seq, 409 gap with the seq expected, 409 for a stored identity's other bytes, 400 for a new epoch not at 0); `Stream-Cursor` never goes back and passes a client's that is not behind; `Stream-TTL` is strict decimal; JSON mode flattens one level; the tagged events (`Item`) round-trip. `durable::model` (one node over loopback): `producer_dedup_follows_the_batch_identity_rule`, random producer requests through gateways restarted between them against a reference of batch identity, every answer and the stream's content the reference's; a retry through a gateway taken over by another is a duplicate (rule `redecide`); the life of a stream, a tenant's names under its prefix, what the door refuses, JSON mode, closure (idempotent close, a producer's closing batch retried, 409 with `Stream-Closed`, EOF at the tail of each read mode), a long poll woken or answering 204 with a cursor, SSE data and control events (base64 for binary streams), TTL and expiry deleting the stream, ETag and 304. Each fails with the route taken out. `features/durable-streams.feature`: create, append and read with a node stopped and one killed and restarted; a producer's retry through a restarted gateway stored once; a long poll woken by an append; an SSE reader resuming from its last `streamNextOffset` after the gateway restarts (each failed against `main`'s gateway). The conformance suite (`@durable-streams/server-conformance-tests` 0.3.7): `private:scripts/durable-conformance.sh` installs it with the latest npm (npm 10 cannot resolve vitest 4's peers), runs its runner from a copy outside `node_modules` (its own CLI finds no tests: vitest 4 leaves `node_modules` out), against the gateway in front of the Community node (`NODES=3`: three Enterprise nodes), through a proxy that adds the tenant's token (the suite sends none) and with `cors_origins: ["*"]`. Measured on both: 323 passed, 9 failed, 6 skipped of 338 (with forks: the next row; before them 253, 79 and 6, the 79 every `Fork - *` test). The subscription and delivery APIs (`__ds`, PROTOCOL.md 6 and 7: 501) are off by default in the suite. Not in CI: it fetches the suite from npm each run. Cross-gateway (`durable::model`): a stream written through another gateway is not expired, a stream created again after its expiry is not deleted by the old one's gateway, and answers that store nothing are made from the stream taken over again (each failed first, the review of an earlier change). Not verified: reads through a gateway that another took the stream over from (it reads as far as its own owner knew until its next append or an answer that takes it over again: one gateway reads a stream fresh, `durable`'s header); the sliding TTL counts from the log's last write and this gateway's own reads (reads through another gateway do not count); the delete of an expired stream is `Control::DeleteOwned` at the owner the gateway took over as (refused past a newer owner: `node::props_edition` and `crates/cluster/tests/owned.rs`, `a_delete_fenced_at_an_owner_s_epoch_deletes_nothing_once_a_newer_owner_is_promised`, each failing with the check taken out), but a node reads the fences while it gathers the writers for the floor, and a takeover that completes and is acknowledged a write during that one request, after its nodes were asked, is deleted with the stream (rare: the window is the delete's own round of its nodes, not the gateway's re-read and decision); a gateway's first read of a stream takes it over, a read-only token's too (its reads are an owner's: `Owner::read`; reads by a non-owner through the nodes' committed mark are the upgrade), but no later answer does for a reader, and a writer's read takes it over to answer at most once a second (`a_reader_s_answers_do_not_take_the_stream_over_from_its_writer`), else it answers from the cached state; expiry is applied on the stream's next request, not swept; the drain of a body over the limit before its 413 shows only with a client that stops reading as it writes (the suite's), not over loopback | `durable::props`, `durable::model` (`crates/durable/src/lib.rs`), `features/durable-streams.feature` |
| Durable Streams forks (`Stream-Forked-From`, `Stream-Fork-Offset`, `Stream-Fork-Sub-Offset`; `durable::fork`) by copy over owned-stream forks (F2-0, `owned::fork`): the source's events before the offset copied at their sequence numbers, then the fork's own config (`Config::fork`), which begins the stream again (`Ds::apply`: open, no producers); the source's content type and lifetime unless the fork says its own; a binary sub-offset takes the message's first bytes, a JSON one its first messages | proptest, proptest model-based (a node over loopback), acceptance | `durable::props`: the start as the reference server writes it is offset 0, a fork's event decodes to `Item::Fork` and comes back as it, a fork's config round-trips. `durable::model`: `a_fork_reads_its_source_s_prefix_then_its_own` (at the head and at an offset, a fork of a fork, the source going on alone and closed, the fork open with none of its producers, its content type and TTL inherited; refused for another content type, a source that is not, an offset past the end, and a name in use by another fork; asked again, 200), `a_fork_at_a_sub_offset_takes_part_of_a_message` (binary and JSON; past the message, without an offset, without a fork, not a number: 400), `a_fork_cut_short_before_its_config_is_finished_when_asked_again` (the copy left with its source's config, as a gateway that dies between them leaves it, finished by the fork asked again: fails with that rule taken out); each failed against the 501 first. `features/durable-streams.feature`: a fork reads its source's messages, then its own, after the source is deleted and a node killed (failed against `main`'s gateway). The copy itself, its crashes and retries, is the `Forks` model's (`private:crates/models/src/fork.rs`) and `owned::fork`'s. Conformance: every `Fork - *` test passes but the 9 of a source soft-deleted while forked (410 for its requests, 409 for its name, the cascade of its deletes): a fork by copy holds its own bytes, so a source deleted is gone (404, its name free); forks that share their source's bytes (F2-1) are the upgrade. The review of an earlier change (each failed first): a JSON sub-offset past what the stream holds is refused before the source is read (it was scanned to its end inside the source's lock); a fork at the head asked again with no offset is the fork it is, however the source has grown since (it was 409); only the reference server's exact zero is offset 0. Not verified: a JSON sub-offset counts messages to the stream's end, not its batch's (a plain batch leaves no mark where it ends); two PUTs of one fork at once through two gateways both store their config after the copy, and the later one's is the fork's (a `Limitation:` in `fork`). `durable::props`' `a_fork_s_refusals_are_answered_as_they_mean` maps each of `owned::fork`'s refusals (the door's own, past the end, not owned, in the way, a failure) to its answer; `a_fork_takes_what_its_request_says_and_refuses_what_is_none` the request's own refusals, `-1`, a closed fork and its own TTL (both written for the formal gate's finding) | `durable::props`, `durable::model` (`crates/durable/src/lib.rs`), `features/durable-streams.feature` |
| Forks by copy (the design notes F2-0), modelled before they are built: `fork(A, at, B)` copies owned A's first `at` events into owned B and writes a fork event at `at`; a request and its retries after a crash, A's owner writing and taken over meanwhile, another client claiming B mid-copy | `icecore-models` (`Forks`) | A of 2 seqs and 2 owners (an uncommitted tail superseded by a takeover), 3 fork attempts each with any `at`, one other claimant of B; B's owned protocol taken as given (one log, a fence, an append replacing the log from its seq: `OwnedStreams` above). Invariants `CommittedOnly`, `NoSuperseded`, `PrefixIntact`, `Provenance`, `Fenced`. A switch per rule (`committed_only`, `hide_superseded`, `stop_at`, `fence`, `resume_len`, `check_prefix`), each off fails. Not verified: a plain A and a cross-tenant fork (refused by name before anything is read; acceptance in F2-0a), batches of more than one event (one at a time is the finer interleaving). The code is built (F2-0a) and held to the model by the row below | `private:crates/models/src/fork.rs` |
| Forks by copy at the code (F2-0a): the Rust SDK's `owned::fork` (`Client::fork`), which the gateway's `POST /v1/streams/<A>/fork {at, to}` runs (`Http::fork_as`), and `fork_resume` | proptest model-based, proptest, unit, acceptance | Walks of the model's steps on three nodes over TCP (`model_fork`): A's owner appends and is taken over (its superseded owner's late event refused), fork attempts at the walk's `at` or past it cut short at any point and retried, another client claiming B and writing, the fork's owner writing on. After every step a reader of each node reads, of B, A's committed events each at its number and a fork event only at its `at` after all of them; a superseded owner of B is refused; a fork with nothing in its way finishes, and one past A's end or over another's events is refused as such. The same walk through the door's route (`http::model::forks_through_the_door_keep_the_models_invariants`, B read over HTTP): its scope, each batch's charge, `hold_claim`. Each of the code's rules taken out fails it (`resume_len`, `check_prefix`, `stop_at`); `fence` is the owner's (`model_owner`), `committed_only` and `hide_superseded` the readers' (F1-1). The review's findings, each a test: a fork reads B as its readers do and decides (`fork_resume`, times and bytes) before it claims anything, so a retry of a finished fork and a refused one fence no owner (`a_fork_fences_no_owner_it_does_not_write_for`, the door test); B that is a writer's or another owner's is 409 `exists`; `at` past what A's nodes hold is refused before anything is read; A is read a read at a time (64 MiB ahead at most), never whole; each batch is admitted against the tenant's quotas and rate, given the door's room, and metered as its appends, the whole within `FORK_TIMEOUT` (the door test); two forks of one B at once leave it the fork. `fork_resume` against the rule spelled out (`owned::props`). `features/fork.feature`: a fork and its reads, over HTTP too; a finished fork asked again finds B whole, its owner writing on; the gateway killed mid-copy, then the fork asked again, gives the same B; across tenants 403, and no stream made; a plain stream 409 `not_owned`, and a fork to one 409 `exists`, its events kept. A's events are copied byte for byte, and an owned stream holds raw payloads only (an encoded owned append is decoded at the door), so a fork resumed under a new epoch's log reads back whole. Readers of B read a prefix of the fork while it copies. Not verified: the fork event is an event's payload, which A's owner could write too (a typed control event is F1-4's); a writer's event appended to B after the fork looked (a node takes a writer's append to an owned stream); an owned B claimed and left empty is taken as a fork not yet begun. The SDKs and the CLI (F2-0b): the TypeScript and Python SDKs' `fork` are clients of the door's route (their tests against the Community node and the gateway, as processes: a fork reads as A's first events, its fork event and its own; a fork cut short, B holding a prefix of A, goes on when asked; asked again once whole, null; 409 `conflict`, `beyond_end` with `len`, `not_owned`, `exists` as `ForkRefused`; another tenant's 403 `Forbidden`, and no stream made). `icecore fork <from> --at <n> <to>` prints the route's answer (`model::the_cli_forks_an_owned_stream_and_names_a_refusal_s_status`, failed first; `features/fork.feature`'s CLI scenario). The Go SDK's `Client.Fork` is a port of `owned::fork` over the native frames (no new message: `Control::Owned`, `FetchLog`, the owner's takeover and appends), its fork event serde_json's bytes; checked by `go-client`'s integration test against three real nodes (the same walk as the TypeScript one, and the refusals as `*ForkRefused`) and a door's refusal said as it is (the gateway's frames refuse an owner, so a Go fork has no tenant: a node token's), outside the formal gate (Not verified, below) | `model_fork` (`crates/cluster/tests/owned.rs`), `owned::props` (`clients/rust`), `http::model`, `features/fork.feature` |
| Owned streams in the TypeScript and Python SDKs (F1-6): `claim`, `owner`, an owner's `append` (epoch, `Expect-Seq`, time, encoded), its refusals as typed errors | unit (against each SDK's fake door), acceptance | Each SDK against its fake (`clients/typescript/test/fake.js`, `clients/python/tests/fake.py`, which answer as `http.rs` does): a claim's appends take the next numbers under its epoch to the digit (past 2^53: TypeScript gives it as a `bigint`, error bodies included), `Icecore-Expect-Seq` and `Icecore-Time-Us` sent as asked, an owner of a claim made elsewhere by its epoch; `Fenced` (with the newer epoch), `Reclaim`, `SeqMismatch` (next seq), `Deleted` (floor), and no claim made by the SDK after any of them; sent again only after 429 (a 503 is not, the event stored once); an encoding owner's events are the encoder's from the claim's next sequence, and after a refusal the next is a reset. `features/clients.feature`: the TypeScript SDK claims and appends, the Python SDK claims (encoded) and holds every event, the first is told `Fenced` by the second's epoch, a restarted gateway answers the second `Reclaim`, and a claim again goes on; the quickstart's owner snippets run as printed. Not verified formally: the formal gate covers `clients/{rust,codec}/src` only, so these SDKs have no property tests; they are thin over the door, whose mapping is the row above's | `clients/typescript/test/client.test.js`, `clients/python/tests/test_client.py`, `features/clients.feature` |
| Agent mailboxes over HTTP (IDEAS an earlier change): the TypeScript and Python SDKs' `send`, `requester` and `mailbox`, the Rust SDK's `icecore_client::agent` byte for byte; the door's raw streams, by name (`<tenant>/agents/`: `raw_stream`), a raw event's dedup id (`Icecore-Dedup-Id`), and a group's position (`/cursor?group=`) | `icecore-models` (`mailbox/`), model tests at the door, unit against real processes and the fake doors, acceptance | `private:crates/models/src/mailbox.rs`, modelled first: one requester's requests in turn, an agent's crash between its reply and its commit, a request given up, a requester's restart mid-wait and a request sent twice; `OnlyItsReply` and `Answered` hold, and each rule off fails one (`match_by_id` the first; `cursor_before_send`, `persist_cursor` and `commit_after_reply` the second). At the door (`http::model`): an agent's stream written and read raw by its name, a message under its (percent-encoded) dedup id stored once with dedup on, the same id as a Rust producer's message, a Rust agent's reply read and tailed as stored; a dedup id elsewhere and an encoded append there refused, so no append changes a stream's mode (found in review: a raw append made an encoded stream unreadable, and fenced its writer); no event that begins as an encoded event's, at most one raw record (413), no claim; one an older gateway wrote encoded refused to its readers, never garbled (`features/clients.feature` too); a group's position committed and read back, read from by a Rust agent's `mailbox`, one naming a writer log the stream lacks refused, a bad group name refused, commits counted against the rate (found in review: made-up positions were committed unbounded). `clients/rust/src/agent.rs`, `test/mailbox.test.js` (a Community node and the gateway as processes) and `tests/test_agent.py` (the fake door) hold the same bytes for an id of any characters; the SDKs' tests: a round trip, a timeout, a duplicate and a late reply passed over, a restart mid-wait, a mailbox from its commit, an event that is no message passed over. `features/clients.feature`: a Rust agent answers a TypeScript request and a Python one (re-encoding each byte for byte) with a node down; killed between its reply and its commit, it answers again and each requester takes one reply by its id; a Python requester killed mid-wait, and the reply taken from the position it saved; a wait that hears none ends. Not verified formally: the formal gate covers neither HTTP SDK (`clients/{rust,codec}/src` only); the model has one requester and one agent (several requesters share no reply stream: one each, as the Rust SDK's `reply` says); a stream under `agents/` written encoded by a door before this one reads as its stored bytes | `private:crates/models/src/mailbox.rs`, `http::model` (`crates/gateway/src/http/model.rs`), `clients/typescript/test/mailbox.test.js`, `clients/python/tests/test_agent.py`, `features/clients.feature` |
| Vercel's resumable streams on an owned stream, the TypeScript SDK's `icecore/resumable-stream` (`clients/typescript/resumable-stream.js`): a producer that claims `{keyPrefix}/{id}` and appends a chunk an event, then a done or stop event; a start refused on an id in use; a resume that tails it, skips characters and ends after `idleMs` with nothing new; `hasExistingStream`; a stop that claims the stream (fencing the producer), which the producer sees at once | unit against real processes, acceptance | `test/resumable-stream.test.js` against a Community node and the gateway as processes (`test/community.js`), each failed first against the version before review: a producer killed mid-stream (SIGKILL) resumed whole from another process, whose reader ends by `idleMs`, and its id refused a restart; two readers and the producer's own response each get the whole text once, and a reader that cancels leaves the rest; an id in use refused, live or ended, its producer going on; two `resumableStream` calls at once give no reader two answers; skips inside a chunk, past one and past multi-byte characters, and a start ignoring its skip; a stop cancels the producer's source with no chunk to append; a source that fails stops the stream and one that fails to start starts none; a producer whose gateway restarted (`Reclaim`) stops the stream by a claim of its own. `features/clients.feature`: a producer killed after 5 chunks, a node stopped, resumed whole from another process with a skip, stopped by a third, then `"DONE"`. Not verified formally: the formal gate covers `clients/{rust,codec}/src` only; the module is thin over the owner (the rows above: the gateway's owner and its fences). Not verified: the interleavings of two starts at once beyond the test's (no model of the module); the example route (it needs `ai` and `next`) | `clients/typescript/test/resumable-stream.test.js`, `features/clients.feature` |
| An agent's journal of tool calls over an owned stream (IDEAS an earlier change), modelled before it is built: replicas claim, replay the log, step (a recorded result returned, else the tool run) and append with `Icecore-Expect-Seq`, answers lost (a claim again) | `icecore-models` (`Journal`), unit and model tests against each SDK's fake door, acceptance | `private:crates/models/src/journal.rs`: 2 replicas, 2 steps, 3 claims, a log of 3; its log is what `OwnedStreams` proves (`NoLostAck`, fencing). `RecordedOnce` (no step's result in the log twice) and `FencedZombie` (no result recorded by a replica after a newer claim). An append's answer may be lost two ways: the gateway's owner unusable after it (a claim again), or cut on its way back with the claim still good (the caller steps again on the same journal). A switch a rule, each off fails: `replay` (a replica that claimed again runs the recorded step again) and `expect_seq` (a step stored with its answer cut, stepped again, is recorded twice: `MC_journal_no_expect`; found in review, the first model lost an answer only with its claim and said `expect_seq` was not needed) fail `RecordedOnce`; `fence` fails `FencedZombie`. The code: `Journal` in `clients/typescript/index.js` and `clients/python/icecore.py`, over the gateway's owned read (`Http::owned_read`, `model::an_owner_reads_its_claim_s_log`: the owner's log, earlier claims' events included, paged, metered, refused as an append, a write scope's; a deleted stream 404 `deleted` by the nodes' floor, found in review: a read was answered 503). Each SDK's model test walks three replicas over random steps with the gateway restarted and answers lost (60 walks of 40 steps): no step recorded twice, every result a replica was given is the one recorded; unit tests: replay over pages with others' events passed over (a loop that did not pass them over is caught), a zombie fenced with the newer epoch and its result not recorded, a step stored with its answer cut and stepped again on the same journal recorded once with the stored result returned (`SeqMismatch`, then a replay; fails with that branch taken out). `features/clients.feature`: a TypeScript replica runs two steps, a Python replica claims, is given both results without running them and runs a third, the first is refused that step as fenced by the second's epoch with its tool having run, and the session records each step once; the quickstart's journal snippets run as printed. Not verified: a tool's side effect itself (it runs again where its result was never recorded: the docs say to make it idempotent); the SDKs' code has no property tests (the formal gate covers Rust only) | `private:crates/models/src/journal.rs`, `clients/typescript/test/client.test.js`, `clients/python/tests/test_client.py`, `http::model`, `features/clients.feature` |
| An OpenAI Agents SDK `Session` over an owned stream (IDEAS an earlier change), modelled before it is built: processes read the session's history (a plain read before their claim), claim at a first add or pop, read its new entries, and send items and pops as markers with ids on the append-only log, each entry on the wire until it lands, is refused or is lost, the sender giving up at any time | `icecore-models` (`Session`), unit and model tests against the Python SDK's fake door, acceptance | `private:crates/models/src/session.rs`: 2 processes, 3 claims, 2 items, 5 sends, 2 on the wire, a log of 4 (3,864,230 states; pinned by `cargo test`, which runs its configs so a mutant of the model fails a test); its log is what `OwnedStreams` proves. `PopReturnsRemoved` (the item a pop returns is the one the log's fold removes there; none only from an empty history), `FencedZombie` (no entry stored from a claim older than the newest), `TurnOnCurrentHistory` (no process adds to a history another wrote to since its turn read it: two processes never interleave silently) and `NoDuplicateAdd` (no item added twice). A switch a rule, each off fails: `fence` fails `FencedZombie`; `claim_check` (a claim after a plain read refused, `SeqMismatch`, unless the log still ends at the entry the read ended at, and the session dead after it) fails `TurnOnCurrentHistory`; `recheck` (a lost answer reads the log and looks for its entry's id) and `expect_seq` (an entry stored only at the end it was sent with, and one not found sent again, the same id at the same end) each fail `PopReturnsRemoved` (a pop lost, or landing late, removes a second item) and, adds only (`MC_session_adds_no_recheck`, `MC_session_adds_no_expect_seq`), `NoDuplicateAdd`. Found in review: the first design claimed at every first operation, a read's included (a transcript view fenced a live writer mid-turn), and had no ids; the second stored an entry at once in its model and so said `Icecore-Expect-Seq` was not needed (an add landing after the recheck read was stored twice), and a session refused its claim kept it (a turn sent again was added). `PopReturnsRemoved` holds by the reads (each operation reads the log's new entries first; nothing is taken from an answer); its check has a unit test (no config fails it). The code: `IcecoreSession` in `clients/python/icecore_agents.py` (`{"items"}`, `{"pop"}` and `{"clear"}` entries with an `id`, others' events passed over; the history their fold), over the gateway's plain read and owned append and read. Its model test walks two processes over random reads, adds, pops and clears with answers lost (cut, 503, an append landing after the next read) and the gateway restarted (60 walks of 30 steps): each read is the fold, each pop returns the fold's last item, no add stored twice, no turn's add succeeds on a history another wrote to since it read; unit tests: the markers and `limit` (`session_settings` its default) with foreign events, a reading session fences no one, a superseded process refused (`Fenced`) at each operation, a stale turn refused its claim with nothing stored and the session refused after, an add whose answer was lost found by its id and stored once, an add landing after the recheck read stored once (`SeqMismatch` for its copy at the same end) (each fails with its rule taken out). `features/clients.feature`: a real `Runner` of openai-agents 0.26.2 (every package pinned and hashed, `agents-requirements.txt`) over a model that counts its input runs two turns, its process is killed, node 2 is stopped, and another process's turn is given the whole history; a process superseded is refused its next turn as fenced and nothing of it is kept; a transcript view reads the session while the agent's model is mid-turn, and the turn completes (fails when reads claim: `Fenced`); the quickstart's snippet runs as printed. Not verified: an entry whose answer was lost and not found after 5 sends, or whose re-read is answered `Reclaim` (the gateway lost its owner), fails the call and may still be stored: a caller that sends it again stores it twice; just after another process's claim, a plain read may not show its last entries, and a claim is then refused though safe (the turn is run again); the SDK's own compaction and history-window hooks (`SessionABC` internals; the protocol's four methods only); the Python code has no property tests (the formal gate covers Rust only) | `private:crates/models/src/session.rs`, `clients/python/tests/test_agents.py`, `features/clients.feature` |
| The MCP endpoint (`POST /mcp`, IDEAS #6): a request of the 2026-07-28 revision (stateless) or of 2025-11-25 (`initialize`, no session), its headers against its body, each tool onto the door's own request (`append`, `read`, `wait`, `list_streams`, `claim`, `append_owned`, `digest`, `fork`), the resource `icecore://streams/{name}` | proptest, examples, model tests at the code, acceptance | `mcp::props`: a table of the spec's server checks (Streamable HTTP, "Server Validation" and "Protocol Version Header"; base protocol, `_meta`), each row a request served in its era or refused with its status and code (a required header missing or saying other than the body, a value's case, `Mcp-Name` in the base64 sentinel: 400 -32020; a version not spoken: 400 -32022 naming those that are; the modern header with no `_meta` or no client capabilities: 400 -32602; a batch, an id that is null or an object, params that are not an object: -32600; not JSON: -32700); any body is a request or a refusal with one of those codes, never a panic; `Mcp-Name` is served only when it is the body's tool, plain or in the sentinel. Each tool's arguments map onto one door request, carried over as they came (an event as `text` or `base64`, as `event_json` says one), and any other arguments are the tool's error, never a request. What is listed says what the spec asks (`resultType` on every result, `ttlMs` and `cacheScope` on the cacheable ones, an `inputSchema` describing every property it requires); a notification is 202, an unknown method 404 -32601, an unknown tool or a resource not a stream's -32602; a tool's result is the door's answer as `structuredContent` and as text, a refusal its error with the door's body. `mcp::model` (a node over loopback): each tool through `POST /mcp` answers what the door's own route answers for the same request, under the same token's scope (`digest` the digest route's, through `Http::digest_as`; `fork` the fork route's, through `Http::fork_as`: a fresh fork, the same fork asked again, and `beyond_end`, `conflict`, `not_owned` and another tenant's `forbidden` with the route's bodies); `wait` ends at its bound with nothing, and at once with an event appended meanwhile, and takes a place among the tenant's and the door's tails while it waits (past them 503, a place freed lets the next through: `a_wait_takes_a_tail_s_place_while_it_waits`, found by review); every stream a tool or the resource names goes through the door's `named` (the nodes' own names, a ledger's, NUL and one past `MAX_NAME` are the tool's error or -32602: found by review); an Origin not allowed is 403 before the token, `GET` and `DELETE` 405. `features/mcp.feature`: two agents exchange messages through the tools while a node is killed, each once and in order, and the digest through the tool is the route's; an agent forks an owned stream with a node down and appends to the fork as its owner; a wait with nothing new ends at its bound; a legacy client initializes with no session, its notification 202, ping and the tools; an agent owns a stream and a second claim fences it with a node down; the refusals (-32020, -32022, 401, 403, 405); an origin the operator allows is served. Not verified: no protocol model, as MCP here holds no state of its own between requests (each is one request of the door, whose protocols are the rows above's: owned streams over HTTP, and `Door` for retries); no Kani proof of `mcp::parse`, whose bytes are JSON decoded by `serde_json` (out of Kani's reach; the proptest above runs it on any bytes); an appended event is stored at least once, as the door's append (an agent that retries after a lost answer may store it twice: `append_owned` with `expect_seq` is the exactly-once path) | `mcp::props`, `mcp::model` (`crates/agents/src/mcp.rs`), `features/mcp.feature` |
| MCP tasks (`io.modelcontextprotocol/tasks`, 2026-07-28; IDEAS an earlier change), modelled before they are built: a task's status records in an owned stream of its tenant's, cancel racing completion, a driver gone and a task driven again, the TTL | `icecore-models` (`Tasks`), proptest, model tests at the code, acceptance | `private:crates/models/src/tasks.rs`: a task, its driver and two re-drives (any of them at any time: the deadline is not modelled), input asked and given, a cancel, crashes. `OneTerminal` (at most one terminal record, and nothing after it: cancel racing completion ends one way), `ResultKept` (a stored result is the task's end) and `KnownOnceCreated` (a task the client was told of is found) hold; `Driven` (a task that has not ended has a driver holding its newest claim) holds; each rule off fails: `fence` (`MC_tasks_no_fence`), `cancel_reads` (`MC_tasks_blind_cancel`), `redrive_claims` (`MC_tasks_redrive_unclaimed`), `redrive_reads` (`MC_tasks_redrive_blind`), `durable_create` (`MC_tasks_told_early`), `redrive_takes_over` (`MC_tasks_redrive_stands`, found by review: a re-drive that found another's since its decision left the task as it stood, having fenced that driver, so two pollers past the deadline killed each other's runs). At the code: `tasks::props`, a record round-trips and other bytes are none; a task is what its records say against a reference fold (its end the first terminal record, its driver's deadline the newest `Working`'s); `redrive` and `expired` decide as the model's `Redrive` and the TTL do, and `after_claim` as its rules do (a claim of a task that has not ended takes it over or ends it); an ended task past its TTL is `gone`; a task's id names its stream under its tenant's prefix and nothing else; RFC 3339 times; the spec's `DetailedTask`. `mcp::props`: tasks only for a client that declares the extension (`-32021` otherwise), `tools/list` and `tasks/list`/`tasks/result` not the extension's, `Mcp-Name` is the `taskId`, `resultType: task` kept. `tasks::model` (a node over loopback): a task's result is kept in its stream and read by another gateway, not by another tenant; cancel racing completion ends one way both ways round; a task left by a driver that went is driven again and ends with the tool's answer, one past its TTL is ended `failed`, and then deleted and answered expired; a read-only token claims no task (its get answers as the task stands, its cancel is refused: found by review). Found by it: an owner's acknowledged mark reaches the nodes in the background (`Owner::tell`), so a task was not found by a `tasks/get` right after its id was given (the model's `durable_create` off at the code); `Owner::told` waits for it. `features/mcp.feature`: the official TypeScript SDK (`@modelcontextprotocol/client` 2.4.0 pinned to 2026-07-28, `@modelcontextprotocol/ext-tasks` 0.2.3, `mcp-tasks/`) starts a task, keeps its reference and goes; the gateway is killed and restarted; the SDK resumes from the reference and the task completed (driven again by the restarted gateway); cancel racing completion with a node down; a client that does not declare tasks gets the tool's answer and -32021. Not verified: the deadline and the TTL as times (the model lets a re-drive come at any time, a stronger adversary); `input_required` at the code (no tool of the gateway asks for input: `tasks/update` is taken and changes nothing); a task nobody asks of after its TTL keeps its stream (an operator's stream class with `retention_ms` on `<prefix>mcp-tasks/` is the backstop) | `private:crates/models/src/tasks.rs`, `tasks::props`, `tasks::model` (`crates/agents/src/tasks.rs`), `features/mcp.feature` |
| A tenant's quotas of stored bytes and of streams at the gateway | Model tests at the code, against a node | A quota reached is refused at both doors and freed by a delete; a reader position's commit is admitted as a claim is, at both doors (`frames::model_admit::each_request_through_the_door_is_admitted_and_metered_by_its_tenancy`, failed first: the frames door forwarded it unadmitted; `features/control.feature`); not modelled: counts are the nodes' answers, sampled every `quota_ttl`, and a tenant passes a quota by what it appends or starts through other gateways in that long (the stated tolerance) | `http::model`, `props_gateway` in `private:crates/tenancy/tests/gateway_frames.rs` (`a_tenant_s_key_opens_its_prefix_through_the_gateway_until_it_is_revoked`) |
| `icecore-gateway dev` (IDEAS #4): a Community node and the HTTP door in one process with no config, a token for `dev/` kept under `./.icecore`, a non-loopback address only with `--listen` | proptest, model test at the code, acceptance | `dev::props`: at any address (v4, v6, the ones a developer types) and with `--listen` or not, the door is allowed where it should be, and the generated configs pass both sides' checks: the node's as Community (`edition`, one copy whatever the build's features, which a workspace build sets to Enterprise's three) and the gateway's doors (`doors`, the frames door's rule and the HTTP door's); `cors_origins` is `*` on loopback alone, the node listens on loopback alone, the token reaches `dev/` and neither other streams nor the usage ledgers; the token is made once, kept and owner-only. `dev::model`: a refused address writes nothing; an append is read back with the token after a restart in the same directory, which serves the same token; another prefix is 403. `features/dev.feature`: the binary as a developer runs it, the quickstart's `sh dev` blocks as printed, a SIGKILL and a restart with the data and the key kept, the refusal and nothing listening, `--listen` served. Not verified: the image's `dev` entry (the Dockerfile's shell dispatch; checked by hand, not in CI); `cors_origins` is a field alone until the viewer answers with it | `dev::props`, `dev::model` (`crates/gateway-community/src/dev.rs`), `features/dev.feature` |
| The Core gateway holds no tenancy (the design notes, step T): the doors ask it through `admit::Admit`; the Community gateway's (`admit::Operator`) is the operator's tokens alone, the Enterprise gateway's (`icecore_tenancy::Tenants`, not exported) the key lease, rates for the cluster, quotas and the usage ledger | script check, proptest model-based, unit, acceptance | `private:scripts/brand-export.sh` refuses a public export that holds a ledger, a rate, a quota or the gateway's side of the key lease (its own test plants each and two near misses; it failed first on main, naming `usage.rs`, `Rated`, `Quota` and the key questions). `admit::props::the_operator_s_gateway_serves_its_tokens_and_refuses_a_tenant_s_rate_and_ledger`: Operator refuses a token's rate and the usage settings, naming the Enterprise gateway, and admits, counts and knows nothing else; `model::the_gateway_this_crate_opens_is_the_operator_s` (`crates/gateway/src/lib.rs`): the gateway the crate opens refuses a rated token, and its `/v1/usage` is 404 naming the Enterprise gateway. The doors' tests go through `admit::testing::Counted` (each door meters what it served, admits and rates with the bytes it counts, and answers a quota 507 and a rate 429, or `Rejected` and `Unknown` at the frames door); `model_ledger::a_tenant_is_held_to_its_rate_and_quotas_and_counted_to_its_ledger` (`private:crates/tenancy`): a tenant's rate, its quotas of streams and bytes as a node says what it holds, its use written to its ledger by the meter, and keys asked of a node. `features/single-node.feature` (the Community gateway refuses a rated token by name, serves the operator's, and answers a usage request 404 naming the Enterprise gateway; failed first on main's gateway, which started). Not verified: that every Enterprise scenario's gateway is the Enterprise binary (the runner starts `icecore-gateway` beside the node, and CI's `@community` job the Community one by name) | `admit::props`, `model` (`lib.rs`), `model_ledger`, `props` (`private:crates/tenancy`), `features/single-node.feature`, `private:scripts/brand-export.sh test` |
| A stream exported for eval tools (IDEAS an earlier change): `GET /v1/streams/{s}/export` and `icecore export`, JSON Lines a row an event or a model call | proptest, model tests at the code, acceptance | `export::props`: any events (bodies of JSON compact or pretty, text with newlines, any bytes; owner and other writers) export to a line each and parse back to the events, bodies byte for byte, a one-line JSON body being the row's `payload` itself; any interleaving of a recording's calls (Anthropic and OpenAI deltas, calls ended or not, steps of a call whose request is not read, events not the proxy's) folds to a row a call of its own request, status, answer text and `done`; each provider's non-streamed body; calls that never end hold an export to `MOST_OPEN` calls and `MOST_HELD` bytes, the oldest put out `done` false, every call still one row. `http::model::a_stream_exports_as_its_events_a_row_each_within_the_reader_s_rules` (a node over loopback): rows as read, metered as reads, the event-time window, a stream of more than one read, the end where the stream ended when the export began (events appended since are not rows; event times out of order drop none), an owned stream's rows under the claim's epoch at dense offsets, `calls`, 400 for a format or window it does not take, 403 another tenant's, 503 with no tail place, 502 with no node before any row, and a read failing after rows ends them with an `error` row. `http::model::an_agent_s_stream_takes_raw_events_in_one_record_and_refuses_what_was_encoded_before`: a raw stream (`<tenant>/agents/`) exports its bodies as stored, and one an older gateway wrote encoded there ends the export with an `error` row, as a read refuses it. In `private:crates/tenancy/tests/gateway_model.rs`: the CLI on three nodes with one down while a writer appends: every event acknowledged before the export is a row, once and in order, and the export ends; a prefix, the window, refusals; the CLI fails on an `error` row and on a row cut short, printing the rows before it. `features/session-export.feature`: the real processes, an export while a writer appends with a node down, and a proxy recording's calls with a node down. An owned stream exports what a reader reads: its owner's newest event once the owner told the nodes it is acknowledged, just after the ack (F1-1, the row on owned streams' readers). Not verified: a client that stops reading holds its tail's place for as long as its connection lasts (no route of the door has a write timeout; a tail is the same); Parquet is not made (DuckDB makes it from the rows) | `export::props`, `http::model`, `gateway_model.rs`, `features/session-export.feature` |
| Appendable messages: begin, append, commit and abort one event on the chunk tags, read whole or as deltas | proptest, examples | A model writer log of whole events and messages committed, aborted or left open, chunked at 1 to 16 bytes: from any start a whole reader yields each committed message once and no other, a delta reader shows each message's parts in order with how it ended, and either one stopped anywhere resumes at a message's start and loses nothing; whatever events are missing, a whole reader yields only what was sent and a delta reader a prefix of a message, never an end it did not see; the SDK's producer refuses a part out of place. Not verified: a Kani proof of `Assembly::push` (it holds `Event`s of heap `Bytes` and `String`s, past what Kani finishes; the tag decode is the one-byte match the properties run); no protocol model, as it adds no message, retry or step to the broker's | `chunks::props` in `crates/wire`, `props` in `clients/rust` (examples) |
| Context extents: the trace codec (zstd with the previous event as its prefix), its decoder of a writer's bytes, the reader that starts anywhere | proptest, Kani, model-based, libFuzzer | The bytes come from the network; the reader is a state machine over a log that retention cuts and a memory budget empties | `props`, `proofs` in `clients/codec` (the codec), `extents::model` in `crates/wire` (the reader), `private:crates/cluster/fuzz` |
| An extents producer after a failed append, with batches in flight | `icecore-models` | Acks, failures and stores in any order against what a reader can rebuild | `Extents` (`private:crates/models/src/client.rs`) |
| A client that encodes its own events and retries them through the HTTP door with an idempotency key | `icecore-models` | Lost answers, retries still on their way, and any gateway (a restarted one) taking the retry, against the node's identity rule: `MC_door` keeps `StoredOnce` and `AckedIsStored`; `MC_door_stamped` (a gateway that stamps its own time) and `MC_door_new_log` (a client that sends again in a new log) fail `StoredOnce` | `Door` (`private:crates/models/src/client.rs`) |
| One event of an extents stream rebuilt by a node, against retention at any time and a node that holds part of the log | `icecore-models`, proptest | A read is several reads of the store, and a trim runs between any two | `ExtentsRead` (`private:crates/models/src/extents.rs`), `extents::model`; what one rebuild decodes is held to `REBUILD_BYTES` from each frame's stated length before it is decoded (`a_node_refuses_to_rebuild_what_is_not_an_extents_log_or_is_too_large`, failed first: five events of a few KiB stored rebuilt to 80 MiB; `features/extents.feature`) |
<!-- /agents -->

Not verified: a Community build refuses a cluster's data directory only by its `control/`,
`placement.json`, or the placement in `streams.redb` (11 on). A static-peers node that never ran `place` holds neither, so with its `peers`
removed it opens as a standalone node, serving the other nodes' replicas it holds as its own.
A marker the Enterprise build writes when it opens with peers would close it.

Run them:

```sh
cargo run --release --locked -p icecore-models -- pr       # all 184 PR model configs
cargo run --release --locked -p icecore-models -- nightly  # also the 17 nightly configs
cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup
cargo kani -p icecore-storage -Z stubbing
```

A config with `expect: Some("<Invariant>")` must fail on that invariant: it keeps the
counterexample of a bug a fix closed, so the model is shown to catch it (`icecore-models` fails
if it stops failing).

## Formal coverage: what the checks reach, and the gate

A property or model test is a test in a module named `props` or `model` (or `props_*`,
`model_*`), covering both `proptest!` property tests and deterministic invariant/model tests
(for example in `crates/cluster/tests/cluster.rs`, `private:crates/tenancy/tests/gateway_model.rs`, and
`clients/rust/tests/model.rs`). The `formal-coverage` job reads what only those ran under
`cargo llvm-cov` (each `test` shard runs them first and reports, then the rest) and fails if a line the pull request adds or changes in
a crate's or a client's `src` that `private:scripts/formal-gate.py` names is not run by one (test code, lines llvm-cov does not instrument, the CLIs, and TCP
dialing are not gated). A top-level test or proof module exempts its own lines using Rustfmt's
indentation. Production lines after it still require coverage. A changed
file with lines to gate and no record in the lcov fails it
(no data, or paths that are not the repository's, passed every line before: the codebase audit of
2026-11-27, finding 7), unless it holds only declarations; `private:scripts/formal-gate.py test` checks
that, and the job runs it first. Kani and `icecore-models` report no lines; the tests beside them
do.

Line coverage measures which instrumented lines the selected tests execute. Verification of
branches and invariants depends on their assertions, model bounds and the mutation gate.

```sh
cargo llvm-cov nextest --workspace --exclude icecore-bench \
  -E 'test(/(^|::)(props|model)(_[a-z_]+)?::/)' --lcov --output-path formal.lcov
private:scripts/formal-gate.py formal.lcov origin/main
```

Lines of each module (test code left out) the property and model tests run, before this audit
and after it:

| Module | Before | After | Checks | Not reached, and why |
|---|---|---|---|---|
| `storage/src/record.rs` | 97% | 97% | Kani, `SegmentLog`, crash props | error formatting |
| `storage/src/log.rs` | 58% | 88% | `SegmentLog`, `SegmentRoll`, Kani, crash props, `model` | roll failpoints and damaged-file paths (unit-tested), spare pacing |
| `mesh/src/proto.rs` | 90% | 98% | `proto::props` | |
| `mesh/src/wal.rs` | 0% | 95% | `wal::model` | the deferred flush's error log |
| `mesh/src/dedup.rs` | 0% | 82% | `dedup::model`, `Replication` | `Streams` (per-stream maps, unit-tested) |
| `mesh/src/rpc.rs` | 0% | 76% | `rpc::props`, cluster model | timeouts and closed connections |
| `mesh/src/store.rs` | 27% | 46% | `store::model`, cluster model, `Replication`, `Positions`, `LiveFeed` | retention, time seeks, live feeds (unit and integration tests) |
| `mesh/src/node.rs` | 5% | 53% | cluster model, `Replication`, `Positions`, `LiveFeed` | subscriptions, metrics, retention, conflicts, restart |
| `mesh/src/client.rs` | 0% | 35% | cluster model | retries on unknown acks, subscriptions |
| `client/src/lib.rs` | 0% | 85% | cluster model, `Replication` (`Client::end`) | time starts, compression off |
| `mesh/src/bin/`, `transport.rs` | 0% | | acceptance suite | process setup, DNS (not gated) |

The gate applies to new code; the "not reached" column is what the next model extensions
should take (node restarts in the cluster model need a `Node` that can stop).

### Core's mutants, caught by Core's tests

The nightly mutation run tests `icecore-node`'s mutants against `icecore-node`'s tests alone
(`--test-package icecore-node --features enterprise,export`, the node as `icecore-cluster` builds it; without `export`, `export.rs` is not built and its mutants all went missed), as
Core's public repository can run them: a mutant only `icecore-cluster`'s tests catch is missed
there (the design notes, M). Before it ran so, the lines only `icecore-cluster`'s tests
ran (llvm-cov of each crate's tests over `crates/node/src`) carried 133 of the crate's 3,705
mutants; each now has a `icecore-node` test that catches it: `node::extents::props_class_refuses`,
`store`'s `a_log_out_of_ram_begins_past_the_segments_the_log_dropped` and replay test,
`node::props_config`, `node::props_cluster_hooks` over a fake of the cluster's hook
(`node::fake_ext::Fake`, an `Ext` a test sets), `node::props_damage`'s restore and scrub, the
list of a node's streams, and `node::model_packs` (the model of a node's packs, moved from
`icecore-cluster`; gone with the packs store in U6, its tier test kept as
`node::model_tier_events`).

Not verified: a mutant on a line both crates' tests run that only a `icecore-cluster` test
catches (a weaker assertion in `icecore-node`'s): coverage cannot tell them, and the whole run
is 280 hours here; the first nightly of this run names them, and they are given tests then.

## Format versions read

A node reads the formats of the oldest release `features/upgrade.feature` starts a cluster
from, a pinned commit (main before segment format 2: the previous release while nothing is tagged), and every one
since: on disk (its data directory) and on the wire (its peers, and this release's clients to
it). Older versions are refused, naming the format found and the ones read:

| Format | Read | Refused | Test |
|---|---|---|---|
| Stream summary, checkpoint; `REMOTE` rows and `PACK_NAMES` (10 on); the owned streams' copies and the placement (11 on); the compacted streams' snapshots (`compact`, 12 on) | 4 to 12 (a summary of 10 to 12 is one of 9, and none is written; the checkpoint is written as 12, which a release before refuses) | 2, 3; a row of another format, by name | `summary::props::summaries_of_version_4_still_read_and_older_or_another_is_refused`, `summary::props::a_value_that_does_not_read_is_refused_naming_its_format_or_damage`, `summary::props_remote::a_row_of_a_newer_format_is_refused_naming_it` |
| Control-plane snapshot (`control::VERSION`) | 2 to 8: until 1.0 a state is written as format 7, the release before's, which it reads (so a cluster rolls back to it), unless it holds what 8 added (`Class::position_groups_max`); 2 to 6 are read as the release before wrote them, the lowest that held the state (`Class::tier` keeps its JSON name `pack`). A Core state (`NoTenants`) is an Enterprise state of no tenant to the byte; a Core node refuses one that holds anything of a tenant's, or a field it does not know | 1 (never written) and 9 on, naming the format found | `tenants::model::a_list_takes_its_room_once_and_an_older_snapshot_reads_without_one` (failed first: format 2 written), `tenants::model::a_snapshot_that_is_not_one_is_refused`, `tenants::model_audit::a_snapshot_keeps_the_audit_log_and_one_of_the_release_before_reads`, `control::props_core` (`crates/cluster`) |
| `owned.redb` and `placement.json` (a node before streams.redb 11) | none: the release before this one carried them into `streams.redb` | either file, at the start (`Node::open`, `Copies::open`) and at a backup (`members_of`), naming it and saying to start the node once with the release before, and the file kept; a rebuild from the log (`streams.redb` removed) that finds owner logs and no copies (`node::props_edition::a_rebuild_that_finds_owner_batches_and_no_copies_is_refused`). Not verified: a removed `streams.redb` whose owners took a promise and wrote no batch, or whose cluster adopted a list, is rebuilt without them, undetected (the runbooks say not to remove it from 11 on) | `owned::props_carry::an_owned_file_of_a_release_before_streams_redb_11_is_refused_naming_it_and_kept`, `props_export::an_export_refuses_a_placement_file_not_yet_carried`, `props_move::a_placement_file_of_a_release_before_streams_redb_11_is_refused_naming_it_and_kept` |
| Compacted-stream snapshot (a row of `streams.redb`'s `compact`, 12 on) | `PCS2` | `PCS1` | `node::props_snapshot::a_format_1_snapshot_is_refused_naming_its_format` |
| `compact/<hex>.snap` (a node before streams.redb 12) | carried into `streams.redb`'s `compact` once at the first start, then removed and the directory synced; a crash before, after the commit or after the removal is carried again, or found done; the row and the file decode to the same map | a file that does not read or decode, by its path, and the file kept, nothing carried; a rebuild from the log (`streams.redb` removed or lost) once retention cut it, a compacted stream's snapshot not in it (`node::props_snapshot::carry::a_rebuild_from_a_cut_log_with_a_compacted_stream_is_refused`). Not verified: `__positions` is not held to that refusal (a rebuild of a cut log brings reader groups' positions back to what the log holds, as before 12 for every other summary) | `node::props_snapshot::carry` (`pcs2_snapshots_carry_into_the_table_as_they_were_and_a_crash_at_any_step_recovers`, `a_damaged_pcs2_snapshot_is_refused_loudly_and_kept`, `a_snapshot_is_a_row_of_the_streams_database_and_a_write_killed_before_its_commit_leaves_the_last`), `features/upgrade.feature` (a compacted stream's newest values read back after an upgrade and a restart) |
| Retention floors file | none | a rebuild of `streams.redb` beside `PCF1` | `node::props_restart::a_rebuild_beside_a_floors_file_is_refused_naming_it` |
| Repair inventory | binary, `INVENTORY_FORMAT` 1 | JSON answers; asks for format 0 | `proto::props::an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`, `node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused` |
| Usage ledger record | 2 | 1 (no `v`) | `usage::props::a_record_of_format_1_is_refused_naming_its_format` (`private:crates/tenancy`) |
| Owned stream's copy record (`owned::Copy`) | 3 (no gone point), 4 | 1 (no mark) and 2 (no checkpoint) by name; another version, damaged, a checkpoint at or past its mark | `owned::props_owned::a_record_of_version_1_or_2_is_refused_naming_its_version`, `a_version_3_record_reads_with_no_gone_point`, `owned::proofs` |
| Community backup file and the archive's packs and chunks (the design notes, U1) | pack `PCAP` 2, chunks `PCAR` 3 (each batch with its `accept_ms`; its batches raw, or one zstd frame from 4 KiB) | `PCAP` 1 and `PCAR` 2 (neither released: no archive or backup of them is read), another version, an encoding this node does not know, batches said to decode past `MAX_CHUNK` or to another length than they do, damaged, cut short; the control plane's `PCAC` keeps its own version, 2 | `backup::props::a_backup_with_any_byte_changed_or_cut_short_is_refused`, `archive::props::a_chunk_round_trips_and_nothing_else_is_one`, `archive::props::a_chunk_s_encoding_and_length_are_checked`, `archive::props::a_pack_s_index_round_trips_and_nothing_else_is_one`, Kani `archive::proofs::any_chunk_head_is_refused_or_holds` (`icecore-node`) |
| A Community restore's `restoring` marker | 2 (`icecore-restore 2 blake3 <hex>`: the backup file's whole digest) | 1 (its size and its index's CRC-32C, which cannot tell two files of one length apart) and any other: refused, saying to empty the directory and restore again | `backup::props::a_restore_into_a_node_marked_by_the_older_marker_is_refused_saying_what_to_do` |
| Storage segment (its records) and its index | segment 3 (`PCR3`, its tag, the batch's identity, 64 bits, and its checksum over its magic too) and 2 (`PCR2`, each record with its batch's accept time, an earlier change: the format before, N-1); index 4 (format 3's) and 3 (format 2's, so a release of format 2 reads it as it wrote it). A record of format 2 reads with its 32-bit tag as it was. A log opened on an active segment of format 2 rolls before it appends (an empty one takes this format in place) | a newer segment or manifest, by name, writing nothing (`features/formats.feature`, `features/upgrade.feature`'s rollbacks); a segment of format 1 (`PCR1`, before an earlier change), listed or a roll's successor, by name ("segment N is format 1: this node reads formats 2 to 3 ...: upgrade through a release that reads both"), writing nothing; an index of version 2 is rebuilt from its segment, which is refused first | `log::props_older_format::a_log_of_a_format_before_the_last_two_is_refused_by_name_and_left_as_it_was`, `log::model_format::a_log_of_format_2_still_reads_its_32_bit_tags_and_appends_in_format_3`, `log::model_format::an_empty_segment_of_format_2_is_of_this_format_in_place`, `log::model_format::an_index_whose_version_is_not_its_segment_s_is_rebuilt`, `record::tests::a_record_carries_its_accept_time_and_one_of_format_1_is_none`, `record::tests::a_record_carries_a_64_bit_tag_and_one_of_format_2_still_reads`, Kani `record::proofs::padded_record_of_format_2_roundtrips`, `log::props_newer_format` |
| Batch (`proto::BATCH_MAGIC`) | `PCB3`, `PCZ4`, `PCZ5` (format 3: a 64-bit identity in the header, a batch's own `xxh3_64` of its body), and `PCB1`, `PCB2`, `PCZ2`, `PCZ3` (formats 1 and 2, each named by its CRC or its header's 32-bit identity, as before). A dedup rewrite keeps the batch's format and identity (`proto::props::a_rewrite_keeps_the_batch_s_format_and_identity`), so a node of the release before reads a rewrite of a batch of format 2 in a rollout | `PCB4` and any other magic, as a bad batch (`features/formats.feature`) | `proto::props::two_batches_of_one_crc_are_two_identities`, `proto::props::a_batch_s_own_identity_is_read_from_any_bytes_and_shorter_bytes_give_0`, the Go SDK's `TestABatchOfFormat2StillReads` |

The golden corpus (`clients/fixtures/`, its README; audit §7.2) pins these formats' bytes
in one place every decoder's tests read: `batch.json` (every batch format, by
`crates/wire/tests/fixtures.rs` and the Go SDK's `TestBatchCorpusReads`), `record.json` (`PCR1`
to `PCR3`, `record::props_fixtures`; `PCR1` read as no record since format 1 was dropped, `retired`), `archive.json` (`PCAR` 3 raw and zstd, `PCAP` 2, and the
versions before refused by name, `crates/node/tests/fixtures.rs`). An entry is never
changed: each test pins every entry of its file by a digest of its bytes and reading, so one
gone, edited or unpinned fails (`an_entry_removed_changed_or_unpinned_fails_the_check`); each
reads as it says, and today's encoders write exactly the bytes under their format's name (a zstd
block by its reading), so a format change without a new version fails. After an archive version
bump the last version's entries may read as refused, naming their version, and nowhere else
(`an_old_entry_may_read_as_refused_only_where_its_test_allows`).
<!-- agents -->
`codec.json` pins the trace codec, read by `clients/codec`'s `abi` tests and the Python and
TypeScript SDKs'.
<!-- /agents -->

A node or a client says peer protocol 10 and takes the release before's, 9, alone
(`OLDEST_PEER_PROTOCOL`; until 1.0 each format and protocol keeps its current version and the one
before, for the upgrade test): a node of 9 speaks every kind this release sends (each replicate
with its batch's accept time, `Kind::ReplicateTimed`,
`proto::props::timed_replicates_come_back_as_sent_and_damaged_ones_are_refused`) and answers a
status without its total, read as 0. A hello answer below 9 is refused naming it
(`proto::props::a_hello_answer_older_than_the_release_before_is_refused_naming_it`, failed first:
a hello answer of 8 was taken; `proto::props::a_hello_answer_says_its_peer_protocol_and_one_below_this_one_s_is_refused`,
`model_replicate_many::a_peer_whose_hello_says_an_older_protocol_is_refused_naming_it`,
`model_append_many::a_node_whose_hello_says_an_older_protocol_is_refused_naming_it`, the Go
SDK's `TestANodeWhoseHelloSaysAnOlderProtocolIsRefusedNamingIt`), and so is a frame of
replicates without times (`Kind::ReplicateMany`, a peer's of 6 alone: `REPLICATE_MANY_REMOVED`,
`props_cluster_hooks::a_replicate_is_a_peer_s_own_and_a_hand_off_s_copy_is_not_fenced`, failed
first: it was taken). A connection whose hello says no protocol with times (a client or a relay
of a version before 7) is still answered a read without them
(`node::props_classes::a_read_with_times_is_answered_without_them_to_a_connection_before_them`):
that is a client's compatibility, not a peer's. Every other old version
still read is one `origin/main` writes (summaries 4 to 7 and the checkpoint's 4, in the
lowest format that holds them, so a rollback to the release before reads them), or one this
release still writes (a keyless batch `PCB1`, a summary or
control snapshot in the lowest format that holds it, a retired log of version 1).

Newer versions are refused too, before the node writes anything, naming the file, its format
and the one the node reads (`Error::Newer`): a segment log's `MANIFEST` (either slot), a segment
it lists, and a segment a roll made that the manifest missed (`FORMAT_VERSION` 1;
`log::props_newer_format::a_log_of_a_newer_format_is_refused_by_name_and_left_as_it_was`, any
version past 1, the directory's bytes compared before and after; failed first: a newer slot
beside one of this format was read silently, a newer unlisted segment was dropped as a torn
roll's, and the other two said "invalid" or "does not match MANIFEST", as damage). Every
segment file is checked first, so nothing is swept, rebuilt or dropped before the refusal (failed
first: a sealed segment's index was written again before a newer active segment was reached),
and a slot counts as newer only under a checksum that holds (failed first: a stale slot whose
format bytes flipped refused the log the other slot opens). Records carry no format, only
headers do: a release that bumps `FORMAT_VERSION` and still reads the format before must roll
such an active segment before it appends, else a rollback reads its records as a torn tail and
zeroes them. Today a header of any other format is refused, so no such segment opens;
`a_format_bump_rolls_an_active_segment_of_the_format_before_it` fails on a bump, to make that
roll in the same change. Kani:
`log::proofs::newer_never_panics`. `features/formats.feature` (both editions): a node stopped,
its `MANIFEST` rewritten to format 2 or its first segment to 4 under a good checksum, refuses to
start saying so and changes no byte of its data directory, and starts once it is of its own
format again; a
client's batch of a newer format (`PCB4`) is refused and nothing of it stored. Not verified: a
newer index file (`IDX_VERSION`) is rebuilt from its segment and written over (a cache of the
segment: nothing acknowledged is lost); the node's redb file (`streams.redb`, with the owned streams' copies since 11)
refuses a newer summary or copy record by the table above, not checked byte for byte here.

## Compatibility rehearsal (the design notes, delivery step 2)

Each exit criterion is an acceptance scenario on real node processes (no deployment, no
manifests' targets, no live ingestion):

| Criterion | Scenario | What it asserts |
|---|---|---|
| Rolling upgrade under traffic, and back | `features/upgrade.feature`: every node rolled to this release under writes and reads, one rolled back (`@nightly`); a node of this release beside the previous release's, rolled back; and "A retried batch stays a duplicate and a saved position holds, through an upgrade and a rollback" | every acknowledged batch read byte for byte by a cursor from every node, each once; a producer's retry of a batch it sent before the upgrade is acknowledged after it and after the rollback and stored once; other bytes under its identity refused; a reader group's position committed on the previous release reads back on this one, and one committed on this one on the previous, and a reader resuming from it reads exactly the batches after it |
| Standalone to cluster import, authorized export back | `features/import.feature` | a Community node's data directory served by the Enterprise node, taken to three copies on three nodes by a new list, then a stopped node exported (`icecore-node backup`, the operator's, with the node's config) and restored into an empty Community node: the same three assertions each way. The export is refused unless the list gives the node every stream and no log it holds has a gap repair has not filled (`short_export`, `node::props_export`, failed first; `--partial` exports what it holds), and a backup or export of a directory with no log or no stream is refused (`backup::props::a_backup_of_a_directory_with_no_log_or_no_stream_is_refused`, failed first: an empty file was written) |
| Licence expiry | `features/entitlement.feature`: "An expired entitlement keeps serving and refuses a new tenant", "... refuses a node joining and the cluster keeps its data", and "A node killed and restarted after the entitlement expired loses no acknowledged batch" | expiry refuses a new tenant and a node joining, nothing else: a node restarted under an expired entitlement starts, and every batch acknowledged before and after the expiry is held by every node |
| A node rejects unsupported formats before writing | `features/formats.feature`, above | |

The previous release is `private:scripts/previous-node.sh`'s: `ICECORE_PREVIOUS_REF` if set, else the
latest tag, and while nothing is tagged `origin/main` (on main, the commit before its last
merge). So the rollout rehearsed is from main without the change: there is no prior release, and the
first tagged release is the baseline for the next rehearsal. Not verified: the Kubernetes
manifests and the gateway across the rollout (the scenarios run node binaries,
the design notes); a node that missed the newest batches entirely (no gap, its log
ends early) exports short: stop it only once the cluster has settled
(`icecore_under_replicated_batches` 0); tenants, keys and classes are not exported (a Community
node has none); a cluster release older than the previous one.

## Protocol model checker

`icecore-models` rejects a selection with no cases and rejects and declines to cache any case
that explores zero initial states. For weak fairness, the checker computes enabled actions from
each state's labelled, non-stuttering transitions before canonicalization. A test graph whose
sole fair-labelled action leaves the state unchanged must report a liveness violation. The PR
suite exercises the same checker on Replication's `Converge` and Replace's `Heals` at the
bounds below.

A safety check keeps the states it has seen by a 128-bit fingerprint (a SipHash and an FxHash
side by side, `checker::fingerprint`), as TLC keeps 64 bits, not whole: whole, the biggest PR
case (`owned/MC_owned_retention`, 33.5M states) took 8.3 GB, over the CI runner's 7.4; by
fingerprint, 2.3 GB, with the same verdicts and state counts on every case. Not verified, and
why: two states of one fingerprint would have the second taken as seen and what follows it not
explored; with n states the chance is about n²/2^129 if the halves were independent (1e-24 at
33.5M). The liveness check keeps its states whole (Tarjan's SCC walks them). Cases run at once
on a thread a CPU, no more than the memory available holds at the biggest case's peak
(`jobs` in `main.rs`): two on the runner, where a cold full run peaks at 4.1 GB. Not
verified: the bound is the PR suite's biggest case; the nightly bounds' cases are not measured
against it, and a nightly shard holding two bigger ones at once may run out of memory (the
`Limitation:` in `jobs`: each case's own peak). A case's pass
is cached by the toolchain, the checker, its model and the modules its model uses
(`checker::cache_key`), not the runner's registry (`main.rs`), so a pull request that adds a
case checks that case, not every one.

## Storage: `private:crates/models/src/storage.rs`

### `SegmentLog`: one active segment

**Models.** `Log::append` (one write per group; without write caching an fsync per group before
the ack, one group at a time; with write caching an ack once written, the deferred flush outside
the log's lock while appends go on (`Log::begin_flush`, `Flush::sync`, `Log::end_flush`), and an
inline sync once unsynced plus in-flight bytes reach twice `flush_bytes`), the kernel writing dirty pages back in any order, a
power loss that keeps each unsynced record whole, torn or not at all, media damage to a
persisted record, an fsync that fails (Linux may drop the pages it could not write and mark
them clean, so a later fsync succeeds without them; the log then refuses everything until a
restart, `Error::Fatal`), and the recovery scan of `scan()` step for step: the forward scan with its LSN
and group checks, the search past the stop for a later group (fail closed) or the torn group's
own records (truncate), and the zeroing of every leftover record before the log goes on. A
recycled file starts with records of an older generation in any slot. A kill of the process
alone (`kills`), after which the unsynced records stay in the page cache and the next open
reads them, and a later power loss can still drop them.
Not modelled: two fsyncs of one open file description at once (the deferred flush and an
inline sync share the active segment's, `try_clone`), of which Linux reports a writeback error to
one only (errseq), so the other succeeded and a group appended meanwhile was taken as synced.
The code keeps the first error a segment's fsync got, under a lock held through each fsync of
it (`Seg::sync`), and every later sync of the segment fails with it:
`props_fsync::no_append_succeeds_after_a_flush_s_fsync_failed` (failed first: the append was
answered), with a failpoint that reports an error once as errseq does.

**Abstracts away.** Record sizes and the 8-byte search stride (every record start is a slot;
slot i holds LSN i), the read window (it covers the segment), CRC-32C (it catches every torn
or damaged record; the Kani proofs cover the decoder itself), and other segments (the roll is
`SegmentRoll`).

**Invariants.**
- `Prefix`: the log below its end is exactly what was last written there: no record of an older
  generation, no leftover of a dropped group, no hole (a record damaged in place is refused on
  read).
- `AckedSurvive`: without write caching and without media damage, every acknowledged record
  survives any sequence of power losses.
- `SyncedOnDisk`: what the log counts as synced (a node's checkpoint, a replica's ack rest on
  it) is on disk, not only in the page cache. Checked in the `kills` configs.
- `NoFalseAlarm`: recovery refuses to open only after real media damage.
- `FailClosed`: media damage is refused, or costs at most the newest acknowledged group (damage
  there followed only by writes the power loss discarded is indistinguishable from a torn tail;
  the replicas and repair restore it).

**Bounds.**

| Config | Segment | Group | Crashes | Other | Distinct states |
|---|---|---|---|---|---|
| `MC_sync` | 5 records | ≤ 2 | 2 | media faults, 1 failed fsync | 425,867 |
| `MC_caching` | 6 | ≤ 2 | 1 | flush at 2, bound 6 (`2 × flush + group`), 1 failed fsync | 1,199,742 |
| `Nightly_sync` | 6 | ≤ 3 | 2 | media faults, 1 failed fsync | 3,959,473 |
| `Nightly_caching` | 6 | ≤ 2 | 2 | flush at 2, bound 6, media faults (`Prefix`) | 33,850,249 |
| `MC_caching_onebound` (expect) | 6 | ≤ 2 | 1 | bound 4 (`flush + group`, before an earlier change): `NoFalseAlarm` fails | |
| `MC_sync_retry` (expect) | 4 | ≤ 2 | 1 | a failed fsync retried instead of fatal: `AckedSurvive` fails | |
| `MC_kill` | 4 | ≤ 2 | 2 | kills and power losses | 8,683 |
| `MC_kill_caching` | 4 | ≤ 2 | 2 | kills and power losses, flush at 2, bound 4 | 288,240 |
| `MC_kill_noopensync` (expect) | 4 | ≤ 2 | 2 | kills, the open syncing only a torn tail's zeros: `SyncedOnDisk` fails | |

`MC_sync_retry` is the rule never to retry an fsync and then ack, as a model: the
retry succeeds without the pages the failure dropped and acknowledges them.

**Found.** Under write caching several groups are unsynced at once and the kernel writes them
back in any order, so a power loss can keep a later group and lose an earlier one. The scan
read that as damage followed by a later group and refused to open: a node with write caching
on would not restart after a power loss (`MC_caching_unfixed`). Fixed: at most
`Log::unsynced_bound` (twice `flush_bytes`, what an outstanding flush covers plus what landed
meanwhile, plus one group) can be unsynced, so with write caching a hole followed only by
records within that bound is the unsynced tail and is dropped as a whole (repair refills it from
the replicas); a hole followed by more than that is still damage and fails closed. Tests:
`a_power_loss_under_write_caching_drops_the_unsynced_tail_whatever_reached_disk` (failed first)
and `under_write_caching_damage_before_more_than_the_unsynced_bound_still_fails_closed`; the
bound to the byte: `under_write_caching_the_unsynced_bound_is_exact_to_the_last_record_written`.
In slots the worst case is one slot under the bound (the inline-sync check is strict); a bound
one slot shorter still holds, two shorter fails.

**At the code.** `props_caching_crash` in `crates/storage/tests/log.rs` is the model's power
loss on the log itself: random groups under write caching (flushes asked for or not, the
log's own inline syncs, rolls), then each 512-byte sector holding unsynced bytes either reached
disk or kept what it had at the last fsync. The log must open, keep every record an fsync
covered and a prefix of the rest, each as written, keep all of it when nothing was lost, and
not bring back what it dropped after a shorter write. With `scan`'s unsynced bound taken out
(`MC_caching_unfixed`) it fails at once: "damage ... followed by a later group". Before it, no
test the formal gate counts reached the bound's branch (`written_end`), and CI's coverage
reported it as run by no test at all (below, "Formal coverage").

**Found (Jepsen, 2026-12-11).** The open synced the active segment only when it zeroed a torn
tail. After a kill, the unsynced tail was still in the page cache: the open read it, counted it
as synced, and the node's startup checkpoint covered it. A second kill whose writes LazyFS
dropped left the log one record short of the checkpoint, and the node refused to start for good
(`write caching × the composed nemesis`, `append` and `owned`). The model's crash was a power
loss only. Fixed: `Log::open` fsyncs the active segment (`sync_on_open`; off, `MC_kill_noopensync`).
Test: `sim_disk`'s `model_crash`, now with kills and starts that append nothing (failed first:
"acknowledged 320 records, the open has 317", seed 8).

### `SegmentRoll`: a segment roll and the restart after it

**Models.** `Log::roll`: rename the spare into place, fsync the directory, write and sync the
new header, write and sync the next manifest slot, switch appends to the new segment (the roll
returns). Then, on the log's sealer thread with appends going on, `seal` writes the
sealed segment's index (tmp file, sync, rename, directory fsync; the tmp file written a 4 MiB
chunk at a time, each synced, at `prealloc_bytes_per_s`, and hurried by whatever waits for it:
one step of the model, as nothing reads the tmp file) and publishes it to readers in
two steps (`Seg::disk` set, then `Seg::entries` emptied under their write lock). Alongside: a
reader of the sealed segment (`Seg::index`: its look at `disk`, then its read of the index or
the entries), an append into the new segment, retention dropping the sealed segment
(`drop_until`), a failed index fsync, the index file damaged, a power loss before any step, a
torn manifest slot write, and `Log::open` on what survives: the newest valid slot, every listed
segment present with a matching header, a successor the manifest missed adopted when its header
is durable, an index used only if it checks out (else the segment is scanned).
The code had parted from this at the head: it skipped a missing or mismatched head segment as
a retention whose manifest write was lost, which retention's order rules out (`begin_drop`
syncs the manifest without the dropped segments before `DropFiles::finish` removes or
recycles a file), so it only hid damage. It now refuses to open as the model does
(`a_damaged_or_missing_head_segment_is_refused`, which failed first; `storage.feature`: a node
whose oldest segment no longer reads refuses to start).
Fail-closed by design, and a cost of it: bit rot in the newest manifest slot falls back to the
older one, which may still list a head segment a retention since removed; the open then
refuses, as for any listed segment missing, where it used to move the floor past it. No release
removed a segment file before its manifest write (every version of the drop writes and syncs
the manifest first), so no data directory holds such a leftover from an upgrade.

**Abstracts away.** Records (counts; `SegmentLog` checks the scan), spare preallocation,
recycling, and the manifest's side of a drop (a dropped segment's records are no longer owed).

**Invariants.** `OpensAfterAnyCrash` (a power loss at any step never stops the log from
opening), `AckedSurvive` (the open serves every acknowledged record, the new segment's
included), `ReadsFindAcked` (a read finds the sealed segment's records however it interleaves
with the publish), `FencedAfterIndexFailure` (no append is acknowledged after the index write
failed) and `NoStrayIndex` (no index file of a dropped segment is left). Each rule has a config
that turns it off and fails:

| Config | Rule off | Fails |
|---|---|---|
| `MC_roll_nodirsync` | the directory fsync after the rename | `OpensAfterAnyCrash` |
| `MC_roll_trustindex` | the open checks an index before using it | `AckedSurvive` |
| `MC_roll_indexonly` | a sealed segment is read from RAM until its index is published | `ReadsFindAcked` |
| `MC_roll_clearfirst` | the index is published before the entries are emptied | `ReadsFindAcked` |
| `MC_roll_unlocked` | a reader holds the entries' lock from its look at `disk` to its read | `ReadsFindAcked` |
| `MC_roll_nofence` | a write after a failed index write is refused | `FencedAfterIndexFailure` |
| `MC_roll_dropnowait` | a drop waits for the index write that is out | `NoStrayIndex` |

`MC_roll`, every rule on, is exhaustive (166 states). The code's tests (`crates/storage/tests/log.rs`):
`model::a_crash_after_a_roll_before_its_index_is_synced_loses_nothing`,
`model::appends_commit_while_the_sealed_segment_s_index_write_is_held`,
`model::a_failed_index_write_fences_the_log_at_the_next_write`,
`model::a_drop_and_a_close_wait_for_the_index_write_that_is_out` and the `SealHeld` step of the
log's model test; in the store, `model_replay::absorb_leaves_a_segment_whose_index_is_being_written_in_ram`.

Not verified: a second roll while the first's index write is out (the model has one roll).
The code waits for it (`Log::join_sealer` at the start of `roll`), covered by
`model::appends_commit_while_the_sealed_segment_s_index_write_is_held`. Nor `close` and `Drop`
waiting for it (`model::a_drop_and_a_close_wait_for_the_index_write_that_is_out`). The index's
chunks and pace (written whole, then fsynced, a 28-70 MB burst at each roll that held the
log's deferred fsyncs up to 195 ms on a 125 MB/s disk) are timing, not a step the model needs:
`props_paced_index` holds that a chunked write is the index written whole (byte for byte, and
trusted by the next open) and that a wait hurries it.

**Spares reserved by `fallocate`** (`Config::fallocate_spares`, off by default since an earlier change, a node's on under write caching;
zero-filled where the filesystem has no `fallocate`, or when it is false). The models abstract spare
preallocation, and a spare's content is not what recovery relies on: an unwritten range reads
as zeros, as a zero-filled spare does. Checked at the code: `props::crash_inside_the_last_write_
recovers_a_prefix` (`crates/storage/tests/log.rs`) runs with both fills, the active segment
being a spare; `props_spares::a_spare_s_blocks_are_reserved_by_fallocate_or_zeros` checks that
the blocks are taken (`st_blocks`) by `fallocate`, by the fallback on `EOPNOTSUPP` (a
failpoint) and by zeros (it fails on a fallocate without the fallback, and on a sparse
`set_len`). The space is reserved 4 MiB at a time at the zeros' pace
(`spares_are_filled_at_a_paced_rate_in_the_background`, both fills): reserved at once, a node
took two segments of disk at its open, and the cluster crate's three-node tests ran out of
disk. A spare that fails before its rename (no room, a write or sync error, the log closing)
removes its `spare-tmp-*` file: the preallocator retries every 100 ms, and on a full disk each
retry left a file (and the blocks it had taken) until a restart swept them
(`props_spare_cleanup::a_spare_that_fails_leaves_no_file`, the preallocator's retries and a
roll's own spare, checked after a close and before any open). Under write caching a roll that finds no spare reserves its segment by `fallocate`
whichever fill is set, and zero-fills it only where the filesystem has none: zeros there are a
segment's write on the WAL thread, every append waiting (256 MiB: 1.2 s on all three nodes at
once), and no ack waits for the fsync they make cheaper. `model_roll_without_spare`
(`crates/storage/tests/log.rs`) checks both fills and both modes, by `Stats::spares_zeroed`.
A node whose config does not name the fill reserves by `fallocate` under write caching and
zero-fills otherwise (`node::props_spare_fill`; `storage.feature`, by `icecore_spares_zeroed_total`).
A full disk still fails the roll, not a group commit: `diskfull.feature` and
`single-node.feature`, with both fills; the shim (`lostwrites.c`) refuses `fallocate` on a full
disk (`rustix` goes through libc for it, `use-libc`). Not verified: a filesystem that accepts
`fallocate` and does not reserve the blocks (no such Linux filesystem is known; `st_blocks` is
what the test reads).

### Kani proofs in `crates/storage`

| Harness | Property | Bound |
|---|---|---|
| `record::proofs::decode_is_total_and_bounded` | `decode` never panics; an accepted record is of format 2 or 3, lies inside the buffer, its header (72 or 76 bytes), key and payload exactly fill its length, a format 2 record's tag is 32 bits, its generation is the one asked for, `next` is 8-aligned | 84-byte buffers, every offset 0..=9, any bytes and checksum |
| `record::proofs::padded_record_roundtrips` | `decode(encode(x)) = x` field for field (the accept time too), `Invalid` under any other generation | 2-byte key, 3-byte payload, any field values |
| `log::proofs::manifest_decode_never_panics` | a manifest slot of any bytes decodes or is refused | 0..=101 bytes |
| `log::proofs::newer_never_panics` | `newer` and `slot_sums` of any bytes never panic; a format is said newer only under its magic and past `FORMAT_VERSION`; a slot sums only with its body inside it | 0..=29 bytes, any checksum |
| `log::proofs::index_decode_never_panics` | an index file of any bytes decodes or is refused; an accepted one has the entries it declares | 0..=116 bytes: one entry with an 8-byte key, or two with empty keys |

CRC-32C is stubbed (unconstrained, or constant for the round trip), so the proofs also cover a
torn or foreign write whose checksum happens to match.

**Found.** `Manifest::decode` indexed its body before checking its length: a slot whose body
is shorter than its fixed fields under a matching checksum panicked the open instead of falling
back to the other slot (`manifest_decode_never_panics`; test
`a_manifest_body_too_short_for_its_fields_is_refused_not_a_panic`).

## Dormant streams: `Dormant` (`private:crates/models/src/store.rs`)

**Models.** A stream leaving RAM and coming back from its summary (`Inner::evict`,
`Inner::wake`); a checkpoint collected under the store's lock (`Store::begin_checkpoint`:
the changed streams' summaries, `cold_end`, `contiguous`, the LSNs in RAM, the forgotten ones)
and written later without it (`end_checkpoint`), or failing; records appended and marked
durable in any order, forgotten by a stream's own retention (one record, or its oldest up to a
floor the stream keeps, `Trim`), absorbed in LSN order and served from the index from then on
(nothing below the floor, `Inner::kept`); a power
loss (RAM and an unwritten checkpoint gone, every record in the log recovered) and the restart
(`Store::open`): each summary, the RAM records of the checkpoint put back, the records past it
replayed as new unless forgotten.

**Abstracts away.** Batches' contents and sequence ranges (a record is its LSN and belongs to a
stream), frontiers (a stream's state is the set of records it serves), segment boundaries and
dropping (whole-segment drops follow a checkpoint in `Node::apply_retention`; the twin model and
`tests/dormant.rs` check them), redb (a commit is atomic and durable). A pass that drops takes
that checkpoint and no other: what the drop and trim change is written by the next pass, so a
crash before it restarts from the checkpoint before the drop. The twin model's `Retain` is that
step (checkpoint, drop, trim, and no checkpoint after), and its `Crash` follows it in any order;
`node::props_cleaner::a_pass_checkpoints_once_whether_or_not_the_cap_drops` failed first (two
checkpoints, ~1.1 s each at 50,000 streams).

**Invariant.** `Exact`: a stream in RAM serves exactly its durable records its retention did not
forget, whether it never left RAM, left it and came back, or the node restarted (what retention
forgot after the last checkpoint is back after a crash; the next pass forgets it again).

**Bounds.**

| Config | Streams | Records | Crashes | Distinct states |
|---|---|---|---|---|
| `MC_dormant` | 2 | 3 | 2 | 1,420,576 |
| `Nightly_dormant` | 2 | 4 | 2 | 39,918,968 |
| `MC_dormant_evict_in_flight` (expect) | 1 | 2 | 0 | eviction while a checkpoint is in flight: `Exact` fails |
| `MC_dormant_clear_at_commit` (expect) | 2 | 3 | 0 | a stream clean once written, not once collected: `Exact` fails |
| `MC_dormant_replay_forgotten` (expect) | 1 | 3 | 1 | the restart replays a record forgotten past `contiguous`: `Exact` fails |
| `MC_dormant_mark_below_floor` (expect) | 1 | 2 | 0 | a record marked durable below its stream's floor is served until absorbed: `Exact` fails |

**Found.** An eviction between a checkpoint's collection and its write: the stream counts as
clean, leaves RAM, and wakes from its older summary (`MC_dormant_evict_in_flight`). Fixed: no
stream leaves RAM while a checkpoint is in flight, and a write that fails marks its streams
changed again. Test: `no_stream_leaves_ram_while_a_checkpoint_of_it_is_in_flight` (failed first).

**Found** by the twin model below, then modelled (`Trim`, the floor, the switch
`ForgetBelowFloor`): a record written before its stream's retention forgot a later one and
marked durable after it was served from RAM, and hidden by the stream's floor once its segment
was absorbed or the node restarted, still counted in the stream's bytes
(`MC_dormant_mark_below_floor`: Write, Write, Mark 2, Trim 2, Mark 1, Absorb). Fixed: a batch
that becomes durable below its stream's floor is forgotten then (`Inner::settle`), as one of a
deleted log is.

## Retired writer logs: `Retire` (`private:crates/models/src/store.rs`)

**Models.** One stream in RAM (a stream leaving RAM whole is `Dormant`'s) and its writer
logs. A log's frontier is its contiguous end. A checkpoint is collected under the
store's lock (`Store::begin_checkpoint`): the summary less the logs that hold nothing (no batch
in RAM, no range in a sealed segment, nothing packed), and a record for each of those; it is
written later without the lock (`end_checkpoint`, one `Db::commit`), or fails; then each such
log leaves RAM (`Inner::retire`). Anything that names a log looks it up first, and a retired one
comes back from its record (`Inner::restore`, through `wake_log`). Appends, retention taking a
log's batches, the stream given up (`Inner::release`), a power loss and the restart
(`Store::replay`: the summary, the log past the checkpoint replayed).

**Abstracts away.** Batches' contents and sizes, segments, other streams, eviction of the
stream (`Dormant`), the identity rule (a writer goes on at its end).

**Invariant.** `Exact`: what the store answers for every log (RAM, else its record, else
nothing) is its contiguous end by the segment log, at every step.

**Rules, each with a config that turns it off and fails `Exact`.**

| Rule | The code | Off: config | What breaks |
|---|---|---|---|
| `Unchanged`: a log leaves RAM at the commit only as it was collected | `Inner::retire` | `MC_retire_unchanged` | a batch taken between the collect and the write is in neither the summary nor the record |
| `Atomic`: the record is in the transaction of the summary that omits the log | `Db::commit` | `MC_retire_late_record` | a lookup, or a crash, before the record is written finds no frontier |
| `BySince`: a record is void once its stream was given up after it | `Inner::restore` | `MC_retire_since` | the log comes back with what was given up |
| `RestoreOnReplay`: the replay restores a retired log before it indexes its batch | `Store::replay` | `MC_retire_replay` | the log begins again at 0, with a gap below the batch |

**Bounds.**

| Config | Logs | Batches | Crashes | Releases | Distinct states |
|---|---|---|---|---|---|
| `MC_retire` | 2 | 3 | 2 | 1 | 22,274 |
| `Nightly_retire` | 2 | 5 | 2 | 2 | 2,078,896 |

**At the code.** `store::model_dormant`'s twin store never checkpoints, so it never retires a
log; the other one does, and both answer every query alike after every step (frontiers, live
starts, cursors, inventories, `has`/`get` of every sequence). Its `Retiring` step takes a batch
while a checkpoint that retires its log is in flight (`Unchanged`), with a checkpoint before it
the batch's log comes back from its record and a crash next replays it (`RestoreOnReplay`), and
`Release` gives a stream up just after its logs retired (`BySince`). Each rule turned off in the
code fails the model test. **Found** by it: a log of a stream given up was listed by
`inventory` with a frontier of nothing, where the store that had retired it listed nothing;
both mean the same, and `inventory` now lists only logs with a frontier, as `frontiers` does
(`vec![Retiring(1, 0, 0, false), Delete(1, 2), Release(1)]`).

### Dormant streams at the code: `store::model_dormant`

Two stores over two logs written alike (96 runs of up to 40 operations, and the cases below
every run): reservations, writes, durable marks in any order, failures, absorption, retention as
the node runs it (checkpoint, drop of whole sealed segments, trim), floors inside a segment,
streams' own retention; the second store also puts every stream it can out of RAM, writes
checkpoints that fail before or after they are durable, evicts with a checkpoint in flight,
fails its summary reads, and crashes back to its checkpoint. After every step both answer every
query alike: totals, frontiers, live starts, inventories, `has`/`get`/`durable_below`/
`log_batches` for every sequence, cursor reads, seeks by time, tails, event-time reads.

A peer's repair reads a dormant stream without waking it: its inventory (frontiers),
its fetches (`log_batches`) and the retention each fetch applies first (`trim_stream`, `due`)
answer from the stream as a wake would put it in RAM, in an `Inner` of its own
(`Store::asleep`: the summary, `reconcile` included), which is dropped after; a stream with
something due wakes and trims as before. Waking, a node serving a full repair (a replaced peer
following its log from the start) held every stream it named and fetched in RAM at once. The
twin model's answers include the inventory, every log's fetch from every sequence and each
stream's expiry, read while the second store's streams are out of RAM;
`store::tests::repair_reads_a_dormant_stream_as_its_wake_would_after_segments_dropped` covers
a summary retention made stale (the model reaches no such read: a scratch without the floor
passed it). Failed first: `repair_s_inventory_leaves_dormant_streams_out_of_ram` (20 of 20
woken by one page) and `repair_s_fetches_leave_dormant_streams_out_of_ram` (20 of 20).

A retention pass vacates the streams out of RAM its segments name (`Store::vacate_asleep`) a
few hundred at a time, RAM relieved between (`Node::vacate`, `relieve_in_pass`): the cleaner
copies every stream of a class it meets forward, each such stream is woken to vacate, and one
call held all of them in RAM until the pass ended (200,000 on a peer under a full
repair). `model_floor`'s `Cap` checkpoints and puts every stream out of RAM between the
streams in RAM and those out of it; `node::props_cleaner::a_pass_that_vacates_the_cleaner_s_copies_keeps_their_streams_out_of_ram`
failed first (3,000 of 3,000 in RAM at once).

**Found** (each a fixed case of `the_cases_the_model_found_and_its_rare_paths`, failed first):
- `frontiers(None)` and `live_start(None)` read a dormant stream's summary as written, before the
  segments retention dropped since: a stale contiguous end (now such a stream is woken first).
- A restart put a batch back in RAM after a dropped segment had trimmed its log up to it, but
  did not move the log's contiguous end over it.
- The restart replayed a batch forgotten past `contiguous` as new (now the checkpoint lists
  them with the dead ones), and a batch replayed as new did not see the batches put back in RAM
  later in the log (now those are put back first).
- A floor inside a segment (store-level `trim`; the node drops whole segments) left dormant
  streams' totals counted until they woke: such a trim wakes them first.
- A floor inside a segment forgot every batch of a log below it, but its gap stayed: `trim`
  raised the store's floor only once done, so the gap's read still saw the batches just
  forgotten, where a restart, reading at the new floor, closed it. Now the floor is raised
  first (`a_trim_inside_a_segment_closes_a_gap_as_a_restart_does`).
- A stream's `ooo` flag missed a batch marked durable before its predecessor at a later LSN, so a
  seek by time (`cursor_at`) could stop before the lowest sequence (a bug on main too).

- A batch older than its stream's retention floor when it became durable (written before a
  later one the stream's retention then forgot and marked durable after, or logged in the same
  millisecond as a forgotten one with a lower sequence) was served from RAM and counted, then
  hidden once absorbed: readers saw it until the segment sealed or the node restarted, and the
  stream's bytes counted it until the segment was dropped. The twin store absorbs between
  passes (`Relieve`) where its reference does not, so they disagreed. Now `settle` forgets it
  when it becomes durable (`MC_dormant_mark_below_floor`).
  Not fixed, and not in the model (its floor is a log position, the code's an age of time,
  sequence and LSN): a batch written after the trim can be below the floor too (another
  writer's log, the same millisecond as the last forgotten batch and a lower sequence, or a
  clock that stepped back). It is acknowledged and then forgotten, where before it was served
  until absorbed. A review found it; the store has no test of it.

## Deleting a stream: `Delete` (`private:crates/models/src/mesh_a.rs`)

`Control::Delete` (`Node::delete_stream`, `Inner::set_floor`, `Inner::settle`). One stream; a
writer log is its epoch and holds one batch; a batch reaches a node from a client or a peer, is
reserved, then durable; a delete is a floor that reaches peers as batches do; repair replaces a
batch with the majority's bytes in two steps (found durable, then indexed once written); nodes
crash (what they had reserved or were replacing may or may not have reached the log) and lose
disks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_delete` | 3 nodes, epochs 1..2, 2 deletes, copies 2 | `DeletedStaysDeleted` (a node holding a floor holds nothing below it), `AckedIsDeleted` (a floor is above every batch acknowledged before it) |
| `MC_delete_lostdisk` | the same, one disk lost | `DeletedStaysDeleted` |
| `MC_delete_lostdisk_acked` | the same | expects `AckedIsDeleted` to fail: a known limit (the nodes asked may not hold an acknowledged batch after a disk loss, as for `Client::end`) |
| `MC_delete_norefuse` | no refusal and no drop at durable | expects `DeletedStaysDeleted` to fail: a peer that was down hands the stream back |
| `MC_delete_norecheck` | refusal only | expects it to fail: a batch reserved before the floor is indexed after it |
| `MC_delete_noreapply` | a restart replays without the floor | expects it to fail |
| `MC_delete_noresettle` | a replacement is indexed without the check at durable | expects it to fail: a delete between the two steps of a replacement, which a review of the code found (`Store::replace`) |
| `MC_delete_onenode` | the floor from the accepting node alone | expects `AckedIsDeleted` to fail: a batch acknowledged on the two other nodes survives |

What the model found before any code: refusing a batch at reservation is not what keeps a
deleted stream deleted (with the drop at durable, `DeletedStaysDeleted` holds without it; the
refusal is for the client); the drop at durable and the floor at restart are. What the model
tests found in the code: the live feed's own filter of absorbed records served a deleted batch of
a stream out of RAM, and floors held beside the summaries were applied twice after a restart
from a checkpoint that already had them (so the floor moved into the summary).

An invariant named `Converged` was removed: its premise assumed what it concluded, so it held
of any model. Convergence of what nodes hold is repair's (`Replication`).

Not in the model:
- the floor's value (`delete_floor`, a property test);
- the record's own replication (it is a batch: `Replication`), and its retention: here a
  floor reaches a peer at any later time, while a node away for longer than the log keeps the
  record never gets it (docs/ARCHITECTURE.md, "Deleting a stream", Limits);
- a record stored and not applied (`Store::reapply_floors`: a unit test in
  `store::model_delete`), and what the node keeps outside its log (compacted values, dedup ids:
  `node::props_delete`).

## A stream's nodes: `Placement` (`private:crates/models/src/mesh_b.rs`)

`placement::nodes_of`, `Node::holds`, `Node::targets`, `Node::replicate`,
`Node::fetch_missing`. One stream, placed on some of the nodes (`Placed`); a batch reaches a
node from a client or a peer, is reserved, then durable and confirmed; the node that accepted
it acknowledges at `Copies` confirmations from the stream's nodes, its own among them; nodes
crash (what was reserved may or may not have reached the log) and lose disks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_placement` | 5 nodes, 3 placed, 2 batches, copies 2, one disk lost | `AckedOnItsNodes` (an acknowledged batch is on `Copies` of the stream's nodes, less the disks lost), `Confined` (no other node stores anything of it) |
| `MC_placement_anywhere` | every node stores what a client hands it | expects `AckedOnItsNodes` to fail: a batch acknowledged with its copies on nodes no reader of the stream is served from |

The static model has one rule (`Confine`), and it is three checks in the code, one per path a
batch arrives by: `serve` passes a client's append to one of the stream's nodes (and `append`
takes nothing of a stream that is not the node's, whoever calls it), `replicate` refuses a
peer's batch, `fetch_missing` skips the log in repair.

The list of nodes changes (`MaxVersion` > 0): a placement has a version (`P0`, `P1`, `P2`), an
operator issues the next, and each node learns of a newer one in its own time (`Node::adopt`).
A node that is no longer one of the stream's nodes by its own version collects a vouch from
each of the stream's nodes (`Control::Lacks` answered with nothing) and then gives the stream
up (`Store::release`).

| Config | Bounds | Checks |
|---|---|---|
| `MC_move` | 4 nodes, {a, b, c} becomes {b, c, d}, 2 batches, crashes | `AckedDurable` (an acknowledged batch is on `Copies` nodes whatever versions the nodes are on), `Settled` (once every node is on the newest list and has given up what is not its own, the acknowledged batches are on the stream's nodes) |
| `MC_move_all` | {a, b} becomes {c, d}: every node of the stream changes | the same |
| `MC_move_back` | {a, b}, then {c, d}, then {a, b} again, nodes on all three versions at once | the same |
| `MC_move_lostdisk` | the move with one disk lost (the node returns empty, on its config's list) | `AckedDurable` |
| `Nightly_move` | 5 nodes, {a, b, c} becomes {c, d, e}, 2 batches; the nodes in the same placements ({a, b}, {d, e}) taken as alike (`SYMMETRY Alike`) | `AckedDurable`, `Settled`: 108,925,216 distinct states, 92 min on celesto-memory (the nightly job's tla shard 2: 2 h) |
| `MC_move_novouch` | a node gives the stream up as soon as it is not its own | expects `AckedDurable` to fail: the two leaving nodes held the only copies |
| `MC_move_end` | 4 nodes, {a, b, c} becomes {b, c, d}, 1 batch, copies 2, crashes; the reader's end (`EndCoversAckedMoved`: a reader asking the stream's nodes by the list some up node goes by finds every acknowledged batch in any `n - copies + 1` of the nodes that answer for themselves) and `QuiesceSettles` (once faults stop, every up node settles under the newest list), with `AckedDurable`, `Settled` | 5,412,124 distinct states |
| `MC_move_end_heard` | rule `gained_unheard` off | expects `EndCoversAckedMoved` to fail: d, new and empty, and c, not yet repaired, say they hold nothing more |
| `MC_move_end_passed_on` | rule `own_end` off | expects it to fail: d, still on the list before, passes the read to c, and c's answer counts for both |
| `MC_move_end_single_ack` | rule `joint_ack` off | expects it to fail: d acknowledges on {b, d} by the new list; a reader by the old one asks {a, b, c}, of which {a, c} hold nothing |
| `MC_move_fanout` | 4 nodes, {a, b} becomes {c, d}: no copy shared; 1 batch, copies 2, crashes, no node forgotten (forgetting both leaving nodes is losing what only they hold); rule `joint_fanout` | `AcksDuringMove` (with every node up and on the newest list and none settled under it, a batch not yet acknowledged can be, with no settle first), `EndCoversAckedMoved`, `AckedDurable`, `Settled`: 321,643 distinct states |
| `Nightly_move_fanout` | `MC_move_fanout` with 2 batches, the alike nodes ({a, b}, {c, d}) taken as alike (`SYMMETRY Alike`) | the same: 112,058,544 distinct states, 31 min |
| `MC_move_fanout_newest_only` | rule `joint_fanout` off (a node takes a batch by its newest list only: the code before it) | expects `AcksDuringMove` to fail: a and b take no batch, and `joint_ack`'s count by {a, b} waits for the settle |
| `MC_move_fanout_norecompare` | `joint_fanout` with `recompare` off | expects `AckedDurable` to fail: a leaving node gives up, on its earlier vouches, a batch fanned out to it after them |
| `MC_move_end_settle_early` | rule `settle_waits` off | expects it to fail: d settles while a, b, c go by the old list, then acknowledges by the new one alone |
| `MC_move_end_forget_any` | rule `forget_dropped` off (any node down is forgotten) | expects it to fail: a node still on a list is forgotten, and a settle no longer waits for it |
| `MC_move_end_no_look` | rule `restart_looks` off | expects it to fail: a node forgotten when the list dropped it comes back on its old list and answers by it |
| `MC_move_end_cut` | partitions (a node cut off is up and answers readers on its side, heard by no other node), and forgetting | expects `EndCoversAckedMoved` to fail: the partition case below |
| `Nightly_move_end_cut_unforgotten` | partitions, no node forgotten | holds: 13,719,776 distinct states, 133 s |
| `MC_move_join` | d joins with a config list naming it, then the list moves the stream to {b, c, d} (rule `config_agree`) | holds: 5,071,316 distinct states |
| `MC_move_join_unagreed` | rule `config_agree` off | expects `EndCoversAckedMoved` to fail: d, on its config's list, answers a reader of that list holding nothing (the known limit of an earlier change) |
| `MC_move_join_three` | copies 3: a reader needs one "nothing more", and d with b and c down hears no node of its list | holds: 1,010,814 distinct states |
| `MC_move_join_three_alone` | rule `config_majority` off | expects it to fail: d hears none of its list, so none goes by another, and answers alone |
| `MC_move_join_two` | 5 nodes, {a, b, c}; d and e join with the config list {c, d, e}, then the list moves the stream there; c never crashes; no node forgotten (the list drops a and b, which may hold the only copies) | holds: 10,255,560 distinct states, 160 s |
| `MC_move_join_two_agreed` | rule `config_disagree` off | expects it to fail: d and e, a majority of their list, agree with each other and answer though c goes by another list |
| `MC_move_join_two_down` | `MC_move_join_two` with c down | expects it to fail: the known limit below |
| `MC_move_join_config_settled` | rule `config_unsettled` off | expects it to fail: d went by its config's list, which names it, and counts holding nothing |
| `MC_move_notown` | a node vouches for a stream that is not its own by its own version | expects it to fail: {a, b} leave under version 1 on the word of {c, d}, which are on version 2 and leave on the word of {a, b} |
| `MC_conflict_unmoved` | 4 nodes, {a, b, c} placed, copies 2, the two batches two variants of one identity (`no_conflicting_acks`: a node refuses one while it holds the other, and vouches by identity) | `NoConflictingAcks` (both are never acknowledged while no disk is lost) |
| `MC_move_conflict` | the same while {a, b, c} becomes {b, c, d} | expects `NoConflictingAcks` to fail: the known limit below |
| `MC_move_norecompare` | a node gives up whatever it holds once it has its vouches | expects it to fail: a batch whose write was in flight when the node left the stream, durable and confirmed after the vouches |
| `MC_move_noquiesce` | a node gives the stream up with a write of it in flight | expects it to fail: the write completes into a stream that is gone, and is confirmed |

What the model settled before any code: a vouch needs no version in it. The first rule tried
was "only a node on the leaving node's version vouches"; the rule the code has is weaker and
enough: only a node that holds the stream by its own version does, whatever that version is
(`MC_move_back` holds with it, `MC_move_notown` is what it prevents). And the two checks at
the release are separate: one for what was taken since the vouches, one for what is still
being written.

The end of a stream through nodes that pass a question on (`End` (`private:crates/models/src/mesh_b.rs`), which extends
the model with a client that was given some of the addresses): a node that is not one of the
stream's answers with the end of one that is, so two addresses' answers can be one node's.

| Config | Bounds | Checks |
|---|---|---|
| `MC_end_its_nodes` | 5 nodes, 3 placed, copies 2, a client given one of them and the other two nodes; it asks where the stream is (`MeshClient::nodes_of`) | `EndCoversAcked`: the ends of two of the stream's nodes hold every acknowledged batch |
| `MC_end_passed_on` | the client merges the ends of two of the addresses it was given | expects it to fail: both pass the question to the node of the stream that lacks a batch acknowledged on the other two. Found by reading `Client::end`, then by `props_nodes` in `crates/cluster/tests/sdk.rs`; the config keeps it |

What the list says of how it places streams (`proto::Rules`), and a node refusing a list of
a scheme it does not know, change no rule of the model: `Placed(v)` is any set per version,
and a node that refuses a list is a node that has not learned it (`Learn` is never forced).
A node that keeps its place in its peers' logs after a list that can have given it nothing
(`gains_none`) cannot be seen in the model either: it has no cursors (a batch reaches a node
from any peer that holds it, in one step). `node::props_lists` checks the judgement against
the placement, and `props_move` runs the code against `AckedDurable` and `Settled`.

Not in the model:
- which nodes are a stream's (`placement::props`), and that every node computes the same
  ones: nodes that go by their configs and differ refuse each other's batches (no copy is
  misplaced, by the rule above), and their appends are not acknowledged; nodes that go by
  one list place alike, because the list says how (`props_move`);
- passing a request on (`Node::forward`, `Node::relay_feed`): it stores nothing on the node
  that passes, and the node that answers is one of the stream's (`props_placement`);
- how a list reaches a node, and which of two lists with one version wins (`rank`: a test
  of `props_move`); the model's versions are totally ordered and issued by one operator;
A reader across a move (the Jepsen suite's `dedup`: a consumer caught up without a batch
acknowledged before the move, which the nodes the stream left still held). A consumer is caught
up when `n - copies + 1` of the stream's nodes say they hold nothing more; while a stream moves,
a node new to it, one passing the read on, one on the list before and one restarted can each
say so holding less. The rules, each a switch with a config that fails without it, and where
each is in the code:
- `gained_unheard`: a node new to the stream since it last settled (`Node::gained`, an earlier change's
  `since` record) answers an empty `ReadCursor` with an error, which the SDKs take for "not
  caught up" (`Ext::unsettled`); `config_unsettled`: a config list the node never settled under
  places nothing (`Listed::version` 0; the placement record's format 4).
- `own_end`: a read passed on (`Node::serve`'s pass-on) answered with no batch is an error.
- `joint_ack`: a node acknowledges at `copies` of the stream's nodes by its list and by each list
  since it last settled (`Node::joint`, both counts of `append_timed`). Where the old and new
  nodes of a stream share fewer than `copies`, an append waits (Unknown, sent again) till the
  node settles, unless `joint_fanout` gets the batch onto the old nodes too.
- `joint_fanout`: an append goes to the stream's nodes by the node's list and by each list since
  it last settled (`Node::fan_also`), and a node takes a peer's batch of a stream that is its own
  by any of those lists (`Node::takes`, `replicate`'s Confine). A node the stream leaves takes
  the batches of what it hands off, so `joint_ack`'s count by the old list is met at once and an
  append during a move is acknowledged with no wait for a settle. The old nodes' copies count
  toward `joint_ack` only, not toward `copies` by the node's list (`append_timed`'s `current`).
  A receiver sends nothing on: a replicate never fans out further. What bounds the fan-out: the
  stream's nodes by the lists since a node settled, at most the cluster's nodes; `place` gives
  no new list while two nodes have not settled, so with one node down they are a stream's last
  two lists. What a leaving node takes after its vouches it does not give up for them
  (`recompare`), and a stream it takes after it handed the stream off it hands off again
  (`replicate` puts it back in `leaving`).
- `settle_waits`: a node settles (`Node::record_handed_off`) once every node of its list, and
  every node only an earlier list since names, goes by its list or a newer one
  (`Node::peers_go_by`; `icecore_settle_waits_for{node}`); `forget_dropped`: one the newest list
  drops that does not answer is forgotten, one that answers is asked as any.
- `config_agree`: a node on its config's list (placement version 0) says nothing more till the
  nodes of that list it heard at its last ask go by the same list, none by another
  (`config_disagree`), and a majority of the list, itself among them, does (`config_majority`)
  (`Node::config_agrees`, which `Ext::unsettled` checks; a read with nothing more asks its peers
  again while it does not agree, `Node::look`, and stops at the first answer that agrees). A
  joiner's config list names other nodes than the old nodes' own, so it hears them on another
  list, or hears no majority of its own. It gates reads only: what a node acknowledges is
  `joint_ack`'s. The lists are compared by their nodes' ids, domains and rules
  (`list_key`): a node's config names itself with no address. A node on a config list of more
  than one node that hears none of them says so once in its log (a `WARN` line, "hears none of
  the others").
  Once it agreed it stays agreed till it restarts (`Node::agreed`, the model's `agreed`, its
  `Agree` step; a crash forgets it): a joiner never hears a majority of its list go by it, so a
  node that did is one of the cluster's, and answers by its list with that list's nodes down,
  as it did before an earlier change. A cluster never given a list (`place`), version 0 throughout, serves a
  reader caught up with a node down (mesh.feature, "A two-node cluster that was never given a
  list ..."). A restarted node hears a peer first anyway (`restart_looks`). A read while the
  node does not agree asks its peers again at most once a down mark's time (250 ms,
  `Node::look`), and the refusal names the cause: "goes by its config's list of nodes and has
  not heard a majority of that list go by it".
- `restart_looks`: a node restarted with what it held acknowledges nothing and says nothing more
  till it heard a peer's list and goes by the newest (`Node::look`, `icecore_looked`). The model
  needs one peer at its bound (a stream's list of three, whose majority is the node and one
  other); none fails. A node that starts empty, with no list adopted, has looked.

Liveness, checked as `QuiesceSettles` in every state rather than under fairness: once faults
stop, every up node settles. It assumes every node is eventually up or forgotten: a node only
temporarily down during a move holds every settle up till it returns (reads say "behind", and
writes to a stream whose old and new nodes share fewer than `copies` wait).

Not verified:
- that a node hands off again a stream a fanned-out batch gave it after its hand-off: the
  model's `Release` is whenever the node holds what is not its own, and the code's hand-off goes
  by its `leaving` set; `props_move::streams_keep_their_copies_while_the_list_of_nodes_changes`
  found the gap (a node settled still holding a stream the newest list did not place on it) and
  checks it;
- what the code knows of its peers' lists: `config_agrees` goes by the list each peer named at
  this node's last ask (a repair pass, a look, a read's re-ask), and the model by each peer's
  list now. A peer that took another list since this node last asked is seen at the next ask;
  till then the node may agree by a list the peer has left. That is the window every list
  change has (a node learns a newer list at its next ask, the Placement model's `Learn`), and
  reaches only the known limit below: an old node a joiner hears takes no new list but by an
  operator's `place`, which moves the joiner off version 0 too;
- joiners that are a majority of their config list and hear only each other
  (`MC_move_join_two_down`, a known limit): d and e join with {c, d, e} while c, the one old
  node it names, is down. A fresh node on a config list is one of a new cluster as well, so they
  cannot tell they are joiners, and answer by their list holding nothing. The operator's flow
  keeps it out of reach: a node added to a cluster names the cluster's current nodes in its
  config (the design notes), so the old nodes are a majority of its list. A read
  that carries the list its reader goes by (a rank of version and list) closes it at the cost of
  a wire change, peer protocol 11: the branch `claude/read-list-version` keeps that work and its
  model rule (`read_version`), the path if a case ever needs it. Partitions with two joiners (5
  nodes, cuts) did not finish in 15 GB and are not checked;
- partitions, one case: a node dropped by the newest list and forgotten while it was down comes
  back, looks before its peers took the newest list, and is then cut off on its old list,
  answering readers on its side by it (`MC_move_end_cut`, which keeps the counterexample). With
  no node forgotten, partitions keep the end (`Nightly_move_end_cut_unforgotten`, a node cut off
  is up and answers readers on its side, heard by no other node: 13,719,776 states): a node cut
  off holds every settle up, so `joint_ack` keeps every acknowledgement on the old list's nodes
  too;
- a look that hears one peer: enough at the model's bound of three; a stream on five nodes may
  need a majority (a node cut off hears none, and does not look);
- what a hand-off sends (the model's vouch is "holds everything the node holds"; the code
  asks by batch identity and hands over what is lacking: `props_move`);
- Not verified, a known limit (`MC_move_conflict`, `NoConflictingAcks`; found by the Jepsen
  suite's `dedup` under a membership nemesis, run 48494078260): an identity reused with other
  bytes racing a move, before the new node is repaired. The new node is empty, like a node that
  lost its disk: the original is acknowledged on {a, b}, the other bytes on {c, d} (d new, c not
  yet repaired), and the two ack sets share no node. The hand-off vouches by identity, so d's
  copy of the other bytes lets a give the original up, and `yield_to_majority`'s head count
 can make b give it up too. A retry is the same bytes and is deduplicated across a move;
  it takes a writer that reuses an identity, as `NoConflictingAcks` above says. Closing it needs
  a stream's new node to take no append and count toward no ack until it holds what the leaving
  nodes hold, and a vouch that compares bytes;
- a delete or retention during a move (the store's `release` refuses a stream that changed:
  `store::model_release`), and what a node keeps outside its log (dedup ids are forgotten,
  a compacted stream's snapshot values are not moved: docs/ARCHITECTURE.md, Limits).

## A node replaced with no operator: `Replace` (`private:crates/models/src/mesh_b.rs`)

`Node::replace`, `replacement`, `Command::Replace` (`State::apply`), `Node::adopt_list`,
`Node::hand_off`. Modelled before the code. One stream on the `Copies`
lowest-numbered nodes of a list; an append acknowledged at `Ack` of them; repair and hand-off
as `Placement` has them (a node takes a batch from any node that is up if the stream is
its own by its list; it gives the stream up once the stream's nodes by its list, each by its
own, hold what it holds). A node decides in two steps, as the code does: it looks (from what
it last heard of the others) and later commits through the control plane's log. Any node may
decide, which is more than Raft allows: the log, not leadership, orders two decisions. The
faults: a node dies with its disk, goes down and comes back with it, or is cut off from the
deciders while up; one at a time, a death or a stop only while the cluster is `Calm` (every
node of the newest list up and settled under it, every acknowledged batch on each of the
stream's nodes, no cut, no decision in flight). With `die_any`, a death also while nodes are
still settling under a list (a node killed during a hand-off or a repair), as long as no node of
the newest list is down: one at a time still.

| Config | Bounds | Checks |
|---|---|---|
| `MC_replace` | 4 nodes, copies 3, acks at 2, 1 batch, a death, a stop and a cut-off | `AckedKept` (an acknowledged batch is on a disk that is not lost), `FloorKept` (no list of fewer than `Copies`), `OneAtATime` (no node of a list sees two leave at once), `NoReAdd`, `VersionUp`: 1,161,297 distinct states, 55 s |
| `MC_replace_twice` | 5 nodes, two deaths in turn, a cut-off | the same: 4,081,407 distinct states, 242 s |
| `MC_replace_heals` | 4 nodes, a death, under weak fairness of the deciders, the pull, repair and hand-off | `Heals` (`<>[]Calm`: the stream back on three nodes that hold every acknowledged batch, with no operator; the exit criterion of M4): 6,684 distinct states, 5 s |
| `Nightly_replace` | `MC_replace` with 2 batches | the same invariants (the nightly job's; not run to the end here: past 12 minutes on the shared 4-core machine) |
| `Nightly_replace_heals` | 5 nodes, a stop past the grace then a death | `Heals` (the nightly job's; not run here) |
| `MC_replace_nofloor` | Floor off, 3 nodes | expects `FloorKept` to fail: the dead node of three is taken out |
| `MC_replace_nofloor_lost` | Floor off, 3 nodes, three deaths | expects `AckedKept` to fail: each death is healed down to one node, which dies with the only copy |
| `MC_replace_noone` | One off, 5 nodes | expects `OneAtATime` to fail: a dead node and one cut off leave together |
| `MC_replace_nosettle` | Settle off, 5 nodes | expects `OneAtATime` to fail: a second node is taken out before a node that missed the first list learns it, and it sees two leave |
| `MC_replace_nocommit` | Commit off (a decision is published whatever was committed) | expects `VersionUp` to fail: two deciders each give a list of one version without another node, and a node goes from one to the other |
| `MC_replace_dies_unsettled` | Waits off, 4 nodes, copies 2, a stop taken out, then a death before the others settled (`die_any`), under weak fairness | expects `Heals` to fail: the nodes left wait for the dead one to settle, the decider waits for them to settle, and nothing moves (the scenario "A node switched off is replaced" raced into it) |
| `MC_replace_heals_unsettled` | the same with Waits on | `Heals`: 357,358 distinct states, 0.4 s |
| `MC_replace_unsettled` | Waits on, 4 nodes, copies 2, acks at 2, a death at any time, a stop and a cut-off | `AckedKept`, `FloorKept`, `OneAtATime`, `NoReAdd`, `VersionUp`: 12,090,090 distinct states, 25 s. The node dropped while the others waited for it (its log not yet followed, a hand-off to it not done) takes no acknowledged batch with it: one of `Ack` of them still holds it |

What the model settled before the code:
- **Why a decision carries the version it was made from.** Look and Publish are two steps
  because the code's are: numbering a decision above the newest committed version alone would
  let a decider that looked before another's decision publish after it, and put back the node
  the other took out. So the log refuses a list made from one older than the last it took
  (`Commit`, `State::apply`); with no commit at all, `MC_replace_nocommit` fails.
- **"Calm" needs the copies, not only the flags.** A node's `handed_off` is set once per list:
  a batch acknowledged on two nodes after it is on two until repair copies it, and two deaths
  in that window lose it (`MC_replace_twice` found it with the first `Calm`). That is the
  window of acks at 2 of 3, not the controller's; the fault model waits for repair.
- **Settle is "settled, or waits only for the node gone" (rule `waits`).** A node settles once
  it followed every peer and handed off to each, so one killed before its peers settled
  holds them unsettled until it is replaced, and Settle held its replacement until they
  settled: `MC_replace_dies_unsettled`, found by the acceptance scenario after the read rules
  (`settle_waits`) made the window wider. Each node's Placement answer says which nodes it
  waits for (`waits`: the peers its last repair pass, hand-off or `peers_go_by` did not hear,
  itself for anything else, `Node::waits`); `replacement` counts a node, and `Node::replace`
  the leader itself, as settled when it waits only for the node gone (`settles`).
  `model_replace` gives its nodes the peers down as what they wait for.
- **A cut-off past the grace is a fault.** With a death after it, a cluster of four ends at
  three nodes with one dead, which Floor rightly does not cut (`MC_replace_heals` found it with
  a cut-off allowed); ARCHITECTURE's Limits say so.

At the code: `node::model_replace` runs `replacement` and `control::State` on a simulated
cluster of 4 to 6 nodes that stop, start, pass their lists in repair and settle in any order,
any node deciding as if it led and its command applied to one log; after every step each change
of a list keeps `VersionUp`, `NoReAdd`, `OneAtATime` and `FloorKept`, `replacement` agrees with
the Replace model's Look written as the spec has it, a node taken out had not answered for the grace,
and a command is refused exactly when Commit says. `tenants::model` checks `Replace` against a
reference of the commands applied, through snapshots. `props_control` in `tests/cluster.rs`
runs `Node::replace` itself: four nodes in process, one switched off, the leader's list of
three, and the stream back on them. `features/replace.feature` runs real
nodes: a node of four killed, its stream back on three and readable from each, the node back
out of the list and holding nothing; a node of three killed and not replaced.

Not in the model:
- time: the grace is the leader's judgement of "gone", and any node not up or cut off may be
  judged so. So the model could not see what a review found in the first code: the answers
  were stamped by the repair pass one peer at a time, and a long fetch from one peer made it
  look gone while it answered. The probes are now their own loop, all peers at once, and a
  peer is gone only after three missed in a row (`Node::probe`); the unit test
  `a_peer_that_answers_is_not_gone_however_long_its_repair_turn` failed first, and
  `model_replace` now passes repair passes that take time per peer and checks that a node
  never stopped is never replaced;
- an operator's `place` racing a `Command::Replace`: the operator's list is not in the log,
  so the two can be different lists of one version, settled by rank (the model's lists are
  the deciders' only). ARCHITECTURE's Limits tell an operator not to run `place` while
  `replace_after_ms` is set;
- Raft itself (`consensus` and its own tests), and several streams (each stream is placed
  alone; the rules are about the list).

## The cleaner's copy and a batch forgotten meanwhile: `Cleaner` (`private:crates/models/src/store.rs`)

`Node::copy_forward` checks a batch is retained (`Store::retains`), awaits its copy's write, then
tells the store (`Store::moved`). One batch, its old record and its copy; another task may forget
the batch at any step.

| Config | Checks |
|---|---|
| `MC_cleaner` | `TaskLives` (the retention task does not die), `ServedOnce`, `ForgottenIsNotServed`, `NothingHeldUp` (the store knows what is at the copy's LSN, so `contiguous` passes it) |
| `MC_cleaner_strict` | expects `TaskLives` to fail: `moved` requiring the batch to be retained still, as it did while only the retention task forgot batches |

At the code: `store::tests::a_batch_forgotten_while_its_copy_was_being_written_is_never_served_and_holds_nothing_up`.

### Across a crash, the checkpoints and the drop: `CleanerCrash` (`private:crates/models/src/store.rs`)

The same batch, its old record in a segment the cap drops, and its copy, now with what the disk
holds: the copy written unsynced under write caching (or synced), the deferred flush, the
drop's flush and manifest (`Log::drop_until_with`), checkpoints begun, synced and ended
(`Node::checkpoint`), a forget from another task, and a crash at any step that keeps or loses
what was unsynced, followed by `Store::replay` (the checkpoint, then the log past it). A crash
takes back a forget no checkpoint holds (the next pass forgets again); not having a batch that
was forgotten is no loss.

| Config | Checks |
|---|---|
| `MC_cleaner_crash` (write caching), `MC_cleaner_crash_synced` | `NoLoss` (a batch never forgotten is served), `ServedOnce`, `ForgottenIsNotServed` (as the node goes by: a forget a checkpoint holds survives the crash), `PointsAtNothing` (the store never points at a record the disk lacks); 1 crash, 214 and 198 states |
| `MC_cleaner_crash_drop_unflushed` (expect) | `NoLoss`: the drop's manifest before its flush loses an unsynced copy with the original |
| `MC_cleaner_crash_checkpoint_unsynced` (expect) | `PointsAtNothing`: a checkpoint that names the copy before the log synced it |
| `MC_cleaner_crash_replay_keeps_gone` (expect) | `PointsAtNothing`: a replay that keeps the checkpoint's original after its segment was dropped (`drop_segment` of the segments dropped since) |
| `MC_cleaner_crash_replay_dup_live` (expect) | `ServedOnce`: a replay that serves a copy whose original it holds (the code keeps the first, `dead`) |
| `MC_cleaner_crash_checkpoint_in_copy` (expect) | `ForgottenIsNotServed`: a checkpoint in flight between the cleaner's check and `moved` persists a forget, and the replay takes the copy it does not cover as new |

The last is a rule the code keeps without saying so: `copy_forward` runs in the retention pass,
which holds `LocalNode::pass` and checkpoints only between copy groups, and `relieve`
checkpoints only if it gets `pass`. The checkpoint before the drop (`retain_segments`) is not
needed for these invariants; it keeps a forget made before the pass's last checkpoint from
coming back after a crash. Not in the model: more than one batch and one crash, a second pass
after the restart (both are steps the model already takes once).

## A writer log's floor across a node-cap drop: `LogFloor` (`private:crates/models/src/store.rs`)

A log keeps the ranges of sequences it forgot (`Log::gone`, in its stream's summary from
version 6): `Store::reserve` refuses a batch in one that the log does not hold (a retry, a
peer's copy, a repair; one it holds is a duplicate), a cursor passes over them and stops at a
sequence the log never had (as at any hole), and the log's contiguous end, which repair asks
from, runs over them and not over such a hole. Below the lowest batch the log holds it forgot
all below its floor (`Inner::trim_log`, `Retire`): a gap there it never held, no peer is bound
to hold any longer than this node held what lies around it, and a cursor stopped at it would
stop for good. Ranges that touch are joined, and once all from 0 went they are kept as none
(the floor alone), so a log keeps them only for gaps above a batch it still holds. Its floor (`Log::trimmed`) is the end of the highest batch it forgot: what an
arena of events goes by (`Store::trimmed`, `Node::orphan`: an arena with a batch forgotten inside
it counts as trimmed). When the cap drops a segment the log forgets its range in it, from the
lowest batch there to the end of the highest, and the floor rises to that end: at once for a stream in RAM (`Inner::drop_segment`), when it next
wakes for one out of RAM (`Inner::reconcile`; main rose only to the oldest batch the log still
held, and took a dropped batch back). Before the drop `Store::vacate` takes what the cleaner
copied out of a log's range there, so the floor rises no further than what went: for each log
in RAM that is `unsure` (it holds batches outside the segment below its range's end there: in
another segment's range, in RAM or packed; `unsure_log`), and for each stream out of RAM that
the segment's index names and whose summary is `unsure`, woken at a hold of the lock of its
own. Any other log's range there is all that goes with the segment, as for a stream out of RAM
it does not wake (at 50,000 streams written in order, reading every log's run, an index search
each, held the runtime thread for seconds at each drop: `model_floor::vacate_reads_a_log_in_ram_only_where_it_holds_batches_outside_the_segment`
failed first, with 100 reads for 100 logs that hold nothing outside). `vacate` also narrows a log's range to the batches still in the segment (a stream out of RAM it
does not wake drops its range as absorbed: a gap never held inside it has nothing held below it
once the drop took the segment's batches, so it goes by `Retire`). A summary that does not read fails it: the pass drops nothing
(`Node::retain_segments`), and after `VACATE_TRIES` such passes in a row the cap drops all the
same, as the disk would fill (`icecore_retention_vacate_errors_total`). A damaged index or run
goes with its segment, as before copying.

The model: one log of four batches, any of them in the dropped segment, some never reached the
node; a stream with a retention of its own now or not, which may have forgotten some of the
segment's batches before (oldest first) and may hold copies an earlier pass made and never
vacated; the pass's copy, vacate and drop, an eviction at any step, the wake, and a batch
handed to the node again, refused by the ranges the log dropped or by one floor.

| Config | Checks |
|---|---|
| `MC_logfloor` | `NeverTakenAgain` (a batch the node forgot is never stored again), `FloorIsWhatWent` (the floor is no higher than the end of the highest batch the node forgot), `NeverHeldNotGone` (above the lowest batch the log holds, a sequence that never reached the node is not refused, unless it lies between two batches the drop forgot together) and `CursorNotStuck` (below every batch it holds, a sequence below something it forgot is refused: a cursor passes over it) |
| `MC_logfloor_held_apart` (expect) | `CursorNotStuck` fails with a gap never held kept apart for good (an earlier change at fb1b8b1): a node that missed batches every peer forgot since, then forgot what it held around them, stopped every cursor of the log at the gap. `store::tests::a_hole_with_nothing_held_below_it_goes_with_what_the_log_forgot` failed first, and `::the_ranges_of_a_log_with_holes_stay_bounded` (200 ranges for 200 holes) |
| `MC_logfloor_one_floor` (expect) | `NeverHeldNotGone` fails with one floor per log (main's before the ranges): a sequence never held below a batch the cap forgot is refused for good, and a cursor passes over it. `store::late_below_floor` failed first |
| `MC_logfloor_held` (expect) | `NeverTakenAgain` fails with main's rule: a dormant log's floor rose only to the oldest batch it still held. A batch of the log that landed late, in a later segment, held the floor down, and a batch above it that went with the segment was taken again |
| `MC_logfloor_vacate_ram_all` | The same checks with every log in RAM read (`RamVacate::All`, the rule before `unsure_log`): `Unsure` reads less and keeps them all |
| `MC_logfloor_vacate_ram_none` (expect) | `FloorIsWhatWent` fails with no log in RAM read (`RamVacate::None`): a log with copies out of the segment keeps its range's end, and the floor passes the copies |
| `MC_logfloor_vacate_ram_only` (expect) | `FloorIsWhatWent` fails with `vacate` of logs in RAM only: a stream out of RAM with copies out of the segment keeps its range's end, and the floor passes the copies and a sequence the log never held above all it forgot. Found by `store::model_floor` on CI (`Write(0), Write(2), Write(3), Copy, Write(4), Other, Doze, Cap`) |

How `vacate` came to this, each rule found wanting by review or by the model (configs for the
earlier ones removed): it woke the streams copied this pass (an earlier pass's copies were
missed), then those the pass asked (one whose retention went from the config was missed), then
those whose summary had any entry at the segment (every class stream woken), then with a read
error taken as nothing to do (copies hidden for good). A round read a log below its floor
instead and left `vacate` to logs in RAM; that let a cursor pass over a batch the node never
held, and an arena of events with a batch gone count as whole, and was dropped.

**Found** by `store::model_floor` (a log written in any order, a second stream in its segments,
the stream's retention, the cleaner's copies from a pass that may never reach its vacate, the
cap's pass with a summary read failing or not, streams leaving RAM, every batch handed again
through `reserve`, and a cursor read from the start after every step), each a fixed case of
`the_cases_the_model_found` (failed first):
- A batch dropped with its segment while its stream was out of RAM was taken again from a retry
  (and so from a repair) and served: the dormant rule above. The acceptance scenario "A batch
  the node cap dropped while its stream was idle is not taken again" (`storage.feature`) failed
  first; it also retries a batch held below the floor (acknowledged).
- A batch that landed after a later one of its log outlives it in the stream's retention (oldest
  first by append time), below the floor that trim raised: its byte-identical retry was refused
  as expired while it is stored. Now `reserve` answers it a duplicate.
- The dormant floor past copies and a never-held sequence (`MC_logfloor_vacate_ram_only`).
- With the ranges: a cursor took a batch as next when only a dropped range lay before it, and
  passed over a batch held inside that range (a copy, a late one logged after it). It now takes
  it only when it holds none in between, and otherwise walks the log by sequence.

At the code, the ranges: `store::late_below_floor` (a cursor reads 0..8 past the 9 the cap
forgot, and stops at a 4 never held, which a repair then brings; an arena with 9 forgotten
counts as trimmed), `store::tests::copies_stay_readable_when_the_cap_drops_their_segment_unvacated`
(the drop after `VACATE_TRIES` failed passes) and `summary::props` (version 6 round-trips,
refuses damage and ranges out of order, and is written only for a log with a range apart).
Acceptance: "A cursor reads batches that landed late below the floor" (`storage.feature`, failed
first), idle on disk and across a restart.

At the code also: `store::tests::copies_of_a_stream_out_of_ram_keep_their_place_when_their_old_segment_drops`
(the summary error, one wake, a never-held sequence taken), `node::props_cleaner::copies_*`
(an earlier pass's copies, a retention gone since) and `::a_summary_that_does_not_read_holds_the_cap_a_few_passes_and_no_more`,
`store::late_below_floor` (what stays as on main, below).

Not in the model: several logs, a floor inside a segment (it wakes every stream), restarts (the
floor is in the stream's summary with its ranges; `store::model_dormant` checks a restart).

## What a node at its cap writes again: `CopyBound` (`private:crates/models/src/store.rs`)

A node drops whole segments from its log's old end and copies forward what a stream with a
retention of its own still holds in them; the copies land at the head and come round again.
The model is one such stream among others with none, a cap, passes that take a segment in,
apply the stream's retention, and drop and copy as `Node::retain_segments` does, and
restarts. The rule (`Node::copy_room`, `copy_ratio`, 1 when unset): a credit to copy that
each byte taken in adds to, each byte copied takes from, that is never more than the cap, and
that a node starts with all of; what the stream holds past it is cut. A delete's rewrite
(`Rewrite`: the whole log copied in its order, as `Node::retain_segments` copies what a delete
dooms) spends none of it.

| Config | What it checks |
|---|---|
| `MC_copybound` | a stream retaining 7 of a cap of 8, through a restart: `WithinCap`, and `WritesOnceMore` (copied is at most taken, and a cap's worth for each start) |
| `MC_copybound_fits` | a stream retaining a quarter of a cap of 24, written all at once or not at all, through a restart and two rewrites: the same, and `KeepsWhatFits` (the rule cuts nothing of it) |
| `MC_copybound_rewrite_spends` | expects `KeepsWhatFits` to fail: a rewrite's copies spend the credit (`rewrite_spends`), as the code's did before `Node::rewritten_bytes`. Found by a review: after a large delete, the next passes cut a stream that fits |
| `MC_copybound_hoard` | expects `NoHoard` to fail: the credit with no cap on it (`Capped` FALSE). A node that takes in for long without copying holds credit for many times its cap. `MC_copybound` and `MC_copybound_fits` check `NoHoard` too |
| `MC_copybound_restart` | expects `KeepsWhatFits` to fail: the credit counted since the start, a segment's worth at it. The stream lies together at the old end, the node restarts, and the cap reaches the stream before the node has taken in what its copies need. Found by a review of the rule's first form, which every restart (an upgrade's, on every replica) would have hit |
| `MC_copybound_unbounded` | expects `WritesOnceMore` to fail: every retained event copied, as with no rule |
| `MC_copybound_by_pass` | expects `KeepsWhatFits` to fail: a rule by the pass (copy at most half of what the pass drops) cuts the one event a stream retains, once its copy comes round as a segment of its own. Found by the model before the rule was built |
| `MC_copybound_emptiest` | the root fix of an earlier change, modelled before it is built (`Rule = "emptiest"`): copies go to segments of their own and a pass drops the freest segment (the most room the stream does not hold; the oldest of those), not the oldest. A stream retaining 7 of a cap of 8, 14 segments taken in: `WithinCap`, `CopiesOnce` (copied is at most taken, with no cap's worth on top) and `KeepsAll` (nothing is cut), with no credit |
| `MC_copybound_oldest` | expects `CopiesOnce` to fail: the same bounds with the oldest segment dropped and everything retained copied, as `main` did without `copy_ratio` before it meant 1 when unset |

At the code: `node::props_classes::a_node_at_its_cap_copies_no_more_than_it_takes_in` (ratios
of 1, a half and unset, one past any copies, and a stream that fits), `::a_restart_costs_a_stream_that_fits_nothing_under_the_bound`
(which cuts 4 batches with a segment's credit at the start),
`::a_long_quiet_stretch_banks_no_more_credit_than_a_cap_s_worth` (which fails with the cap on
the credit removed: 3.3 MB copied in a stretch that took in 2.0), `::a_copy_ratio_is_a_number_of_zero_or_more_and_moves_the_warning`,
`::a_delete_s_rewrite_spends_none_of_the_copy_credit` (which fails with the rewrite's copies
spent: 74 KB of credit left of 128 after the rewrite),
and the scenarios "A node told to
bound its copies copies forward no more than it takes in" and "A node whose streams retain more
than its copies allow cuts them, with no copy_ratio set" (`storage.feature`).

Not in the model, and not as the model has it:
- **What is cut.** The model cuts what the stream holds in the dropped segments. The code can
  only cut a stream from its oldest batch on, and those are its earlier copies near the head:
  a stream over the budget loses more than the excess (docs/ARCHITECTURE.md). No test bounds
  how much.
- `WritesOnceMore` and `WithinCap` follow closely from how the pass is defined; what the model
  establishes is the two rules it rejects and `KeepsWhatFits` for its constants.
- **The root fix's other half.** `"emptiest"` drops a segment from the middle of the log. The
  model counts room and copies only; it says nothing of what that does to the storage log
  (its manifest and first LSN), to a writer log's floor (`LogFloor` raises it as the old
  end goes), to repair (which takes a peer's LSNs from its first on) or to a restart. Each of
  those needs its own model before the code is built.
- Bytes (events are one size), a ratio other than 1, several streams with retentions of their
  own, the node's age limit.
<!-- agents -->
- Extents arenas (the cut of an extents stream goes by age to
  where an arena starts, as `trim_arenas` does, and keeps that arena whole:
  `node::props_classes::the_bound_cuts_an_extents_class_only_where_an_arena_starts`, which
  fails with the byte cut of other streams, its log then starting inside an arena).
<!-- /agents -->

## Retention's holds of the store's lock

Every append takes the store's lock, so a pass must not hold it for a segment's worth of work.
Two things changed for that, and neither is a new protocol: each step is still one hold of the
lock, so what there is to check is the state a step leaves, not an interleaving of half-steps.

- **`Store::absorb` moves a sealed segment's batches out of RAM a slice at a time**, in LSN
  order, the lock given up between slices: `cold_end` then stands inside the segment, its
  batches below it read from the segment's index (`Inner::kept` passes over the index's
  entries at or past it), the rest from RAM. `Dormant`'s `Absorb` already moves `absorbed`
  a record at a time between any two other steps (a change, a checkpoint taken or written, an
  eviction, a crash), so a checkpoint or a restart at a point inside a segment is in the model.
  At the code: `store::model_trim` takes single slices (`AbsorbSome`) between appends, trims,
  copies, checkpoints and evictions, against its reference;
  `absorbed_segments_answer_every_query_as_ram_does` asks every query, and a restart from a
  checkpoint, after each of nine slices of a few batches; `a_batch_is_in_ram_or_in_its_
  segment_s_index_while_an_absorb_is_under_way` pins the rule itself (each batch in exactly one
  of the two, at every slice boundary of a segment); `an_append_waits_for_a_slice_of_an_absorb_
  not_for_all_of_it` (failed first: the lock was never free between the absorb's start and its
  end) that the lock is given up.
- **`Store::retained` and `Store::vacate` read a log's index run before taking the lock** and
  filter it under the lock, against the store as it is then (`Store::with_run`). A sealed
  segment's index never changes and only the pass that reads it drops the segment, so the read
  commutes with every other step; the answer is the one the old code gave had it run at the
  filter's time. `node::props_cleaner` and `store::model_trim` run both;
  `the_cleaner_reads_no_index_under_the_store_s_lock` failed first.
- **A pass writes the compacted streams' snapshots on a blocking thread** (`Node::
  write_snapshots`), not on a runtime worker: it fsyncs them every pass (`__positions` on every
  node), and a disk slow under load held the worker as long, so a node of two workers answered
  nothing for seconds. The pass still awaits the write before it frees segments: no step moves.
  `props_restart::a_retention_pass_stalled_on_its_disk_holds_no_worker` failed first (the
  snapshot's file a FIFO nobody read: the runtime stood until the test's 5 s ran out).
- **A checkpoint commits the summary database on a blocking thread** (`LocalNode::checkpoint`),
  as the snapshots are written, and so does the control plane's log (`consensus::Log::commit`:
  append, vote, truncate, purge, the log's lock not held over the fsync). Both are redb
  commits, after every pass that changed a stream and every command of the control plane;
  on a worker, a loaded disk held it for seconds (gdb stacks of loaded runs). Each awaits its
  commit as before, and the library makes one change of its log at a time, so no step moves.
  `props_restart::a_checkpoint_stalled_on_its_disk_holds_no_worker` and `consensus::model::
  a_commit_stalled_on_its_disk_holds_no_worker` failed first (a lock the commit waits for,
  `Failpoints::hold_checkpoint`, `consensus::Config::hold_commit`).
- **A control-plane snapshot is committed on a blocking thread** (`Machine::keep`), out of
  the lock every reader of the state takes, one at a time under `keeping`, which orders a built
  snapshot and an installed one. Its place is held until the snapshot is on disk *and* the one
  given out: a snapshot older than one being kept is never kept over it.
  `consensus::model::a_snapshot_stalled_on_its_disk_holds_no_worker_and_no_reader` failed first
  for the move; `consensus::props::a_snapshot_older_than_one_being_kept_is_never_kept_over_it`
  for the order (the place was let go in the write closure, before `tx.commit()`: a built
  snapshot at 10 that came while an installed one at 20 was committing went over it).
- **The cap vacates and trims on a blocking thread** (`LocalNode::vacate`, `LocalNode::trim`),
  as it absorbs: at 50,000 streams `Store::vacate` read index runs and segments for 0.3 to 0.9 s
  a pass and `Store::trim` swept the streams under the store's lock for 0.2 to 0.4 s, on the
  runtime's thread (the default runtime has one), and no request was answered meanwhile. The
  pass awaits each as before, so no step moves. `props_restart::the_cap_s_vacate_and_trim_hold_no_worker`
  failed first (the store's lock held by another thread: the runtime stood until the test's
  5 s ran out).
- **A command forwarded to the control plane's leader waits `PATIENCE` for its answer**
  (`Consensus::ask`, `Consensus::call`: `Wire::send`'s `within`), not the peers'
  `rpc_timeout_ms`: the leader answers once the command is committed, and a slow control disk
  made every command through a follower fail at the peer timeout. Raft's own messages keep it
  (`Peer::call`, `None`). `consensus::model::a_command_forwarded_waits_past_the_peer_timeout`
  (the model's `Link` has the peer timeout) and, at the nodes,
  `props_control::a_command_through_a_follower_waits_for_a_slow_commit` (the leader's commits
  held 1.5 s, `hold_control_commit`) failed first.
- **An election ends while the control disk is slow** (`NodeConfig::control_election_ms`,
  1 to 2 s by default, and `control_heartbeat_ms`, 250 ms, into `consensus::Config`): a vote
  is committed by its candidate and each voter before it counts, and with the library's 250 to
  500 ms elections a commit of 400 ms let none end.
  `consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`
  (the leader stopped, the others' every commit held 400 ms) failed first: no leader in 30 s.
  `props_control_timing` checks the config's defaults, that named values are taken, and that a
  range not above the heartbeat is refused; the `@control` scenario "The control plane's timing
  is the operator's" fails over with it. Not verified: an election's time on a real slow disk
  (the model's disk is a lock), and that elections end at every disk latency below the range's
  start (one latency is checked).

- **Copy-forward groups, `Wal::sync`, and dropped-segment file cleanup stay off the write path
:** under write caching (`flush_delay_ms > 0`), `copy_limit_for` caps each copy-forward
  group to `flush_bytes` (floored at 64 KiB, bounded by `COPY_CHUNK` and segment room) so a
  copy group does not cross `2 * flush_bytes` and force a synchronous `fdatasync` under
  `log.lock()`
  (`node::props_copy_limit::a_copy_group_fits_the_flush_budget_under_write_caching_and_a_segment_always`:
  a group within twice `flush_bytes` from 32 KiB, within a segment always, `COPY_CHUNK` when every
  group fsyncs; fails with the cap off); `Job::Sync` runs `flush_res` off `log.lock()` and without raising the gate so
  appends continue while a checkpoint's fsync runs
  (`wal::props_steps::a_write_caching_wal_sync_does_not_block_appends_while_fsync_runs`, failed
  first); the LSN `Wal::sync` returns is the log's next LSN as its fsync is taken out
  (`begin_flush`), not after it, so a batch written during the fsync is not reported durable to
  `Archive::pass`'s bound (same test, failed first on the LSN after it); a failed fsync of that
  sync fences the WAL, unretried
  (`wal::props_steps::a_write_caching_sync_whose_fsync_fails_fences_the_wal`); `Log::begin_drop` makes the drop durable in the manifest and returns `DropFiles` whose
  `finish` unlinks/recycles the files and syncs the directory once off the WAL thread on a
  blocking thread (`model_drop_files::begin_drop_and_finish_recycle_remove_and_recover_without_holding_the_log`,
  failed first; a crash before `finish` leaves every file, and the reopen sweeps exactly the
  dropped ones; a removal that fails partway still syncs the directory and pools what it
  recycled, `model_drop_files::a_drop_whose_finish_fails_partway_pools_what_it_recycled`, failed
  first); `wal::model_shuttle` runs `Wal::drop_until` among the appenders, rolls, the
  sync and a reader, its `finish` on the caller, the rolls after it taking the spares it
  recycled, and checks that every acked record the drop left reads back; `retain_segments`'s
  `Store::retained` and `copy_forward`'s record reads, `retains` checks, and `Store::moved` run
  on blocking threads rather than Tokio workers (`node::props_cleaner`, `node::model_followed`).

Not verified: how long an append waits. That is a measurement (`private:results/copy-forward.md`,
`crates/cluster/tests/copy_forward.rs`) and the `@copy-forward` scenario's bound.

## Copies below target: `UnderReplicated` (`private:crates/models/src/mesh_a.rs`)

`icecore_under_replicated_batches` (`Node::track`, `confirmed`, `confirm`, `forget_gone`): the
batches a node accepted that a peer it sent them to has not confirmed. A peer confirms by its
reply, or by holding the batch when the node's repair pass reads the peer's log, which it does
from a cursor: each record once. One peer (each peer's bit is cleared on its own, the same way);
a replicate or its reply may be lost; the peer repairs what it lacks.

| Config | Bounds | Checks |
|---|---|---|
| `MC_under` | 3 batches | `NoStuck` (a counted batch the peer holds is one repair has yet to read: the count falls), `CountsMissing` (a batch whose attempts are over and that the peer lacks is counted) |
| `Nightly_under` | 4 batches | the same |
| `MC_under_late` | 2 batches, tracked once the attempts end without a reply | expects `NoStuck` to fail: the peer stores a batch, its reply is lost, repair reads the copy before the attempts end, and the batch stays counted for good. The first version of the gauge did this; found in review, the model keeps it |

At the code: `model_metrics` in `crates/cluster/tests/cluster.rs` (a peer down, its repair, the
origin's pass; a retry that reaches every peer; batches a delete took). Not in the model: a
retry (it only clears what is tracked) and retention (`forget_gone`, tested at the code). No
test reproduces the lost reply at the code: it needs a reply lost after the peer stored the
batch and a repair pass between the two, which no in-process fault injects deterministically.

## Repair by following a peer's log: `Inventory` (`private:crates/models/src/mesh_a.rs`)

**Models.** `Node::repair_peer` asking a peer for what it logged from a cursor
(`Control::Inventory`), the peer answering from `rejoin` (`Store::rejoin`), the follower's
checkpoint keeping its cursor; the peer losing its unsynced tail in a power loss (write caching)
and logging other records at those LSNs; the follower crashing back to its saved cursor or
losing its disk. One page is one record. With `Moves`, the list of nodes changes under it
(`Node::adopt_list`): the records are of one stream, which the follower holds only under a list
that has it and follows the peer only under a list that has the peer; under a list that does not
give it the stream it follows on and takes nothing, and hands off what it held. A list that can
have given it nothing (`gains_none`) leaves its cursors where they are; any other puts it back at
the start of its peers' logs, and so does a restart before it has followed and handed off under
its list (`Node::open_with`).

**Invariants.** `Covered`: a follower caught up with the boot and log of a peer of its list
holds every record the peer holds of a stream its list gives it: a stream settles on every node
it is placed on. `InLog`: its cursor never points past the peer's log.

**Bounds.** `MC_inventory`: 4 records, 3 crashes, 59,861 distinct states. `MC_inventory_norejoin`
(expect `Covered`): the peer answers from the cursor whatever boot it is in.
`MC_inventory_lastboot` (expect `Covered`): the peer goes back to its own boot's open only.
`MC_inventory_lists`: the lists {f, p}, {p}, {f, x}, {f, p, x}, 3 records, 2 crashes, 38,032
distinct states; `Nightly_inventory_lists`: 4 records, 3 crashes, 476,527.
`MC_inventory_lists_listed` (expect `Covered`): a list puts the follower back at the start of
the logs of that list's peers only.

**Found.** Two crashes of the peer between a follower's requests: the boot in between logged
records below the second boot's open, which "back to where this boot opened" skips
(`MC_inventory_lastboot`). Fixed: a node keeps its boots (incarnation, where its log ended at
the open) in its checkpoint, written at the open, and answers a follower of an older boot from
the lowest open since (from the start for a boot it no longer knows). Test:
`a_peer_is_followed_again_from_the_first_open_after_the_boot_it_followed`, `store::props_rejoin`.

an earlier change (the nightly's `props_move`): a node left out of a list followed a peer on past a
batch of a stream it did not hold; the next list left the peer out, and put the node back at the
start of the logs of its own peers only; the list after it had both and gained nothing over the
one before, so the node kept the peer's old cursor and never fetched the batch: the stream
settled on two of its three nodes (`MC_inventory_lists_listed`). Fixed: such a list, and a
restart before the node has followed and handed off under its list, put it back at the start of
every peer's log (`Store::forget_peers`). Test: `props_move::nightly_2026_11_26_minimal_input`.

## Replication and dedup: `Replication` (`private:crates/models/src/mesh_a.rs`)

**Models.** `Node::append` on any node: `begin_local` (a new batch's keyed events checked
against the node's dedup index and the batch queued to the log under one lock; a retry or a
conflict goes to `store_local`), the WAL thread committing in queue order (fsync, or with write
caching a write), replication of the kept bytes to one peer per other failure domain, the
replica's `store_local` (Ok/Duplicate once durable, Conflict, recording the origin's kept keys),
lost requests and replies, the ack once `copies` distinct domains confirmed with the origin's
own durable copy among them, client retries of the same bytes on any node, repair copying a
durable batch a peer lacks, the deferred fsync, power losses (losing what was not durable, with
write caching what was not fsynced; the dedup index rebuilt from the log on restart), and disks
lost for good (the node comes back empty).

**Abstracts away.** Batch contents (an identity, the dedup keys of its events, a content
variant for a conflicting reuse), sequence ranges and partial overlaps (the store's overlap
rules are unit-tested), the dedup window and its cap (keys are remembered for the whole run:
expiry only weakens dedup, never durability), event payloads, retention, live subscriptions.
Storing at a replica and replying are one step; a power loss between them is a lost reply.

**Properties.**
- `AckedSurvive`: with at most `copies - 1` faults (disk losses, and power losses under write
  caching), every acknowledged batch has a durable copy.
- `AckedInCopiesDomains`: without faults, an acknowledged batch is durable in `copies` domains.
- `NoConflictingAcks`: a conflicting reuse of an identity is never acknowledged next to the
  original while no node has lost a copy (two ack sets of `copies > n/2` nodes share a node,
  and it refuses the second variant). After a lost disk the empty node can accept the second
  variant, and both can be acknowledged (`MC_conflict` without the premise). Identity reuse is
  a writer bug; a node that later finds itself in the minority gives its bytes up
  (`yield_to_majority`, an earlier change: the `Contest` configs below), but an ack already given stands.
  Not verified, a known limit (open; `MC_contested_head_count`): the yield is by head count, so where `copies` is
  not a majority of the stream's nodes, or after a lost disk, the majority can hold the
  bytes never acknowledged, and the node that holds the acknowledged ones gives them up. No
  SDK producer sends two contents under one identity (a retry is the same bytes; a refused
  or unknown batch moves it to a new epoch); it takes a writer that reuses a writer and epoch
  (`producer_at`, `writer(epoch=…)`, a reused `Idempotency-Key`) or resumes at a saved
  `(epoch, seq)` with other bytes (docs/ARCHITECTURE.md, Guarantees).
- `RefusedNotHeld`: no node holds bytes their client was told refused (a Conflict on a first
  attempt, which the SDK sends no more). Rule `conflict_stops`: a node that answers Conflict
  (other bytes under the identity in its store, or what its log forgot) sends the batch to no
  peer (`Node::append_timed`). Without it, as the code was until the Jepsen suite's
  `dedup` found it (`MC_conflict_forwarded`, the counterexample: variant 0 acknowledged on two
  nodes while the third is down, variant 1 sent to one that holds variant 0, answered Conflict
  and fanned out, the third stores it), the refused bytes stay on the peer that lacked the
  identity: repair compares frontiers, not bytes, so it never replaces them, and that node's
  readers read them in place of the acknowledged ones. The code: `props_majority::
  an_acknowledged_batch_is_never_replaced_by_a_conflict_sent_through_a_node_holding_it`
  (`crates/cluster/tests/cluster.rs`, failed first: the third node held the refused bytes after
  repair). Not modelled: what the log forgot (`Local::Expired`), refused the same way and sent
  to no peer either; a node that holds refused bytes from before this rule (repair does not
  compare bytes: a `Limitation:` at `yield_to_majority`).
- What readers are served (`Contest`, the `MC_contested*` configs; the Jepsen suite's `dedup`
  under a partition, run 48222364570): a batch stored by a node that lacked its identity while
  other bytes under it were acknowledged elsewhere (a client's hedged twin of a conflicting
  batch reached the node cut off when the original was acknowledged). Modelled: the conflict
  answer to the fan-out (`Fanout`'s `peer_conflict`, lost or not), a repair pass's resend of
  what a peer has not confirmed and the peer's inventory confirming it by frontier after
  (`Pass`: `resend_unconfirmed`, then `confirm`), `yield_to_majority` (`Yield`, which finds
  a majority among the up nodes or fails, as under a partition), and a node's reads as what it
  serves. `ReadsAckedKnown`: no node that learned a peer holds other bytes at an identity
  serves its own while other bytes are acknowledged there (the Jepsen reads once the conflict
  was answered). `ReadsAckedSettled`: once nothing is left to do (every node up, no message in
  flight, nothing queued, no step of an append, repair, a pass or a yield enabled), every node
  serves each acknowledged batch's bytes (the Jepsen reads after the partition healed).
  `ReadsAcked` (strict): no node ever serves bytes at an identity whose other bytes were
  acknowledged. Rules, each off failing: `contested_hidden` (`LocalNode::contest`: a batch
  whose node learned a peer holds other bytes is read by no one, a cursor stopping at it as at
  a gap, until settled: `MC_contested_shown`, `ReadsAckedKnown`), `contested_retry`
  (`Node::settle_contested` on every repair pass; before it a yield that found no majority was
  forgotten: `MC_contested_once`, `ReadsAckedSettled`), `resend_learns` (a peer's Conflict
  to a resend is learned as the fan-out's is: the fan-out's requests lost to the partition,
  `MC_contested_not_resent`), `own_majority` (`yield_to_majority` counts the node's own copy
  and settles by keeping it when it is the majority's; before it, a node holding the majority's
  bytes found only its own among its peers' copies, which `Store::replaceable` refuses, and
  stayed hidden for good: `MC_contested_peers_only`; the code test below found it first).
  The review of an earlier change added, the model's `ackd` (what a node knows acknowledged: its own
  append's ack, in RAM) and a lost disk in reach (the reads invariants are checked per
  identity with one variant acknowledged): `AckedReadable` (a node serves the bytes it knows
  acknowledged) and the rules `ack_settles` (a node that knows its bytes acknowledged neither
  hides nor yields them, `Node::known_acked`; without it the node holding the acknowledged
  batch hid it on a peer's Conflict to its resend, the review's M3: `MC_contested_hides_acked`,
  `AckedReadable`), `replica_learns` (a node that answers a peer's batch Conflict settles its
  own with its peers, without hiding it: a replica does not know whether its copy was
  acknowledged; `LocalNode::settle_due`; without it a replica no one tracks is never told:
  `MC_contested_replica_untold`, `ReadsAckedSettled`). `Settles`: once nothing is left to do,
  no node hides its batch for good. The review's M1, `hidden_unshared` (a hidden batch goes to
  no peer: not to a peer's repair, the resend or the hand-off), was built and dropped: it buys
  nothing the model sees (the lost disk below fails either way), and with it a log stalls with
  no fault but lost messages: two contents neither acknowledged, hidden one on each of two
  nodes, the third holding neither and repairing from neither, so no majority forms
  (`MC_contested_stalls`, kept as the record). With the rules built the third repairs one and
  it settles, a power loss and a lost disk included (`MC_contested_shared_settles`;
  `MC_contested` checks `Settles` too). A reader by log, the export and the archive still stop
  at a hidden batch (`LocalNode::log_batches_shared`); a peer's `FetchLog` does not, unless the
  peer is not one of the stream's nodes: then it is a client's read the peer passed on as it
  came, and stops there too (`LocalNode::peer_own`; `Fetch` is never passed on). A kept batch stays unconfirmed where it was (`settle` leaves `under`): with
  `replica_learns`, `MC_contested_not_resent` and `MC_contested_answers_lost` hold. `ack_shown` (a node yields to bytes a peer's Conflict answer shows
  acknowledged) is not built: `MC_contested` holds without it. The head count's danger, before
  this pull request too (an earlier change): with a lost disk a regrown copy makes a majority, and a
  node yields its acknowledged batch to it (`MC_contested_head_count`, `AckedSurvive`: variant 0
  acknowledged on nodes 0 and 2, node 2's disk lost, node 2 repairs variant 1 from node 1, node 0
  yields). **Open** (`MC_contested_lost_disk`, `AckedSurvive`, every rule built): the ack is
  known to its origin alone and goes with its disk; its replica, told by a resend and seeing no
  ack shown, yields to the majority a regrown copy made. Closing it needs the replicas to know
  that a batch was acknowledged (the origin telling them, or a durable mark: the owner's
  decision). The code before the rules fails `ReadsAckedSettled` (`MC_contested_before`). Not
  built, and why: `stop_on_conflict` (a node that learned of a conflict sends the batch to no
  peer again: `hidden_unshared`'s part for a client's retry) is needed by neither
  invariant at this bound (`MC_contested_retried`, a client's retry of each batch, holds
  without it); `serve_after_ack` (read committed: a node serves a batch only once
  it knows it acknowledged) is what strict `ReadsAcked` needs (`MC_contested_strict` fails
  with every rule built: the node serves what it stored before any peer answered, and a node
  that lacks an identity cannot know), which is a change to what a read from one node means
  (docs/ARCHITECTURE.md, Guarantees: a read covers what that node has) and to the protocol
  (every node told what was acknowledged, as owned streams' `reads_committed` is): holding
  with it in the model (`MC_contested_committed`), and the owner's to choose;
  `repair_compares` (a per-log content digest in repair) is what a power loss needs, since the
  contested set and the batches not yet confirmed are in RAM (`MC_contested_restart`: node 0
  restarted with the bytes the others did not acknowledge, and nothing tells it again); with it
  that holds (`MC_contested_restart_compared`). The options for the open lost disk (an origin
  telling its replicas, sync or async; the origin's durable mark; never destroying without
  evidence) are modelled on the branch `claude/contested-ack-model` (`MC_ack_*`), for the
  owner's decision. The code:
  `props_majority::a_node_that_stored_bytes_a_majority_does_not_hold_serves_them_to_no_reader_and_gives_them_up`
  (`crates/cluster/tests/cluster.rs`, the Jepsen history on three in-process nodes; failed
  first: node 2's reader read Y during the partition, and after it healed and repair ran),
  `props_majority::a_node_of_two_serves_no_reader_bytes_its_peer_holds_others_under` (a
  fan-out to one peer; both nodes' passes, node 0 keeping what it acknowledged; failed first
  with them: node 0 hid X), `an_acknowledged_batch_stays_readable_on_its_node_while_a_peer_holds_other_bytes`
  (M3, failed first), `two_unacknowledged_contents_settle_once_a_third_node_repairs_from_them`
  (`MC_contested_stalls`: X hidden on node 0 and Y on node 2, neither acknowledged, node 1
  empty; failed first with `hidden_unshared`: the log stalled on all three),
  `props_placement::a_read_passed_on_by_a_node_without_the_stream_stops_where_its_nodes_readers_do`
  (failed first: the read through a node without the stream took the contested batch),
  `a_replica_that_answers_conflict_gives_its_bytes_up_for_the_majority_s` (failed first: the
  replica kept Y), `node::props_contested` (a contested batch, and what follows it in its log,
  goes to no cursor, read by time, newest values, live feed of several streams, reader by log
  or archive run until settled, and to a peer's repair; failed first: the archive's run took it, the
  first of its checks that the code before did not pass), `export::model_export::a_contested_batch_is_exported_once_settled_and_not_before`
  (failed first: exported), and `features/mesh.feature` ("A node that took other bytes under an
  acknowledged batch's id serves them to no reader, and the batch once the partition heals",
  repair only when asked; failed first: node 2's reader read the other bytes; its step with
  node 0's own repair pass passed on the code before: covered by the M3 test above; its appends
  go to one node, no hedge: a hedged twin acknowledged through node 1 left node 0 not knowing,
  1 run in 24 under load). An
  operator reads `icecore_contested_batches`; a repair pass tries 16 at most, starting where
  the last stopped (the review of an earlier change, M1: 16 that never settle hid every one past them for
  good; `props_majority::a_contested_batch_past_the_first_a_pass_tries_is_settled_too`, failed
  first), and counts the stream's nodes by its list, itself only if it is one (L3: a node moved
  off the list counted itself, and two of three were no majority of four;
  `props_placement::a_node_off_a_stream_s_list_settles_by_a_majority_of_its_nodes`, failed
  first). Not verified: a
  conflict no majority settles (two nodes; three nodes each holding other bytes) leaves that
  writer log read up to the contested batch on that node until a majority holds one batch
  there, or the node restarts; the one-round-trip window (the strict window above, kept by
  choice: a read covers what the node has): a node serves bytes it has just stored to any
  reader, a live subscriber included, until the first Conflict answer from a peer reaches it,
  and hides them only after that; an acknowledged copy is hidden only at a node that does not know
  it acknowledged: the origin of an append answered Unknown whose copies confirmed later (a
  client's hedged twin acknowledged through another node, its own fan-out's answer lost), until
  a majority settles it (keeping it); the newest values of a key whose newest put is contested
  read as none meanwhile (the put before it is not kept); the lost
  disk above (open: a node back empty repairs a hidden batch from its peer and can make its
  majority, the review's M1); while two nodes' lists differ, a peer's `FetchLog` is told from a
  client's a node passed on by the answering node's list alone (`LocalNode::peer_own`).
- `OneCopyPerKey`: two producer replicas whose batches all reach one node (the stream's
  preferred node) store each key once.
- `DedupLosesNothing`: every key of an acknowledged batch is kept (not a tombstone) in some
  durable copy.
- `IndexCoversHeld`: a running node's dedup index holds the keys of every batch it holds,
  however the copy arrived (accepted, replicated, repaired, recovered).
- `Converge` (liveness, under weak fairness of commit, flush, restart and repair): every node
  ends up with every batch some node holds durably.
- `EndCoversAcked`: the ends of any `EndNeed` nodes, merged per log, cover every acknowledged
  batch, while no node has lost a copy.

**Bounds.** Three nodes in three domains (four for `MC_end4*`), `copies = 2`, two producer
replicas sending the same key, one attempt per batch plus repair; `MC_one_copy`: one node, two attempts per batch.

| Config | Faults | Checks | Distinct states |
|---|---|---|---|
| `MC_append` | 1 power loss, 1 lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 1,171,030 |
| `MC_dedup` | 2 power losses | `AckedSurvive`, `DedupLosesNothing`, `IndexCoversHeld` | 455,955 |
| `MC_one_index` | none, one entry node | `OneCopyPerKey`, `DedupLosesNothing` | 487,933 |
| `MC_conflict` | 1 power loss, 1 lost disk; two variants of one identity | `AckedSurvive`, `NoConflictingAcks` | 97,184 |
| `MC_conflict_told` | 1 power loss; two variants, two attempts each, what the client is told | `AckedSurvive`, `NoConflictingAcks`, `RefusedNotHeld` (by construction with the rule on: a refused variant has no other way into a store, the model has no hedged twins or failover, which `client/MC_hedge` covers; the `expect` config below is the check) | 2,217,837 |
| `MC_conflict_forwarded` (expect) | `MC_conflict_told` without `conflict_stops` | `RefusedNotHeld` fails: the code before the rule | |
| `MC_contested` | no power loss; two variants of one identity sent once each, lost messages, yields that fail (`Contest::BUILT`) | `AckedSurvive`, `NoConflictingAcks`, `ReadsAckedKnown`, `ReadsAckedSettled`, `AckedReadable` | 63,883 |
| `MC_contested_before` (expect) | the code before the rules | `ReadsAckedSettled` fails | |
| `MC_contested_lost_disk` (expect, open) | the rules built, 1 disk lost | `AckedSurvive` fails: the ack goes with its origin's disk | |
| `MC_contested_head_count` (expect) | without `ack_settles`, 1 disk lost | `AckedSurvive` fails: a regrown copy's majority takes an acknowledged batch | |
| `MC_contested_hides_acked` (expect) | without `ack_settles` | `AckedReadable` fails (M3) | |
| `MC_contested_replica_untold` (expect) | without `replica_learns`, 1 disk lost | `ReadsAckedSettled` fails | |
| `MC_contested_stalls` (expect) | the rules built, no fault but lost messages | `Settles` fails: the cost of `hidden_unshared` | |
| `MC_contested_shared_settles` | without `hidden_unshared`, 1 power loss, 1 disk lost | `Settles` | 1,739,012 |
| `MC_contested_shown` (expect) | without `contested_hidden` | `ReadsAckedKnown` fails | |
| `MC_contested_once` (expect) | without `contested_retry` | `ReadsAckedSettled` fails | |
| `MC_contested_not_resent` | without `resend_learns` | holds: `replica_learns` tells the peer | 70,111 |
| `MC_contested_peers_only` (expect) | without `own_majority` | `ReadsAckedSettled` fails | |
| `MC_contested_retried` (nightly) | two attempts of each variant, without `stop_on_conflict` | as `MC_contested` | 31,143,643 |
| `MC_contested_strict` (expect) | `MC_contested`'s rules, strict reads | `ReadsAcked` fails | |
| `MC_contested_committed` | with `serve_after_ack` (not built) | `ReadsAcked` too | 63,883 |
| `MC_contested_restart` (expect) | 1 power loss | `ReadsAckedSettled` fails | |
| `MC_contested_answers_lost` | Conflict answers lost after they were sent | holds: the peer that answered learns of it (`replica_learns`) | 99,841 |
| `MC_contested_restart_compared` | both, with `repair_compares` (not built) | as `MC_contested` | 561,137 |
| `MC_converge` | write caching, 1 power loss | `Converge` | 5,295 |
| `MC_one_copy` | one node, `copies = 1` (the Community default), 2 power losses, no lost disk | `AckedSurvive`, `AckedInCopiesDomains`, `NoConflictingAcks`, `EndCoversAcked`, `IndexCoversHeld` | 2,713 |
| `MC_one_copy_write_caching` (expect) | one node, `copies = 1`, write caching, 1 power loss, no lost disk (`max_losses: 0`) | `AckedSurvive` fails: why a Community node refuses `flush_delay_ms > 0` | |
| `MC_one_copy_write_caching_off` | the same bound without write caching | `AckedSurvive` | 18 |
| `MC_end4_fixed` | none, four nodes, 3 ends | `EndCoversAcked`, `AckedInCopiesDomains` | 880 |
| `MC_end4` (expect) | none, four nodes, 2 ends | `EndCoversAcked` fails | |
| `MC_dedup_caching` (expect) | write caching, 1 power loss | `DedupLosesNothing` fails: open finding below | |
| `MC_repair_unfixed` (expect) | 1 power loss; repair not recording keys | `IndexCoversHeld` fails |
| `MC_dedup_refused` (expect) | 2 power losses; a replica records the keys of a batch it refuses | `DedupLosesNothing` fails | |

**Found and fixed.** `Client::end` merged the ends of `min(n, 2)` nodes. An acked batch is on
`copies` nodes, so only `n - copies + 1` ends are sure to include one: on four nodes with 2
copies two ends can both miss an acked batch, and a reader starting at the end reads acked
events as new (`MC_end4`). Now `n - copies + 1`. Test:
`the_end_of_a_stream_on_four_nodes_merges_enough_ends_to_meet_every_acked_copy` (failed first:
`end` was empty).

**Found, open: dedup can lose an acknowledged event.** Batch `a` keeps event key `k`; batch `b`
(the other producer replica) arrives at the same node, its `k` is dropped as a duplicate, and
`b` is acknowledged once it is durable on 2 domains. Nothing waits for `a` to be: if `a` is
still only on the accepting node and that node loses `a` (a power loss before the deferred
fsync under write caching, as market-data ingestion runs it; or a lost disk), `k` is gone although `b`
was acknowledged (`MC_dedup_caching`: 8 steps; with a lost disk, `MC_append` with
`DedupLosesNothing` added). Without write caching and without a lost disk it holds
(`MC_dedup`). If `a`'s producer keeps retrying `a`, the retry restores `k`; if it crashed too,
`k` is lost. Fixing it is a design choice, left to the owner:
1. hold `b`'s ack until every batch that claimed one of its dropped keys is acknowledged (or
   durable on `copies` domains): no extra copies, a little ack latency for the second replica,
   and the accepting node has to drive a claimer it could not replicate (today only repair
   does);
2. drop a duplicate only once its claimer is acknowledged: no latency, but replicas sending
   within an ack round trip of each other (the common case) keep both copies;
3. accept it and document it next to the failover limit (§7.4 of the design notes).

**Found and fixed.** A replica recorded the origin's kept keys before it stored the batch, and
kept them when it then refused it (a conflict, a batch below its floor, a batch no segment of
it held), so a later batch's events with those keys were dropped there as duplicates of events
it never stored, and that batch was acknowledged (SESSION-LOG §8: the client's retry of the
refused batch). `Refuse(m)` is that step; `MC_dedup_refused` (`RecordRefused = TRUE`) keeps
the counterexample (`DedupLosesNothing`), and every other config runs with the fix. Test:
`node::props::a_refused_replica_drops_no_later_event_as_its_duplicate` (failed first: the
later event was dropped). Limitation: the replica now records the keys just after its copy is
durable, so a producer replica's batch arriving there in between keeps a key twice (a
duplicate, never a loss); the model's replica step is atomic and does not see that window.
A peer's connection that drops does not widen it: each request is served in a task of its
own (`Node::serve_frames`), which outlives its connection, and `replicate` awaits nothing
between its copy and the record (read in the code, stage 14's review; no test).

**Found and fixed.** Repair stored a batch without recording its dedup keys (replication and
a restart's rebuild both record them), so a node that got a batch only by repair (it was down,
or lost its disk) accepted a later duplicate of its events: a producer replica's copy, or a
resend, landing on it once it was back as the stream's preferred node. Found by the cluster
model (`crates/cluster/tests/sdk_model.rs`: node 1 down, `e13` sent, node 1 joins and repairs, `e13`
sent again, read twice); `MC_repair_unfixed` keeps it. Test:
`a_node_that_got_a_batch_by_repair_drops_a_later_duplicate_of_its_events` (failed first: both
copies stored).

Also visible, not a bug: after a lost disk `Client::end` can be short until repair (a reader at
the end re-reads a little).

### Wire codecs: property tests in `crates/wire` and `crates/node`

`proto::props` (2,000 cases each, in the `test` job): batches of every format (PCB1, PCB2,
PCZ2, PCZ3) parse back to what was encoded, events, sequence numbers and times included; a valid
batch with up to three bytes changed or cut short, its CRC recomputed so it reaches the
structural checks, never panics `parse`, and a batch `parse` accepts is walked by every accessor
(`keys`, `try_events`, `keyed`, `without`, each `expect`ing what `parse` validated) without a
panic; arbitrary bytes under a matching CRC behind each magic never panic; acks, append and
replicate bodies and log keys round-trip and any bytes decode or are refused.
PCZ3 (the Rust and Go producers' default, `set_batch_codec`: PCZ2's layout, its block one zstd frame): a block
of either codec with a byte changed, or that decompresses to one byte fewer or one more than
its header's raw length, is refused by `visit_events`, `try_events` and `readable` alike, the
longer one without holding more than that length (a zstd frame can claim gigabytes), and its
raw length reads from the header as PCZ2's does
(`visit_events_refuses_damaged_compressed_blocks`, `the_raw_length_from_the_header_is_the_parsed_one`;
both failed first for want of the format). The Go SDK reads Rust's PCZ3 bytes, with dropped
events, and refuses damage (`TestZstdBatchesRead`, `go_fixtures.rs`); `features/storage.feature`
has a zstd producer read across a node's restart, and a block that does not decompress refused
by every node. A PCZ3 block is one standard frame that says its raw length and nothing
else (no skippable, concatenated or legacy frame, none without its length), which libzstd
alone would take: the Rust readers and the Go SDK refuse the same six blocks
(`a_zstd_block_is_one_frame_that_says_its_length`, failed first on a skippable frame;
`TestOddZstdBlocksAreRefusedAsRustRefusesThem`, failed first on three), and the Rust readers
take the Go producer's frames (`the_go_producer_s_zstd_batches_read_here`). The gateway's door
for encoded events, which encodes a batch again on each retry, writes lz4, whose bytes do not
change with a libzstd upgrade (`an_encoded_event_goes_in_an_lz4_batch_the_same_on_every_retry`,
failed first). An upgrade goes nodes, readers, producers: a node of the previous release
refuses a zstd batch and stores nothing of it (`features/upgrade.feature`).
Not verified: a Kani proof of the zstd decode (libzstd is C, outside Kani; its
header is PCZ2's, and batches are beyond Kani, above).
Repair's inventory answer (`Inventory::encode`/`decode`, format PCI1, asked for by
`Control::Inventory`'s `format`): it reads back in binary, one in JSON (of a node before it) is
refused, it is refused cut short, with bytes after it or of another version (by its version
byte), a damaged byte is refused or read as exactly the bytes it now is, and any bytes after
its magic, or none, never panic (`an_inventory_reads_back_in_binary_and_json_or_damage_is_refused`).
That a node answers in binary and refuses an ask for another format is
`node::tests::props::an_inventory_is_answered_in_binary_and_an_ask_for_another_format_is_refused`,
and nodes of both releases repairing each other is `features/upgrade.feature`. Not verified: a
Kani proof of `Inventory::decode` (not attempted: it builds `String`s and a `Vec`, returns
anyhow errors and falls back to serde_json, what keeps Kani from finishing the other codecs
here). The encoding is no step of `Inventory`: it adds no message, retry or state.
`node::props`: compacted-stream snapshots round-trip and damaged ones (CRC recomputed) are
refused. No bug found.

### The store against a reference model: `store::model`

A state-machine property test of `Store` (64 runs of up to 30 operations, in the `test` job):
reserves of random ranges (exact retries, partial overlaps, conflicting contents), durable marks
in any order and failed writes, checked after every step against a reference of the per-node
rules `Replication` assumes (an exact retry is a duplicate, any other overlap a conflict, a
failed write frees its range, only durable batches are served) and of frontier arithmetic (the
durable prefix from 0, and one past the highest durable sequence). No discrepancy found.
Each retry that found its batch pending or durable (`Reserve::Duplicate`) keeps its receiver,
and after every step it must say how that write ended and nothing else: pending while it is,
durable once marked so, failed once failed, closed (no outcome) after a crash; a later
reservation of the same range has waiters of its own. A duplicate of a pending batch told
durable (an ack before the bytes are synced) fails it. At the node,
`props_alone::a_retry_waiting_on_a_write_that_fails_is_not_a_duplicate`: a retry waiting on a
write that then fails writes the batch itself (`LocalNode::store_unexpired`, `State::Failed`),
and on a log that cannot sync is refused; answering it as a duplicate fails the test.

### The segment log against a list of records: `model` in `crates/storage/tests/log.rs`

Appends of 1 to 3 records with keys from a set of three (16 KiB segments, so rolls and sealed
index files come quickly), flushes, retention by size and by age, dropping the tail cache,
deleting a sealed segment's index file and reopening, and clean reopens, with and without write
caching; after every step `read`, `entries`, `sealed` and `by_key` agree with the model:
records below the floor are gone, the sealed segments tile the log from it, each one's by-key
lookup holds exactly its records of the key by `first_seq` (the order of `IDX_VERSION` 2, kept in 3),
retention by age drops exactly the leading run of segments whose records are all older, and a
lost index file is rebuilt. It catches a by-key section sorted by record index instead of
`first_seq`. No discrepancy found.

### The WAL: `wal::model`

Bursts of plain and replacing appends submitted before any is awaited (so the writer groups
them), retention, and the data fsync failing after a random number of syncs, with and without
write caching: acks arrive in submit order with consecutive LSNs, each acked batch reads back
with its bytes and its key (replacing or not), a failure fences the WAL (`fatal`), and from then
on nothing is acknowledged or retained. No discrepancy found.

**The commit delay** (`commit_delay_us`, `commit_siblings`; PostgreSQL's `commit_delay`). The
same properties run with the delay on (every group after the first waits for more,
`with_a_commit_delay_the_wal_acks_in_order_and_never_after_a_failed_fsync`): the wait is on the
WAL thread before a group is taken, so no ack can come before its group's fsync. The rule
(`Delay::after`) is a function of the group before (its size, its fsync's time), checked
against a table (`the_wait_is_the_delay_capped_by_the_fsync_before_once_a_group_held_commit_
siblings`: no wait under `commit_siblings`, the fsync before's time capped by `commit_delay_us`,
none for a zero wait). The writer's use of it is checked by the waits it begins and those that
run out (`icecore_commit_delay_waits_total`, `_waits_out_total`), not by elapsed time, so a loaded machine changes nothing (an earlier change's tests
measured time and failed on a loaded runner): a writer alone and a group under
`commit_siblings` begin none (the second found by cargo-mutants); under a queue the wait lets a
later append join the group, two groups without it; it ends once as many batches as the group
before held have come (failed first on a fixed wait, which at 4 writers cut the many-streams
benchmark's appends/s from 4.4k to 2.5k); and it runs out at the fsync before's time, not
`commit_delay_us` (an uncapped wait cut appends/s on tmpfs from 15.5-18.2k to 14.4-14.9k). `WalGate`
needs no change: the wait only delays the thread's intake,
which the model already takes in any order and at any time. Not run under shuttle (`model_shuttle`, the
delay off): shuttle's `recv_timeout` never times out, so the wait would be a deadlock there
that it is not on the real channel; with no wait to make the thread does not call it.

### The write gate: `WriteGate` (`private:crates/models/src/gate.rs`)

**Models.** Two nodes, each batch on both. A node's disk is a count of free units; a batch takes
one on each node that writes it (a duplicate takes none). A client's append is admitted at its
origin (`Gate::admit`, in `LocalNode::serve_write`) or refused while the gate is closed; the
origin writes, then sends the fresh replicate, admitted at the peer by the same rule
(`Node::replicate` with `fenced`); a refused one answers `Unknown` and the client retries.
Repair copies what the peer holds and the node lacks, waiting under the floor (half the
reserve: `Gate::repair`, which counts the copy as an admission, in `fetch_missing` and a hand-off's `replicate`). Batches expire;
retention needs headroom and frees what expired. Another writer on the volume takes units
(`Fill`); a node may crash once, losing what was pending.

**Abstracts away.** Segments and spares (a unit is what a write takes, a roll's segment
included), the memory half (it admits by the same rule on another measure and writes nothing),
more than two nodes, deletes (a rewrite in retention's pass), and a half it cannot measure: a
volume that says no size (0 blocks, a filesystem with no statfs, as LazyFS 0.3.0) is not known
(`volume_of`), that half stays open and `icecore_write_gate_unknown` says so (found by the Jepsen
suite, where a volume of 0 bytes closed the gate for good; not modelled: a measure the model
never lacks). Its checks: `node::props_metrics::a_volume_of_no_size_is_not_known` (the old `volume()` gave
`Some((0, 0))`), `gate::props::a_half_guarded_and_not_measured_is_unknown_and_open`,
`features/writegate.feature` (a node whose volume says no size takes appends and says so).

**Checks.** `NoSpaceFault` (no write finds the disk full), `AckDurable` (an acknowledged batch
is on both nodes until it expires), `OnlyNewWrites` (a step: the gate refuses only a client's
append or a fresh replicate).

| Config | Bound | Result |
|---|---|---|
| `MC_gate` | 4 batches, 5 units a disk, reserve 4, headroom 1, one fill, one crash | all hold, 19.8M states |
| `MC_gate_no_fills` | as `MC_gate`, no fill | all hold, 6.5M states |
| `MC_gate_open` (expect) | clients' appends not gated | `NoSpaceFault` fails |
| `MC_gate_uncounted` (expect) | what is admitted and not written not counted | `NoSpaceFault` fails |
| `MC_gate_replicas_open` (expect) | fresh replicates not gated | `NoSpaceFault` fails |
| `MC_gate_short_acked` (expect) | a refused replica counted as a copy | `AckDurable` fails |
| `MC_gate_repair_unbounded` (expect) | repair with no floor | `NoSpaceFault` fails |
| `MC_gate_refuses_all` (expect) | the gate refuses repair and retention too | `OnlyNewWrites` fails |
| `MC_gate_filled_past_margin` (expect) | the stated tolerance: another writer takes two units, past the margin between reserve and floor | `NoSpaceFault` fails |

**At the code.** `gate::props` drives `Gate` against a reference of the model's admission (with
pending bytes, the floor, the memory half); `node::props_gate` a client's append through
`serve_write` under and over each reserve, with `/metrics`;
`model_acked::under_the_write_gate_a_fresh_replicate_is_refused_and_repair_waits_under_its_floor`
the replicate, hand-off and repair paths. `writegate.feature` fills a node's disk (the
`lostwrites.c` shim with a size) until the gate refuses, and sees retention reopen it and
nothing acknowledged lost across a power cut.

**Not verified.** That the default reserve (two segments) covers what a pass writes on a given
disk: a retention pass's copies forward are bounded by `copy_ratio`, not by the reserve, and a
node configured to copy more than the reserve between passes can still fill its disk. Another
writer on the volume past the margin is the stated tolerance.

### The write-caching gate: `WalGate` (`private:crates/models/src/wal.rs`)

**Models.** Workers submitting their own batches one after another under write caching, and hold
scopes opened and ended among them (`Wal::hold`): the gate's mutex, then the log's; a batch that fits is written by the worker, one that rolls raises
the gate and is queued; with the gate up a batch is queued under the gate. The WAL thread: at the
top of its loop, with the gate up, the next queued batch, or lifting the gate when nothing is
queued; a blocking receive; retention jobs, which raise the gate before taking the log; queued
batches appended by the thread (which may roll). Slow steps (a roll, a retention job) hold the
log's lock. What the thread takes from the channel it holds in a queue per tenant (`Fair`,
byte-fair turns) and logs a tenant's head at a time, any tenant's: whose turn it is, and how
many bytes a turn takes, is `wal::model_fair`'s, not the model's. Each worker is a writer log,
and a log's batches are one tenant's.

**Abstracts away.** Payloads, the deferred fsync (short, under the lock only to begin and end
it), the sync past twice `flush_bytes` on the worker (bounded by `flush_bytes`), errors.

**Checks.** `InOrder` (each worker's batches reach the log in its submit order),
`NeverWaitsOnSlow` (no worker waits for the log's lock while a roll or a retention job holds it),
`Complete` (once nothing can happen, every batch is logged and every job ran).

| Config | Bound | Result |
|---|---|---|
| `MC_gate` | 2 workers x 2 batches, 1 job, any batch may roll, a job taken with batches held (`JobHeld`) | all hold, 2,384 states |
| `MC_gate_job_idle` | as `MC_gate`, a job taken only with nothing held (the code before `JobHeld`) | all hold, 2,064 states |
| `MC_gate_ungated` (expect) | the code before the gate: a worker rolls on itself | `NeverWaitsOnSlow` fails |
| `MC_gate_hold` | as `MC_gate`, with 2 hold scopes (`Wal::hold`) opened and ended among the workers, the thread, the rolls and the job | all hold, 24,306 states |
| `MC_gate_hold_queued_past` (expect) | a submit with the gate up queued while a scope's stash holds earlier batches (`join_stash` off) | `InOrder` fails |
| `MC_gate_hold_waits` (expect) | a scope's end with the gate up writes the stash itself (`queue_if_gated` off) | `NeverWaitsOnSlow` fails |
| `MC_gate_clear_early` (expect) | the gate lifted with batches still queued | `InOrder` fails |
| `MC_gate_clear_held` (expect) | the gate lifted with the channel empty and a batch held for its tenant's turn | `InOrder` fails |
| `MC_gate_any_held` (expect) | a turn takes any held batch, not the head of its tenant's queue | `InOrder` fails |

**Found.** Before the gate (an earlier change to an earlier change) a worker rolled the segment on itself under the log's
lock, and every worker that submitted meanwhile waited for the roll's syncs (and a zero-fill
with no spare), as it did for retention on the WAL thread (`MC_gate_ungated`). Test:
`wal::tests::under_write_caching_a_submit_never_waits_for_a_roll` (failed first: the submit
waited 129 ms of a 129 ms roll).

**A frame's batches as one group (`Wal::hold`, modelled before it was built).** Under write
caching each batch was a write of its own on its caller, a `pwrite` and the log's lock: at one
record a batch, `Wal::submit_as` was 17-19% of a replica's CPU (`Log::append_bytes` 13-14%,
`pwrite` 7-8%). A node's frame handlers (`AppendMany`, `ReplicateMany`, `ReplicateTimed`) now
poll their batches' first steps under a hold scope (`Wal::held`): every batch submitted while
one is open joins its stash, whatever the gate (`join_stash`: queued or written at once it would
go before the stash's earlier batches); when a scope ends what is held so far is written as one
group, each batch its own LSN, or, with the gate up or a stash that rolls, queued to the thread
behind what waits there (`queue_if_gated`: written by the scope's end it would wait for a slow
step). A stash takes at most what one group may (`room`): a batch that would take it past writes
it first (`a_stash_never_grows_past_what_one_group_may_take`, failed first: the log refused a
group of 51 MB, every batch of it failed); and each scope's end writes it, open scopes or not, so
overlapping frames do not hold acks (`each_hold_s_end_writes_what_is_held_so_far`, failed first).
Not modelled: overlapping scopes (the model opens one at a time; the shuttle run's two
appenders overlap theirs on the code) and the group's bound (the log's own). Without write caching a scope does nothing: the thread groups batches already. Tests:
`wal::model_hold` (a frame of 8 batches was 8 writes, failed first; across rolls in submit
order) and `wal::model_shuttle`, whose appenders submit in scopes too
(with `join_stash` taken out it finds a writer out of submit order). Single-record appends in the
perf gate's mesh (write caching): node CPU per message 7% lower from one producer, 13% from 16.

**A step does not stop the intake (`JobHeld`).** The thread stopped reading the channel once it
had a retention job, until the batches queued before it were logged: a tenant's batch that came
just after waited for another tenant's whole backlog, a group commit each, whatever the turns
(the fairness scenario on a loaded disk). It reads on: what came after the job takes its turns,
and the job runs once those before it are logged; a second job waits in the channel for the
first. The model takes a job with batches held too; its invariants hold.
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog_and_a_step` failed
first (logged after 586 batches of the neighbour's, against a quantum of 195).

**Early seals (service plan, stage 10).** `Wal::seal` is one more retention job in the model's sense (`Job`, `JobLog`, `JobDone`: the gate is raised, the log is taken, a slow step runs): the model needed no change, and `MC_gate` covers it as it covers a copy or a drop.

**Byte-fair turns (service plan, X5).** The model was extended before the writer was: with the
queues per tenant, the gate's rule "nothing queued behind it" has to count what the thread
holds as well as the channel (`MC_gate_clear_held`), which the writer keeps by lifting the gate
only when its queues are empty. `wal::model_fair` checks `Fair` itself (every item out once, a
tenant's in its order, groups that fit and are full, two tenants with a backlog within a
quantum and a batch of each other), and
`wal::model::a_tenant_s_batch_is_not_logged_behind_another_tenant_s_backlog` the writer (failed
first on the writer that filled its groups in arrival order: the batch was logged after the
neighbour's whole backlog).

### The real threads under shuttle: `wal::model_shuttle`, `log::model_shuttle`

**Checks the code, not a model of it.** Under `--cfg shuttle` (ci.yml's `shuttle` job; the
nightly's) the WAL's mutexes, channel and thread, and the storage log's `RwLock`s and LSN bounds,
are shuttle's (one `use` each, `crates/node/src/wal.rs` and `crates/storage/src/log.rs`); the
tests run the real `Wal` and `Log` in a temporary directory under shuttle's random and PCT
(depth 3) schedulers. `wal::model_shuttle`: three writers, each its own tenant, pipelining four
batches of 100 to 1,700 bytes into 4 KiB of segment room (rolls every few batches), a caller
sealing and syncing (retention jobs, which raise the gate), and a reader; with write caching
and without. Its invariants are `WalGate`'s on the code: `InOrder` (a writer's LSNs in its submit
order), `Complete` (every batch acknowledged once, at its own LSN, and read back with its
bytes), and a reader finds every record below the end it saw. `log::model_shuttle`: an
appender's two groups against a reader (`read`, `read_payload_many`) and a `clear_cache`, the
cache holding every record, one, or cleared under the read: a record below the end a reader
saw is read back, the same.

| Bound | Result |
|---|---|
| 1,000 schedules a scheduler and test (PR), 20,000 (nightly) | all hold |
| `**g = true` taken out of `Wal::submit_as` (a rolling batch that does not raise the gate) | `InOrder` fails: writer 0 at `[0, 7, 4, 8]` |
| `*g &= first.is_some()` as `*g = false` in `writer` (`MC_gate_clear_held`) | `InOrder` fails: writer 0 at `[0, 11, 3, 6]` |
| `next_lsn` published before the group's index entries and cache inserts (`Log::append_with`) | a reader finds lsn 0 gone below the end 1 |

**Not verified, and why.** `NeverWaitsOnSlow`: shuttle has no clock, and a caller that waits for
the log's lock waits correctly; taking `*gate.lock() = true` out of a retention job passes here
(`WalGate`'s `MC_gate_ungated` and `wal::tests::under_write_caching_a_submit_never_waits_for_a_roll`
cover it). Weaker orderings: shuttle runs every atomic as `SeqCst`, so a `Release` or `Acquire`
too weak is not found. The deferred fsync's deadline: shuttle's `recv_timeout` never times out,
so the flush runs from a `Wake`, a `Sync` job or the close. In the storage test no segment rolls:
the index write a roll hands off runs on an OS thread of its own, which shuttle does not run
(the segment log's model test and `SegmentRoll` cover the roll). Storage's locks under the
WAL harness are std's (the `cfg` is the crate's own tests'): the WAL test explores the hand-off,
the storage test the reads. In the WAL test the threads the log starts are real OS threads
outside shuttle, the preallocator (`Log::open`) and the index write each roll hands off
(`Log::roll`, `icecore-seal`): their interleavings with the WAL's are not explored, and a failing
schedule may not replay exactly.

**Why not loom.** loom 0.7.3 was tried first, on the same storage test: it ran a handful of
executions and missed the early-`next_lsn` publish above. Its DPOR checks a store against an
atomic's one last access (`rt/atomic.rs`, `last_dependent_access`), so a thread's own load before
its store (the append's `next_lsn()`, then `next_lsn.store`) hides another thread's load: a thread
doing `x.load(); x.store(1)` and another `x.load()` is explored once, and never sees 1. Shuttle,
whose schedules are sampled rather than reduced, found it.

### RPC frames: `rpc::props`

Frames of every kind with random ids and bodies, the stream cut into random reads: they read
back in order and end cleanly; cut inside a frame, the frames before the cut read back and the
read fails; any bytes read as frames or fail, never a panic. No bug found.

### A batch no segment holds: `node::props`

`a_batch_no_segment_can_hold_is_refused_and_the_node_goes_on` (segments of 16 and 64 KiB,
batches from 64 bytes under a segment's room to 64 over, keyed or not): a batch whose record,
with a replacement's key, fits the room is acknowledged, one that does not is `Rejected` by
the node a client sent it to and by a peer it is replicated to, the node never fences, and it
takes the next batch. Against the rule spelled out (`encoded_len` of the replacing key and
the batch), not against `Wal::fits`. `features/oversize.feature` is the same on three real
nodes; on the release before it showed an acknowledged event that no node held (SESSION-LOG §8).

`a_retry_of_a_batch_stored_under_larger_segments_is_a_duplicate` (one case, not a property:
64 KiB segments, a 40 KiB batch from a client and one from a peer, the node reopened with
16 KiB segments): the size is checked only of a batch the node does not hold
(`Node::too_large`), so a byte-identical retry is a duplicate whatever `segment_size` is
now. It was `Rejected` before (the test failed first), which tells a client whose first answer
was lost that nothing is stored. `features/oversize.feature` has the scenario on three nodes
restarted with smaller segments (it failed first too).

### The dedup window: `dedup::model`

Checks, records (what a replica or repair keeps) and clock ticks against a map of each id's
last-kept second. Without the cap dedup is exact (a duplicate iff kept within the window,
inclusive); at any cap it never claims a duplicate for an id not kept within the window, and
catches every id kept within `effective_window_s`.

**Found and fixed.** Past `max_entries`, `record` dropped the oldest quarter of the recorded ids
without shortening the window, so `effective_window_s` (`icecore_dedup_window_seconds`) kept
reporting ids as remembered that were gone, and could drop ids of the current second (the
check path keeps a second's ids: the cap is soft within a second). It now raises the window's
floor past what it drops, and never drops the current second. Test:
`at_the_cap_dedup_is_sound_and_keeps_its_effective_window` (failed first: an id recorded at 100
missed at 100 within a reported 0 s window).

**Found and fixed (a market's open).** At its own cap a stream's window lost a quarter of the
time from the window's start, not from its oldest id: a burst of seconds in a window of minutes,
on a real clock, stepped through seconds that held no id, a walk of every id under the node's
dedup lock each batch, about 20 batches before any id went, and the stream grew past its cap
meanwhile. It now cuts from the oldest second it holds, as the cross-stream cap does. And the
ids a stream's own cap drops within the window are counted, as the cross-stream cap's are
(`icecore_dedup_capped_ids_total{dropped="window"}`), and the stream named in the log. Tests:
`dedup::tests::past_its_cap_a_stream_drops_its_oldest_ids_at_the_next_batch_whatever_its_window`
(failed first: all 30 ids of 3 seconds kept at a cap of 10) and
`dedup::model::past_a_stream_s_own_cap_every_id_it_drops_is_counted` (failed first: none
counted); `features/dedup.feature`, "A burst past a stream's dedup cap shortens its window at
once" (failed first: none counted, and 4,000 ids kept at a cap of 1,000).

### The whole path: `crates/cluster/tests/sdk_model.rs`

A 3-node cluster on loopback, optionally one node down from the start until it joins and runs
a repair pass. Two producer replicas send events with dedup ids from a set of 24, a compacted
stream takes puts; then a reader from the beginning reads each acked id exactly once and each
writer in order, a reader that commits partway and resumes from the commit reads the rest
exactly, a reader at the end reads nothing, and `latest` is the newest value of every key. 256
runs of up to 24 steps.

**Found and fixed.** `Consumer::poll` (Rust and Go) returned no events whenever the batches it
fetched held none for the reader (a producer replica's copy whose events dedup all dropped, or
one the cursor was past), though it is documented as empty only when caught up: a reader that
reads until an empty poll stopped short (here: everything after b's copy of an event a sent).
It now reads on until events come back or no batch does. Tests:
`a_poll_is_empty_only_when_caught_up_even_past_a_batch_dedup_emptied` (Rust,
`crates/cluster/tests/sdk.rs`) and `TestAPollIsEmptyOnlyWhenCaughtUpEvenPastABatchDedupEmptied`
(Go); both failed first, reading only `t0`. And repair's dedup keys, above.

## Listing streams: `store::model_list`, `node::props_list`

| Property | Check | Bound |
|---|---|---|
| A node's list under a prefix is exactly the streams that hold a batch there, in order, once, at every page size: in RAM, in absorbed segments and out of RAM, after deletes and restarts; the nodes' own streams only under their own prefix | `store::model_list` (writes over three epochs of six streams, deletes, checkpoints with every stream evicted, crashes; every prefix and page size after every step, against the reference set) | 96 cases a PR |
| A summary that does not read makes the list an error, not a shorter list | `store::model_list::a_list_that_cannot_read_the_summaries_is_an_error` (failpoint) | one case |
| Paging through pages merged from any nodes' pages names every stream of every node once, in order; a page that says there is more gives a name to page from | `node::props_list` (1 to 4 nodes of up to 12 names each, pages of 1 to 4) | 256 cases |
| What a prefix stores on a node (`Store::stored`, the usage meter's sample) is the count and the bytes of its streams that hold something, each as `stream_bytes` gives it once loaded, with no stream loaded for the sample: in RAM, absorbed, out of RAM, after the stream's own retention, after the node dropped segments under a stream out of RAM, across restarts. The list agrees with it (a stream the node's retention emptied while it was out of RAM is not named) | `store::model_stored` (writes to five streams, stream trims, checkpoints with every stream evicted, crashes, drops of every sealed segment; five prefixes after every step). Failed first on a stub | 96 cases a PR |
| What the node's retention dropped under a stream out of RAM is neither counted nor listed | `store::model_stored::what_retention_dropped_under_a_stream_out_of_ram_is_not_counted_or_listed`. Fails on a sample that believes the summary, and on the list before this change, which named such a stream until something loaded it (the property test above reaches the case too rarely to be the check of it) | one case |
| A sample that cannot read a summary is an error, not a smaller total | `store::model_stored::a_sample_that_cannot_read_the_summaries_is_an_error` (failpoint) | one case |
| Each node answers for itself, the same on every node that stores the streams, only to a token that reads the prefix; a node that is down is a gap, not a zero; a gateway does not pass the request on | `props_list::every_node_says_what_a_prefix_stores_on_it_and_only_to_who_reads_it`, `props_gateway` | one case each |
| Two periods that meet count every record of a ledger once between them, in any order of reading; the newest sample of what is stored is the period's, and of two at one instant the one more nodes answered (the whole usage compared under a reordering; failed first on the audit of 2026-11-27's two samples of one millisecond); a record of format 1 counts its bytes as its wire bytes | `usage::props` in `crates/gateway` (up to 40 records, any cut, samples of 1 to 3 nodes of 3, records of both formats) | 256 cases |
| The same session appended whole, or as the client's encoded events, is the same logical bytes in its tenant's usage, and its own wire bytes (failed first: the encoded one was counted as its requests' bodies) | `model` in `private:crates/tenancy/tests/gateway_model.rs` (ten turns of a growing context) | one run |
| A tenant's usage is what the door acknowledged and sent: once for a tenant of two tokens, not another tenant's, kept through a gateway's restart, split by period; no request reaches a ledger. An interval whose record was refused is lost and the next is recorded | `model_ledger` in `private:crates/tenancy` (one node; the meter stepped by hand) | one run each |
| A token lists a prefix exactly when it reads every name under it | `node::props_tokens` (the request is in the table of every request's need) | as that test |
| On five nodes: every node gives the whole list, with two down; three down is an error; a deleted stream and one past its age limit are not named | `props_list` in `tests/cluster.rs` | one run each |

The ledger has no protocol model either: its one protocol step is an append under the batch identity rule, which `private:crates/models/src/mesh_a.rs` covers (`MC_dedup`); the rule added here is the absence of a step (a failed record is never re-sent as another), which the door's model test checks.

No protocol model, and why: a list is a read of each node's own state, merged by a pure function
of the answers. It promises no snapshot (a stream created or deleted while a caller pages
may or may not be named), so there is no invariant over interleavings of lists with writes
beyond "a stream that holds something throughout is named", which each node's answer gives
by itself: the streams in RAM are looked at before the summaries, a stream leaves RAM only
after its summary is written, and one that wakes keeps its summary (`model_list`'s evictions
between every step).

<!-- agents -->
## Context extents: `Extents` (`private:crates/models/src/client.rs`) and the codec's tests

Opt-in in the SDK (`Producer::set_extents`, `Consumer::set_extents`; docs/ARCHITECTURE.md,
"Context extents"): an event is stored as a zstd frame with its writer log's previous event as
its prefix. The broker is unchanged.

### The producer after a failed append: `Extents`

**Models.** One writer log. The producer encodes each event against its arena (`Send`: the
event's arena starts at `base[i]`, a new one every `ResetEvery` events), keeps `InFlight`
batches waiting for their acks, and each batch is stored, acknowledged, or fails as the
producer is told (`Fail`: the batch may still be stored later, by repair, or never). `Report`
is `flush` or `sync` returning the error: everything sent since the last `sync` that returned
Ok is then unknown to the caller. `SyncOk` is a `sync` that returns Ok. A reader rebuilds
event `i` from the events `base[i] .. i`, and the broker serves nothing of a writer log past a
missing batch (`Store::read_cursor`).

**Properties.** `AckedIsReadable`: every event a `sync` that returned Ok covers can be
rebuilt. `ArenaIsBounded`: an event's arena starts fewer than `ResetEvery` events back (how
far a reader that starts in the middle goes back, and what a trim can orphan).

**Configs** (5 events, a reset every 2, 2 in flight):

| Config | The producer after a failure | Result |
|---|---|---|
| `MC_extents` | stops: sends nothing more, the caller opens a new producer (the design, `Producer::failed`) | holds, 16,407 states |
| `MC_extents_continue` | goes on as if nothing happened | fails `AckedIsReadable`: the next event names the failed batch's bytes |
| `MC_extents_reset` | goes on in the same log from a new arena (ARCH-NEXT's "a keyframe with a full literal") | fails: the new arena is past a missing batch, which the broker does not serve |
| `MC_extents_reset_served_past_holes` | the same, on a broker that served what it holds | holds, 66,173 states: the reset would do on such a broker; on this one the producer must stop |

The rule was chosen from the broker's read rule and then modelled, before the SDK's failure
handling was written; the model confirms it and shows what each alternative loses.
Not modelled here: repair and the mesh (`Replication` has them; this model takes "stored"
as a step), and the reader's handling of a trim, which is data and is checked at the code
(below).

### The codec and the decoder: `props` and `proofs` in `clients/codec` (`icecore-codec`, re-exported as `icecore_wire::extents`)

Format version 2: one zstd frame (level 3) with the writer log's previous event as its prefix,
behind a version byte and the distance back to the chain's root. It replaced the arena recipes
of version 1 (its crate deleted with its props, proof and Kani job): a version-1 event
is refused by its number.

- Any session (it grows, changes near the top, drops old messages, interleaves two
  conversations, repeats, sends something unrelated, parks) with any limits round-trips byte for
  byte, each event's distance back is under `reset_events`, a chain goes on only while it
  holds under `arena_bytes`, and `check` takes each event at its sequence with its length.
- Any bytes handed to a decoder in the middle of a real chain, or to a new one, are decoded or
  refused, and where they are decoded `frame` takes them with the decoded length.
- An event with any one byte changed is refused, or is the same event; cut anywhere, it is
  refused.
- `check` takes what an encoder makes and, of damaged (changed, cut, grown) or any bytes,
  everything a decoder of the log takes; a root before the log is refused.
- A varint round-trips; one cut short or over 64 bits is refused.
- Examples: what libzstd decodes and the format does not take is refused (a frame without its
  checksum or its length, a skippable frame before or after, two frames), and so is a
  version-1 event, by its version; the conversation that grows is stored about once; a chain
  is cut at `arena_bytes`; a sequence that goes back starts a new chain.
- Kani (`proofs::check_is_total_and_takes_only_a_whole_event`): `check` over every byte
  pattern of up to 16 bytes and any sequence never panics, ends, and takes only an event of
  this version of at least its smallest form (15 bytes), at most `MAX_EVENT_BYTES` long. The
  frame's decompression is libzstd's (C): no proof reaches it; the props and the fuzz targets
  do.

### The reader from anywhere: `extents::model`

Two writer logs of sessions, stored as chunks of 3 to 40 bytes or whole, read through
`Readers` (the code `Consumer::take` calls) by a loop that does what `take` does: batches of 1
to 8 events, a log read again from where the reader says. Each log is trimmed at any point, the
reader starts at any position of each, holds everything or nothing between logs (a budget of 0:
every switch between the logs drops an arena), and stops after any number of rounds, after
which another reader starts from the position the first would commit. The reference is the
rule: a reader yields exactly the events that start at or after its position and whose arena
starts at or after the trim, each once, whole, in order; the two readers together yield the
same. 192 cases on a PR. A second property removes any events from what is served (the broker
does not, in this mode): the reader still yields only events that were sent, in order, and
comes to an end.

**Two rules the model holds in place** (each was reasoned out before the code, and removing
either makes the model fail; see the pull request for the runs). A log on its way back to
where it stood keeps its arena until it is there, whatever the budget: with a small budget two
logs read in turn would each drop the other's arena, and neither would get back. And a reader
goes back only for an arena it does not hold: where events are missing between two it was
served, going back cannot bring them, so it passes over to the next reset.

### One event rebuilt by a node: `ExtentsRead` (`private:crates/models/src/extents.rs`)

**Models.** One writer log of an extents stream on one node: the writer appends (a new arena
every `ResetEvery` events), batches reach the node in any order (`Arrive`), retention trims
any prefix at any time (`Trim`: the store does not know recipes). A read of event `i`
(`Node::read_event`) is `Start` (the event itself, which says where its arena starts), one
`Read` per event of the arena, and `Answer`: the event, *gone* or *missing here*.

**Properties.** `NothingButTheEvent`: what is served was put together from every event of its
arena. `NothingExpired`: as it answers, the arena's start has not been trimmed. `GoneOnlyIfTrimmed`:
gone is said only of what retention took, so it is for good. `OrphansAreBounded`: the events
a trim leaves on disk that nobody can rebuild are fewer than one arena's.

**Configs** (5 events, a reset every 2):

| Config | Rule turned off | Result |
|---|---|---|
| `MC_read` | none | holds, 6,609 states |
| `MC_read_not_whole` | `Whole`: the read answers with what it put together | fails `NothingButTheEvent` (a node that lacks an event of the arena) |
| `MC_read_no_recheck` | `Recheck`: the trim is not asked again at the answer | fails `NothingExpired` (a trim between the reads and the answer) |
| `MC_read_no_resets` | `Resets`: the writer never starts a new arena | fails `OrphansAreBounded`: the bound is the writer's doing, which is why a recipe-aware class (not built) would check it |

Written before `Node::read_event`. The first version had no partial holdings and one answer
for gone and missing; there `Whole` was implied by `Recheck` (its config did not fail). A node
that holds part of a log (`Arrive`) is what `Whole` is for, and with it one answer cannot keep
`GoneOnlyIfTrimmed` (reasoned, not a checker run), which is where the third answer comes from: the
SDK asks the next node on *missing* and stops on *gone*. In the code, the hash of the rebuilt event stands behind `Whole` as well: a rebuild
from the wrong events is refused, not served.

**At the code.** `extents::model`'s `a_node_rebuilds_an_event_exactly_when_it_holds_its_whole_arena`
(any session, chunk size, trim and missing events: the event exactly when every stored event
from its arena's start to its last chunk is held, nothing otherwise, never an error for what
is only absent); the cluster tests in `crates/cluster/tests/sdk_model.rs` (every fourth event of
the cluster property alone; a stream whose class keeps 150 KB, with each node down in turn;
the refusals).

### Fuzzing: `fuzz`, `private:crates/cluster/fuzz`

Three libFuzzer targets of the trace codec and its reader (cargo-fuzz, a nightly toolchain; `fuzz` in
`ci.yml` and `nightly.yml`, below): `decode` (any bytes into a decoder in the middle of a real
chain: no panic, no memory the bytes only claim, and what it decodes `frame` takes), `reader` (any events with any sequence numbers
into `Readers`: no panic, it goes back and never forward), `round_trip` (any events with any
limits come back). 900,000 runs in total found nothing when they were added. A fourth,
`pack`, is the session pack's decoder (`packs::decode`, bytes from an object store): the
bytes as they are, behind a valid header and checksum, and as what a well-formed zstd frame
holds; no panic, no memory past the reader's cap. It was added after a review, compiled
(`cargo check`) and not run where it was written (no cargo-fuzz there, and too little disk
for a sanitizer build of `icecore-mesh`): CI's `fuzz` job is its first run.

The archive's decoders are two targets by edition: `archive` (a chunk of a writer log,
`icecore_node::archive::decode_chunk`) is the Community's, in `fuzz`; `archive_control` (a
part of the control plane's state, `icecore_cluster::archive::decode_control`) is the
Enterprise edition's, in `private:crates/cluster/fuzz`, which the Community snapshot does not hold.

What the network sends a node has four targets in `fuzz`, with structure-aware inputs
(`arbitrary`): what a target makes is well formed first, so the damage it is given reaches
past the length and the checksum. `frame` (`rpc::read_frame_max`): frames as the writer sends
them, any of them stating a length that is not its own (up to 2^32), then any bytes, a read at
a time of any size, to a reader whose largest frame is up to 2^16 bytes or past
`MAX_FRAME_BYTES`; the well-formed frames come back in order and the first that is not is
refused, then anything reads as frames or fails, and after every read the reader holds no more
than a frame it may take and a read's room (no memory a refused length only claims). `batch` (`decode_append`, `decode_replicate`,
`Batch::parse`): a batch of each format (`PCB1`, `PCB2`, `PCZ2`, `PCZ3`) or the fuzzer's bytes, bytes
flipped and cut short and, at its choice, sealed again with a CRC that matches; what parses is
read by every reader of a batch (`try_events`, `visit_events`, `keyed`, `keys`, `without`)
without a panic, and with any events dropped parses to the same identity. `wire_round_trip`:
any events of any log in each format, in an append or a replicate frame through the frame
reader, parse to the same log and events, and dropped ones to the events kept. `control`: any
bytes as `Control`, `ControlResp`, `Hello`, `Subscribe` and a many-stream feed's `SubscribeMany` and
`FeedChanged` JSON decode or are refused, and what
decodes encodes to JSON that decodes to the same value. JSON is not structure the fuzzer finds
by itself (a review counted 8 of 4,729 inputs that decoded after two minutes), so it starts from
`fuzz/seeds/control`, a body of each variant, every one of which decodes: after a minute 305 of
the 2,792 inputs it kept decode, of every type. Not checked: what a node does with a decoded
request (the node's own tests). 10.7 million runs (two and a half minutes
a target) found nothing when they were added. Each was shown to bite on a bug planted for it: a
frame reader taking an 8-byte frame (`frame`, once its frames could state a false length: with
only the tail free to, a minute did not find it), a `PCZ2` batch whose columns sum past its
block (`batch`), `without` dropping the events it should keep (`wire_round_trip`), and a frame
reader that takes lengths past `MAX_FRAME_BYTES` (`frame`: it held 167 MB). On a pull request a
runner's budget (three minutes for the two runners of `fuzz`, one for `archive_control`) is
split between its targets; nightly gives each ten. A target's `seeds/<target>` directory, where
there is one, is read beside its corpus in both.

### On a cluster: `model` in `crates/cluster/tests/sdk_model.rs`

Three nodes, one down or not: a session with any steps and limits, sent with several batches
in flight; a reader at the end before the session goes on, one from the beginning, one that
commits after any number of batches and another that resumes there, each against the
requests sent; and by example what the stream holds (a fifteenth of the bytes sent), a
dedup id, a `put` and an event over the bound refused, the producer after a failed append,
and a reader of the mode on a stream that is not of it.

### Retention on an extents class: `ExtentsTrim` (`private:crates/models/src/extents.rs`)

`node::extents::trim_arenas`, `Node::class_refuses` and `Node::orphan`, written before the code. One
writer log on two nodes; each event names the first event of its arena; each node's expired
events are a prefix of the log, and the two prefixes differ by at most `Skew` (their clocks,
and when each last ran a pass), but for a node whose copies repair stamped again (`Repair`:
a copy's age is when it landed, so a node that was away holds the log younger by any
amount); a producer resets or extends its arena through either node; either node trims.

| Invariant | Says |
|---|---|
| `NoOrphan` | Every event a node holds has its arena's first event there too |
| `OnlyExpired` | What a node trimmed had expired there |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_trim` (6 events, `Skew` 1, `Slack` 2, repair that stamps again) | none | holds (18,856 states) |
| `MC_trim_inside` | `WholeArenas`: the trim cuts where the age limit falls | `NoOrphan` fails |
| `MC_trim_idle` | `CloseIdle`: no log is closed | `NoOrphan` fails: a producer comes back to an arena that expired and was trimmed |
| `MC_trim_no_slack` | `Slack` 0: a log is closed only once its newest event has expired on the node asked | `NoOrphan` fails on the other node, which is a pass ahead |
| `MC_trim_restamp` | `HoldArena`: a node takes an event whose arena start it has trimmed (repair stamps again, the other rules on) | `NoOrphan` fails: the node that was away takes an append to an arena its peer trimmed |

The first three failing configs run without the repair action, as they were found. The
fifth is a review's finding in the merged code: the idle rule is a clock, and repair resets
it on one node. `HoldArena` is a fact instead: a node does not take an event whose arena
start it has trimmed, whoever hands it over, and is then no copy of it, so the append is not
acknowledged at two copies. Tests on three nodes, with a retention pass at a time of the
test's choosing on two of them: `props_extents_class::an_event_whose_arena_a_node_has_trimmed_is_not_taken_there_nor_acknowledged`
(replication and repair) and `..::an_append_to_an_arena_the_node_has_trimmed_is_refused_where_it_lands`.
Not verified: a model test of `orphan` against a reference over random steps; the two
tests are examples of the model's counterexample and of the rule at each of its three
places. Not covered by the rule: an append acknowledged at one copy (`copies` 1) by the
node that was away.

The third config is the one the design did not have at first: I had the trim rule, and the
model with a producer that may come back at any time showed it was not enough. The fourth
set the margin's size.

At the code: `node::extents::model_arenas` takes the model's steps on a real store (appends that
reset or extend, trims at any age, absorbed segments, evictions, restarts) and compares what
the node holds with the reference after every step. With the cut moved to where the limit
falls, it fails. The idle rule runs on three nodes in `props_extents_class`.

**Found while merging the stage before.** The HTTP door sent an event again by a new writer
after any failed append, an unknown outcome included: an event stored on one node and never
acknowledged would have been stored a second time, as a second event of the session. It sends
again only after a refusal now. Test:
`model::an_append_whose_outcome_is_unknown_is_not_stored_again_by_a_new_writer` in
`private:crates/tenancy/tests/gateway_model.rs` (failed first: the door took two deadlines over it).

**Found by the formal-coverage gate.** The idle rule's branch for a log with none of its
batches in RAM (a session idle for longer than its segment stayed active, which is the case the
rule is for) was run by no test, and was wrong: it asked whether the log was in the cursor
`Store::cursor_at` gives for the limit, and that cursor holds every log of the stream, an
expired one at its end. No such log was ever closed. It now compares the log's position in
that cursor with its end. Test:
`props_extents_class::a_writer_log_whose_batches_left_ram_is_closed_when_idle_and_taken_when_not`
(failed first: the append after the margin was taken).

Not modelled: the margin against real clocks (the model's `Skew` is a count of events; the
code's is two passes and ten seconds, an assumption about the nodes' clocks stated in
`docs/ARCHITECTURE.md`); the node cap, which still cuts anywhere; a stream of several
writers (the trim stops at the first batch that stays, across logs).

<!-- /agents -->

## Consumers and positions: `Positions` (`private:crates/models/src/consumers.rs`)

**Models.** A reader committing positions 1, 2, ... through any node (`commit_position`: a
keyed batch in that node's `__positions` writer log), replication and repair bringing each
commit to every node in any order, each node serving per key the newest value it holds
(`apply_compacted`); and a consumer reading one writer log by cursor, failing over between nodes
that hold different parts of it (`Store::read_cursor` stops at the first batch the node lacks;
`Consumer::take` advances past each batch).

**Abstracts away.** Payloads, several groups and streams (keys are independent), several
writer logs in one stream (`read_cursor` handles each log on its own), retention, max_bytes
(a poll returns any number of batches).

**Properties.** `ServesNewestHeld` (a node serves the newest commit it holds), `NoRegression`
(a node's served position never goes back; temporal), `NoLossNoRepeat` (a consumer failing over
reads each sequence once, in order, none skipped).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_positions` | 3 nodes, 3 commits | 33,900 |
| `MC_cursor` | 3 nodes, sequences 0..4 | 144,495 |
| `Nightly_positions` | 3 nodes, 4 commits and sequences 0..1 together | 15,173,327 |
| `MC_positions_lsn` (expect) | newest by LSN: `ServesNewestHeld` fails | |

**Found and fixed.** A compacted stream kept, per key, the value logged last on the node. Each
node logs commits in its own order, so a node that got commit 2 by replication and commit 1 by
repair served commit 1: a reader failing over there re-read what it had committed past
(`MC_positions_lsn`, 3 steps), and producers' compacted state could differ by node. The newest
value is now the last in read order, (event time, writer, epoch, seq), the order every node
with the same content agrees on; a position commit carries the commit time, increasing on each
node. Snapshots are format 2 (`PCS2`, with each key's read order); format 1 (`PCS1`, written only
before this change) is refused naming its format (`node::props_snapshot`). Test: `a_node_that_gets_two_commits_newest_first_serves_the_newest`
(failed first: it served `(a, 5)` while holding `(a, 9)`).
Known ceiling: two commits through two nodes closer together than the nodes' clock skew may
keep the earlier one (an order from the reader would remove it).

### Where a group resumes: `Resume` (same file; modelled before it is built)

**Models.** One group's commits of one log's position (`Client::commit`, `commit_position`)
and one explicit rewind to the start, each a request any node may process on time, late, or
a second time at another node (a retry), each node stamping it by its own clock (which may run
ahead: skew); replication and repair bringing each record to any node; an ack once a record is
on 2 of 3 nodes; the reader restarting (what it had in flight lands later, unacknowledged) and
resuming from what the nodes it reads hold (`Start::Committed`). Which commit is newest is the
switch `Rule`: today's node time; A, `max_merge`, the max by (generation, position), a rewind
raising the generation, no clock; B, `reader_time`, a per-group counter the reader sends.

**Properties.** `NoRewind` (a reopen never resumes below a position acknowledged since the
group's last rewind) and `RewindKept` (once a rewind is acknowledged, a reopen never resumes
above what the group committed since: a stale commit does not undo it).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_max_merge` | 3 nodes, 3 requests (positions 1..2, a rewind), 2 reopens, a retry each | 3,275,345 |
| `MC_resume_reader_time` | the same, the reader's counter durable across its restarts | 3,242,321 |
| `MC_resume_node_time` (expect) | today's rule, the quorum read the SDKs make: `NoRewind` | |
| `MC_resume_max_merge_no_generation` (expect) | A, a rewind no generation: `RewindKept` | |
| `MC_resume_max_merge_one_node` (expect) | A, a reopen reading one node: `NoRewind` | |
| `MC_resume_reader_time_unrecovered` (expect) | B, the counter from 0 at a restart: `NoRewind` | |
| `MC_resume_reader_time_from_read` (expect) | B, the counter from the commit resumed from: `RewindKept` | |

**Counterexamples.** Node time (Jepsen's cursor workload, kill only: a group resumed at 15
after 18 was acked): commit 1 is delayed (or retried), commit 2 lands on node A and is acked;
the late commit 1 lands on A after it, stamped later, and wins; a reopen resumes at 1. One
node: commit 1 acked on A and B, a reopen reading C (behind) resumes at 0; every rule needs
the reopen to read 2 of 3 nodes and keep the newest by the rule, as `Client::end` does. B from
the read: commits 1 and 2 (counters 1, 2) land unacked on A and B, the reader restarts and
reads A and C (counter 1), and its rewind takes counter 2 again: the stale commit 2 ties with
it and wins by writer.

**The code.** The reopen reads 2 of 3 (`quorum_read`): the Rust SDK's `Client::position`
asks as many of the nodes the client was given as meet every two copies (`n - min(n, 2) + 1`,
as `Client::end`: `n - 1` of `n`, what meeting two copies takes, not a majority) and keeps the
newest by `newest_position`; the Go SDK's `Client.position` alike. A node answers
`Control::Position` with its record's order (`ControlResp::Cursor`'s `order`,
`apply_compacted`'s (time, writer, epoch, seq); peer protocol 8). An order says only that its
node is of 8, not that its record is newer than one a node of 7 answers without it (a node
just restarted into 8 is the one behind): with any answer of 7 among those that hold a
position, a reopen takes the first asked's (the stream's preferred node's, as before); by
order only when every one says it. The guarantee holds when a commit is acknowledged on two
nodes (the node's own records go to `1 + targets(POSITIONS)` nodes: `target_copies` 2 or more
in two failure domains; else on the committing node alone, and the read can miss it, as one
node's could), and when `n - 1` nodes answer: with fewer up the reopen reads on from those
that answer, the newest of them, no worse than one node's read (the Rust SDK warns; the Go
SDK logs nothing), rather than fail every reopen. The gateway's frames
door answers a tenant's `Position` by the same read (it is one node to its tenants, as for
`Latest`); its HTTP door reopens through the SDK. Tests: `props_latest::a_reopen_keeps_*`
(against a reference), `props_latest::a_group_reopens_at_a_commit_its_preferred_node_missed`,
the Go SDK's `TestAGroupReopensAtACommitItsPreferredNodeMissed`, `node::props_metrics::
a_position_is_answered_with_the_order_its_node_keeps_it_by`, the wire's
`a_position_says_its_order_*`, `props_latest::a_reopen_takes_the_preferred_node_s_answer_*`
(a node of 8 behind, the others of 7), `props_latest::a_reopen_reads_on_*` (5 nodes, 2 down),
and `features/cursor.feature`'s reopen through a node that missed the commit.

What `MC_resume_node_time` shows: with the node-time rule the quorum read removes the one-node
failure (a node behind answering alone) but not `NoRewind`: a late or retried commit stamped
after an acknowledged one is the newest everywhere, on every node read. The code keeps rule A
(`max_merge`) since peer protocol 9.

**Rule A in the code.** A `__positions` record of format 1 (`POSITION_FORMAT`,
`encode_position`) says its generation; one of format 0 (a node or a client before it) reads as
generation 0, and another format is refused (`decode_position`). A node keeps the join of a
key's records (`apply_compacted`, `join_positions` in `crates/wire/src/cursor.rs`, Go's
`joinPositions`): the higher generation's whole; of one generation, per writer log the further
of where each record reads it from (the SDK's `position`: its entry; one it does not name is
read for good below a later epoch's fold mark, else at its start), in its normal form (`normal`:
no log below its writer's floor, no `FOLDED` below the mark, none at its start above it). That is
`ResumeEpochs`' `ImplicitBelow` (`MC_resume_epochs_implicit` and, with both lower epochs folded,
`MC_resume_epochs_implicit_both_folded`: the SDK's own record, read through `position`), the same join as `FoldedEntries` with a folded epoch below the mark read as
`FOLDED` without its entry, as long as the mark stands above it, which the SDK's fold keeps; so
the fold is unchanged. What the model takes as given, the code's tests carry: a fold names every
epoch below its mark it has not read to its end, at its start too (the SDK's
`a_fold_reads_on_from_where_the_cursor_stood_*`: a fold changes where a log is read only to
`FOLDED`, and only for one at its end on every node; `a_fold_names_an_older_epoch_*`), and a
stored normal form joins as the raw records would (the lattice laws, a join's result joined
again). The join is a pointwise max, so every node keeps the same in
whatever order replication and repair bring the records, and the SDKs' reopen joins its nodes'
answers of the highest generation (`newest_position`, Go's `newestPosition`). `Control::Commit`
carries the reader's generation and `ControlResp::Cursor` answers a `Position` with its record's.
A rewind (`Client::rewind`, Go's `Client.Rewind`, the HTTP door's `?rewind=true`) commits the
group's generation plus one, as the model's `Rewind`; a client learns the generation from its
reopen, or from a read before its first commit, so a plain commit after another client's rewind
is ignored until it reopens (`RewindKept`). Tests: `cursor::props::the_join_is_commutative_*`
(arbitrary records, `FOLDED` among them) and `one_reader_s_commits_join_to_its_newest_in_any_order`
(a reader's commits under the SDK's fold, NameUnread among them, joined in any order and any
subset with the newest: NoRewind, NoSkip, NoResurrect); `node::model_positions::a_node_keeps_the_join_*`
(any arrival order, against the join; fails with the node-time rule) and
`a_position_of_either_format_*`; the Rust SDK's `props_latest::a_reopen_keeps_the_join_*`,
`a_reopen_joins_the_answers_of_nodes_before_rule_a_*` and `props::a_rewind_is_the_next_generation_*`;
the Go SDK's `TestARewindIsTheNextGenerationAndALateCommitDoesNotUndoIt` and
`TestAJoinKeepsAFoldedLogReadAndAnUnreadOneNamed`; the door's
`http::model::a_late_commit_through_the_door_*`; `features/cursor.feature`'s late commit through
another node and rewind with a reader from before it, each across a node restarted (both fail
against nodes of 8).

**Not verified / ceilings.** A rewind whose call failed may take effect later, as any failed
write (no reopen while one is in flight). More than one group or rewind; more than one log
is `ResumeLogs`, below. A log `forget` dropped (retention took all of it) can come back from an older record of
the generation: its bytes are gone, so it costs a slot of the cursor, not a read. A client
given fewer of the cluster's nodes than it has reads a majority of those it was given (a
commit's two copies may both be on nodes it was not given). At the upgrade, a group taken back
under the node-time rule by an older commit rises again to the furthest record of format 0 a
node holds (the release note).

### A position over several logs: `ResumeLogs` (same file)

**Models.** Rule A once a group's position is a map of logs, within one generation: a cursor
over two epochs of one writer (the older read to its end at 2, the newer to 1), each commit
the whole cursor, the older epoch folded once read to its end (the cursor's fold); records
processed and replicated in any order, late and again; an ack on 2 of 3 nodes; two reopens
from 2 of 3 nodes, what was in flight landing later. The switch `Join` is how a reopen (and
the compaction of `__positions`, the same join) combines records: `LogFloor`, per log
`(writer, epoch)` the max seq and per writer a floor epoch, the logs below it dropped;
`WriterMax`, per writer the max `(epoch, seq)`; `LogRemove`, per log the max seq, a fold
removing the log; `Sum`, the one record of the highest sum of seqs (a scalar progress).

**Properties.** `NoRewind` (per log, a reopen never resumes below what an acknowledged commit
said), `NoResurrect` (a log an acknowledged commit folded is never read again) and `NoSkip`
(a log is taken as read to its end only once the reader folded it).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_logs` | `LogFloor`: 3 nodes, 4 commits, 2 reopens | 3,650,642 |
| `MC_resume_logs_writer_max` (expect) | `WriterMax`: `NoSkip` | |
| `MC_resume_logs_removed` (expect) | `LogRemove`: `NoResurrect` | |
| `MC_resume_logs_sum` (expect) | `Sum`: `NoResurrect` | |
| `MC_resume_logs_sum_no_fold` (expect) | `Sum`, no fold: `NoRewind` | |

**Counterexamples.** Writer max: a commit naming the newer epoch (`{old: 1, new: 1}`) stands
for the whole writer, so a reopen takes the older epoch as read and skips its rest. Removed: a
fold's record and an older one still naming the older epoch at 1 meet in a reopen, and the
union reads it again. Sum: two reader incarnations read the logs in different orders; a late
commit of the first, ahead on the older log and of an equal or higher sum, lands after the
second's acknowledged commit, ahead on the newer log, and wins; a reopen resumes the newer log
below its acknowledged seq. It
fails whichever way ties break (to the record sent first, as today's tie-break by the node's
time picks a late one, or to the last): a scalar orders one reader's path, not two.

**Three epochs: `ResumeEpochs`** (same file). The SDK's fold (`fold`, CursorBound's NameUnread)
folds an epoch read to its end while a lower one is still read, so a cursor can be
`{(w, e0, 1), (w, e1, FOLDED)}`. Three epochs of one writer (e0 and e1 end at 2 and may fold,
e2 read to 1), read in any order, each folded at its end whether or not a lower one is; records
late and again; reopens from 2 of 3 nodes. The switch `Mark` is how a commit writes the writer
into its record: `FoldedEntries`, a floor at the lowest epoch not folded, and every folded epoch
at or above it kept as an entry at FOLDED, which wins the per-log max (the join: per log the max,
per writer the max floor, the logs below it dropped); `Removed`, the same floor with a folded
epoch above it removed; `AboveFolds`, the floor above the highest folded epoch, an unfinished
lower one dropped with it; `ImplicitBelow`, the SDK's record as `fold` writes it (every epoch not
folded named, the highest folded one named at FOLDED as the mark, the folded ones below it
removed) joined by reading each record through `position()` (an epoch not named below the
record's mark reads FOLDED) and taking per log the max (`join_positions`): `FoldedEntries` with
its entries implicit, the same states at `E_END` (e0 and e1 end at 2: folding both takes six
commits, past the four, so no record there drops a folded epoch below its mark, and the implicit
read is never asked: the diff's mutants of `ResumeEpochs::resumed` found it, its read turned off
missed). At `E_END_SHORT` (every epoch ends at 1) both fold within the four commits, the mark at
e1 with e0 dropped below it, and e0 still named at its start below e1's fold (NameUnread);
`BelowUnread`, that record read without `position()`'s rule (an epoch not named reads at its
start), fails there: the read is needed.

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_resume_epochs` | `FoldedEntries`: 3 nodes, 4 commits, 1 reopen | 8,104,119 |
| `Nightly_resume_epochs` | the same, 2 reopens | 32,172,140 |
| `MC_resume_epochs_implicit` | `ImplicitBelow`, 1 reopen | 8,104,119 |
| `Nightly_resume_epochs_implicit` | the same, 2 reopens | 32,172,140 |
| `MC_resume_epochs_implicit_both_folded` | `ImplicitBelow`, `E_END_SHORT`, 1 reopen | 6,163,191 |
| `MC_resume_epochs_below_unread` (expect) | `BelowUnread`, `E_END_SHORT`: `NoResurrect` (e0 folded, dropped below e1's mark, read again) | |
| `MC_resume_epochs_removed` (expect) | `Removed`: `NoResurrect` (a record from before e1's fold, naming it at 1, meets the fold's in a reopen) | |
| `MC_resume_epochs_at_mark` (expect) | `AboveFolds`: `NoSkip` (e1 folded while e0 is at 1: e0 taken as read) | |

**Not verified / ceilings.** Two writers and a `forget` of a log retention removed (the floor
covers a forget as it covers a fold; an entry brought back for bytes already gone costs a slot,
not a read); the floor's growth with dead writer names (dropped once retention removed every
log of the writer: not modelled).

## Live subscriptions: `LiveFeed` (`private:crates/models/src/livefeed.rs`)

**Models.** A live feed's member on one node (`many_feed`, a feed of several streams; the feed
of one stream by the node's log, `push_loop`'s, is gone with `PEER_PROTOCOL` 6), for one writer
log whose batches become durable there in any order: `Store::live_start` (the start position,
and the end of the log's run below it), the answer that confirms the start before anything of
the member is sent, `feed_read` reading the durable order from the start, `in_log_order` holding
a batch until its predecessor came, and the reader joining the log at the first batch it sees
(the model's client side, which holds batches out of order: the client that did so, `client::
Subscription`, went with the log feed; `Many` takes each log as the node sends it, in order).

**Abstracts away.** Several logs and streams (each log is handled on its own), retention during
a feed, `max_bytes` paging of `tail`, the wake-up (`Notify`) between appends and the feed (the
feed re-reads from its position on every wake-up, so a late wake-up only delays it).

**Properties.** `InOrder` (the client delivers consecutive sequences) and `NothingStuck` (once
every batch arrived and the feed caught up, nothing is held on either side and every batch made
durable after the member's add was answered was delivered: the start point is confirmed).

| Config | Bounds | Distinct states |
|---|---|---|
| `MC_livefeed` | 5 batches, any durable order, subscribe at any point | 10,461 |
| `Nightly_livefeed` | 7 batches | 906,177 |
| `MC_livefeed_skip` (expect) | the feed before the fix: `NothingStuck` fails | |

**Found and fixed.** The feed skipped batches made durable before it started, including ones
behind a gap in their log. When the gap filled, it pushed the gap's batch, skipped the next
(durable before the start), and pushed the one after; the client, which takes a log in
sequence from the first batch it sees, held that one and every later batch of the log for good.
A node makes a log durable out of order whenever a producer has several batches in flight
(the SDK keeps up to 128) or repair fills a hole. Now a batch durable before the start that follows the
gap is pushed in sequence. Test: `a_live_feed_that_joins_behind_a_gap_delivers_everything_after_it`
(failed first: the feed stalled after batch 2).

## The gateway: `frames::props`, `props_gateway`

| Property | Check | Bound |
|---|---|---|
| A hello is a tenant exactly when it carries that tenant's token: not the nodes' token, not a hello that claims to be a node, not bytes that are no hello | `frames::props` (1 to 3 tokens over a two-letter alphabet, any string tried) | 256 cases |
| A config that would not confine a tenant does not open a gateway | `frames::props` (each way, by example) | one case each |
| A stream's first node is one of the nodes and the same for every gateway | `frames::props` | 256 cases |
| Through a gateway: an append is acknowledged on two nodes and read from each; a retry through another gateway is stored once; every request outside the tenant's prefix, about no stream, or of a node is refused before a node sees it, and so is an owner's (`Promise`, `Own`: `frames::props`, a gateway with no node up); a tenant over its rate waits, then is told to retry, and stores nothing meanwhile; with a node down the next is asked, with none up the tenant is told | `props_gateway` in `private:crates/tenancy/tests/gateway_frames.rs` (3 nodes over TCP, real gateway) | one run each |

| A key's answer is served for `KEY_TTL` from when it was asked for and no longer; of two answers the one asked for later is served, whichever arrived first; the cache holds its bound, letting go of the key asked about longest ago | `frames::props` (6 keys, 0 to 40 answers, a bound of 1 to 4) | 256 cases |
| A node tells what a key opens to the cluster's token and to a peer, to no scoped token and no key, the key presented as its token (`Control::Scope`) or by its tenant, id and digest (`Control::ScopeOf`, a share link's), by one rule; nothing for a revoked key or a wrong secret; on a copy not confirmed within the lease, that it cannot say, which is an error and not "no such key" (`Plane::said`; `tenants::model_lease` has the three answers by example); "no such key" only from a copy confirmed after the question came, which the node confirms first: a copy confirmed before the key was issued tells the key as good once confirmed, and a node with no log to confirm it with cannot say (`KeyLease`, CheckNo) | `node::props_tokens` (one node with its own log for the no; the test fails on the code before CheckNo) | by example |
| A node's no ends the gateway's question (it is said only from a copy confirmed after the question came): with two nodes that never answer, a bad key is answered in one node's time, not three; a node that knows no leader says at once that it cannot say, and one that does waits `SAY_NO_MS` (500 ms) at most to confirm | `frames::props`, `node::props_tokens` (each fails on the code before: 2.0 s, 5.0 s) | by example |
| One question is in flight for a key however many requests come with it, and 256 (`ASKS`) over all keys; an answer is held from the time its question was put | `frames::props` (50 requests of one key; 2,048 keys, 8 a gate) | by example |
| A tenant's limiter is kept while the rate the nodes report stays, and made again when it changes; another tenant's is its own | `frames::props` | by example |
| Through the frames door a key opens its tenant's prefix as issued, at its class's rate as that changes; revoked, it is refused at a new connection, at an open one's next request, and its running feed ends; with no node to ask it is told so (an append `Unknown`); a config's token goes on | `props_gateway` in `private:crates/tenancy/tests/gateway_frames.rs` (3 nodes with the control plane, a relay that ends) | one run |
| At the HTTP door the same, with 403 outside the prefix, 401 once revoked (a kept connection and a running tail too), 429 over the rate, 503 with no node to ask, and the key's tenant metered to its ledger | `http::model` in `crates/gateway` (one node with the control plane) | one run |
| A live read asks whether its tenant reads on (`Http::still`: its key taken, its share link not expired) before every read and wait: a tail, an export, a Durable Streams SSE response and long poll, and every read through `read_as` (an A2A stream). Revoked, it ends at its next read, the event after it sent to none | `http::model`, `durable::model`, `a2a::model` (a key no node takes, an expired link; the last two fail on the code before), and `features/clients.feature` (a tail, an SSE read and an A2A stream end within 30 s of the operator's revocation) | by example |

The gateway's own state is the answers it remembers of keys, and its rule (`KEY_TTL`) is in
`KeyLease` (`GwAsk`, `GwTake`, `GwBounded`, and `NoFalseNo`: a node tells the gateway a
key is bad only when it is). That its client is told the two apart (503, 401) is checked by
`node::props_tokens` and by `features/control.feature` (two of three nodes frozen: 503, and
401 at no time, with the key used before the freeze and with the key issued just before it). Nor does
it model how many questions are in flight: they change no answer (`props` in `private:crates/tenancy`, above). Beyond that, no protocol model, and why: the gateway adds no rule to the protocol and keeps no state. An
append's bytes pass unchanged, so the batch identity rule and its retries are
`Replication`'s as they are (a gateway is one more client that retries the same bytes on
another node); what a tenant may ask is a pure function of its token and the request,
checked in one place, as on a node (`node::props_tokens`). What is new is which requests
are refused, and that is checked by sending each kind.

Not verified: the gateway under Kani (it decodes a hello and a control request with
serde_json, which Kani does not finish, as the mesh's codecs); the feed relay's memory
beyond the connection's meter (`rpc::props`).

<!-- agents -->
## The HTTP door: `http::props`, `model` in `private:crates/tenancy/tests/gateway_model.rs`

| Property | Check | Bound |
|---|---|---|
| A stream's path comes back as that stream and that request; any path is a request of a nameable stream (non-empty, bounded, no NUL, not the nodes' own) or none | `http::props` | 256 cases each |
| A position's token is URL-safe and comes back as the position; any other string is a position of this stream or none | `http::props` (up to 5 writer logs; any string) | 256 cases |
| An event's body comes back from its JSON whatever its bytes, and text travels as text | `http::props` | 256 cases |
| A query's parameters decode, or the request is refused | `http::props` | 256 cases |
| A session sent whole over HTTP reads back whole: in pages of any size, by a tail from the start, by a tail that reconnects with a message's id, and by the SDK; with a node down or not | `model::a_session_sent_whole_over_http_reads_back_whole_however_it_is_read` (1 to 13 requests of 1 to 3,000 new bytes each on three in-process nodes; the reference is the list of what was sent) | 6 cases a run |
| Re-sent context is stored once whichever side encodes; a refusal has its status and stores nothing; lists, deletes, more sessions than open writers | `model` (by example) | one run each |

The codec itself is `extents::props`, `extents::model` and the fuzz targets: the door calls
the SDK's `Producer` and `Consumer`, and adds no encoding of its own.

| An encoded event's door | Check | Bound |
|---|---|---|
| A key comes back as its batch whatever the writer's name (colons too), and any other string is a key of a nameable writer or none | `http::props` | 256 cases |
| `extents::check` takes every event an encoder makes at its sequence, and whatever a decoder of the log takes (an event damaged, cut, grown, or any bytes); each fault it refuses, by itself | `extents::props` (`check_takes_what_...`, `check_refuses_each_claim_...`) | 256 cases; one recipe a fault |
| An encoded session sent with its keys and each request sent again here and through a second gateway reads back whole once, stored as what it adds; the key with other bytes is 409 and stores nothing; bytes that are not an event and a key that is not one are 400; a recipe of a few bytes that rebuilds past `MAX_EVENT` is 413 and stores nothing; an outcome not known is 503, never 409 | `model::an_encoded_event_retried_with_its_key_through_any_gateway_is_stored_once` | 12 requests |
| The same through a gateway killed and restarted, real processes and `curl` | `features/http.feature` | 40 requests |

The protocol is `Door` (`private:crates/models/src/client.rs`): the client names the batch, any gateway builds the
same batch from the request (`SameBytes`: the event time is the request's, the chunks the
SDK's), and a client whose answer was lost sends the same request (`SameKey`). Each rule
off fails `StoredOnce`. Not modelled: two clients of one writer log (an SDK names its own at
random); the batch's lz4 block across gateways of two versions (one `lz4_flex` in the
lockfile: a version that compressed differently would make a retry across an upgrade a
conflict, which the client sees as 409 and sends again in a new log, a second copy).

`extents::check` is a decoder over plain slices with no allocation, in the codec's own crate
(`clients/codec`: no I/O, no tokio; the frame's header and blocks are walked in Rust, which
is what lets Kani finish): `check_is_total_and_takes_only_a_whole_event` covers every byte pattern of up
to 16 bytes at any sequence (CI job `kani`).

The SDKs' writers (`Icecore.writer` in TypeScript and Python) are the `SameKey` side of
`Door`: the same request after no answer, 429, 502 or 503; one that failed goes again
before the next; after a 409, the next epoch from a reset. Their tests run against each
SDK's fake door (faults that store and lose the answer, a key already used) and their bytes
against `clients/fixtures/codec.json`; `features/clients.feature` sends a session through
each SDK's writer twice (two writers of one log, the same events at the same times) and
reads it back once through the real gateway. Not verified: the wheels and an npm package
(not built); `codec.wasm` is built from source in CI (and by `npm pack`), never committed, and run against
the fixture; it is not proved to run as the native code does, and its build is not checked to
be reproducible (a build here was the same bytes from another directory, CI's was not).

No protocol model, and why: the door adds no protocol between nodes. Its writer is an SDK
producer (one append in flight a stream, under a lock), whose failure rule is `Extents`
(a failed append ends the producer: the door drops the writer and the next request makes a
new one). What is new is concurrency inside one process, a map of writers under a mutex with
an eviction that skips a writer in use; its worst case, two producers of one stream, is two
writer logs, which the broker treats as any two writers.

Not verified: that an event appended whole is stored exactly once (it is not promised: see
the limits in `docs/ARCHITECTURE.md`; an encoded one with its key is, above); the door under Kani (hyper and serde_json); the door's
memory under many tails (bounded by count, 1,024, not by bytes).

<!-- /agents -->

<!-- agents -->
## The Parquet export: `Export` (`private:crates/models/src/export.rs`)

M0 of an earlier change, modelled before the code: one log of one stream, three batches (the third a copy of
the first's dedup id within the window, the second keyless), a Delta table of three versions,
remote retention of one tick over a clock of two, one crash. Each rule has a switch and a config
that turns it off, which fails its named invariant (`icecore-models -- pr export`):

| Config | Rule off | Fails |
|---|---|---|
| `MC_export` (`tier: true`), `MC_export_tier_false` | none | holds (~1M states each) |
| `MC_export_reaches_the_end`, `MC_export_parts_reaches_the_end` | none, with a goal | `Reached`: the full design gets a table whose watermark covers every batch, and every event committed (progress: a model where nothing commits holds every invariant) |
| `MC_export_not_durable` | `durable`: reads past the fsynced LSN | `WatermarkDurable` |
| `MC_export_no_window` | `window` | `DedupOnce` |
| `MC_export_no_rebuild` | `rebuild`: a restart indexes nothing | `DedupOnce` |
| `MC_export_rebuild_from_log` | `rebuild` from the node's log (a tolerance: retention cut it) | `DedupOnce` |
| `MC_export_deletes_kept` | `deletes` | `DeletesPropagate` |
| `MC_export_resurrect` | `drop_deleted` | `NoResurrect` |
| `MC_export_never_expires` | `expire` | `Expired` |
| `MC_export_partial_expiry` | `file_level`: a file goes by its oldest row | `NoLoss` |
| `MC_export_txn_apart` | `atomic`: the `txn` a version after its `add`s | `Once` |
| `MC_export_overwrite` | `create`: a commit overwrites a version (an earlier incarnation's in flight) | `DeletesPropagate` |
| `MC_export_tier_skips` | `read_cold` | `TierNoSkip` |
| `MC_export_skip_uncounted` | `count_skipped` | `NoLoss` |
| `MC_export_names_reused` (review of an earlier change) | `unique_names` (a commit's Parquet file named its own, `PutMode::Create`) | `NoLoss` |
| `MC_export_parts` (E2: `ExportParts`) | none | holds |
| `MC_export_parts_uncapped` | `cap` (`max_open_partitions`) | `BoundedPuts` |
| `MC_export_parts_dropped` | `overflow` to `_other` | `NoLoss` |
| `MC_export_parts_unreserved` | `reserve` (`key_value`: a value is never `_other`) | `Distinct` |
| `MC_export_window` (review of an earlier change: `ExportWindow`, two logs read one after the other, three events of two ids, a window of 2; `DedupOnce`, and `NoLoss`: an event read and not exported has an exported copy within the window) | none | holds |
| `MC_export_window_reaches_the_end` | none, with a goal | `Reached` |
| `MC_export_window_by_newest` | `at_end` (ids let go only at a pass's end, `Seen::sweep`; not by the newest accept time read, as each `admit` did) | `DedupOnce` |
| `MC_export_window_from_end` | `from_start` (a window before the pass's start, not its end) | `DedupOnce` |
| `MC_export_window_newest_time` | `all_times` (every accept time of an id held, not the newest exported) | `DedupOnce` |
| `MC_export_takeover` (E3: `ExportTakeover`, two nodes, one log of 3 events, 4 versions, a delete, the lease moved twice, passes ending (or crashing) before they commit; a node's pass goes on after it lost the lease) | none | holds |
| `MC_export_takeover_reaches_the_end` | none, with a goal | `Reached`: the table covers every event after the lease moved |
| `MC_export_takeover_no_lease` | `lease` (a node begins a pass only while it owns the stream) | holds: the lease saves work, the Create commit keeps it safe |
| `MC_export_takeover_overwrite` | `create` (`PutMode::Create` of the version after the one the pass read) | `NoLoss` |
| `MC_export_takeover_blind_retry` | `replay` (a refused commit reads the table again) | `Once` |
| `MC_export_takeover_resurrect` | `drop_deleted` (a commit writes no event of a log deleted below, whatever its pass read) | `NoResurrect` |
| `MC_export_shared` (E3, review of an earlier change: `ExportShared`, a tenant's table of two writers, two nodes each exporting its own log of 2 events, 4 versions, one lease moving, a restart, each node keeping its table and reads across passes) | none | holds |
| `MC_export_shared_reaches_the_end` | none, with a goal | `Reached`: the table holds both logs whole after a lease moved |
| `MC_export_shared_replay_all` | `rebase` (a refused commit reads the versions it missed and commits again) | holds: it costs a replay of the whole log every time the other writer commits first |
| `MC_export_shared_no_txn_check` | `txn_check` (the rebase drops what it read if a missed version moved a log it read) | `Once` |
| `MC_export_shared_settle_all` | `keep_noted` (a log of a stream another node exports stays noted) | `NoStall` |
| `MC_export_shared_forget_held` | `note_held` (a node with no table loaded notes every log it holds) | `NoStall` |
| `MC_export_compact` (E5: `ExportCompact`, one stream of 3 spans naming two messages, two tables of 6 versions each, a delete below some or all of the spans after which spans name the messages again, two nodes, the lease moving once, passes ending (or crashing) at any step, an old owner's going on; compaction of either table) | none | holds (4,432,986 states, 9 s) |
| `MC_export_compact_reaches_the_end` | none, with a goal | `Reached`: the watermark covers every span and a compaction landed |
| `MC_export_compact_no_lease` | `lease` | holds (10,250,656 states) |
| `MC_export_compact_spans_first` | `msg_first` (a span's messages committed before it) | `NoDangling` |
| `MC_export_compact_no_carry` (review of an earlier change: a delete below some spans only) | `carry` (the commit that removes messages files writes again those surviving spans name; compaction picks no file of deleted spans alone) | `NoDangling` |
| `MC_export_compact_no_recheck` (review of an earlier change) | `recheck` (a spans commit goes only if no other writer committed to the messages table since the pass chose against it) | `NoDangling` |
| `MC_export_compact_no_topic_check` | `topic_check` (a refused messages commit goes on only if no missed version touched its topic) | `MsgOnce` |
| `MC_export_compact_stale_set` | `live_set` (the messages a partition holds are its live files', less the commit's removes) | `NoDangling`: a message of a deleted file is not written again for a later span |
| `MC_export_compact_no_live_check` | `live_check` (a compaction commits only over files live in the version it lands on) | `MsgOnce`: two compactions of the same files both land |
| `MC_export_compact_resurrect` | `drop_deleted` (what is written holds nothing deleted; a compaction a delete overtook is dropped) | `NoResurrect` |
| `MC_export_compact_overwrite` | `create` | `NoLoss` |

Its finds before the code: a delete must forget the stream's ids (the window holds each id's
epoch: a copy in a new stream of the name is another event); a commit sent before a delete may
land after it (the next pass removes it); a copy of an event that expired or was skipped is gone
with it; the window hides a re-read of keyed events, so `atomic` needs a keyless event to fail.
`DeletesPropagate` and `Expired` hold after a commit lands and also whenever the exporter has nothing
else to do (its next commit would remove them), and `Env` checks what the log and the tier pass give
it: both found by the model's mutants (a rule that removed nothing also never committed, and held
every invariant).
Abstracted: one partition (the code's files of one commit share its version), the window longer
than the clock, `PCAP` holding all the tier gate keeps (the Tiered model's).

## OTLP ingest of GenAI traces: `otlp::props`, `props_route`, `model`, `private:crates/models/src/otlp.rs`

`POST /v1/traces` and `POST /v1/logs` (`crates/otlp/src/lib.rs`, IDEAS #9, an earlier change E4) decode
an exporter's spans and log records, store each as one event of its conversation's stream (or
its trace's) through `Http::append_as`, and remember the records they stored so that a retry
stores none twice (a log record, which has no id, by its stream and stored bytes). The retry
protocol is the spans' (`OtlpRetry`, below): a log record is another record to it.

| Property | Check | Bound |
|---|---|---|
| JSON and protobuf decode to the same spans, every attribute, event and link (ids hex or bytes, 64-bit numbers as strings or numbers, values nested 3 deep), and to the same log records (an earlier change E4) | `otlp::props::json_and_protobuf_decode_to_the_same_spans`, `log_records_decode_the_same_from_json_and_protobuf` (an encoder of each, written from the `.proto`s) | 256 cases |
| What is stored of a span or a log record (version 3): the GenAI fields typed, every other attribute within `MAX_ATTRIBUTES`, the messages from each of seven sources as one list in and one out, stored there alone, what they came with kept where it came (an earlier change's review) | `otlp::props::messages_from_each_source_...`, `the_genai_attributes_...`, `a_span_s_attributes_past_their_cap_...`, `content_of_no_known_shape_...`, `props_route::a_span_is_stored_as_json_with_all_it_was_sent`, `a_log_record_is_stored_in_its_trace_s_stream_with_its_ids` | 256 cases; by example |
| A span keeps `MAX_EVENTS` events and as many links, the rest dropped and counted with its SDK's counts; a request of more than `MAX_VALUES` values is refused (413), of `MAX_VALUES` taken; an all-zero id is none (an earlier change's review) | `otlp::props::a_span_s_events_and_links_past_their_bound_...`, `a_request_of_more_values_than_its_bound_is_refused`, `an_id_of_zeros_is_none` | 256 cases to 300 each; by example |
| A request cut anywhere is refused, or (protobuf, cut between resource spans) holds only whole spans that were sent; JSON cut anywhere is refused | `otlp::props::a_cut_request_is_refused_...` | 256 cases |
| Any bytes, and a byte changed anywhere in a request, never panic either decoder; a known field of the wrong wire type, a group, field 0 or past 2^29 - 1, a varint past 64 bits, values nested past `MAX_DEPTH` (arrays and maps), more than `MAX_SPANS` spans are refused; a span whose ids are of the wrong length, not hex or signed is not taken and the others are | `otlp::props` | 256 cases; by example |
| `varint` reads what a reference reads; `fields` never panics and takes no byte past the message; `maybe_id` (a log record's ids) is none, its length, or refused | Kani, `otlp::proofs` | every pattern of up to 10, 8 and 17 bytes |
| Where a span goes (a conversation id of `[A-Za-z0-9._~-]` alone, else not taken; with no `gen_ai.conversation.id`, its `session.id`, Claude Code's, under the same rules, so a log record of no trace is taken), what is stored of it, the answer in the request's encoding (`{}`, nothing, or `partialSuccess`), gzip of any number of members within its bound | `otlp::props_route` (`a_record_of_a_claude_code_session_goes_to_its_session_s_stream`) | by example; 256 cases (gzip) |
| The door's memory of spans is a window of the latest each tenant stored, against a list of every span stored; one tenant's spans push none of another's out | `otlp::props_route::the_door_s_memory_of_spans_...`, `..._do_not_push_another_s_out_...` | 256 runs of 60 steps; by example |
| Through the door and one node over loopback: spans fill their streams once after a lost answer, a 503 to retry, and a retry while the first try stores; bad data 400 (a `google.rpc.Status` for a protobuf request), encodings it does not speak 415, a token that does not write 403, a body past the bound (said or inflated) 413, a chunked body taken; a span no stream takes is `partialSuccess` and the others are stored. A compressed request is held among the door's requests in flight as what it may inflate to, all of a request's room until its spans are stored, and the store stops at its deadline between two spans, 503 for the rest | `otlp::model` | one run each |
| The OpenTelemetry Python SDK's exporter (protobuf, gzip) through a network that loses every fourth answer (at least one lost, asserted), the node the gateway writes to first killed mid-way: each span once, with its GenAI fields, every other attribute and its messages; the same once the node is back. A span with more attributes, an event and a link, and a log record of its reply, through a network that loses every second answer: each once, the log record (no conversation of its own) in its trace's stream, found by its span's id, its reply as a message out | `features/otlp.feature` | 200 spans; one call |
| Claude Code's OTLP/JSON as it exports a session (a prompt event of no trace, an API request event in a trace, the interaction span, each with `session.id`), exported twice: the session's stream holds each once. Not verified: Claude Code itself (the scenario sends what its documentation says it sends; whether its spans carry `session.id` is not documented, and a span without one goes to its trace's stream) | `features/otlp.feature` | one session |
| Through the door and one node: log records fill their conversation's or trace's stream once after a lost answer; one of no trace is `partialSuccess` (`rejectedLogRecords`) | `otlp::model::an_exporter_s_log_records_fill_their_streams_once` | one run |

The protocol is `private:crates/models/src/otlp.rs` (`OtlpRetry`): an exporter's tries, lost answers
and give-ups against `Seen`. `MC_otlp` keeps `StoredOnce` and `AckedIsStored`; each rule off
fails `StoredOnce`: a span stored remembered (`MC_otlp_forgets`), a try of a span being stored
told 503 (`MC_otlp_side_by_side`), the spans stored by a task an exporter that gives up does
not cut off (`MC_otlp_cut_off`).

**Found while building it.** serde_json parses a double to within an ULP unless
`float_roundtrip` is on: a `doubleValue` sent as JSON was another number than the same sent
as protobuf (the props' first counterexample, kept in `proptest-regressions/otlp.txt`); the
gateway turns it on. A token that does not write was answered 200 for a span already stored,
the memory looked up before the scope: the scope is checked first (`otlp::model`). Mutants found
field numbers taken up to `u32::MAX` (protobuf's stop at 2^29 - 1), and maps nested past
`MAX_DEPTH` never tried: tried, a map of 32 was refused as JSON (serde_json stops at 128
levels, 4 a map) and taken as protobuf; `MAX_DEPTH` is 16, which both take. A review found
a compressed request held among the door's requests in flight as its compressed bytes alone
(a small body inflating to 16 MiB) and its room given back before its spans were stored, a
store with no deadline, one memory of spans for all tenants (one tenant's new spans pushed
another's out), the first gzip member alone read, a span with a bad id refusing its whole
batch, chunked bodies refused, conversation ids that named other streams or requests, and a
signed hex id taken: each has its test above.

Not verified, and not promised (the model's tolerances, which fail `StoredOnce`): a retry
through another gateway, or a restarted one (`MC_otlp_restart`: the memory is the process's);
a retry after the tenant's own window (`SEEN`, 65,536 spans) has passed the span by
(`MC_otlp_evicted`; another tenant's spans do not push it out);
a span whose append's outcome is not known (the cluster failed it past the producer's own
retries, `MC_otlp_unknown`): it is answered 503 and its retry may store a second copy. A reader
that must have each span once dedups by `spanId`. The whole decoder under Kani
(each nested message, and each value in a value, costs CBMC a copy of every loop below it to
the unwind bound whatever the input's length: 3 bytes ran past 25 minutes and 10 GB, 8 past
30 minutes; the parts every byte goes through are proved); the door's handler
under Kani (hyper, tokio).

<!-- /agents -->

<!-- agents -->
## A2A tasks over streams: `a2a::props`, `a2a::model`, `private:crates/models/src/a2a.rs`

`/a2a/<agent>` (`crates/agents/src/a2a.rs`, IDEAS an earlier change) serves an agent over A2A 1.0
(JSON-RPC, SSE). A task is an owned stream, `<agent>/tasks/<id>`, of A2A's `StreamResponse`s;
the task is their fold (`a2a::apply`). A message is queued for the worker in `<agent>/inbox`.

| Property | Check | Bound |
|---|---|---|
| What a task takes and what it makes of it, after every event, against a reference: nothing after a terminal state, a task first and once and submitted, a status that is a state and not submitted again, artifacts replaced or appended by id, messages to the history; the fold is `apply` over the events, and over those it took | `a2a::props::apply_agrees_with_the_reference_after_every_event` | 256 runs of up to 24 events |
| A task's id is its message's (the same message the same task, two messages two), 32 hex digits a stream's name takes; only such an id is one (`../`, `/`, upper case refused) | `a2a::props` | 256 cases each |
| Any bytes are a JSON-RPC call or refused (`-32700`, `-32600`); each method is its step, its params checked; push notifications `-32003`, `ListTasks` and the extended card `-32004`, the 0.3 methods `-32601`; `A2A-Version` 1.0 (any patch) or none | `a2a::props` | 256 cases; by example |
| A status's time is RFC 3339: every day of 400 years against counting the days | `a2a::props::a_time_is_rfc_3339` | 256 cases |
| Through the door and one node over loopback: a message makes its task and queues it, again when sent again (one task); another message of the same id refused; the worker's updates; a read returns what the last write answered; an ended task refuses cancels (`-32002`), updates, messages and subscriptions (`-32004`); a task no message made is `-32001` and claims no stream; a message of a task joins its history and the inbox, of another context refused; streams send the task then its updates and end where it ends or asks for input, with keep-alives; a blocking send answers when the task ends; a second gateway reads and writes the same task, and the first writes on after it; scopes, 401, 405, the card | `a2a::model` | one run each |
| A key of the agent's tasks alone sends (the door queues for it), reads, cancels and subscribes, and reads the card; it reads no inbox and writes no update, which the worker's key (it reads the inbox) does. A task takes past `TASK_EVENTS - 1` events only the status that ends it; a read with no length gives the last `DEFAULT_HISTORY` messages; inbox events carry `<taskId>:<messageId>` | `a2a::model::a_client_s_key_...`, `a_task_s_events_are_bounded_...`, `a2a::props::each_method_is_its_step` | one run each |
| `Owner::told` waits for a frozen node `TOLD_WAIT` (500 ms) at most, short of a request's own deadline (1.5 s) | `owned::props::told_waits_for_a_frozen_node_no_longer_than_its_bound` | one run |
| The A2A Python SDK (1.4.0) streams a task while its worker works it and the gateway is killed and restarted: the task and its updates before, the task as it stood and the rest after resubscribing, each once and in order; `GetTask` reads it whole. Its message sent again through a network that loses every second answer is one task, queued once a try. A task canceled with a node down ends canceled and refuses the worker's completion. A client's key (the agent's tasks alone) sends and cancels through the SDK, reads no inbox and writes no update | `features/a2a.feature` | 4 scenarios |

The protocol is `private:crates/models/src/a2a.rs` (`A2aTasks`): a client's two tries of a message
(each can be lost, or die between its writes), a worker that takes the task and completes it,
and a cancel. `MC_a2a` keeps `OneTask`, `SubmittedFirst`, `TerminalIsFinal`,
`AnsweredIsQueued` and `QueuedIsStored`; each rule off fails one: the id of the message
(`MC_a2a_fresh_id`, `OneTask`), the task's stream before the inbox (`MC_a2a_queued_first`,
`QueuedIsStored`), a message sent again queued again (`MC_a2a_no_requeue`, `AnsweredIsQueued`),
a write decided on the task as read (`MC_a2a_unchecked`, `TerminalIsFinal`), and appended at
the sequence number the read ended at (`MC_a2a_stale`, `TerminalIsFinal`).

**Found while building it.** A reader of an owned stream reads only as far as its owner told
the nodes is acknowledged, and an owner tells them in the background after its append: a
`GetTask` (or a blocking send's read) right after a write's answer missed it
(`a2a::model::a_blocking_send_answers_when_its_task_ends` failed first). A write is answered
once the nodes heard (`Owner::told`). The formal gate named 28 lines no check ran: two were
branches no input reaches (gone), a stream's first read moved to one place its callers share,
and the rest have tests (a tenant's own events in a task's stream, a stream whose nodes go, an
update past an owner's event, no tail place, a write that loses every try). Mutants found the
error codes' signs unpinned, an empty `A2A-Version` patch taken, `apply`'s refusals told apart
by no test, the era's last day in `rfc3339`, a message naming a stream the tenant wrote under
`tasks/` by hand, and a write claiming the task anew each time: each has its test.

A review found an agent's clients and its worker not told apart (any key of the agent could
complete a task, and the card's key read every client's messages), a task's size unbounded, and
`Owner::told` holding the door's owner (and every write of the task behind it) while it waited
for a frozen node: each has its test above.

Not verified, and not promised: the worker's own correctness (delivery is at least once: a
message sent again is queued again, with its inbox id, and a worker handles an id once);
per-client tasks (a task is any key of the agent's by its id); an agent named under
`<tenant>/agents/` (raw and owned by no one since an earlier change) is refused with 400 at once
(`a2a::model::an_agent_under_agents_is_refused_and_told_where_to_be`); that the door lets go of the
owner before `told`'s wait (by construction: `Owner::telling` holds nothing of it; no test
freezes a node between an append and its tell); a node that did
not answer `Owner::told` serves readers the last write once the owner's next request reaches
it; the door's handler under Kani (hyper, tokio); push notifications, `ListTasks`, the 0.3
methods (not served).

<!-- /agents -->

<!-- agents -->
## AG-UI threads: `agui::props`, `agui::model`, `private:crates/models/src/agui.rs`

`/v1/agui/threads/<thread>/events` and `/input` (`crates/gateway/src/agui.rs`, IDEAS
an earlier change) store an agent's AG-UI 1.0 events in an owned stream per thread, appended by the door as
its owner (`Http::thread_append`, `Http::owned_as`), replay them as AG-UI SSE from an offset
or `Last-Event-ID` (`Tailing` with `agui::Tail`), and store a device's input beside them.

| Property | Check | Bound |
|---|---|---|
| Each of AG-UI 1.0's 31 event types is taken with its required fields, and refused, naming the field, without any one; a type 1.0 does not name (a later version's, `THINKING_*`) is taken as sent; a type that is no string, no object, are refused | `agui::props::an_event_is_taken_with_its_type_s_fields_and_refused_without_one` | every type and field |
| A post's events are the same whether they come as one, an array, or an AG-UI SSE body (comments and `id:` passed over); each is stored as one line of compact JSON, and a reader's frame of it (`id:` the offset after it) parses back to it | `agui::props::a_post_s_events_are_the_same_whichever_way_they_come` | 256 cases |
| Any body, input or offset is taken or refused with a reason, never a panic; `Last-Event-ID` wins over `offset` | `agui::props::junk_is_refused_never_a_panic` | 256 cases |
| A thread's path routes to that thread exactly, its streams are `<prefix>agui/<thread>` and `/input` under its tenant's prefix, any path is a thread of the id rule or none | `agui::props::a_thread_s_path_...`, `http::props::any_path_is_a_request_...` | 256 cases |
| Input is AG-UI `Message`s (an `id` and a `role` each) and `ResumeEntry`s (an `interruptId`, `resolved` or `cancelled`), at least one, nothing else | `agui::props::input_is_messages_and_resume_entries` | 256 cases |
| A tail gives each owner event from its offset once, passing over another writer's events in the stream and those before its offset | `agui::props::a_tail_gives_the_owner_s_events_from_its_offset_once` | by example |
| Through the door and one node over loopback, random steps against a reference: posts (three body forms, `Icecore-Expect-Seq` right, wrong, or none, a retry of a stored post) through either of two doors stored once each in order, a post with no offset through a door whose thread the other took over answered 409 `fenced` with the thread's next offset and not stored, a stale door's count never an answer, a door keeping the epoch it holds; a post with an event lacking its type's field stores none of it, one of a later AG-UI's type is stored; a post of more than 4096 events refused 400 (and one of 4096 parsed, `agui::props`); a post refused part of the way answers how many of it are stored and the next offset; a token of a narrower prefix's thread read by its share link; a reader from any offset, by `offset` or `Last-Event-ID`, gets exactly the reference's events from there; input likewise; a share link reads its thread and not its input, nor another thread, nor posts; another tenant's thread of the same id is its own; a follower is sent an event as it is stored | `agui::model::a_thread_through_the_door_agrees_with_its_reference_after_every_step` | 40 steps |
| On a cluster, the binaries as an operator runs them: a run replayed from its start and from an offset with a node down; a follower dropped by the gateway's restart resumes by `Last-Event-ID` with no gap and no duplicate; a retry at an offset across the gateway's restart is refused 409 with the next offset, stored once; input reaches the agent's tail across its reconnect; a page follows by a share link (CORS) and the link reads nothing else; an event lacking its type's field refused 400 with nothing of its post stored, one of a later AG-UI's type stored | `features/agui.feature` | 6 scenarios |

The protocol is `private:crates/models/src/agui.rs` (`AguiThread`): an agent's posts with lost answers,
another door's takeover during a post (adopting it or not), and a device's drops and
reconnects. `MC_agui` (an agent sending its offsets) and `MC_agui_bare` (one sending none) keep
`StoredOnce`, `AckedIsStored`, `AllStored` and `NoGapNoDup`; each rule off fails: an append at
an offset not the next taken (`MC_agui_no_expect`, `StoredOnce`), an event's id its own offset
rather than the one after (`MC_agui_id_at`, `NoGapNoDup`), a reconnect read from the start
(`MC_agui_from_start`, `NoGapNoDup`), a post fenced by a takeover sent again with no offset
(`MC_agui_bare_resend`, `StoredOnce`: the door as first built, found in review).

A read with `follow=0` at once after a post's answer holds the post, its input's too: a post
is answered once the owner's tell of its last event reached the nodes (`Owner::told`; readers
read to the mark, F1-1), checked by `agui::model::a_read_at_once_after_a_post_holds_it` (30
posts and reads in turn, which failed 3 runs of 3 before), and by the model test's reads, no
longer let to grow to the post. `told` is best effort: a node that did not answer within
`TOLD_WAIT` serves the post once the owner's next request reaches it.

Not verified, and not promised: the order of a run (`RUN_STARTED` first, a message's `START`
before its `CONTENT`): AG-UI leaves it to the agent, and every AG-UI client checks it
(`@ag-ui/client`'s `verifyEvents`); a post retried with no `Icecore-Expect-Seq` is stored again
(the model's `MC_agui_no_expect`); a post of several events is not atomic: one refused midway
(a 409, a quota, an event past an owner's bound) leaves those before it stored, and the
refusal says how many (`stored`) and where the agent goes on (`next_seq`); two gateways posting to one thread take it over from each other
(a claim each, a `Limitation:` in `Http::thread_append`). A Kani proof of the post's decoder:
it is `serde_json`, which Kani does not finish (the property tests take its place). The
TypeScript example (`clients/typescript/examples/agui/thread.ts`) was run by hand against
`icecore-gateway dev` (replay, a live follow across two runs, steering); no CI job runs it.

<!-- /agents -->

<!-- agents -->
## The model providers' proxy: `http::proxy::props`, `http::proxy::model`

| Property | Check | Bound |
|---|---|---|
| An answer's server-sent events come out whole and the same however the bytes are cut (LF or CRLF, a torn last event), nothing lost or added, and the answer is done exactly when a complete event ended it (`message_stop`, `[DONE]`, with or without the space) | `proxy::props::server_sent_events_come_out_whole_and_the_same_however_the_bytes_are_cut` | 256 cases (up to 6 events, 8 cuts) |
| An event too long to hold, taken mid-way, loses and adds nothing | `proxy::props::bytes_taken_mid_event_lose_and_add_nothing` | 256 cases |
| The provider's headers go on unchanged; hop-by-hop headers, those `Connection` names, `Host`, `Content-Length`, `Accept-Encoding` and `Icecore-*` do not | `proxy::props::the_provider_s_headers_go_on_and_a_hop_s_and_icecore_s_do_not` | 256 cases |
| A proxy path names its upstream and keeps the rest | `proxy::props::a_proxy_path_names_its_upstream_and_keeps_the_rest` | 256 cases |
| A call stays under its upstream's base however it spells `..` (`..`, `.`, `%2e%2e`, `%2E.`, `\`, `..%5c..`): a path with a `.`/`..` segment once decoded (split at `/` and `\`) goes nowhere, which is every way the URL parser climbs above the base; a path of plain segments goes, under the base | `proxy::props::a_call_stays_under_its_upstream_s_base`, `proxy::model::a_call_stays_under_its_upstream_s_path_and_its_cookies_stay_behind` (400, nothing sent, nothing recorded) | 256 cases of up to 6 segments |
| An upstream that is no base URL (no host, another scheme, a query, a fragment, credentials) is refused at the start | `proxy::props::the_door_refuses_an_upstream_that_is_no_base_url` | 256 cases |
| The provider's `Set-Cookie` and `Access-Control-*` headers stay behind; the rest of its headers go on as a request's do | `proxy::props::an_answer_s_cookies_and_cors_stay_behind` | 256 cases |
| A call through a door to one node over loopback and a scripted provider: the answer back byte for byte with the provider's headers, the provider sent the agent's headers and none of Icecore's, the recording's request, head, every byte (an event past `PIECE` among them) and end; a replay answers the same bytes counted by its own session and refuses another call (409 `replay_mismatch`); a call with no key, no session, a stream out of reach or an unknown upstream refused before anything goes; an unreachable provider 502, recorded as not done; an agent gone after the first chunk leaves the answer recorded whole; an answer that is no event stream recorded as it came | `proxy::model` | one run each |
| A replay's count is its tenant's: each name counts from 0, and past `most` names a tenant forgets its least recently used, never another tenant's | `proxy::props::replays_count_each_name_and_a_tenant_forgets_only_its_own` (against a per-tenant LRU reference; 3 tenants, 5 names, bound 1 to 3) | 256 cases |
| A call goes to its upstream's host whatever the path (no SSRF) | `proxy::props::a_call_goes_to_its_upstream_s_host_whatever_the_path` | 256 cases |
| The security review's findings: a replay reads only as far as its call (the first call of a stream whose second is 6 MiB reads under 2 MiB); a call's body says its length (411) and is at most `MAX_CALL` (413), refused before it is read; an answer that did not end is refused (409 `replay_incomplete`); a replay answers with the kept headers alone; an agent that stops reading is left behind after `body_timeout` and told no end, and the recording finishes; the provider's keys are never recorded | `proxy::model` | one run each |
| Time travel (`Icecore-Replay-Until`): the first calls answered from the recording with no provider asked and copied into the session (one event each), the rest live and recorded there; the session then replays whole with no provider; where a run stands is the session's, so a gateway started again goes on; five copies of one call at once and a copy sent again leave it once; a second run into the session is 409 and records nothing; an `until` past the recording goes live at its end; without a session or with a count that is not one, 400 | `proxy::model::time_travel_replays_...`, `proxy::model::time_travel_copies_each_call_once_and_refuses_a_second_run`, `proxy::model::a_call_is_refused_unless_...`; `features/proxy.feature` (the provider down while the first calls replay, the gateway killed and restarted between, a second run) | one run each |
| The same at the real processes: byte for byte as the provider sends each event (it sends the next only once the agent has the last), Anthropic's and OpenAI's framing; the gateway killed mid-answer keeps what it recorded; an agent gone mid-answer; a replay after a restart, and a call that differs | `features/proxy.feature` | 5 scenarios |

No protocol model, and why: the proxy adds no step between nodes (time travel included: a
replay's count chooses, per call, a recorded answer or a live one, in one gateway). A call is one ordered
pipeline in one process (the request's append, then the answer's pieces through one channel
to one recorder that appends them in order through `append_as`), so there is no interleaving
of its own to explore; what the nodes do with the appends is the door's (above). Not
verified: replays of calls made at once (counted as they arrive, which may not be the order
recorded: such a replay can be refused); a provider's compressed answer (`Accept-Encoding` is
not forwarded, so none is asked for); the door's memory per call apart from `inflight_bytes`
(the client's queue is 16 chunks, an event held at most `PIECE`).

<!-- /agents -->

## Reads from a time over HTTP: `http::props`, `model` in `private:crates/tenancy/tests/gateway_model.rs`

`?from_time=` (microseconds since 1970) on `GET /events` and `/tail` is the SDKs' seek
(`Start::Time`, the Go SDK's `AtTime`): the door asks the stream's preferred node for a
cursor at the first batch it logged at or after the time (`Control::CursorAt`), floored to
the millisecond the nodes log at, and reads from that cursor as from one a client gave.

| Property | Check | Bound |
|---|---|---|
| Any count of microseconds as digits is that time's millisecond; anything else (a sign, a fraction, an exponent, past u64, nothing) is no time | `http::props::a_time_is_microseconds_as_digits_and_anything_else_is_none` | 256 cases |
| A read from a time, then on from its position, gives what the SDK's own seek over the same stream reads, at every time: 0, before each burst of events, after the last, `u64::MAX`; a tail from it sends the same first; the CLI's read the same; a tail that reconnects with `Last-Event-ID` goes on from it, not from its time; a share link reads from a time; what is not a time, a time with a cursor, a time on an owner's read are 400; another tenant's stream is 403 before any seek | `model::reads_and_tails_from_a_time_start_where_the_sdk_s_seek_starts` (three in-process nodes) | 6 times, by example |
| The CLI's tail asks from the time once, then from each page's position | `model::the_cli_s_tail_connects_again_from_the_last_page_it_printed` | by example |
| Each seek counts against its tenant's rate and reads (`SEEK_BYTES`), a read from a cursor neither; a tail takes its place before it seeks; a tail's from_time is checked though Last-Event-ID wins over it | `http::model::a_seek_counts_against_its_tenant_s_rate_and_reads` (one node) | by example |
| The SDKs' reads and tails start from a time, and a tail that drops resumes from its page | `test/client.test.js`, `tests/test_client.py` (each SDK's fake door) | by example |
| With real processes: from a noted time with a node killed; a refusal; a stream whose head retention dropped (from 0 and from before the head: the first event kept; from a time after it: only what came since) | `features/from-time.feature` | 15 and 18 requests |
| The node's seek (`Store::cursor_at`) over random writer logs, some stopped, at every time: per log the first batch logged at or after it, else the log's end, as a scan of everything says, as written and after a restart (each log's newest time rebuilt from its segments' in the summary, `summary::rebuilt_newest`); as written, no absorbed segment read past the one holding the last log's first such batch (a log whose newest batch is older, `Log::newest`, is not waited for) | `store::tests::props_seek` | 64 cases of up to 48 batches in 3 logs |
| A stream one of whose two writers stopped, read from every node after one is rolled back to the release before (its summaries written as version 8, not 9) | `features/upgrade.feature` | 1,240 batches |

No protocol model, and why: nothing new passes between processes. The seek is the node's
`CursorAt`, already the SDKs', and what follows is a read from a cursor (`Positions`, `private:crates/models/src/consumers.rs`).
No Kani proof: the new decoder is `from_time_ms`, digits to a number, which the props check
over any string.

Not verified: the time is when a node logged the batch, not the event's own time
(`time_us`): an SDK writer's event times are its own, and the node asked logs a copy at its
own moment, so two nodes may start a few milliseconds apart (as the SDKs do). An owner's read
takes no time: it reads from a sequence number (`from`). What a seek costs the node is bounded
by what follows the time, but not for a log out of order (copied forward, landed late):
`Store::cursor_at` takes its lowest sequence at or after the time, so a stream holding one is
scanned to its end, the sealed segments that may hold such a batch on disk and the batches in
RAM under the store's lock, as before. Nor, once its stream has been out of RAM or the node
restarted, for a log that stopped in a segment holding a later batch of another, to a time
before that batch: the summary keeps no log's own newest time (version 9 reads it, and none is
written, so a node can still be rolled back), and what is rebuilt from its segments' is that
batch's. A log packed with no segment left rebuilds 0, and the seek takes it at its end; the
scan does not read packed batches either. A dormant stream is woken. The door charges each
seek a fixed price (`SEEK_BYTES`) of its tenant's rate and reads, a share link's too.

## The tenant's clients: the SDKs' model tests, `cli::props`

The TypeScript SDK (`clients/typescript`), the Python SDK (`clients/python`) and `icecore`
(`crates/cli/src/lib.rs`) are clients of the HTTP door: they add no rule to it. What
they add is a loop each: a tail that connects again from the last page it gave, and a
retry of what is safe to send again.

| Property | Check | Bound |
|---|---|---|
| Whatever the order of appends, reads, dropped tail connections and tail messages cut in half: a reader and a tail each get every stored event once, in order; an append the door refuses with 429 is stored once; an append whose answer is lost (a 503 after storing, a reset after storing) is stored once and its caller is told | `test/model.test.js`, `tests/test_model.py`: a seeded random run against an in-process door (`test/fake.js`, `tests/fake.py`), the reference the list of what the door stored | 40 seeds of 60 steps each, a language |
| An event stream cut anywhere, inside a character too, gives the same messages in order, and half a message is none | `cli::props` (up to 8 messages with ids, comments and error events, up to 6 cuts); `sse` in `test/client.test.js` (every cut of one stream) | 256 cases; every cut |
| `icecore` against three in-process nodes: a session appended from files reads back whole, from a position, lists past a page, deletes, usage, each refusal's status; a tail's reconnects ask from the last page printed; TLS with a CA of its own and not without it | `model` in `private:crates/tenancy/tests/gateway_model.rs` (by example) | one run each |

No protocol model, and why: no protocol between processes is added. A tail's resume is the
door's own rule (a page's cursor is the position after it, `http::props` and the door's
`model`), kept by one variable in one loop; the append retry is a rule about one status.
The interleavings there are (a connection dropped at any byte, an answer lost after the
event is stored) are what the model tests draw.

Not verified: the fake doors are not the real one (the acceptance scenarios in
`features/clients.feature` run each client against real nodes and the gateway, by example);
the SDKs on the oldest runtimes they name (CI runs the runner's `node` and `python3`); a
tail's 45-second silence rule at its real length (tested at 30 to 50 ms); the declarations
in `index.d.ts` against `index.js` beyond a typed caller compiling (`test/types.ts`); the
formal-coverage gate does not reach the TypeScript or Python SDKs (it reads
`crates/{storage,wire,node,cluster,gateway}/src` and `clients/{rust,codec}/src`).

## A stream's digest: `chain::props`, `model` in `private:crates/tenancy/tests/gateway_model.rs`

The rule is the design notes: a SHA-256 chain a writer log, a root over the logs sorted by
writer and epoch (`crates/gateway/src/chain.rs`).

| Property | Check | Bound |
|---|---|---|
| The rule gives the published vector (computed apart from the code, with Python's `hashlib`) | `chain::props::the_rule_gives_the_published_vector` | by example |
| A digest of any prefix of each log verifies against the whole stream, new logs and another interleaving too; the verifier is done exactly once every covered event was read (where `icecore verify` stops) | `chain::props` (up to 3 logs of up to 5 events, a second stream of new logs) | 256 cases |
| The order the logs were read in does not change the digest | `chain::props` | 256 cases |
| Any edit of a covered event's bytes or sequence, a drop, or two events of a log swapped fails | `chain::props` | 256 cases |
| A head comes back from its lower-case hex, and any other string (upper case, a sign) is no head; a digest not its logs' root, or naming a log twice, is refused; a log read short says how short | `chain::props` | 256 cases; by example |
| The door's digest of a stream past a page of reads verifies with `icecore verify` after the stream grew, its position reads on from it; an edited head with its root recomputed, a wrong root, and a writer log with one event changed (a client's log under its keys, posted to a second stream) do not, each for its reason | `model::a_digest_from_the_door_verifies_as_the_stream_grows_and_not_once_changed` (three in-process nodes) | by example |
| A digest reads a bounded prefix (what it read verifies, its position reads on) and holds a tail's place: none free is 503 | `http::model::a_digest_reads_a_bounded_prefix_and_holds_a_tail_s_place` (one node) | by example |
| `icecore verify` stops once every covered log was read, on a stream with no end; a page event with no log, sequence or body fails it | `model::the_cli_s_verify_*` (a fake door) | by example |
| The same with real processes: a node killed after the digest was saved; a log with one event changed, and a forged head | `features/digest.feature` | 140 requests; 40 twice |

No protocol model, and why: the digest adds no message between processes. The route is one
read of the stream through the door's `read_as`, and `icecore verify` another; neither keeps
state across requests. No Kani proof, and why: nothing new decodes bytes; the digest file and
the door's pages are JSON read by serde, and a head's 64 hex digits by `unhex`, covered by
`chain::props`.

Not verified: SHA-256 itself (ring's); a digest across retention (a log whose first events
were trimmed no longer starts with them, and `icecore verify` says so: it is not a promise).

## Recovery: `store::model_replay`, `store::props_recovery`, `node::props_recovery`

| Property | Check | Bound |
|---|---|---|
| A replay that reads the index in chunks of 1 to 8 records (the sealed segments a chunk ends past leave RAM before the next) answers as one that keeps the whole log in RAM, and its totals and frontiers are the live store's; from nothing and from a checkpoint taken on the way; with batches of 3 writers in any order of arrival, logged twice, and replaced | `model_replay::a_replay_answers_the_same_however_its_chunks_fall` | 64 cases of up to 80 records |
| A replay of batches that arrived late reads no more indexes than the log has segments (not one a late batch a segment), from nothing and from a checkpoint taken while they arrived; none for a late batch no segment's range holds; and the runs of sequences it keeps are exactly those added, merged (against a set) | `model_replay` (by example: 30 late batches over 66 segments) | 4 starts |
| A replay of a retention pass's copies logged before its drop (a kill between the copies and the checkpoint) reads each original's segment index once, not once a copy; the replay's overlap check, its runs kept, finds what `overlap` (the reference) finds at every step of every replay a test runs, and for every range of every log after it; with a pass's copies logged past a checkpoint that found a segment absorbed in part (whose run a later chunk's absorb must evict) | `model_replay` (by example: 60 copies over 20 segments; copies of a segment absorbed in part, chunks 1 to 8; and in `a_replay_answers_the_same_however_its_chunks_fall`) | 64 cases, 78 ranges a log |
| A frontier stops where a segment's index does not read | `model_replay` (by example) | |
| A recovery says its phase, its position, its rate since the line before and what each phase took; a replay says how many records it read | `store::props_recovery` (by example) | |
| A start logs each phase and its steps; a line every interval from its own thread, none once it is over; the metrics port answers alive and not serving while it recovers, serving after, and a failed start frees it | `node::props_recovery` (by example) | |
| A start killed after the database is opened, before the checkpoint's commit and after it leaves the checkpoint (the older format's until the new one is whole) and a database that opens without a walk | `summary::props` (by example: the file as a kill leaves it) | 6 images |
| An open counts the segments it opens of those listed, at each open | `props` in `crates/storage/tests/log.rs` | 48 cases |

No protocol model, and why: the recovery is one thread reading a log nothing writes, and its
order of steps is the code's. The two threads beside it share no state with it but two
counters they only read (the line every interval, the metrics port's answers), and the port
is handed to the node by joining its thread first. The format on disk did not change: the
checkpoint and the summaries are read and written as before.

Not verified: a kill by the kernel in the middle of redb's commit (redb's own tests; the
images here are taken between commits); the handover of the metrics port under connections
arriving at that moment (the listener is the same socket, so they queue; one accepted just
before is answered as recovering); the times in `docs/ARCHITECTURE.md` are measurements, not
bounds.

## A live feed from a cursor: `CursorFeed` (`private:crates/models/src/livefeed.rs`)

`Node::cursor_feed`, `Store::watch` and `Inner::advance_contiguous`'s wake-up, written before
the code. One writer log of a stream on two nodes whose logs also hold another stream's
records; records take their place and become durable in any order; a cursor read serves what
is below the node's contiguous point, in sequence; the reader opens a feed on either node
from its own position, loses it at any moment (what was on the wire is gone) and opens
another.

| Invariant | Says |
|---|---|
| `InOrder` | The reader gets the log in sequence, each batch once, across feeds and nodes |
| `NothingMissed` | A feed never sits waiting, with nothing on the way, while the batch at its position can be read on its node |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursorfeed` (2 nodes, 2 batches, 1 other record), `Nightly_cursorfeed` (3 batches) | none | holds |
| `MC_cursorfeed_read_first` | `ArmFirst`: the feed reads, then registers for its wake-up | `NothingMissed` fails: a batch readable in between wakes no one |
| `MC_cursorfeed_wake_on_durable` | `WakeOnReadable`: woken when its stream's batch becomes durable | `NothingMissed` fails: the batch is durable behind another stream's record, and nothing wakes the feed when that record is |
| `MC_cursorfeed_stay_on_move` | `EndOnMove`: a feed stays when its node stops being one of the stream's (`Move`) | `NoStall` fails: the feed waits on a node where nothing of the stream lands again |
| `MC_cursorfeed_damage` (1 batch whose payload does not read on a node: `Damage`) | none | holds: the read stops at it, and the reader goes on from its position on another node |
| `MC_cursorfeed_skip_damage` | `StopAtDamage`: a read leaves a batch whose payload does not read out, and moves past it | `InOrder` fails: the reader's log has a hole it never fills (the codebase audit of 2026-11-27, finding 1) |

`StopAtDamage` is the audit's first finding: `Store::read_batch` turned a disk read error into
an absent batch, and `read_cursor` filtered it out of a page whose cursor already passed it,
so a reader committed past an acknowledged batch. Each read (`read_cursor`, `tail`,
`log_batches`, `try_get`, and the event reads on them) now stops at a batch whose record does
not read: what comes before it, positioned at it, or an error with nothing read. A batch the
log dropped since the index was read (a confirmed trim) is still passed over: `read_batch`
returns none for it, not an error. The node answers the error, a feed ends with it, and the
SDK's reader asks the stream's next node (`Consumer::poll`). Tests:
`store::props_damage::a_read_stops_at_a_batch_that_does_not_read`, and the scenario "A batch
whose payload does not read on one node" in `features/storage.feature` (3 nodes, no tail cache:
the node gives both batches or an error, the SDK reader both events from a healthy node).

`NoStall` (a feed never sits waiting, with no wake-up due, on a node the stream has left)
and the third rule are a review's finding in the merged code: `cursor_feed` checked `holds`
once, at the open. A newer list of nodes now wakes every feed (`Node::adopt_list`,
`Store::wake_watchers`; `Store::release` wakes the stream's), and a feed whose stream is no
longer its node's ends with an error frame, which `Tail::next` gives its reader as "feed
ended". Tests: `props_tail::a_tail_on_a_node_its_stream_leaves_ends_and_goes_on_from_its_cursor_elsewhere`
on five nodes, and the scenario `@tail-moves`. Not verified: `Nightly_cursorfeed` was not
run with the new action; a model test of the end against a reference (the tests are the
model's counterexample and its repair).

The second rule was found reading the store for this change, not by the first draft of the
model, which had no contiguous point and passed: the model was then given the node's log and
the config that fails.

At the code: `store::model_watch` takes the model's steps on a real store (writes, durable
batches in any order, trims, of two streams) and checks after each that a feed registered
before it was woken if a cursor read gives more than before. With the wake-up moved to where
a batch becomes durable, the property fails on a three-step case (checked by hand while
writing it). `props_tail` in `tests/cluster.rs` runs the feed on three and five nodes.

Not modelled: the relay through a node that does not hold the stream (it carries frames as
they come and ends with either side: `relay_feed`, as for the feed from the log), and a
feed's memory (bounded by its connection's room, `rpc::props`).

## A live feed reads the logs with news: `CursorNews` (`private:crates/models/src/livefeed.rs`)

A feed read every writer log of its stream on every wake (`Store::read_cursor`: an index walk
per log for where to start, a copy of each for the read without the lock, `Store::packs`), and
every producer start is a new writer log: a feed woken per batch took 3 ms a batch at the
start and 68 ms after 4,000 starts (debug, `tests/sdk_model.rs`), and the nodes' reads starved
their appends (now 0.17 ms a wake at 4,000 logs, against 30 ms reading them all: debug, one
store). Now a log has a stamp, taken from a counter of the store's whenever its end or what
it forgot moves (`Inner::index`, `trim_log`: retention, the cap, `Store::adopt`, `start_at`)
or it comes back to RAM (`Inner::wake`, `restore`), and each stream keeps its logs by stamp
once a feed has asked of it since it came to RAM (a restart wakes every stream, and one no
feed reads keeps none: `tests/restart_memory.rs`); a feed that asked before that, or the first
to ask since, reads every log once. A feed keeps its mark, the counter when it last asked, and the logs
it was behind in then (`store::News`); a wake reads only the logs stamped past the mark and
those (`Store::news`, then `read_logs` and `packs_of`), and moves the cursor by the entries
the read changed. Every other log the feed read past its end and past what it forgot (a pack
is read only below that, `read_cursor_cold`), and only news moves either, so the read is the
read of every log. Written before
the code's rules were settled: one node, two writer logs and another stream's records in its
log, records durable in any order, a cursor read up to the contiguous point.

| Invariant | Says |
|---|---|
| `NothingMissed` | A feed never waits, with no wake-up due, while a log's batch at its cursor is readable |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursornews` (2 logs of 2 batches, 2 other records) | none | holds |
| `MC_cursornews_forget_behind` | `Behind`: a pick keeps only the logs with news | `NothingMissed` fails: a batch durable behind another stream's record is news when it is not yet readable, and nothing is news when it is |
| `MC_cursornews_mark_after_read` | `MarkAtPick`: the mark is taken once the read is done | `NothingMissed` fails: news between the pick and the mark is no one's |

At the code: `store::model_news::a_wake_reads_what_a_read_of_every_log_does` takes a feed's
wakes and a read of every log from the same place after random steps (batches late and out of
order, another stream's, retention, packs, absorbs, the stream out of RAM and back, a log's
head adopted from the object store, a restore's start) and checks they agree, and that the
feed's logs name every pack the read needs and only packs. It found that a retired log brought
back to take a pack (`set_packed`) came back with no stamp (`restore` stamps it now); a review
found that `adopt` raised a log's end and pack with no stamp, and `start_at` its trim past its
end (`trim_log` stamps now; the steps `Adopt` and `StartAt` fail without it). `a_wake_looks_at_the_logs_with_news_however_many_the_stream_has` counts the logs a wake
looks at (`Store::viewed`): none when idle, one after one batch, of 8 logs or 256.

Not modelled: the stamps (the model has only batches made durable and the contiguous point; the
model test's `Doze`, `Pack`, `Adopt` and `StartAt` are their check, each failing without its
stamp), partial reads (`max_bytes`) and a read that does not read. A one-off cursor read
(`read_cursor`, not a feed) still looks at every log. A wake still walks the stream's batches
from the oldest one unread (a log stopped at a gap that never fills holds that back), which
is what is unread, not the logs.

## A caught-up feed takes what its node pushes: `LivePush` (`private:crates/models/src/livefeed.rs`)

an earlier change: a feed caught up with its stream (`LocalNode::cursor_feed`, nothing more to read) takes
each batch its node makes readable from the stream's ring (`Watch::live`, a bounded
`broadcast` of `LIVE_BROADCAST_CAP` = 256, while the stream has a feed of its own:
`Store::watch`), pushed by `Store::mark_durable` where `Inner::advance_contiguous` passes it,
instead of reading the store for it (`Store::news`, `read_logs`). Every other change to what a
read gives fires the feed's wake-up as before, and the feed goes back to the store's read on
it. The model was written after the code (the PR's own tests covered its first draft), and
found its fourth rule broken. One node's log of three batches, two of one writer log and one
of another, written in any order and durable in any order; a feed that reads to the
contiguous point and then takes from its receiver of the ring (`ring_cap` 1 or 2, the oldest
lost to a full ring: `Lagged`), each step as the code orders them; any time, a majority's
bytes replace a readable batch (`Store::replace`, which fires), a batch is contested and
hidden from readers without a wake and settled with one (an earlier change's `LocalNode::contest` and
`settle`, read through `owner_end`), or the stream stops being the feed's (a move, a release,
a key refused when asked again, which wake; a key's lease that lapses, which does not).

| Invariant | Says |
|---|---|
| `DurableOnly` | A feed takes only batches its node holds durably ("Ack means durable", for readers) |
| `InOrder` | A feed takes each log in sequence, nothing skipped |
| `CurrentBytes` | A feed takes the bytes its node holds of the batch when it takes it, not ones it gave up |
| `HiddenNotServed` | A feed takes no batch a read would stop before (an earlier change's contested) |
| `HeldOnly` | A feed takes nothing once its stream is not its node's or its key is refused |
| `NothingMissed` | A feed waiting on its ring, with nothing in it and no wake, has every readable batch |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_livepush` (ring of 1), `MC_livepush_ring2` (ring of 2) | none | holds |
| `MC_livepush_speculative` | `DurableOnly`: pushed at the write, before the sync (a speculative multicast) | `DurableOnly` fails |
| `MC_livepush_behind_gap` | `TipOnly`: the batch just made durable is pushed even when it closes a gap in its log and so makes the batches after it readable | `NothingMissed` fails: nothing wakes the feed for the batches it released (the PR's own test found this) |
| `MC_livepush_ring_first` | `WakeFirst`: the ring beats the wake-up (the PR's first draft) | `CurrentBytes` fails: a feed slow to send has a batch in its ring that was replaced since, and sends the bytes its node gave up |
| `MC_livepush_lag_stays` | `LagReads`: a lagged receiver goes on taking from the ring | `NothingMissed` fails: the batch lost from the ring was the last of its log |
| `MC_livepush_gap_sends` | `GapReads`: a batch past the cursor's next is taken | `InOrder` fails |
| `MC_livepush_holds_once` | `HoldsEach`: `holds` and `feed_goes_on` only at the store's read | `HeldOnly` fails: a lapsed key wakes nothing |
| `MC_livepush_cap_once` | `CapEach`: no `owner_end` before a batch from the ring | `HiddenNotServed` fails: a contest wakes nothing |

`WakeFirst` was the finding. A slow feed (its connection full) had up to 256 batches waiting in
its ring; a replace (`replace_with`, an earlier change's majority) or a delete after their push woke it, and
the biased `select!` took the ring first, so it sent bytes its node no longer held, where the
store's read sends at most the batch it read before the change. Now the wake-up beats the ring:
the feed reads the store again, its cursor goes past what the ring holds, and the ring's copies
are skipped as sent. Test that failed first:
`node::model_live_feed::a_slow_feed_sends_a_batch_replaced_since_its_multicast_as_replaced`.
The other rules at the code: `direct_multicast_handles_gaps_folded_epochs_and_owner_logs`
(gaps, folded epochs, owner logs), `direct_multicast_delivers_identically_with_dedup_off_and_on_and_recovers_lag`
(the bytes after dedup's rewrite; a receiver 276 batches behind gets each once from the store),
`direct_multicast_enforces_holds_and_key_revocation`, the property
`direct_multicast_matches_store_read_cursor_across_writers` (what a feed takes is what a read of
the store gives, two writers, any order), and `store::model_watch` (the push and the wake-up
between them cover every batch a read gives more of; a ring only while the stream has a feed of
its own). Scenario: "With write caching, a subscriber that stops reading while 900 batches are
written gets each of them once and in order when it reads again" (`features/mesh.feature`).

`CapEach` against an earlier change's hidden set at the code:
`node::model_live_feed::a_caught_up_feed_holds_a_batch_past_a_contested_one_until_it_is_settled`
(a caught-up feed that took batch 1 from the ring before it was contested is not pushed batch
2 from the ring until batch 1 is settled, then is pushed it once; it fails with the live loop's
`owner_end` check removed: batch 2 pushed past the contested batch).

Not verified: retention on a batch from the ring (none:
it is the stream's newest, which a feed that read it before `expire` sends too); the ring's memory beyond its
bound (256 batches of the stream, refcounted, per stream with a feed of its own).

## A reader's cursor across writer starts: `CursorBound` (`private:crates/models/src/cursor.rs`)

an earlier change: every producer start is a new writer log, and a reader's cursor named each it had
read, for good. Past `MAX_CURSOR_LOGS` starts of a stream every node refused it, and the group
had taken its commit, so a reader resumed from there was refused too. Written before the
code. The reader folds (`Consumer::fold`, the function `fold`): per writer, every epoch at or
below a mark that the cursor does not name is read to its end (a cursor entry at
`store::FOLDED`; `store::position` reads it). A cursor then names, per writer, the mark, its
newest epoch and any older one not at its end: bounded by writer names, not starts.

One writer on three nodes, two epochs, every epoch sending at any time (a zombie that did not
die, a clock behind that starts an older epoch later, a retry of a dropped producer); batches
land, are replicated and repaired in any order; a node's reply counts as a copy, and a batch
is acknowledged once `Copies` replies counted it; nodes may start with nothing (`Wipe`: a node
added or replaced, a lost disk, a write-caching node's unsynced tail lost), retention may take
an epoch on a node (`Trim`), and a delete may reach each node in its own time. The reader
reads any node, and a fold asks each node in turn while all that goes on, then decides.

| Invariant | Says |
|---|---|
| `NoAckedSkipped` | Every acknowledged batch is delivered, or the cursor still reads it (but one a delete or retention took) |
| `Once` | No batch is delivered twice |
| `NoDead` | A fold names no epoch at or below its mark that retention took all of on every node: such an entry never moves, and the cursor grows past the cap again |

| Config | Rule turned off | Result |
|---|---|---|
| `MC_cursorbound` (4,352,749 states, 117 s; a node starts with nothing once), `Nightly_cursorbound` (2 batches an epoch) | none | holds |
| `MC_cursorbound_delete` (1,665,488 states, 44 s) | none; the stream deleted below epoch 2 | holds: epoch 2 is the name's next incarnation, which the deleted epochs do not fence (`Inner::set_floor` clears the cache, `Inner::newest` counts no epoch below the floor) |
| `MC_cursorbound_trim` (234,035 states, 5 s; 2 nodes, 1 copy) | none; retention on each node in its own time | holds |
| `MC_cursorbound_no_fence` | `Fence`: a node takes a batch of an epoch below the newest of its writer it holds durable (`Store::reserve_fenced`, for a client's append and a peer's replication) | `NoAckedSkipped` fails: a zombie's batch acknowledged after the fold is never read |
| `MC_cursorbound_counts_fenced` | `NoFencedCopy`: a fenced node's reply to a retry of a batch it holds counts as a copy | `NoAckedSkipped` fails: a node that starts with nothing takes a zombie's batch, its replication is refused, repair copies it to the fenced nodes, and the retry is a duplicate there: acknowledged after the fold |
| `MC_cursorbound_two_wipes` | none; two nodes start with nothing after a fold (`Copies` of them) | `NoAckedSkipped` fails: the rule's bound. That many nodes losing what they made durable loses acknowledged batches anyway |
| `MC_cursorbound_newer_here` | `AllNewer`: the newer epoch on the node read from only | `NoAckedSkipped` fails: the other nodes take the older epoch's batch |
| `MC_cursorbound_ends_here` | `AllEnds`: the end on the node read from only | `NoAckedSkipped` fails: a batch acknowledged on the two others is passed over |
| `MC_cursorbound_durable_ends` | `Pending`: a node's end without the batches it has reserved (`Store::ends`) | `NoAckedSkipped` fails: a batch reserved before the fence and durable after it is counted (the fence is checked at the reservation) and acknowledged after the fold |
| `MC_cursorbound_unnamed` | `NameUnread`: an epoch under the mark not at its end is not named | `NoAckedSkipped` fails: it falls under the mark unread |
| `MC_cursorbound_trim_named` | `TrimDone`: past the end by the reader's position alone, not the node's trim | `NoDead` fails: an epoch retention took is named at 0 for good |
| `MC_cursorbound_forget` (12,683,325 states, 27 s; retention on each node; 3 rounds) | none; `Forget` on | holds: an epoch dropped from the cursor is read from each node's trim on, and nothing below it is read again |
| `MC_cursorbound_forget_wipe` (1,208,556 states; 2 nodes, 2 copies, a node starts with nothing once; 3 rounds) | none | holds |
| `MC_cursorbound_forget_rounds` | `Rounds`: 2 rounds on 3 nodes | `Once` fails: a copy hops from a node not yet asked to one already asked in each round (A to B, then B to C), and each holder trims before it is asked |
| `MC_cursorbound_forget_rounds_wipe` | `Rounds`: 2 rounds on 2 nodes with a wipe | `Once` fails: a node retention emptied answers, starts with nothing, is repaired from one not yet asked, and gives the batch again |
| `MC_cursorbound_forget_read_between` | `AskThenRead`: the reader reads while a round is asked | `Once` fails: every node answers before the batch it then reads is there |
| `MC_cursorbound_forget_here` | `ForgetAll`: the node read from alone | `Once` fails: another node still holds the batch the reader read |
| `MC_cursorbound_forget_read` | `ForgetTaken`: the reader at the end, not retention | `Once` fails: an unnamed log is read from its trim, so all of it again |
| `MC_cursorbound_cap_hold` (9,369,976 states, 18 s; `Forget` on; a cap of no entry, so that one named is over it, as 4,097 are over a node's 4,096) | none; `Hold` on | holds, and `NoRefusedRead` with it |
| `MC_cursorbound_cap_no_hold` | `Hold`: the client reads with a cursor over the cap | `NoRefusedRead` fails: a node refuses the read (the cursor-writers scenario's "a cursor names at most 4096 writer logs: 4160") |

`Forget`: a writer that never comes back (a producer named after its pod,
say, so every rollout is a new one) is never fenced, so the fold never takes its log, and
the cursor named it for good. A cursor entry is where the reader stands; an unnamed log is
read from each node's trim on (`Store::read_cursor`, `past_gone`). So a reader may drop a log
when reading it from the trim on reads nothing it read: the client's `forget`, from `gone`,
drops a log above its writer's mark that every node (`ForgetAll`) trimmed to its end
(`ForgetTaken`; a node that does not know it holds nothing of it), by a round of answers per
node and one more, one after the other (`Rounds`), asked before the reader reads again
(`AskThenRead`: `poll_batches` folds, then reads). Why that many: a node takes a batch once
(its trim never goes back, and repair copies only from one that holds it), so a copy can hide
from a round, hopping from a node not yet asked to one already asked before the holder trims,
at most once per node, and once more for a node that starts with nothing (the one wipe
`MC_cursorbound` keeps). The client asks a round more only while the last still finds
something gone, and rounds of one set of nodes only. No wire or format changes:
`Control::Ends` already says each log's trim. A first version also required every node's trim
past the reader (a node that never held the log says (0, 0)); CI's acceptance run showed what
that costs: the logs of every writer that sent while a node was down stayed named for good,
997 of 1,000 in `cursor-writers.feature`. `Hold`: a cursor stays over the cap a node reads from
while retention has not taken enough of its logs on every node (more writers live than the
cap, a node behind, a node down that holds the fold up); the clients sent it anyway, and every
node refused the read. They send none over the cap (`poll_batches` in `clients/rust`, `poll` in
`clients/go`): the poll gets nothing, and the next folds again. Not verified: that a held
reader reads again. With more than `MAX_CURSOR_LOGS` writer logs live, none of which retention
took on every node, it reads nothing until retention takes enough of them (the model checks
safety only; the cap itself is its own decision). `NoAckedSkipped` with a node that starts with nothing
and 2 batches an epoch fails without `Forget` too (the invariant excuses a batch by a trim the
wipe resets), so that bound is not checked; 2 batches with retention, and 3 nodes with a wipe
(4 rounds), are over 9 GB of states, and not checked either.

The design follows: a reader can only fold what no node will take again, and nothing tells a
node an epoch is over but a newer one of its writer, so the fence is the rule the fold rests
on. A writer name is one producer at a time (as Kafka fences a zombie producer). The fence is
the newest epoch a node holds a durable batch of (`Inner::newest`: from the logs' frontiers
and the retired logs' records, so retirement, `Inner::restore`, a dormant stream and a restart
keep it). A node that starts with nothing has no fence until repair brings the newer epoch
back, so the fence alone is not enough (the review of an earlier change found it): with `NoFencedCopy`,
only nodes without the fence can count a copy of an older epoch after a fold, and `Copies` of
them must start with nothing for an acknowledgement. The alternatives looked at, a node
learning its fences from its peers before it takes appends and a mark that carries each
epoch's acknowledged end, need a request on the write path or a cursor per epoch again. The
nodes' own streams (`__`) are not fenced: no reader folds them, and a clock stepped back
across a restart gives the node's own writer an older epoch.

Hand-off (`hand_off_stream`) copies what the node that leaves holds, as repair does (the
`Repair` action, with a replicate whose origin has `proto::HANDOFF`): fenced, a node that holds
a newer epoch refused it on every pass and the leaving node never gave the stream up. That is
liveness, which this safety model does not check; `node::props_fence` does.

A fold is tried again before every read, at most once a second, while the cursor is near or
over the cap (`next_fold`, `client::props::a_fold_is_tried_again_near_and_over_the_cap`): a
fold a node down held up, or one that dropped little, was tried again only once the cursor
grew, and over the cap no read grows it. Not a model rule (a client's schedule, not an
interleaving).

At the code: `store::tests::model_fence` (no batch below the newest durable epoch of its
writer, new or held, across retirement, a dormant stream, a restart and a delete; repair is
not fenced; `ends` counts a reserved batch, says the fence and what retention took;
`the_node_s_own_streams_are_not_fenced`); `node::props_fence` (an append and a replicate of an
older epoch are refused, not a conflict; a hand-off's copy is taken); `client::props` (`fold`
against the rules with nodes that disagree, and `next_fold`); in
`crates/cluster/tests/sdk_model.rs`, `a_reader_reads_on_past_more_writer_starts_than_a_cursor_names`
(4,196 starts of one writer on three nodes with a reader throughout, its commit, a cursor kept
from before at 4,197 logs; it failed first on `main` with `a cursor names at most 4096 writer
logs: 4147`) and `a_reader_from_the_start_folds_away_what_retention_took` (it failed first
with the fold by position alone: 3,760 logs). The fence broke
`node::props_delete::a_deleted_stream_is_gone_for_good_and_a_new_one_of_its_name_works`, which
wrote epochs 1 and 2 of one writer interleaved: it now writes epoch 2 once epoch 1 is done.
Scenario `@cursor` (a node killed and started mid-churn; a cursor kept past the cap, refused
while a node is down, reads on once it is back). `clients/rust` has the same fold and the same
4,196-start model test.

Not modelled or not bounded: writers of a new name at every start (the bound is by names); a
stream moved after a fold (its new nodes start with nothing, as `Wipe`, and fewer than `Copies`
at once is assumed); a live feed's cursor (`MeshClient::tail` and the node's feed fold
nothing). The bound on the cursor's size is a property of `fold` (`NoDead` here, and the
model tests' bounds), not a model count.

## Memory bounds: the rules, and what cannot be a rule

`docs/MEMORY.md` lists everything a node's memory grows with. Where a bound is a rule of the
code it is checked after every step against a reference; resident memory itself is not such a
rule (below), and is measured by the memory suite (`features/memory.feature`: real nodes under
a cgroup limit).

| Rule | Check | Bound |
|---|---|---|
| After `Store::relieve`, the streams in RAM cost at most the budget, or every one still there cannot leave (a batch in RAM) or is the one it keeps (the dedup rebuild's current stream), which stays; what they cost is `Inner::held`, kept without walking them | `store::model_dormant`, operation `Relieve` (a budget of 0, 1 or 2 streams, keeping one of the two streams or none, between any of the model's other operations: reservations, writes in any order, deletes, trims, failed and in-flight checkpoints, crashes), and the store still answers every query as its twin that evicts nothing | 96 cases a PR, 2,000 nightly |
| An eviction at any moment loses nothing, a checkpoint in flight included | `Dormant` (`private:crates/models/src/store.rs`): `Evict` is enabled at any step (`MC_dormant`, `MC_dormant_evict_in_flight`), so the evictions `relieve` adds between passes are behaviours it already checks. No new action: `relieve` calls `Store::evict`, and `Node::pass` serialises its checkpoint with a retention pass's | as `Dormant` |
| A meter never admits more than its limit, admits whatever fits, lets a request larger than the whole limit pass alone, and gets back all it gave | `rpc::props::a_meter_never_admits_more_than_its_limit_and_gives_all_of_it_back` (a reference sum after every admit and release) | 256 / 2,000 cases |
| What a connection has queued is counted from before it is read or built until the socket takes it, never more than the meter, and nothing stays counted after | `rpc::props::a_connections_queue_holds_no_more_than_its_meter_until_the_socket_takes_it` (a socket that takes nothing, then everything) | 256 / 2,000 |
| A frame over the limit (`MAX_FRAME_BYTES`; `MAX_HELLO_BYTES` before the hello) is refused on its length, with no more reserved than a read's 64 KiB | `rpc::props::a_frame_over_the_limit_is_refused_on_its_length_alone` (lengths around both limits and any `u32`) | 256 / 2,000 |
| A request or a feed begun as its connection's reader ends is told the connection closed: registered, then checked (`RpcClient::raw`, `feed`), never left waiting a timeout or for ever | `rpc::props::model_a_request_begun_as_its_connection_closes_is_not_left_waiting` (the reader ends on another thread at every offset of a spin; after it has, the request is answered, the feed ended and nothing stays registered; failed first, both ways). It carries this race alone: `client::model_append_many` runs on a paused current-thread clock (a wall-clock deadline failed it on a stalled runner), where a close and a request cannot interleave. Not verified: the interleaving is drawn by a spin, not enumerated (no shuttle in `icecore-wire`) | 20,000 races |
| An event-time read keeps the first events in read order, within `limit` and its byte budget, with no hole, and never holds more than the budget and one event | `store::props_read` (events offered in any order, against all of them sorted and cut) | 256 / 2,000 |
| The requests a node holds are within `inflight_bytes` on the clients' side and the peers', one over it passes alone, and all of it is given back | `props_memory::requests_in_flight_hold_no_more_than_the_budget_and_all_complete` (`tests/cluster.rs`: 3 nodes over TCP, 6 connections of 24 appends at once, sampled throughout) | one run |
| A client's compressed append is charged its batches' raw lengths (what `client_refuses` decompresses) before it is served, within `inflight_bytes`, and given back; the raw length read from a header is the one `Batch::parse` holds the block to, and any bytes read without a panic | `props_memory::compressed_appends_in_flight_are_charged_their_raw_length` (`tests/cluster.rs`: 8 blocks of 1 MiB of zeros, ~4 KiB each, held at their fsync: charged 2 MiB and more, never over a 3 MiB budget), `proto::props::the_raw_length_from_the_header_is_the_parsed_one`; `features/memory.feature` (16 connections of 32 MiB blocks of zeros, bound 124 MiB: 137 MiB peak before on 4 cores; after, the Enterprise node 79 in CI and 102 to 108 under a cgroup, the Community node 65 once glibc gives the buffer back, `large_blocks_back_at_once`) | one run; proptest's default cases |
| A reader that stops reading stalls only itself and loses nothing when it reads again | `props_memory::a_reader_that_stops_reading_stalls_only_itself_and_loses_nothing` | one run |
| The streams in RAM come back under the budget with no retention pass | `props_memory::streams_leave_ram_between_passes_once_they_cost_more_than_the_budget` | one run |
| A connection carries at most `MAX_FEEDS_PER_CONN` feeds | `props_tokens::a_connection_carries_a_bounded_number_of_live_feeds` (as before) | one run |
| The index's entries (`Store::index_stats`, `icecore_index_entries`) are those of what is retained and of the segments the log still has, never of what retention dropped: batches in RAM and pending ones exactly; a log's and a stream's ranges only for segments the log holds a record of theirs in, and for every one a batch is retained in; the LSNs never served again only until their segment is dropped. Writer logs count every log ever seen (not bounded: `docs/MEMORY.md`, finding 16), and one that holds nothing in a sealed segment keeps no room for ranges | `store::model_index` (writers replaced by new epochs, a stream kept through the cap by the cleaner's copies, segments dropped, trims, a batch durable late: against a reference of the retained batches and the log's records after every step), `node::props_metrics::the_index_s_entries_are_counted_by_kind` for the series | 96 cases a PR, 2,000 nightly |
| Decoders allocate nothing on a claimed count or length | as before: `proto::props`, `summary::props`, `node::props` (any bytes), and Kani's `decode_is_total_and_bounded` for a record | see those sections |

The index's counts are read under the store's lock and change nothing: no protocol, so no protocol
model. What a writer log costs in bytes is not a rule either: `tests/capped_memory.rs` measures
it with a counting allocator against a budget.

No protocol model was added for the meters. They cannot deadlock by construction, and that is an argument,
not a model: a client's request waits for the clients' meter and then, at most, for replicates
to peers; a replicate waits for the peers' meter and then for nothing on another node; a
control request gives its bytes back before it waits for its connection's room; and nothing
waits for a meter while holding room of the same meter except a feed, which holds only its own
read-ahead. The interleaving that is new, an eviction between passes while streams wake, is the
one `Dormant` already has.

## How long a revoked key is taken: `KeyLease` (`private:crates/models/src/control.rs`)

**Models.** The control plane's log as one sequence of committed commands (the library's
business), nodes that may be cut off from the leader, a clock, and what each node does: it asks
the leader how far the log is committed, is answered at any later time with what is committed
then, applies its copy up to the answer at any later time, and takes a key that its copy holds
while its lease runs. One key, issued before the start (`Create = FALSE`) or at any time
(`Create`), revoked at any time after. A live feed
opened with the key is a request in progress: it stays open on its node and pushes at any later
time, and the node asks again before each push (`Recheck`) and ends the feed when the answer
is no.

**Abstracts away.** Raft itself (`openraft`'s; not modelled here), expiry times, several keys.
The clock: the model has one `now`, and every use of it is an elapsed time on one node (from
its question to its take), which the code counts on that node's monotonic clock. So a wall
clock stepped back or forward, and the difference between two nodes' clocks, do not enter the
bound (`tenants::model_lease::a_step_of_the_wall_clock_does_not_move_the_lease`). What is
assumed is the rate of each node's monotonic clock: drift over one lease stretches the bound by
as much, and a machine that is suspended (its monotonic clock stands still on Linux) takes keys
for what was left of its lease when it is thawed.

A gateway (`Gateway = TRUE`) asks a node whether the key is good whenever it has no answer it
may still go by, goes by a yes for `Ttl` ticks, and takes the key meanwhile. The node answers
yes, no or cannot say; with `CheckNo` a copy that would say no is confirmed with the leader
first (one step: the leader's answer holds every command committed before the gateway asked),
and a node cut off from the leader cannot say.

**Checks.** `Bounded`: no node takes the key a lease or more after its revocation was committed.
`GwBounded`: no gateway takes it `Lease + Ttl` or more after. `NoFalseNo`: no node tells the
gateway that the key is bad while it is issued and not revoked. The bug it keeps: a node's copy
is confirmed every quarter of a lease, so a key handed out just after its issue was committed is
missing from a copy whose lease runs, and that node, with the nodes that hold the key frozen,
told the gateway "no such key", which the gateway answered 401 for (`control.feature`, the
scenario of a key used before two nodes are frozen, failed 1 in 25 runs that way).

| Config | Bound | Result |
|---|---|---|
| `MC_lease` | 2 nodes, lease 2, 5 ticks (`SYMMETRY Perms`) | holds, 1,844,832 states |
| `Nightly_lease` | 6 ticks (`SYMMETRY Perms`) | holds |
| `MC_lease_none` (expect) | no lease: a node answers from its copy however old | `Bounded` fails |
| `MC_lease_from_apply` (expect) | the lease counted from when the answer was applied | `Bounded` fails |
| `MC_lease_feed_once` (expect) | a live feed allowed when it is opened and never asked again | `Bounded` fails |
| `MC_gateway` | 2 nodes and a gateway, lease 2, ttl 1, 4 ticks (`SYMMETRY Perms`) | both hold (with CheckNo) |
| `Nightly_gateway` | 2 nodes and a gateway, the key issued during the run, lease 2, ttl 1, 4 ticks, the two nodes taken as alike (`SYMMETRY Perms`) | `Bounded`, `GwBounded`, `NoFalseNo` hold, 30,801,178 distinct states, 8 min 21 s on 4 cores (the nightly job: all configs within 120 minutes) |
| `MC_gateway_for_good` (expect) | the gateway goes by a yes for good | `GwBounded` fails |
| `MC_gateway_issued` | 1 node and a gateway, the key issued during the run, lease 2, ttl 1, 5 ticks | all three hold, 324,338 states |
| `MC_gateway_stale_no` (expect) | no `CheckNo`: a node says no from its copy while its lease runs | `NoFalseNo` fails (asked before the issue, answered, the key issued, the answer applied, the gateway asks) |

**Code.** `control::Plane::confirmed`, `scope` and `said` (CheckNo: its `since`, with the
`Control::Scope` answer in `Node::answer`, which confirms the copy before a no),
`node::props_tokens::a_node_says_no_of_a_key_only_from_a_copy_confirmed_after_it_was_asked`
(fails on the code before CheckNo), `consensus::Consensus::confirm`,
`Node::authenticate` and `Node::allow`, `Node::feed_goes_on` (Push, in the three feed loops).
`node::props_tokens::a_feed_open_with_a_key_ends_when_the_key_stops` and
`props_control::a_revoked_key_s_live_feeds_end_on_every_node` (`tests/cluster.rs`: the stream's
nodes and the nodes that carry their feed) check the feeds. `tenants::model_lease` takes the model's steps against
`Plane`; `node::props_tokens::a_tenant_s_key_opens_its_streams_while_the_node_s_copy_says_so`
and `props_control` in `tests/cluster.rs` check the node; `features/control.feature` checks
three processes: one of them down when the key is revoked, and one alive and cut off from the
others (they are stopped with SIGSTOP), which must stop taking the key by itself and take it
again when they run. `tenants::model_lease` asserts the model's own rule at every take
(`Good`: taken exactly while the node's lease runs and its copy holds no revocation), so it
fails for a plane that takes nothing as for one that takes too much.

CheckNo is one step in the model (the node's question to the leader, its answer, the copy
applied and the node's answer to the gateway) and several in the code (`Node::control`: the
copy read, `Consensus::confirm`, the copy read again). The abstraction is safe because what
the step's outcome rests on holds of the code at every interleaving: the copy's lease runs
from the instant the question was asked, before the read index (`Plane::confirmed`), so a
copy that answers stands under no longer a lease than the model's; a no is said only from a
copy whose question was asked after the gateway's came (`said` with `since`), so it holds every
command committed before that, which is all the step assumes; and whatever happens between
the two reads (another confirmation, a revocation applied, the first read's no turned to a
yes, or the yes to a no from a copy older than the question), the answer is the second read
alone, which is a yes within the lease, a no under the rule, or cannot say. A confirmation
that fails or takes `SAY_NO_MS` leaves the copy as it was, and the answer cannot say.

Not verified: `NoFalseNo` over two nodes at a PR's bound (the PR config has one: the gateway
asks one node at a time, so the second adds no answer it could be given, only a cut-off node to
pass over); `Nightly_gateway` checks it over two, 30,801,178 states in 8 minutes. A client of a node itself,
not of a gateway, is not covered by CheckNo: `Node::authenticate` answers a key its copy does
not hold "bad token" (it does not confirm on a hello), so a key presented to a node directly in
the quarter of a lease after its issue can be refused there until that node's next
confirmation. Nor is a cluster in a rolling upgrade: a node of an older version says no from
its copy unconfirmed, and the gateway, which now ends its question at a no, believes it. A
node that keeps no control plane says no of every key (`control = false`): the nodes of a
cluster keep it all or none. The new acceptance scenario (a key issued, then every node but
one frozen) failed 6 of 8 runs on the code before CheckNo with the 401 (the node's copy was
confirmed after the issue in the other two) and passed 6 of 6 after. A key the nodes take at
once after its issue can meet a node that has not confirmed its copy since it started, which
answers a request about a tenant's stream "waits ... ask again" (`Node::class_unknown`, as
before); the gateway's own wait for a key used to hide it.

## The control plane's log: `consensus::props`, `consensus::model`

`crates/cluster/src/consensus.rs` replicates the control plane's commands (`control::State`) with
openraft 0.10.1 (`private:results/control.md`). The protocol is the library's; what is ours is the log
and vote on disk, the state machine and its snapshots, the messages, and the two things a node
asks: commit this, and is my copy current (`KeyLease`'s Ask, Answer and Apply).

| Property | Check | Bound |
|---|---|---|
| A file of records reads back what was written; cut anywhere, the records that were whole and nothing else; a write of several records torn in its first (zeros where it should be, or damage and then zeros) is cut off there; a flipped bit before the last record is refused (whole records follow it), in the last record the record is cut off; no bytes panic | `consensus::props` (`a_file_reads_back_or_is_refused`) | 256 cases, 0 to 8 records (20,000 once, by hand) |
| A vote, entries, a truncation and a purge the log answered for are there after it is dropped and opened; a torn end is cut off and appended over; damage before the end, and a record of another format, fail the open | `consensus::props` (by example) | one run |
| A snapshot installed is the one a node starts from; a file that is not a snapshot fails the open | `consensus::props` (by example) | one run |
| Every node's state is the state the answered commands give in the order they were answered; a refused command changed nothing; a command with no answer is applied once or not at all; a node back from its directory holds what it held | `consensus::model` (3 and 5 nodes in one process, pairs cut, messages slowed, nodes stopped and opened, 1 to 60 steps) | 24 cases each on a pull request (400 each passed once) |
| A node that missed more than the log holds is sent the snapshot; the log's file does not grow with the entries; a cluster stopped whole recovers from snapshots and logs | `consensus::model` (by example) | one run |
| A node's lease runs from its question, not from the answer or its application: with the leader's answer 3 s late on the test's clock, the key is refused a lease after the question (`MC_lease_from_apply`'s rule; the test fails with the instant read after the wait, checked by hand). A node cut off cannot confirm, and takes keys no longer than a lease after it last asked; a revocation is seen after the next confirmation; a deposed leader can confirm nothing and commit nothing | `consensus::model` (by example, against `KeyLease`'s Ask, Answer, Apply; the lease is on tokio's clock, which the test holds) | one run |
| Bytes that are no message of this version are an error | `consensus::model` | 64 cases |
| The largest state there can be (`tenants::model`: tenants, keys and revoked ids at their longest are refused growth at `MAX_STATE_BYTES`, and what shrinks a full state applies) reaches a node as a snapshot in one message of at most a frame, over a wire that refuses more as the nodes' does; bytes that are no state are refused as a message | `tenants::model`, `consensus::model` (by example) | one run each |
| The library's storage conformance suite (`openraft::testing::log::Suite`) passes on this log and state machine | `consensus::model` | the suite |
| A node whose directory was replaced by an empty one helps elect no leader that lacks what it answered for, comes back as a voter through a leader stopped while it is a learner, and then votes and counts (`WipedVoter`'s steps, below) | `consensus::model` (`a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for`: fails on the code before the learner rule, node 1 answering without the committed key) | one run |
| The histories above with a node's directory wiped (`Op::Wipe`, one at a time), each node a voter again at the end | `consensus::model` | as above (100 each passed once) |
| A store of format 2 is read and marked 3; a store of another format is refused | `consensus::props` (by example) | one run |
| A proposal whose entry the library discarded (`LogEntryDiscarded`: another leader's log took its place here) is asked again, and a refusal then is an outcome unknown, not the command's answer: with the entry on one other node of five, elected and committing it after the asker's was discarded, the asker is told no "the tenant exists" for its own create (`an_entry_discarded_and_committed_elsewhere_is_no_refusal`; failed first, 24 of 24 runs, before `write_local`'s rule); one asked again and applied is done (`props_control::a_command_through_a_follower_waits_for_a_slow_commit`, which a first version, answering every discard as unknown, failed 3 of 3, and, without the timing that test needs, `an_entry_discarded_and_never_committed_is_asked_again_and_done`: the entry on a deposed leader alone); only a discard is asked again: a proposal no majority takes is unknown after `PATIENCE`, not twice that (`a_proposal_no_majority_takes_is_unknown_after_patience_and_no_more`, the mutant asking again on any error caught) | `consensus::model` (by example, against `Propose`'s Discard and Apply), `props_control`, and `Propose` below | one run |

The model test runs under tokio's paused clock: elections and timeouts take no real time and
do not depend on the machine's load; the files and their `fdatasync` are real. No bug found by
these tests in the code as first written; with the checks, the writes, the application of a
command, the question to the leader and the snapshots each taken out, seven of the nine fail
(the two others, the suite and the snapshot file's test, do not reach those lines).

No protocol model of the replication, and why: the protocol (elections, log matching, commit,
membership, snapshots) is openraft's. The rules that are ours are modelled: how long a node may
answer from its copy is `KeyLease` (`Consensus::confirm` is its Ask, Answer and Apply, and
the lease test above checks the code against it by example), how a node that lost its
directory comes back is `WipedVoter` (below), and what a proposal is answered is `Propose`.

### A proposal and its answer: `Propose` (`private:crates/models/src/control.rs`)

**Models.** One command proposed once through one node (`Consensus::propose`, `ask`,
`write_local`): each ask is refused before an append (`ForwardToLeader`: nothing done, asked
again), applied (the asker gets its answer), discarded (`LogEntryDiscarded`: asked again once by
the node that asked, which knows it was; asked again on the leader that discarded it, the ask
outlived the asker's and appended after later commands, which
`three_nodes_agree_with_what_was_answered` found), or not answered in time (`PATIENCE`); an entry discarded or not
answered may be committed by a later leader, or dropped everywhere, at any step after.

**Abstracts away.** Raft (the library's: what an ask can come to is all that is kept), other
commands, other askers, and the client's own retries after an outcome unknown (the command
line and the tests' `commit` take a refusal of a command done before as done).

**Checks.** `NoFalseRefusal`: the asker is never told its command was refused (it is proposed
once and nothing else does it: a refusal is of its own first time). `DoneIsDone`: an asker told
done was applied. `AnsweredWhenKnown`: an asker is told the outcome is unknown only after no
answer in time, a refusal that may be of its own doing, or a second discard (the ceiling of
asking again once); an ask applied after a discard is done.

| Config | What | Result |
|---|---|---|
| `MC_propose` | the rule as built: a discarded entry is asked again once, on the node that asked; done is done, a refusal (or a second discard) is an outcome unknown | holds, 70 states |
| `MC_propose_reask` (expect) | the code before: a discarded entry read as "not the leader", asked again, and its answer taken | `NoFalseRefusal` fails: the entry is committed elsewhere, the second ask is refused as done |
| `MC_propose_unknown` (expect) | this rule's first version: a discarded entry an outcome unknown at once | `AnsweredWhenKnown` fails: an entry discarded and never committed, whose next ask would be applied, is not answered |

Not verified:

- **A real crash.** A stop in these tests is a shutdown or a dropped value in a process that
  lives, so the page cache survives: that every answer follows an `fdatasync` is by reading
  `LogInner::write` and `replace`, and by the test that drops the log without a flush.
  `features/control.feature` kills a `icecore-node` that keeps the control plane (SIGKILL: the
  process dies, the page cache does not) and starts it on its directory, its log ending in a
  write that never reached the disk; a power loss is not tested.
- **The file's decoder under Kani** (`records`): its one Kani harness is the entitlement's
  (below), whose decoder has no serde; this one's property test above is its check.
- **Dropping a `Consensus` without `shutdown`**: believed to stop the library's tasks (its
  handle closes the channels they read), not tested.
- **The rate of a node's monotonic clock** is `KeyLease`'s assumption, not this module's
  (wall clocks and skew between nodes do not enter the lease).
- **A torn write whose later records reached the disk whole and whose first did not**: read
  as damage (a frame does not name its write), so the node refuses to start; `records` says
  what would tell them apart.
- **A tail of records that were synced and then lost** (a drive that lied about its flush,
  damage at the end of the file): read as a torn write and cut, so the node starts having
  forgotten entries or a vote it answered for. Nothing in a frame tells the two apart; it is
  `WipedVoter`'s hazard on a smaller scale, and the learner rule does not see it (the
  log is not empty).
- **A snapshot's delivery in time**: the follower has `SNAPSHOT_MS` (30 s) for a state of at
  most 12 MiB. Not measured at that size; the model test sends one on a paused clock.
- **A state past `control::MAX_STATE_BYTES`** (12 MiB): there is none, a command that would
  grow it so far is refused, since a snapshot travels as one message. Sending it in parts is
  not built.

## A node that lost its control-plane directory: `WipedVoter` (`private:crates/models/src/control.rs`)

**Models.** One entry of the control plane's log and who holds it; a leader that appends,
replicates and answers for it once a majority of the membership's voters hold it; an election
by any majority of the voters, who refuse a candidate that lacks what they hold (out of reach
is any node left out); who has heard from a leader; one node whose directory is replaced by an
empty one, which then tells a first start of the cluster from its own directory lost, is
gated, made a learner, seen to hold the leader's log, promoted, told so, and ungated. Any
election can fall between those steps, and a leader can promote on a check a former leader
made.

**Abstracts away.** Terms and the wiped node's lost vote; the probe's answers are read at the
wipe (each node's answer what its directory holds, `loaded`, or less of the nodes opened again
as it asks) (what the others know only grows after it, and knowing more only gates); the membership
change's joint step (each change is one step); more than one entry; more than one wiped node.

**Checks.** `Durable`: an entry that was answered for is in the leader's log, whoever leads.

| Config | What | Result |
|---|---|---|
| `MC_wiped_voter` (expect) | the code before the rule: an empty node is a first start, a voter at once | `Durable` fails: the leader out of reach, the wiped node and the node that never got the entry elect that node |
| `MC_wiped_first_by_majority` (expect) | a first start if a majority of the cluster (the empty node among them) never heard from a leader | `Durable` fails: the node that never heard from the leader and the wiped node start afresh |
| `MC_wiped_known_by_vote` (expect) | a node says it heard from a leader by its committed vote, which it loses when it stands for election (Stand) | `Durable` fails: the two others stand, the wiped node takes it for a first start (the history test found it in the code first; `a_wiped_node_takes_no_first_start_from_nodes_that_stood_for_election` takes its steps, and fails on the code that read the vote) |
| `MC_wiped_votes_before_demoted` (expect) | the gated node votes (openraft's learners do too) | `Durable` fails: it votes, before it is made a learner, for the node that lacks the entry |
| `MC_wiped_probe_unloaded` (expect) | a node opened again while the wiped one probes answers as an empty one: the library's metrics, read before its core read the store (the code before `Consensus::open` waited for them) | `Durable` fails: both others are opened again as it asks, it takes a first start and elects the node that lacks the entry (the history test found it in the code first, a revocation answered and then lost; `a_node_answers_a_probe_with_what_its_directory_holds_from_the_moment_it_is_open` failed 3 of 3 on that code) |
| `MC_wiped_promoted_early` (expect) | the learner is promoted before a leader saw it hold the log | `Durable` fails |
| `MC_wiped_late` (expect) | the rule, the empty node a late node of the first start (it never held or heard anything), checking `Electable`: with the leader out of reach, the others can elect one | `Electable` fails: until a leader clears it, the late node is gated (then a learner), and the leader's loss is one failure too many |
| `MC_wiped_late_durable` | the same, `Durable` alone | holds, 396 states |
| `MC_wiped_learner` | the rule: a first start only if every other node never heard from a leader; gated, a learner, promoted once it holds a leader's log, ungated on the answer | holds, 570 states |
| `MC_wiped_careful` | the code before the rule, the empty node started only when every other node has the leader's log (the procedure `docs/ARCHITECTURE.md` had) | holds, 66 states |

**Code.** Wipe is `Consensus::open` (an empty store marked `meta["rejoin"]` before anything is
taken in, so a node stopped while it rejoins starts gated again; a store that holds only a vote
is not empty, `a_directory_that_holds_only_a_vote_is_not_taken_for_a_lost_one`) and `Consensus::settle` (the
probe: `Msg::Probe` of every other node, a first start only if every one answered and none
has an entry past its log's first or a committed vote; the log is the durable word, the vote is
lost when its node stands for election). The gate is `Gate` in `Consensus::receive` (no vote, no entries before
the probe settles; then entries only from the leader that cleared it, `Msg::Clear`) and
`enable_elect`. A leader whose replication to the node went further than the node's log
asks to hand its leadership to another voter rather than clear it: the library stops on a
follower's log gone back, and its reset of the replication (`allow_log_reversion`) raced a
purge in the history test. The hand-off reaches the voter it names (`Msg::Transfer`, the library's
`handle_transfer_leader`; a node that is rejoining refuses it, as it stands for no election,
and a hand-off is taken only from the leader it names, as the connection authenticated it:
`a_hand_off_is_refused_by_a_rejoining_node_and_taken_only_from_its_leader`, which fails with
either check taken out),
which leads within a heartbeat, not after an election timer
(`a_leader_that_cannot_clear_a_node_hands_its_leadership_to_the_voter_it_names`, which failed
while the network had no `transfer_leader`; `a_caught_up_follower_wiped_rejoins` pins the
rule). In a cluster of two there is no other voter, and the wiped node votes
for no one: the leader lets its replication to the node start from nothing, once
(`allow_next_revert`, `a_wiped_node_of_two_rejoins`), the reset the history test saw race a
purge in clusters of more; no history test runs two nodes. A `Rejoin` or a `Clear` is taken
only from the node it names, as the connection authenticated it
(`a_rejoin_or_a_clear_is_taken_only_from_the_node_it_names`). Demote, Check and Promote are `Consensus::rejoin_local`
on the leader (`change_membership` to remove it, `add_learner`, the replication wait as far as
the entry that made it a learner, `change_membership` to add it), asked by the node with
`Msg::Rejoin` until a leader answers that it is promoted; Ungate is the end of `settle`.
`consensus::model::a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for` takes
`MC_wiped_voter`'s steps on the code, then the rule's with the leader stopped while the node
is a learner; the history test wipes nodes among its faults.

The lost vote, which the model abstracts, is closed in the code by argument: a gated node takes
entries only from a leader no older than the newest vote among the answers of half the
cluster, itself not counted, and nodes gated themselves not counted either (their votes are
ones they do not remember; `consensus::props::a_gated_peer_s_answer_makes_no_floor`) (`Gate::Floor`: the leader that clears it is of at least that
vote). Every leader it helped elect was elected by a
majority, which meets every such half in a node other than it, whose vote is at least that
leader's; so no leader deposed before the wipe counts its answers, and it gives no vote until
it holds a leader's log. A first start keeps the same floor (`Gate::Fresh`: it votes and
takes entries at the floor and above) until its own vote reaches it, so a vote it forgot is
not given again lower. **The floor is not model-checked yet**: the
model has no terms, deposed leaders, partial answers or the half threshold, and the floor
(`Gate::Floor`, `Gate::Fresh`, `told`'s `kept.len() * 2 >= voters`) has no switch and no
failing config. Extending WipedVoter with them, two wipes among them, is a follow-up pull
request. No test in the code sets up a leader deposed by the wiped node's lost vote.

A rejoin's membership changes are made only under the leader that read the membership
(`Consensus::rejoin_at`, openraft's `Precondition::CommittedLeaderId`): a handler that
outlived its leadership would otherwise make a node promoted since a learner again, for good
(`consensus::model::a_rejoin_read_under_an_earlier_leader_changes_no_membership`, which fails
without the precondition).

**Costs and limits: a late node of a first start.** A node of the cluster's first start whose
probe round ends after the others have formed and committed sees a log, and rejoins as a wiped
node would: nothing tells the two apart (both have an empty store and are in the first
membership), and telling them apart is the hole the rule closes. Until a leader clears and
promotes it, the cluster tolerates one failure fewer: `MC_wiped_late` (the leader out of reach
with the late node gated is an `Electable` violation), while `MC_wiped_late_durable` shows that
no answered entry is lost. With a majority gated or learners (two of five late, say) and the
leader lost, no leader is elected until the gated nodes are cleared, which needs a leader: the
nodes wait for the old one, or for an operator. The window, measured in process (real clock,
real `fdatasync`, 40 first starts each, the late node's requests held back 700 ms): from its
decision to rejoin to its promotion, a median of 15 ms, at most 21 ms of three nodes and 221 ms
of five. It was 0.9 s (at most 1.3 s), the leader's replication waiting out the backoff it had
taken from the node while the node refused appends, gated; `Consensus::clear_local` resets that
backoff as it clears the node (`a_late_node_of_a_first_start_is_promoted_at_once_once_cleared`,
which failed at 1.7 s on the test's clock, and at 0.7 s without the reset). Clearing late nodes
unasked, at the leader's first commit, was rejected: it is a new step of the protocol, to be
modelled with its own rules, for a second once at a first start.

Not verified: two directories lost before the first is back beyond the unit test of `told`
(of three, the two wait for each other for good); a first start needs every node to answer once, by design, and is
checked by every test that starts a cluster, not by the model (it checks safety only).

**A tenant's quota (service plan, stage 10).** `Class::stored_bytes` is one more field of the
replicated state (the control model test's commands carry it, and the state's file
round-trips it); `gateway::Keys::over` is a sum of the nodes' answers remembered for a time.
It is checked by `http::model::a_tenant_over_its_stored_quota_is_refused_appends_until_it_deletes`
(HTTP door: refused at the quota, reads and deletes go on, taken again after a delete),
by `props_gateway::a_tenant_s_key_opens_its_prefix_through_the_gateway_until_it_is_revoked`
(frames door) and by the scenario in `control.feature`. No protocol model, and why: the quota is
no safety rule of the protocol. A gateway that is late refuses late, by a bounded number of
bytes (the tenant's rate times `quota_ttl`), and nothing acknowledged depends on it. The sum's
cache (one request asks when it is old, no answer is no sum) is checked by
`props::of_the_requests_that_find_a_sum_old_one_asks_and_silence_is_no_sum` in `private:crates/tenancy`. A
class changed after a key is issued reaches a gateway within `LEASE_MS + KEY_TTL` (11 s), the
bound of a revocation: the class comes with the node's answer about the key, which the gateway
holds for `KEY_TTL`. (The gateway tests commit a tenant's class before its key, so the key's
first answer carries the quota.)

**An early seal (service plan, stage 10).** `Log::seal_active` is `SegmentRoll`'s roll,
taken before the segment is full: the model's roll does not depend on how full the segment
is, so its steps and crash points are the ones checked (`MC_roll`). What the model does not
have is the cut of the sealed file to what it holds, done after the roll: a crash before it,
or a cut that fails, leaves a sealed segment of full size, which reads as any other. That
argument is checked by the storage log's model test (the step `Seal`, with reopens), not by
a protocol model. The node's side (who seals, the bound, new streams waiting) is checked by
`node::props_memory` and `wal::model::an_early_seal_waits_for_a_spare_segment`; no scenario
reaches the bound (it takes 1,000 segments), and `icecore_streams_crowded` is read only there.

## Hardening tests on real processes (service plan, stage 14)

What this stage adds is mostly tests of the product as it is, so most of it is acceptance
scenarios and a checker, not models. Each part says what it checks and what it does not.

### Upgrade and rollback: `features/upgrade.feature`

Real `icecore-node` processes of two releases in one cluster (`docs/ARCHITECTURE.md`,
"Upgrading and rolling back"). No model: nothing in the product changed, and what is tested
is two builds' agreement on formats, which only the two builds can show. The scenarios
could fail: against the release before the summaries' format 4 the rollback step failed
(`node 1 exited during startup: streams database: the checkpoint does not decode`); that
pin (`0203dd9`) and its scenario are gone with the formats before the parent of an earlier change, the
oldest release pinned now. Not checked: any pair of releases but the previous one and this
one; the pin to the release before frames (`3d6b411`) and its two scenarios are gone with
protocol 0. No
release is tagged yet, so "the previous one" is a pinned commit, main before segment format 2
(`STAND_IN` in `private:scripts/previous-node.sh`). It was `origin/main` on a pull request and,
where `origin/main` was the commit under test (the nightly run, a push to main), its first parent;
once main held format 2 itself, a pull request's previous release served the format the scenarios
expect it to refuse, and they failed on every pull request (acceptance shard 2). What a rollout
across a release's worth of changes does is not shown until a release is tagged.

### Power cuts: `features/lostwrites.feature`

The first invariant, ack means durable, was tested only by killing processes, which
loses nothing a process wrote. These scenarios run real nodes on a filesystem that, at a
power cut, takes back every write no `fsync`/`fdatasync` covered and every directory entry
whose directory was not synced.

What was considered:

| Option | Privileges | Runs in the PR job | What it can lose | Cost |
|---|---|---|---|---|
| `LD_PRELOAD` shim (`tests/acceptance/lostwrites.c`, chosen) | none | yes (`cc`, on every runner) | each write since its file's last sync; directory entries since the directory's | 300 lines of C and Rust, no dependency |
| dm-flakey (`drop_writes`) | root, device mapper | no | every write from the moment it is switched on, synced or not: it models a dead disk, not a power cut | a loop device and a filesystem per node |
| dm-log-writes, replayed to a mark | root, device mapper | no | exactly the unflushed writes, at the block layer, filesystem journal included | the most faithful; a replay tool and a nightly job as root |
| FUSE filesystem | `/dev/fuse` (root in a container) | no | as the shim, without the interposition's gaps | a FUSE crate or libfuse: a new dependency |
| The storage crate's failpoints (`Failpoints`) | none | yes | nothing: they fail a sync or a step of a roll, they do not lose a write | already used by the storage tests |

The shim journals the bytes under each write before it is made, and a mark at each sync;
`lostwrites.rs::cut` puts them back after the kill. Its gaps, named in the C file: calls the
node does not make (writev, mmap, O_DIRECT, io_uring, fallocate, the *at() calls, relative
paths; a write the shim does not see counts as durable, which can hide a bug, never invent
one), unsynced writes kept as a prefix in order (a disk may keep any subset), and a new
file kept by its own fsync as by its directory's (ext4 and XFS in practice, not POSIX).

The scenarios could fail, as run here: with the group commit's `fdatasync` removed, a node
that lost power held 596 of the 600 batches it acknowledged; with the directory fsyncs
removed, it did not start again (a segment its manifest named was gone). Unchanged, every
acknowledged batch is there after every cut: one node, one node whose disk kept a torn part
of its unsynced writes (recovery truncated only the torn final group), three nodes all losing
power together, and a write-caching cluster where the node that lost power is refilled by
its peers. A write-caching node with one copy loses batches it acknowledged, as the
invariant's exception says; that scenario pins it.
Two write-caching nodes of three losing power at the same moment (a rack, a shared feed: the
correlated cut Jepsen's NATS 2.12.1 analysis lost acknowledged writes to) lose nothing the
third still holds: a batch is acknowledged once on all its copies' nodes, so repair brings
every one back. That scenario passed when it was written: it pins a promise the code already
kept, with no change to the code.

A full disk and a failing fsync (`features/diskfull.feature`) use the same shim: while a
switch file exists, a write that would grow a file and a new file fail with ENOSPC, or every
fsync fails with EIO. The node exits with status 70, does not start while the fault lasts
(its recovery seals the segment it was rolling, which needs room; an open fsyncs), and once it
is gone starts and is repaired whole. These acceptance scenarios cover fsync failure on real
processes (the permanently skipped `fsync-failure` harness stub was removed).

Not checked: real hardware (plan item R2's power cuts on the rented machines), the
filesystem's own journal, a disk that reorders or drops synced writes, and redb's files
beyond their writes and syncs.

### Jepsen: `jepsen/`

The Jepsen suite (`jepsen/README.md`) runs the real nodes, five or more in Docker and built from
the checkout (the Leader0 build, and the full build), under faults, and checks what a client
observes. Its client is a sidecar on the Rust SDK, so each operation is `ok`, `fail` or `info`
exactly as the SDK classifies it (an earlier change's outcome unknown and still in flight are `info`, a
refusal is `fail`). It covers six workloads. `append` is Elle's list-append, one key per writer
log, checked at serializable, with lost appends and per-log density and order. `set` and `order`
check that nothing is lost, nothing refused is read, nothing is stored twice, and logs are dense
and in order. `dedup` covers resends under one dedup id, byte-identical replays at a batch's
identity, and conflicts. `owned` covers fencing, one acknowledgement per position, and reads
that are prefixes of the log. `cursor` checks that committed positions never skip and never end
behind an acknowledged commit. Each runs under partitions (including a bridge, a ring and
isolated home nodes), SIGKILL with LazyFS losing un-fsynced writes (every killed node under
fsync, one at a time under write caching), SIGSTOP longer than every timeout, clock skew and
jumps (libfaketime), a disk filled past the write gate's reserve, membership changes
(`icecore-node place`) and whole-cluster restarts, alone and composed.

Bound: run time, not states. The standard suite runs 300 s a test, each fault alone and
composed under fsync, kills and the composed set under write caching, and is run by hand or
weekly (`private:.github/workflows/jepsen.yml`), never on a pull request. Elle at strict-serializable
is reported, not checked: a read covers what its node holds, so a read on a node not yet repaired
is stale by design. Expected findings (an earlier change's ceiling, stale reads, a second feed's copy stored
under a failover, write caching losing every copy's tail at once) are listed in its README.

Not covered: fsync failures (EIO), torn writes and bit rot, packet-level faults, the control
plane's replacement of a node, tenants and keys, the HTTP door and the Go
client (its README, "Not covered"). A run that finds nothing proves nothing beyond its schedule.

### Client-observed histories: `history::props`

`icecore_mesh::history::check` takes what clients did and saw (appends with their outcome,
reads of a node, deletes, lists, each with when it was invoked and completed) and returns the
first violation of the contract: a batch of another stream (`Stray`), a batch nobody sent or
with other bytes (`Phantom`), a batch every append of which was refused (`Refused`), read
twice (`Duplicate`), a writer log out of order (`Order`), an acknowledged batch missing from a
read made after repair, or there with other bytes (`Lost`), an append of unknown outcome on
one node and not another after repair (`Inconsistent`), two nodes with different bytes under
one identity (`Divergent`), a batch of a deleted stream served after the delete completed
(`Resurrected`), a list that names a deleted stream or misses a live one (`Listed`,
`Unlisted`).

A batch is its identity and its bytes, and byte-identical retries are one batch: it may be
stored if any append of it was acknowledged or has an unknown outcome, whatever the others
were told. `Refused` is only what a node guarantees left nothing behind: `Rejected` from the
first node asked. A `Conflict` is an unknown outcome to the checker: until rule
`conflict_stops` (`RefusedNotHeld`, above) the node that answered it had sent the batch to its
peers all the same, and a peer that lacked the identity stored it (reproduced by the Jepsen
suite and by `props_majority::an_acknowledged_batch_is_never_replaced_by_a_conflict_sent_
through_a_node_holding_it`); the checker stays conservative for histories of nodes from before
it. So is a refusal after another node was asked.

`history::props` (10 properties and 5 cases): the history of a reference run (writers,
refusals, unknown outcomes stored or not, deletes with a new epoch after, settled and
unsettled reads, lists) is accepted, and each mutation of one is refused with its reason: an
acknowledged batch dropped from a settled read, a batch repeated, two of a log swapped, a
batch nobody sent or with other bytes, other bytes on a second node, an unknown append on
one node only, a batch back after its delete, a list wrong either way; and every append's
outcome made unknown is still accepted (an outcome the client never learned binds nothing),
while a read batch whose every append is made refused is `Refused` (it passed first: it pins
the checker; a checker that took unknown for not stored, or refused for maybe stored, fails
it). The cases: times that
touch bind nothing; and three histories the checker passed until stage 14's review (each
test failed first, with `None`): an acknowledged batch whose identity every settled read
holds with other bytes (`Lost` matched identities), a refused batch that is read (`Refused`
was never checked), and a read holding another stream's batch (an item's stream was never
compared with its read's). `checking_a_load_s_history_is_not_quadratic`: ten times the
events take under 40 times as long (about 12 measured; the first checker, which the
harness's first run found quadratic, 105).

Used by the acceptance suite: the step "the clients' history checks out against what every
node serves" reads every stream the history wrote from every node (each batch recorded
under the stream the batch itself names) and every node's list of streams, and refuses a
history without an append. It runs after the kill, power-cut, full-disk and failed-fsync
scenarios, where every append is acknowledged and nothing is deleted (`Lost`, `Duplicate`,
`Order`, `Phantom`, `Stray`, `Unlisted` on real nodes), and after one scenario of
`features/mesh.feature` whose history holds what the others lack: five appends that were
never acknowledged (3 copies asked for while a node is down) and a stream deleted while that
node is down, then the node back and repaired (`Inconsistent`, `Resurrected`, `Listed`).
With the scenario's repair step taken out, the check fails on real nodes (`Resurrected`:
the node that was down served the deleted stream), so the recorded history can fail.

Used by the broker harness (`private:crates/harness`), on Icecore: every append its clients make
(`icecore::append`) and every read of a node (`icecore::read_node`, settled when `converge` saw
every node report the same frontiers twice) goes into a history, one per cluster a scenario
brings up, checked at the scenario's end ("the clients' history checks out against the
contract"). A batch's bytes are its `Batch::ident`, the CRC of what the client sent, which a
node's dedup keeps when it drops resent events (`icecore::tests`); an outcome is `Refused` only
for `Rejected` from the first node asked. (An earlier harness check with uid-only events was
removed as redundant with `verify`; this one names batches, their bytes and what each client
was told, which `verify` does not.) `full-outage-write-caching`, `retention-under-load`,
`compaction-under-load` and `writer-churn-cursor` are reported as not checked: their
acknowledged batches go by design.

Not checked: `Refused` on real nodes (no scenario records a `Rejected` append: `limits`'s
past-limit batches are refused by the encoder before they are sent, and its oversized raw
frame does not parse, so neither is recorded); which node served a read (`Read::node` is not compared with anything); event-level dedup,
retention and partial overlaps are outside the checker; it is not a linearizability
checker (a stream has no single order across writers until owned streams, S2-PLAN C1).

## A scrub of what a node holds: `private:crates/models/src/scrub.rs` (`Scrub`), `props_scrub`, `store::model_replay`

A disk can flip or lose bytes a node wrote long ago, in a segment nothing reads. Records are
self-validating, so a read of such a batch fails and nothing wrong is ever served or sent to a
peer (`Store::try_get` errs, and so does `Control::Fetch`); but nothing notices either, and
repair fetches only what a node lacks. An operator's scrub (`icecore-node scrub`,
`Control::Scrub`, `Node::scrub`) rereads from the disk every record the store still serves,
bypassing the tail cache (`Reader::read_disk`), and restores each that does not read from a
peer holding the bytes this node acknowledged: it logs them under the replacing key in the
damaged copy's place (`Store::restorable`, `Wal::append_replacing`, `Store::replace`), as
`yield_to_majority` does for a conflict. On demand only: no background pass.

**Models.** One batch identity on three nodes, two versions of its bytes under that identity
(a conflict), damage to any copy in a sealed or the active segment, repair of a node that lacks
it, a scrub, a restore from any peer, a restart. **Checks.** `NoSpread` (a damaged copy is only
on a node whose own disk took it), `KeepsAcked` (a node holds the bytes it acknowledged),
`NeverLacks` (a node that acknowledged a batch holds a copy of it), `StaysRestored` (a restore
survives a restart), `Restarts` (a node starts whose copies all read, or whose copy that does
not read is in a sealed segment), `CountsOnlyUnread` (a start counts as unread only a record the
store still serves).

| Config | Rule off | Result |
|---|---|---|
| `MC_scrub` | none | holds, 1,109 states |
| `MC_scrub_serves_damage` (expect) | `serve_validated`: a copy that does not read is served | `NoSpread` |
| `MC_scrub_any_bytes` (expect) | `same_ident`: a restore takes any peer's bytes | `KeepsAcked` |
| `MC_scrub_forgets` (expect) | `keep_until_replaced`: the scrub forgets the copy for repair to fetch | `NeverLacks` |
| `MC_scrub_replay_keeps_first` (expect) | `replay_keeps_replacement`: the code before this change | `StaysRestored` |
| `MC_scrub_no_seal` (expect) | `seal_before_restore`: the restore logged after a damaged record of the active segment | `Restarts` |
| `MC_scrub_rebuild_reads_all` (expect) | `rebuild_reads_live`: the dedup window's rebuild reads the record a restore replaced, and counts it unread | `CountsOnlyUnread` |
| `MC_scrub_rebuild_reads_all_refuses` (expect) | `rebuild_reads_live` and `rebuild_skips_unread`: as above, and the read's error refuses the start | `Restarts` |
| `MC_scrub_rebuild_refuses_unread` (expect) | `rebuild_skips_unread`: the code before this rule, the rebuild's read error returned | `Restarts` |

Three of the rules were found by tests first. `store::model_replay` (a restore step: the same
bytes under the replacing key) failed on the replay as it was, which kept the first of two
records of the same bytes, so a restart brought the damaged copy back. The scrub scenario's
restart failed on the dedup window's rebuild, which read the replaced record. `props_scrub`,
with a restart, failed on the active segment's recovery ("damage followed by a later group"):
a restore now seals a damaged record's active segment first, and says so if no spare segment
lets it (`Wal::seal`). **At the code.** `props_scrub` (in `crates/cluster/tests/cluster.rs`):
three nodes over TCP, any damage on any of them, a scrub of each in turn and a second round,
with or without a restart between, against a reference of what reads where; the scenarios in
`features/scrub.feature`.

**Not checked.** A damaged index file (the scrub's walk of the log errs, and says so); damage
to the batch a peer sends (refused by its checksum: `Batch::parse`); a scrub racing retention
beyond the cleaner's lock it takes. A node that starts with a damaged record in the active
segment followed by a later group still refuses to start (the recovery fails closed): the model
does not restart it. A damaged record of a compacted stream (`__positions`, the consumers'
positions, is one on every node) still refuses the start too: the compacted replay before the
dedup window's rebuild returns its read's error. Its skip is a separate change.

**A damaged record in the dedup window.** The window's rebuild at a start skips a record of a
sealed segment that fails validation (`Error::Corrupt`; any other error of the read, a disk's
I/O error, still refuses the start): it warns, naming the batch, counts it
(`icecore_dedup_rebuild_unread_total`) and the node starts (`rebuild_skips_unread`; before, one
flipped byte kept the node down until an operator wiped it). The copy still does not read, so
it is never served (`serve_validated`), and a scrub restores it. **The cost:** that batch's
dedup ids are missing from the window until it expires, so a retried event of it could be
stored twice within the window. Checked by `props_damage::a_restart_skips_a_batch_of_its_dedup_window_that_does_not_read`,
`props_damage::a_restart_refuses_a_dedup_window_it_cannot_read_for_an_io_error` (which failed
first on a skip of every error) and the scenario "A node restarted with a damaged batch in its dedup window starts, and a scrub
restores the batch" (`features/scrub.feature`), which failed first on the node's start.

## Session packs and range packs: retired in U6 (the design notes, O3)

The `PCPK` packs store (icecore-node's `packs.rs`), its models (`Packs`, icecore-models' `packs.rs`;
`PackRanges`, its `pack_ranges.rs`) and their tests (`packs::props`, `packs::model`,
`node::model_packs`, icecore-cluster's `model_packs` and `props_repair`'s packed head) are gone,
with no read fallback: nothing was released that wrote them. Their rules live on in the Tiered
model (`private:crates/models/src/tiered.rs`): Confirm as `confirm`, Reads as `reads`, Floor and
Recheck as the delete's floor and `remote_floor`, Ask as `ask_on_delete`, and an earlier change's
`a_node_behind_its_peers_takes_their_object_and_puts_none_of_its_own` as `adopt_first`
(`node::tests::model_archive::model_tiered::a_node_behind_its_peers_takes_their_pack_and_puts_none_of_its_own`).

What is left of them is refused, by name, never dropped: a config that names `packs`, or a class
that says `pack`, is refused at the start (`NodeConfig::parse`, `packs_gone`:
`node::props_config::a_config_that_still_names_the_packs_store_is_refused_by_name`, and
`features/object_store.feature`'s refusal scenario on the Community binary); a stream's summary
that says a log of it is packed (`LogSum::packed`, version 5's field, read and never written
but as 0) is refused wherever it is read, naming the packs store (`summary::PACKED`:
`summary::props::a_summary_of_a_log_in_the_packs_store_is_refused_naming_it`,
`summary::props::summaries_of_version_4_still_read_and_older_or_another_is_refused`). Each
failed first on the code before U6, which read both. Not verified at the wire: no scenario
starts a node on a summary a packs store wrote, which only a build of a release before U6 can
write (`private:scripts/previous-node.sh` builds main before segment format 2, which has packs; the
upgrade scenarios do not pack).

The port's find (`features/tiered.feature`, "A deleted session ... one that was down for the
delete too"): a node that learned of a delete after its peers had compacted the log's packs away
asked the store for the deleted log first, and answered "try again" for good, a cursor read and
an event alike. A deleted log is now skipped before the store is asked (`LocalNode::read_tier_cold`,
`LocalNode::tier_pack`): `tier::props_tier::a_cold_read_serves_nothing_of_a_log_deleted_before_or_during_it`
and `node::model_tier_events::a_tier_session_s_events_are_rebuilt_from_the_object_store` (each
with GETs failing after the delete) failed first.

## The off-site archive and a restore: `Archive` (`private:crates/models/src/archive.rs`), `node::model_archive`, `archive::props`

Modelled before it was built, twice. The first model was of each node mirroring its own
log by LSN; the owner then decided that the archive holds a batch once, and a tenant's
data in its own destination, and the model was written again for that before the code
(docs/ARCHITECTURE.md, "The off-site archive"; the first model and its rules, Keep,
Highest, Runs, Link, Drained, are in the history of an earlier change).

`Archive` is one writer log of sequences 1..B on the nodes of its list, and an object
store. A node holds a prefix of the log above its floor (what its retention trimmed), as
replication gives it. A node looks (Beat: it puts its heartbeat and lists the others',
`Dest::beat`) and goes by that look for its pass, as the code does: it archives the log
while no node before it in the list had a fresh heartbeat at its look; a heartbeat goes
stale at any moment (there is no clock in the model: Expire is the node down or slow for
longer than the bound, or the bound short). A pass asks the store where the archive ends, puts a chunk (a PUT that
arrives and is answered, arrives unanswered, is lost, or is answered and holds less than
the chunk), removes trimmed chunks and a deleted log's; a node crashes and starts; the
store damages or loses one chunk; and a restore, at any moment, reads what the store
lists.

| Rule | Config that turns it off | Fails | What happens without it |
|---|---|---|---|
| Confirm | `MC_archive_no_confirm` | Mirror | the cursor moves on a PUT that was only sent |
| Reads | `MC_archive_no_reads` | Mirror | an object that holds less than its name says is taken for a chunk |
| First | `MC_archive_no_first` | Single | every holder archives: a batch is in the store once per node |
| Resume | `MC_archive_no_resume` | Single | a node that restarts archives the log from its start again |
| Lapse | `MC_archive_no_lapse` | Ahead | a node whose heartbeat went stale goes on from its old cursor, below what the node that took over has put |
| Yield | `MC_archive_no_yield` | Ahead | a node goes on from its old cursor though the fresh nodes are not those of its last look, or one that was not fresh has beaten since (another may have archived meanwhile) |
| Begin | `MC_archive_no_begin` | Joined | a restore takes all that reads: what lies below a hole comes back, and a reader stops there |
| Lowest | `MC_archive_no_lowest` | Sound | trimmed chunks go in any order, and what a trim leaves is taken for a missing object |
| Verify | `MC_archive_no_verify` | Loud | a restore takes a chunk that does not read |
| Gone | `MC_archive_no_gone` | NoResurrect | a deleted log's chunks stay in the store |
| Handover | `MC_archive_no_handover` | Sound | a node new to the heartbeats acts at once while another is in a pass by a look that did not have it: that one puts under what the new archiver pruned, and a healthy archive is refused |
| Deadline | `MC_archive_no_deadline` | Sound | a node goes by its look after its heartbeat went stale, while another took over and pruned |
| TornNamed | `archive/MC_archive_torn_unnamed` | Listed | a restore leaves an object cut short (its size not its name's) out of the log's names: the newest chunk cut short lowers where the log ends, the only one hides the log, and a strict restore says it restored all (finding 7) |
| Bound | `MC_archive_no_bound` (under Caching) | Synced | under write caching a pass puts a batch written after its sync: the archive holds what a crash before the deferred fsync takes back from the node |
| Settle | `MC_archive_leave_unsettled` | NoResurrect | a node that drains (SIGTERM, Leave) removes its heartbeat with a put still in flight: the next node takes over at once and prunes or removes, and the late put lands under it |

Leave (added before the code: the config with Settle off ran with no violation, 173,539,880
states, until Leave was a step): a node that drains stops and removes its heartbeat, so the
next node of the list takes over at its next Beat rather than at Expire. It is Crash with the
heartbeat gone; with Settle (the node leaves only once no put of its is in flight) every
invariant holds, `MC_archive` with Leave at 18,391,176 states (65 s), `MC_archive_caching` at
30,256,656; the PR configs all pass (`icecore-models -- pr`, 514 cases). At the code,
`Archive::leave` takes the lock each pass holds for its whole length (`Archive::pass`), so
the pass in flight ends first and none begins after, then removes the heartbeat and clears the
look the export goes by (`archive::model::a_node_that_drains_hands_its_streams_on_at_the_next_look`,
failed first: the drain did not wait for the pass); `features/drain.feature` has the archiver
sent SIGTERM under a 60 s takeover bound and another node taking over within 20 s. The export
needs no rule of its own: in `ExportTakeover` the lease is not a safety rule (any node may
export at any time), and a drain only moves it sooner. A call that timed out may still land
after the node left, as after any lapse: the Deadline rule's assumption, unchanged.

`MC_archive_per_pass` (`\* expect: Fresh`) keeps the trace of a node that puts by a
look that no longer holds (another came, and waits for it): the overlap of a takeover,
one pass long, that Single and Ahead allow and the restore takes once.

The invariants: Mirror (what a node holds below its cursor, above every node's floor, is
in a chunk that reads), Single (no sequence is in two chunks unless a heartbeat went
stale or a node put by a look that no longer held: the owner's "one copy in steady
state"), Ahead (the cursor of an archiver whose look still holds, and that no node has
beaten past since, is never below what the store lists), Loud, Joined (the restored sequences have no hole), Whole, NoResurrect, Sound
(a restore refuses only what the store lost or damaged, or for an object cut short it lists:
whether a torn object's range was confirmed the object does not say, and a PUT cut short by
a crash makes a strict restore refuse until a pass removes it; `--lossy` names its
sequences), Synced (the archive holds only sequences a node holds fsynced), and Listed (a
strict restore that says it restored all covers every torn object's range, from another
chunk, or begins above it). The store's damage includes cutting a confirmed chunk short
. At the code, `node::model_archive`: a newest chunk cut short and a log's only
chunk cut short each fail a strict restore and are listed by a lossy one, a torn PUT's
range too, and the property's check (`check`) takes a refusal only where the store holds a
torn object; `features/archive.feature` (both).

Write caching (`Caching`, added for the codebase audit of 2026-11-27, finding 4): a node's
log has a written frontier (`len`, what it serves) and a stable one (`stable`, what is
fsynced); a pass's sync, at its Beat, makes what is written stable, a crash takes the
node back to what is stable, and retention trims only what is stable. A deferred fsync is
not a step of its own: it only makes more stable. The other configs run without it, so
their state counts are as before. `MC_archive_caching` (every rule on, under write
caching: what `MC_archive` checks but Single, and Synced) passes: 18,883,256 distinct
states, 253 s on 4 cores; without Bound, Synced fails at once.

With every rule on they hold: `MC_archive` (two nodes, a log of 2 sequences:
11,595,352 distinct states, 150 s on 4 cores); the fourteen PR configs, 6 min 37 s. Nightly:
`Nightly_archive` (two nodes, 3 sequences: 99,150,808 states, 24 min 29 s). Before
the look was modelled (one check of First at every Put) the same bounds were 5,423,600
states and three nodes of 2 sequences 50,089,740; with the look, three nodes of even one
sequence had 25 million states on the queue after ten minutes and growing, and are not
checked (Not verified, below).

**The model corrected the direction it was given twice, before any code.**

- Yield is the model's. The direction was: the first node of the list whose heartbeat is fresh
  archives, another takes over when that heartbeat is old, and each resumes from what the
  store holds. The checker's trace (`MC_archive_no_yield` keeps it): the second node archives
  while the first has no heartbeat; the first puts one, archives a sequence, and its
  heartbeat goes stale again; the second, which knew where the archive ended before,
  goes on from there and puts that sequence again. A node that is not the archiver, and
  becomes it again, must not go by what it knew. In the code a node forgets what it knew
  of the store when a node that was not fresh has put a heartbeat since it looked.
- A restore first took the log from where its newest chunk says the log begins, and
  refused if any sequence from there was in no chunk. the checker showed a healthy archive
  refused (Sound): the node trims further after its last chunk, the trimmed chunks go,
  and the newest chunk still names the older beginning. So a restore takes the run of
  chunks that reaches the newest sequence, from the newest chunk's beginning if that is
  above the run's bottom; it refuses for a hole only when the run's lowest chunk says the
  log went on below it and the store lists chunks under the hole; and trimmed chunks are
  removed the lowest first, so that a trim never leaves that shape (Lowest).

**And once more, after the code, on review** (of 4c1465c): the model checked First at
every Put, the code once a pass. With Beat made the look the code takes, the checker found on
Nightly_archive's bounds a healthy archive refused (Sound, 16 steps): the second node
looks while the first has no heartbeat; the first starts, archives 2 and 3, trims and
prunes 2; the second, still in its pass, puts 1; the store lists 1 and 3, and the lowest
chunk of the run says the log began at 2. Handover and Deadline close it, and the code
has both (`a_node_new_to_the_heartbeats_waits_for_the_others_to_look_again`,
`a_pass_that_outlives_its_look_puts_nothing_more`). Yield took the code's form too: by
the fresh set alone, the checker showed the ABA of a node that came and went between two looks.

What the code is held to:

- `node::model_archive::a_restore_gives_back_what_the_nodes_hold` takes the model's steps
  on two real nodes of one list (segment log, summaries, retention, a `file://` store
  behind a fault switch): batches given to one node or both as replication gives them,
  each node's pass, a store that is away, a PUT unanswered or torn, each node's
  retention, a delete, a restart, a node that puts no heartbeat for longer than the bound
  and comes back. At any moment a restore of an empty node from the store alone is not
  refused (Sound), holds only batches that were appended (Loud) and of each log a run
  without a hole (Joined); once both nodes hold all and have passed, a reader of the
  restored log gets what the nodes' readers get, to the end (Whole), nothing of a deleted
  stream (NoResurrect), and no sequence is in two chunks unless a node was away or
  restarted (Single). 3,000 cases pass. It found one defect in the code: a log that
  failed while a node looked at everything was not looked at again until the next hour
  (`[Pass(1), Append(0, 1, 2), Restart(0), Tear(0), Pass(0)]`, in proptest-regressions).
- An example a rule in the same module: `a_batch_is_in_the_archive_once_though_every_
  node_holds_it` (First, Single, and the bytes: one copy), `another_node_takes_over_from_
  what_the_store_holds_and_gives_back` (Resume, Lapse, Yield, Ahead: the chunks are
  0..4, 4..8, 8..12 whoever put them), `a_chunk_counts_only_once_the_store_gives_it_back`
  (Confirm, Reads, the lag), `a_delete_and_a_trim_reach_the_archive` (Gone, Lowest,
  Begin), `what_retention_drops_while_the_store_is_away_is_counted` (Begin under a hole,
  and the count), `what_retention_drops_before_the_first_chunk_is_counted_or_said_unknown`
  (the count before any chunk, and a beginning the node cannot vouch for),
  `a_pass_puts_only_what_its_sync_made_durable` (Bound: a pass held after its sync while a
  batch is written under write caching puts nothing past the sync's LSN), `a_restore_refuses_an_object_that_does_not_read_or_is_missing` (Verify,
  Begin, and a name that is not the archive's), `a_batch_a_node_replaced_is_archived_as_
  it_is_now`.
- The destinations (not in the model: one log has one): `a_tenant_s_batches_go_to_its_
  destination_alone` (each store holds its tenants' prefixes and no byte of another's
  stream's name; a destination that is away holds up no other; one tenant restored alone;
  a tenant that names another destination is followed) and `a_destination_the_node_lacks_
  is_refused_and_never_replaced_by_another`. That no object holds two tenants' data is by
  construction: an object is a chunk of one writer log, under its stream's scope
  (`archive::props::a_stream_s_scope_is_its_tenant_s_alone`).
- `archive::props`: a chunk round-trips and refuses every byte flipped, every cut,
  another log, another range, another version, a batch missing or twice, and a beginning
  past its first sequence; a chunk's name comes back and sorts as its sequences; the
  parts of the control plane's state round-trip, each holds its tenant alone, and
  together they are the state.
- `features/archive.feature`, on real processes: the bytes in the store against the
  batches' (1.001 of one copy on three nodes); the archiver killed and another taking
  over within the bound; two tenants with a destination each, one away, one tenant
  restored alone; all disks lost, the nodes started again empty, and everything restored;
  an object damaged or missing; a log turned over while the store is away.

Not verified:

- **Liveness.** The model checks safety only: that every durable batch is archived in the
  end, while some node of its list stays fresh, is not checked (the checker could take a
  fairness property at these bounds only with the state space it already fills). In the
  code it rests on passes running every `interval_ms`, a look at everything that fails
  being taken again at the next pass while the logs the node knows of go on
  (`a_look_at_everything_that_fails_holds_up_no_log`), a listing's deadline being a
  page's, not the whole listing's, and the listing of the whole destination being a task
  of its own that passes do not wait for beyond their look (they go on beating and
  archiving), begun after a beat at which the node does not wait and used only if no
  takeover, lapse or end of a Handover came since (an epoch). The model's List is of one
  log: the sweep's listing and its order are not in it; the tests that hold the code to
  them are `a_destination_whose_listing_outlives_a_look_is_still_archived`,
  `a_listing_longer_than_the_takeover_bound_stops_no_node` and
  `a_look_at_everything_follows_the_beat_that_ends_a_handover` (the review of d9ca169:
  a listing taken before the beat that ended a Handover missed the other archiver's
  last PUT, and a deleted log's chunk came back).
- **Deadline's clocks.** The model's Deadline is the code's rule (no PUT in flight when a
  heartbeat goes stale: a call is made only if its deadline ends within the look). That
  the look, three quarters of `takeover_ms` by the node's clock from before its
  heartbeat's PUT, ends before the store's clock calls the heartbeat stale is assumed
  (the two clocks' rates within a quarter of each other), not checked;
  `a_pass_that_outlives_its_look_puts_nothing_more` holds the code to the rule with every
  call slowed.
- **Three nodes**, under the look: out of reach (above). Each rule's trace needs two;
  that a third changes nothing the two do is not checked.
- **Time.** The model has no clock. That a batch is archived within the lag, and after
  an archiver is lost within `takeover_ms` and a pass more, is that a pass runs every
  `interval_ms`, that a heartbeat is put first in each, and that the store's clock orders
  the heartbeats: the acceptance scenario measures a takeover (4.7 s with a bound of 5),
  and nothing proves it. A store whose clock runs backwards between two listings is
  outside what was thought of.
- **That the overlap of a takeover is one pass.** Ahead says an archiver that knows
  where the archive ends is not behind the store; a node that is taken for gone while it
  is in a pass goes on to the end of that pass (the model's Put has no duration).
- **That an acknowledged batch is in the archive.** It is in the archive once its
  stream's archiver holds it and has passed. An acknowledged batch is on two nodes
  (`Replication` (`private:crates/models/src/mesh_a.rs`)), and the archiver may be the third until repair brings
  it: the two models are not composed, and the lag of a node does not show what it does
  not hold yet.
- **A disk lost.** The model's Crash keeps the node's log. A node that starts on an
  empty disk removes nothing (it trims nothing it does not hold), and goes on from what
  the store lists: the acceptance scenario starts a whole cluster again on empty disks
  before the restore.
- **The destinations and the control plane's parts**: at the code only (above). A
  node taken for gone that puts an older state late is put over within the minute
  (`a_state_put_late_by_a_node_taken_for_gone_is_put_over_within_the_minute`). That a
  node's copy of the tenants has a destination's name before it takes a key of that
  tenant rests on the control plane's order of commands (`private:crates/models/src/control.rs`), not on this
  model.
- **A batch a node holds that no majority held** is archived by that node if it is the
  archiver, until `yield_to_majority` replaces it and the log is put again.
- **Other bytes under one identity** are not in the model (its batches have no bytes).
- **A restore beside a running cluster.** Restore is one step of the model: the store
  stands still while it is read.
- **Kani**: the mesh crate has no harness. `archive::props` and the libFuzzer target
  `archive` go the decoders' ways.

## Deletes followed to every copy: `private:crates/models/src/deletes.rs` (`Followed`, `FollowedDisk`), `node::model_followed`

The deletion bound (docs/ARCHITECTURE.md, "Deletes followed to every copy"). One stream on two
nodes, deleted once; each node's pass (the cleaner, the packs' removals, the archive's pass)
comes at least every `Every` ticks while it is up; a node down for the delete learns of it by
repair within `Repair` ticks of being back; nodes crash and restart, and the stores fail to
answer a removal. `Followed`: past `Bound` after the delete, nothing of the stream is in the
packs' store or the archive, nor on the disk of a node that is up; a node's time down since
the delete is added to its bound, the longest such time to the stores' (the first node up
archives), and a pass for each crash, restart and failure since the delete. With `Bound` 4,
`Due` 3, `Every` 2, `Repair` 3, 2 crashes and a failure (4.2 million states, under a minute).

| Config | Rule off | Fails because |
|---|---|---|
| `MC_followed` | none | passes |
| `MC_followed_no_rewrite` | Rewrite: segments go by retention only, as before stage 12b | `Followed`: a delete is never followed to the disk |
| `MC_followed_no_delete_time` | ByDeleteTime: the bound counts from when the node applied the delete | `Followed`: a node down for the delete learns of it by repair, and holds the bytes past its bound |
| `MC_followed_no_persist` | Persist: what is doomed in RAM only | `Followed`: a restart finds the floor in the summary and dooms nothing again |
| `MC_followed_no_seal` | Seal: the active segment is not sealed | `Followed`: an idle node's active segment never rolls |
| `MC_followed_no_retry` | Retry: a removal the store failed is dropped | `Followed` (with two failures): the objects stay |
| `MC_followed_no_sweep` | Sweep: a node that takes over archiving looks only at what it noted | `Followed`: the delete the archiver noted and did not act on is lost with it |

`FollowedDisk` has one node's disk in detail (the review of an earlier change): sealed
segments, the active segment and spare files that were segments (they hold what they held
until a roll writes over them), the node's own bounds dropping a doomed segment before the
rewrite is due, reads that fail during it, seals with no spare ready, a delete record from a
clock ahead, batches of a deleted log durable after the delete, and a roll that crashes between
its manifest and its cut (a sealed segment's slack, the re-review of an earlier change), and the stream
deleted again, its bytes on the disk or not. `Followed`: past the bound
(the node's time down, and a pass for each crash, start, failure and late batch added) no file
of the node holds the stream; `NothingElseLost`: no other stream's retained batch is dropped;
`Said`: while one may, the gauge says so; `Cleared`: nothing is doomed that no segment holds
(a step no segment clears says for good that a delete is not followed). Segments 2, skew 1, a late window of 3, a crash and
a failure, a clock of 12 (about 220,000 states, seconds).

| Config | Rule off | Fails because |
|---|---|---|
| `MC_disk` | none | passes |
| `MC_disk_no_clamp` | Clamp: the record's time as it is | `Followed`: a fast clock where the delete was made postpones the rewrite here |
| `MC_disk_no_late_time` | LateDeleteTime: a late batch doomed at its arrival | `Followed`: its rewrite comes half the bound after it |
| `MC_disk_no_remove` | RemoveDoomed: the node's bounds recycle a doomed segment | `Said`: a spare holds the bytes after the scrub, and the node says nothing is left |
| `MC_disk_no_residue` | Residue: only a rewrite scrubs the spares | `Followed`: the bounds dropped the doomed segments first, nothing is doomed, and a spare keeps what an earlier drop held |
| `MC_disk_no_residue_said` | the same | `Said` |
| `MC_disk_no_abort` | Abort: what does not read goes with its segment | `NothingElseLost` |
| `MC_disk_no_slack_cut` | SlackCut: the scrub cuts only the spares and the active tail | `Followed`: a sealed segment keeps what its recycled file held past its records |
| `MC_disk_no_slack_cut_said` | the same | `Said`: the residue is cleared while that slack holds the bytes |
| `MC_disk_no_held` | Held: a delete dooms the log as far as the stream's top ever was | `Cleared`: the stream deleted again after a pass removed its bytes dooms its old top, below the log's first LSN, and no pass clears it (CI's counterexample to `node::model_followed`, an earlier change's run) |

At the code, `node::model_followed` takes any mix of batches of three streams, deletes, waits,
passes and restarts on one node, and after each pass searches every file of the node's
directory for the bytes of each batch a delete made half the bound ago doomed: none may be
there (the active segment sealed, the files removed and not kept as spares), every other
stream is served whole, and the gauge says 0 exactly when nothing is doomed. With the rewrite
off, the seal off, the files recycled or the checkpoint's field not read back it fails. A
test with a node cap checks that a cap's drop still keeps its files as spares, and that a
delete's leaves none of the deleted log's bytes in any spare or recycled segment's tail. Two tests take
the review's blockers: the cap dropping a deleted stream's segments before the rewrite is due
leaves no file with its bytes, and the node says the spares are still to scrub until they are;
a record of another stream that does not read during the rewrite stops it, and once it reads
again the rewrite drops the deleted bytes and every batch of the other stream is served.
`store::props_doomed` checks the staircase (`Inner::doom`) against every delete kept, deletes
after a trim of the log's head among them (none dooms below the floor), and a
unit test what a delete dooms (the deleted log's last record, or the log so far for a log that
holds nothing). `node::model_archive` checks the archive's gauges, a restart included, and that a delete stays noted until the node has looked
at everything.

Not in the model:
- which records a delete dooms (the model's node holds its bytes or not): `store` unit test
  and `node::model_followed`;
- a node away for longer than its peers keep the delete's record (it never learns of it:
  `Delete`, Not in the model);
- what a store keeps itself (versions, replication), and a device's blocks under a removed
  file; spare files and a recycled segment's tail are the code's (`node::model_followed`'s
  cap test);
- Kani: nothing here decodes bytes from disk but the checkpoint's field, which
  `summary::props` round-trips and damages.

## A restore of the tenants: `RestoreTenants` (`private:crates/models/src/archive.rs`), `node::model_archive`, `tenants::model`

Modelled after an earlier change's acceptance run found it, before the fix. A restore of the tenants
(`icecore-node restore-tenants`) committed the commands that make each tenant's part of the
state one at a time, while the new cluster's passes archived that state again. One tenant,
archived whole to its destination by the cluster that is lost; the new cluster is lost at
any moment and restored again from what the archive holds then (`L` = 2). Kept: what a
restore takes of the tenant holds all the archive had of it.

| Rule | Config that turns it off | Fails | What goes wrong |
|---|---|---|---|
| Atomic | `MC_restore_tenants_one_by_one` | Kept | a pass between two commands puts a part without the key in the default destination (no destination named yet), home there by what it says and newer than the whole part: the cluster lost then is restored without the key |

`MC_restore_tenants_archive_first` (`\* expect: Kept`) keeps why the smaller change does
not do: the destination committed first sends the part without the key over the whole one.
With Atomic (each part one `Command::Restore`, all or none), `MC_restore_tenants`
holds: 9 distinct states, under a second. The code's model test loses the new cluster after
every command (`a_restore_lost_before_it_is_archived_again_keeps_the_tenant_s_keys`), and
its property any tenants anywhere (`a_restore_lost_anywhere_gives_back_the_tenants_the_archive_held`):
the property found the same loss of the deleted ids, the cluster's part, when each was
restored by itself, and a restore takes them as one command too. `tenants::model` checks
that the restore's commands make the state, that each is one part's, and that one refused
changes nothing.

What a restore takes from each part (findings 5 and 6): a tenant's part gives
that tenant alone, and the deleted ids are the default destination's, where a pass puts them
(`State::is_part_of`, checked in `Archive::tenants`); a part under one tenant's name that
names another tenant, or deletions, is refused (passed over with `--lossy`). A restore
`--from` a store given by url takes the config's archive's deleted ids for the tenants as
for the data. Checked by `archive::model::a_restore_takes_from_each_part_only_what_its_place_holds`
(a misplaced `_/control`, a part naming another tenant, a part naming deletions, and the
config's deleted ids, of all tenants and of one) and `features/archive.feature` (a forged
part refused; a restore of the tenants from an old copy brings back no tenant deleted
since). Not modelled: a check of one object's content, not an interleaving; RestoreTenants
is unchanged.

Not verified: a restore into a cluster that was given tenants of its own meanwhile, or
two operators restoring at once; the chunks' restore is `Archive`'s.

## A Community node's backup and restore: `private:crates/models/src/restore.rs` (`Restore`), `backup::props`

Modelled before it was built (the design notes, B2). `icecore-node-community backup`
writes a stopped node's every writer log to one file, a pack of the archive's format (`PCAP`
1 of chunks `PCAR` 2: no new format, and the decoders are the archive's, `walk_index` under
Kani); `restore` puts it back into an empty node. The model: two backup files of other
contents, 3 chunks each, one chunk of the first damaged or none, the restore killed at any
step (2 crashes) and run again with either file, and the node started at any point by either
edition. Invariants `OneBackup` (the node never holds chunks of two files), `NoPartialServe`
(it never serves some of a backup's chunks and not the others), `EmptyOnDamage` (a damaged
backup writes nothing) and `Finishes` (no end where the node neither serves nor restores).
The two files are of one length, so a name that is the length alone cannot tell them apart.
Under a second.

| Rule | Config that turns it off | Fails | What goes wrong |
|---|---|---|---|
| verify | `restore/MC_restore_no_verify` | EmptyOnDamage | a damaged chunk met after the first was taken: the node holds part of the backup |
| mark | `restore/MC_restore_no_mark` | NoPartialServe | killed after a chunk and before the marker: the node serves that chunk alone |
| unmark_last | `restore/MC_restore_unmark_early` | NoPartialServe | the marker gone before the last chunk, then killed: the rest never comes |
| refuse | `restore/MC_restore_no_refuse` | NoPartialServe | killed in the middle, then started: a marked node serves what it holds |
| refuse_enterprise | `restore/MC_restore_no_refuse_enterprise` | NoPartialServe | killed in the middle, then the same directory started by the Enterprise node (found in review of an earlier change) |
| resume | `restore/MC_restore_no_resume` | Finishes | killed in the middle: the node is not empty, refuses to serve, and is refused a restore |
| named | `restore/MC_restore_unnamed` | OneBackup | killed in the middle of one file, run again with another: the node holds both (found in review of an earlier change) |
| digest | `restore/MC_restore_named_by_length` | OneBackup | the marker before the audit of 2026-12-10, the file's length and a CRC-32C of its sealed index (the same for every index: a CRC over a message and its own CRC): killed in the middle of one file, run again with the other of the same length, the node holds both. Kept as that bug's counterexample |

The code (`icecore_node::backup`) names each rule where it keeps it: `verify` (the binary
checks every chunk before it opens the node), `restore` (the `restoring` marker written
durably first, naming the file by its BLAKE3 digest, which `verify` computes over the whole
file and hands the restore with the open file and its index (`Verified`), and removed after
the checkpoint; a marked node is refused a restore of another file, and one marked by the
older marker (version 1, without the `icecore-restore 2` prefix) is refused saying to empty the
directory), `unfinished` (in
`LocalNode::open_with`, which the Community `LocalNode::start` and icecore-cluster's
`Node::open_with` both take; the restore alone opens a marked directory, through
`LocalNode::open_restoring`). `backup::props` takes the model's steps at the real node: a
restore killed after any chunk is refused a start by either edition and a restore of another
file, and finishes when run again with its own
(`a_restore_killed_after_any_chunk_is_refused_a_start_and_finishes_when_run_again`); any byte
changed or the file cut anywhere is refused (`a_backup_with_any_byte_changed_or_cut_short_is_refused`);
a restore killed and run again with another file of the same length, of other streams or of
the same layout with other bytes, is refused and then finishes with its own file's streams alone
(`a_restore_run_again_with_another_backup_of_the_same_length_is_refused`, failed first: audit
2026-12-10), and a node marked by the older marker is refused any restore
(`a_restore_into_a_node_marked_by_the_older_marker_is_refused_saying_what_to_do`). No Kani proof
is added: no decoder of bytes from disk changed (the marker is compared whole, not decoded, and
the file's decoders are the archive's, as before); the digest is BLAKE3's (`blake3`, already
icecore-node's for `export`, now always);
an empty node restored holds every batch byte for byte and the reader group's position,
through a restart (`a_restored_node_holds_every_batch_and_position_of_its_backup`); a delete
holds across a backup and restore (the floors' log is in the backup:
`a_restored_node_refuses_what_a_delete_refused_before_the_backup`). The node's log keeps one
process on a data directory at a time (`icecore_storage::LOCK`: the node, a backup, a restore,
either edition: `a_backup_or_restore_of_a_running_node_s_directory_is_refused`). `features/community.feature` runs each
at the binaries: back up, wipe, restore, and read every acknowledged batch and the saved
position; a restore killed after its first chunk, both editions' nodes refusing to start, a
restore of another file refused, and the restore run again; a file with a byte changed or
cut short refused with the node left empty.

`EmptyOnDamage` holds per file read: the binary checks the file whole, then the restore reads
it again. A file changed between the two (swapped, or damaged on its disk) fails the restore
at the chunk that does not read, after the chunks before it were taken; the marker stays, so
the node does not serve them (`NoPartialServe`), and the operator runs the restore again with
a good file or empties the directory.

Not verified: a backup of a running node (refused: the node's log holds the directory), a node with a `packs` store (refused: its packed logs are in the store), and the
backup file's own write past `rename` and the directory's fsync (a backup killed before leaves
no file under its name, and its `.body` and `.part` files of its process beside it).

The archive's tenant seam (the design notes, "Clustering in Core"; a refactor of
`crates/cluster/src/archive.rs`, no change to the store's layout, the control part's format
(`PCAC` 2) or any rule of the Archive and RestoreTenants models above): what a pass and a restore
ask of the tenants is the `archive::Scopes` trait (each tenant's named destination, which are
deleted, which the node's copy knows, the parts of the state to put, encoded and never empty) and
`archive::Homes` (what a restore goes by), and `archive/tenants.rs` is everything that reads
`control::State`: `encode_control`/`decode_control` (still `archive::`), `Archive::tenants`,
`deleted`, `homes`, and `Scopes` for a `Node`. A cluster without tenants (Core's) answers none: every
stream goes to the default destination and nothing is put beside its packs; `object_store.destinations`
is accepted there and used by no stream (a tenant selects one). The same tests cover it as before
(`archive::model`, `node::tests::model_archive`, `features/archive.feature`, the `archive_control`
fuzz target and Kani's `archive::proofs`), moved lines unchanged.

## The audit log: `Audit` (`private:crates/models/src/control.rs`)

**Models.** The control plane's committed entries and a leader's entries not committed yet
(which an election drops); actions proposed, committed and applied; any node (a deposed
leader too) that appends an action's record to the tenant's audit stream and proposes its
drain; crashes that lose a node's memory, not the log. The audit stream is a set of batches
by identity: the same identity and bytes are stored once; it refuses the records of
`Refused` every time (a delete floor above them, other bytes under their identity).

**Abstracts away.** Raft itself (the library's, `consensus.rs`), several tenants (each has its
own count and stream: the rules are per tenant), refused commands (they make no record), the
bound on pending records, and the stream's own replication (`Replication`).

**Checks.** `NoneUncommitted`: every record is of a committed action. `AtMostOnce`: no action
has two records. `Kept`: every committed action is recorded or still pending in the state
or dropped (nothing is lost unsaid). `DropsRefused`: only a refused record is dropped.
`NoWedge`: no record the stream would take waits behind one it refuses. `NoWaitOnStored`: no
record waits behind one the stream already holds (the model's `Order`: a node appends a
tenant's records in order, each once the ones before it are in the stream or dropped, not
once their drains commit). Not checked: that a pending record is appended while a leader lives long
enough (`Live`; the model test's end and the scenarios check it).

| Config | What | Result |
|---|---|---|
| `MC_audit` | the rules as built, 2 nodes, 2 actions (one refused), 2 crashes or elections, records appended in order | holds, 897 states |
| `Nightly_audit` | the same, 3 of each | holds, 258,733 states |
| `MC_audit_waits_on_drain` (expect) | the drain before: only the first pending record is appended, until its drain commits | `NoWaitOnStored` fails: the second waits behind the first, stored, for as long as its drain does not commit (CI: `props_audit`'s delete never reached the stream on a control plane slow on its disk; `node::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow` failed first) |
| `MC_audit_wedged` (expect) | the first version: the drain goes in order and stops at a record it cannot store | `NoWedge` fails: the second action waits behind the refused first, for good (found in review; `props_control::a_floor_on_an_audit_stream_from_before_the_audit_log_wedges_nothing` failed first) |
| `MC_audit_no_outbox` (expect) | the proposer keeps the record in memory, not the state | `Kept` fails: it crashes between the commit and the append |
| `MC_audit_numbered` (expect) | the sender numbers the record | `AtMostOnce` fails: a new leader sends it again under another number |
| `MC_audit_drain_first` (expect) | the drain is proposed before the append is acknowledged | `Kept` fails: the drain commits and the appender crashes |
| `MC_audit_on_propose` (expect) | the record is sent with the proposal | `NoneUncommitted` fails: an election drops the entry |

**Code.** Propose is `Node::control`'s `Control::Tenant` and `Control::Delete` (`Node::logged`);
apply is `control::State::apply` (`Command::Logged`, `Drained`); Record and ProposeDrain are
`Node::drain_audit` and `audit_one`, with `control::audit_batch`; Skip is its tenants that
wait and its records dropped. Drain is `propose_drains`, beside the passes (one at a time):
a drain waits for the control plane's commit, up to `consensus::PATIENCE` on a slow disk,
and a record appended after it waited that long behind one already in the stream, per
pass (the model's `Order::Append` holds only with no drain between appends;
`node::props_audit::a_record_stored_holds_up_none_after_it_whose_drain_is_slow`, which now
checks the second lands within that deadline of the first, failed first at 5.0 s). `props_control::a_record_the_store_refuses_is_dropped_and_counted_and_the_others_go_on`
and `a_tenant_whose_audit_nodes_are_down_holds_up_no_other_tenant` (5 nodes, two down)
check it on the node; `node::props_audit` that a delete whose record is refused is not done,
and that a record stored whose drain does not commit (the control plane's commits held)
holds up none of its tenant's after it. `tenants::model_audit` takes the model's
steps against a reference (the applied commands in commit order: each tenant's records
numbered from 0), with a node that may append any pending record, crash, or drain only what
it was acknowledged for, and checks the three invariants, that a record says what was done,
that no identity is ever sent with other bytes, and that a leader that lives empties the
pending ones. `tenants::model_audit::only_a_tenant_s_command_is_recorded_and_the_pending_are_bounded`
has the refusals and the bound by example. `props_control::every_action_on_a_tenant_is_in_its_audit_stream_once_and_nobody_writes_it`
(`tests/cluster.rs`: 5 nodes, tenants whose streams the leader, whichever it is, holds and
does not) checks the node: every action once, in order, on every node, a delete recorded,
nothing for a stream of no tenant, a client's forged `Logged` or `Drained` refused, the stream
unwritable and undeletable, nothing pending at the end, with the first leader deposed alive (its
peer links cut) after the first records: no node that never led appends one
(`icecore_control_terms_led_total`, counted before a drain in a term; the model lets any node
append, and the code keeps it to a node that leads). The check before read the leader gauge
at the end, which a deposed leader reads 0 on, and failed once in CI on an early election
(it failed every time once the test deposed the leader). `features/audit.feature` checks it on
real processes with a node killed while the actions are taken and started again.

## The Enterprise entitlement: `private:crates/models/src/entitlement.rs`, `entitlement::props`, `node::props_entitlement`

**Models.** One node, a clock, and the entitlement file the operator mounts. The vendor writes
a signed file that expires earlier or later, a file nobody signed, none, or one the node
cannot read (the licence infrastructure is away). The node loads it at start and on its timer,
crashes (and forgets what it held), serves writes and reads, creates tenants, takes a list one
node longer, and drops a node (auto-replace).

**Abstracts away.** The signature itself (a file is signed or not: ring's ed25519), the
cluster (each node reads its own file; a list one refuses leaves it on its own, as
`Placement`'s node that has not learned), tenant isolation and durability (no step of
theirs reads the entitlement: `DataPathNeverRefused` is that), and the limits' race below.

**Checks.** `DataPathNeverRefused`: no write, read or start is refused because of the
entitlement. `ExpansionNeedsPolicy`: a tenant is created only while the last validly signed
policy the node read has not expired. `WithinLimits`: tenants within the policy's.
`KeepsLastPolicy`: a missing, unreadable or unsigned file takes away nothing the last valid one
allows. `NodesNeverRefused`: a list of nodes is never refused because of the entitlement (the
file's `max_nodes` is read and not enforced: a cluster of any size is Core), so a lapsed
licence never leaves the data with fewer copies.

The safest default for a missing or unsigned file is the model's to say: no policy, so
expansion is refused and the data paths are served. Refusing to start fails
`DataPathNeverRefused`; granting expansion fails `ExpansionNeedsPolicy`.

| Config | What | Result |
|---|---|---|
| `MC_entitlement` | the rules as built: 3 clock steps, files of 2 expiries, unsigned, missing and unreadable, 2 tenants allowed | holds, 180 states |
| `MC_data_asks` (expect) | writes and reads ask the entitlement | `DataPathNeverRefused` fails |
| `MC_start_needs_policy` (expect) | a node with no valid policy does not start | `DataPathNeverRefused` fails |
| `MC_ungated` (expect) | tenant creation does not ask | `ExpansionNeedsPolicy` fails |
| `MC_unverified` (expect) | an unsigned file is a policy | `ExpansionNeedsPolicy` fails |
| `MC_expiry_at_load` (expect) | the expiry is checked when the file is read, not at each expansion | `ExpansionNeedsPolicy` fails: the clock passes it between two reads |
| `MC_missing_grants` (expect) | no file at start grants expansion | `ExpansionNeedsPolicy` fails |
| `MC_drops_last` (expect) | a file that fails to load drops the policy | `KeepsLastPolicy` fails |
| `MC_no_limits` (expect) | tenants are not counted | `WithinLimits` fails |
| `MC_nodes_gated` (expect) | a list of nodes asks the policy | `NodesNeverRefused` fails: a lapsed cluster cannot take a node back |

**Code.** Load is `entitlement::Entitlement::open` and `reload` (the timer in `Node::open_with`);
the expansion check is `Entitlement::allows`, `create_tenant` (called from `Node::control`'s
`Control::Tenant` before a `CreateTenant` is proposed); `Node::adopt_list`, which the operator's
`Control::Place` and the lists learned from peers both go through, asks it nothing.
`entitlement::props` checks the file round-trips, that a customer's name is signed
whole or refused (one of no bytes or past 64, which its one length byte cannot say: an earlier change), that
any byte changed, cut or added is refused, that another key's file is refused, that expansion follows the rule spelled
out for any policy, time and counts (with and without a policy), and that a reload keeps the
last valid policy. `node::props_entitlement` checks a node: a tenant past the limit refused, and
a list past `max_nodes` taken; the file expired and read again on the timer; then a tenant
refused, an append, a read, a key for an existing tenant and any list served; and the gauge. Kani's `parse_accepts_only_its_format` (`#[cfg(kani)] mod
proofs` in `private:crates/cluster/src/entitlement.rs`) proves the decoder never panics on any 88 bytes
and accepts only its magic, its version and its own length. `features/entitlement.feature`
checks it on real processes: a file the vendor signs with `icecore-node entitlement sign` and the
tests' key as openssl writes it, an expiry, a file that can no longer be read (and a node
restarted then), and a node joining a lapsed cluster.

The vendor's side, `icecore-node entitlement sign` (the design notes), is
`Policy::issue`, `vendor_key` and `expiry_ms`: `entitlement::props` checks that an issued file
decodes under the vendor's key alone and that one expired when issued is refused, that an
openssl PKCS#8 key (its PEM checked against what `openssl pkey` writes) is read and a P-256 one
refused, and that an expiry is ms or a calendar date,
each date from 1970 to 9999 the day after the one before. Not verified: the CLI's argument
parsing and file writes (`src/bin`, which the formal gate leaves out); the scenario runs them.

The key a published image trusts is checked where the image is built: `image.yml` runs
`private:scripts/entitlement-check.sh` in each image it builds, a one-node config naming an entitlement
file (any file: a node with a key starts whatever it says), and fails on a node that refuses it
as built without a key. A release tag fails the job; main warns and publishes (a repository
variable sets the key). Checked to fail on a release build without the key and pass with one.

<!-- agents -->
## Agent conventions of the Rust SDK: `agent::props` in `clients/rust`

Mailboxes, request/reply, sessions and checkpoints (`clients/rust/src/agent.rs`) are
conventions over streams, reader groups, dedup ids and compacted streams, whose protocols are
the ones above: no protocol of their own, so no model of their own. `agent::props` checks
their two payload codecs: a message's correlation id, reply stream and body, and a checkpoint's
stream, cursor and state, come back as stored for any strings and bytes, a newline included;
any bytes decode or are refused without a panic; a message whose head is cut short is refused.
The `@agents` scenarios (`features/agents.feature`) check them against nodes: a mailbox across
the agent offline and a node killed, a reply matched among others, and a restart from the newest
checkpoint across a node killed. Not verified: `Consumer::reply` and `Client::restore` are
loops over `poll` and `latest`, reached by the scenarios only.

<!-- /agents -->

## A client's link to a node that failed: `client::props`

`MeshClient` (`crates/wire/src/client.rs`) keeps one link per node, dialled by one request at a
time, as a node keeps its peers' (`node/peer.rs`). A node whose dial failed, or whose link
closed or brought nothing back for a whole timeout, is marked down for 250 ms (`DOWN`): a
request skips it to the next node. Once that passes, one request dials it again; the others
skip it while that dial is under way rather than queue behind it. The ack is untouched: which
node a client asks first is free in every model (any node accepts any append, and a retry of
the same bytes elsewhere is a duplicate or a store).

**Found** (an earlier change). The harness's 3-node cluster under 20k events/s held 1%+ of appends
for the whole fault when the node they tried first was frozen, killed or cut off: p99 4.9 s,
3.9 s, 5.9 s. Every request queued on the node's link to dial it in turn, and a frozen node
takes the TCP handshake and never answers the hello, so the n-th request waited n timeouts.
Test that failed first:
`client::props::a_frozen_node_costs_an_append_at_most_a_dial_and_the_next_ones_nothing`
(16 appends at once took 4.8 s, 16 dials of 300 ms); scenario
`features/mesh.feature`, "Appends from many producers keep being acknowledged within the
failover timeout while the node they try first is frozen".

**Hedged appends.** A link that goes silent with appends in flight still cost each of them a
whole timeout (p99 1 s under freeze and isolate in the harness, the appends sent before the
client could tell). Now an append not answered within `hedge_after` (25 ms), or four of the
node's round trips if longer (`Link::hedge`, an average of its answered appends, late ones
included), is sent to the next node too, the very bytes, and the first answer that settles it
is taken. The attempt left behind runs to its end in a task of its own, so a node that never
answers is still marked down by its timeout as above. This is a protocol change between client
and nodes, modelled in `client/MC_hedge` and `mesh/MC_append_hedged` (table above), with a
config per rule that fails without it. A request that waited for another's dial of a node
that failed is told so, and does not dial it again: the attempts left behind at a frozen node
would otherwise dial it one after another, holding its dial for a timeout each
(`client::props::the_attempts_left_at_a_frozen_node_do_not_dial_it_one_after_another`). Not verified: the hedge
delay's adaptation (timing; no model has time), which
`client::props::a_node_known_to_be_slow_is_given_four_round_trips_before_a_hedge` reaches.
Test that failed first: `client::props::a_hedged_append_settles_as_the_nodes_tried_in_turn_say`
(an ack behind a silent node came after the 4 s timeout); scenario `features/mesh.feature`,
"Appends in flight to the node they tried first are acknowledged by another within a hedge
delay when it freezes".

## A pipelined producer: `Pipeline` (`private:crates/models/src/client.rs`), `model_window`

One writer log's throughput is its window over the round trip. The SDKs' producers keep up to
128 batches in flight, within 8 MiB of them (`MAX_IN_FLIGHT`, `MAX_IN_FLIGHT_BYTES`; Go's
`MaxInFlight`, `MaxInFlightBytes`); it was 8 batches, which held a log of single-event batches
to 8 a round trip (the market-data benchmark's unbatched profile: 41.6 s p99 at scale 1, the
queue in the client growing without bound). The window's size is no rule of the protocol: the
rules are what a producer does with the batches in flight, and the model checks them for any
window up to its bound.

**Models.** `Producer::flush` and `take_oldest` (Rust), `Flush` and `finish` (Go): one writer log,
three single-event batches, a window of up to 3; the nodes as one store of `(epoch, seq)`
slots, first content kept (which node an attempt reaches, a failover and a hedge are
`MC_hedge` and `mesh/MC_append_hedged`); an attempt's request or answer lost, `append` trying the
same bytes again or its deadline passing with the outcome unknown; outcomes taken in any order
(Rust's `JoinSet`, before) or oldest first; a refusal that lasts (a token revoked) or is the
batch's alone; the application sending a refused event again. Not modelled: the window's bytes
(they only make it smaller; `model_window` checks them at the code); the nodes' dedup window
(`DedupGap`, below: an event sent again under the dedup id of a copy stored past a gap was
dropped, unread); outcomes that never settle by a resend (a node of
an older protocol, a closed client, a panicked task: each ends the batch, `model_final` in
clients/rust, Go's `TestOutcomesThatNeverSettleEndTheBatch`); a wait dropped mid-resend
(`model_cancel`). A reader takes each epoch
from sequence 0 as far as it goes without a gap, the epochs in order.

**Properties.** `NoDuplicate`, `AckedAreRead` (once nothing is in flight or waits to be sent
again, every acked event is read), `InOrder` (what a reader reads, of the events never told
refused: the application sends those again, after newer ones).

**Rules.** `same_bytes` (an unknown outcome's batch sent again as it was), `resends` (sent again
at all), `new_epoch` (a refusal starts a new epoch from 0), and the fixes of the two findings
below: `oldest_first` (outcomes taken oldest first; one unknown at the deadline sent again in its
place, `ErrStillInFlight`/`Error::still_in_flight`, not behind the younger), `fails_younger` (past
a refused batch the younger of its epoch are told refused) and `unsure` (a refusal after an
attempt of the batch whose outcome was unknown is its outcome unknown, `ErrOutcomeUnknown`/
`Error::outcome_unknown`, and so for the younger).

| Config | Bound | Result |
|---|---|---|
| `MC_pipeline` | window 3, 2 losses, no refusal, the rules before the fixes | holds, 4,269 states |
| `MC_pipeline_new_bytes` (expect) | an unknown outcome's events sent again as a new batch | `NoDuplicate` fails |
| `MC_pipeline_gives_up` (expect) | an unknown outcome not sent again | `AckedAreRead` fails |
| `MC_pipeline_refused_alone` | window 1, a refusal of the batch alone | holds |
| `MC_pipeline_same_epoch` (expect) | the same, going on in the same epoch | `AckedAreRead` fails |
| `MC_pipeline_refused` (expect) | window 2, a lasting refusal, the code before the fixes | `AckedAreRead` fails: finding 1 |
| `MC_pipeline_refused_after_unknown` (expect) | window 1, a loss and a lasting refusal, before the fixes | `NoDuplicate` fails: finding 2 |
| `MC_pipeline_refusals` | window 3, 2 losses, a lasting refusal, the fixes | holds, 9,642 states |
| `MC_pipeline_refusals_once` | the same, a refusal of the batch alone | holds, 5,856 states |
| `MC_pipeline_refusals_any_order` (expect) | the fixes but `oldest_first` | `AckedAreRead` fails |
| `MC_pipeline_refusals_younger_acked` (expect) | the fixes but `fails_younger` | `AckedAreRead` fails |
| `MC_pipeline_refusals_sure` (expect) | the fixes but `unsure` | `NoDuplicate` fails |

**Found and fixed** (both before the window grew, and only where a stream starts refusing a
writer mid-flight, a token revoked; the window of 128 widened them). 1: a refusal while batches
of the epoch were in flight stranded the younger ones a node stored before it began: acked, past
a gap no batch fills (the Rust SDK's `Limitation:` in `acked` assumed the refusal refused those
too; it did only for those that arrived after it). Telling the younger ones refused was not
enough: a batch whose outcome was unknown at its deadline went to `unsent`, behind the younger,
whose acks were then told before its resend's refusal left them past its gap (the model's
counterexample with `fails_younger` and `unsure` alone). 2: a batch sent again after its outcome
was unknown, then refused, was told as storing nothing though its first attempt may have stored
it, so the application's resend was a second copy (Go's `append` said so within its own attempts
too; Rust's mesh client did not, by the hedge's `unknown_after_silence`). Tests that failed
first: Go `TestAnUnknownOutcomeIsSentAgainInItsPlaceAndNoAckAfterItIsTold`,
`TestARefusalAfterAnAttemptOfUnknownOutcomeIsTheOutcomeUnknown`,
`TestPastARefusedBatchTheYoungerOfItsEpochAreToldRefused`,
`TestARefusedBatchSentAgainAndTheYoungerAreToldTheOutcomeUnknown`; Rust `model_refusals` (the
same three rules; its tests could not be written against the `JoinSet` it replaces, and each
fails with its rule taken out). The Rust producer now takes outcomes oldest first, as Go's did.

**At the code.** `model_window` (Rust, proptest, 16 runs of up to 160 batches of 1 to 63 bytes
or 0.5 to 1 MiB, or of 100 to 200 small ones, to the count's bound) and
`TestABatchGoesAtOnceWhileTheWindowHasRoomForIt` (Go, 32 seeded runs, the same two kinds):
a batch goes at once while fewer than 128 are in flight and it fits 8 MiB with them (or none
is), and waits otherwise. Both failed first at the ninth small batch. An append task that
panics leaves no bytes counted in the window once none is in flight
(`a_task_that_panicked_leaves_no_bytes_in_the_window`, failed first: the window stayed one batch).

## Coalescing while the window is busy: `Coalesce` (`private:crates/models/src/client.rs`), `model_coalesce`

With no linger a batch grew only while the window was full, so at 128 batches a burst of
send-then-flush went as thousands of tiny batches and saturated each node's runtime thread (the
market-data benchmark: live replay p99 18 → 76 ms, saturation 684k → 54k msg/s). A window of 8
fixed that and gave back what 128 was for (one record a send: 16k → 47k batches/s). So the window
stays, and while any of a producer's appends is unanswered (`COALESCE_AT`, Go's `CoalesceAt`, 1 since an earlier change:
it was 8) what a flush is given joins one batch held, sent by the answer that leaves none
unanswered; with none unanswered a flush sends at once.

**Model.** `Producer::hold`, `Producer::attempt` and `Gate::launch` (Rust); `Producer.hold`,
`gate.send` and `gate.launch` (Go). Five single-event flushes and `k` 2; an attempt's answer on
its own task, interleaved with flushes; a lost answer, the batch sent again; a flush that finds
the window full (its bytes or batches, or a dedup id in flight) sends directly, past the batch
held. A batch is its first sequence and length, the bytes every attempt of it sends. Not
modelled here: each flush's outcome. A flush that joins the batch held keeps its own place in
flight (a rider, behind the batch's first flush, its outcome given at once), and outcomes are
taken oldest first, so a rider is told only once its batch's first has settled: acked if that was
(its events are in that batch), else past its refusal or its unknown outcome in a moved epoch,
which `Pipeline`'s `fails_younger` and `unsure` tell as they tell a younger batch stored past
the gap (`each_flush_of_a_merged_batch_is_told_its_outcome`, Go's
`TestEachFlushOfAMergedBatchIsToldItsOutcome`). The window counts batches, not riders; the bytes
bound counts both. Not modelled either: the batch limits (`model_coalesce` and `TestMergedBatchesKeepIdentityAndOrderAcrossRetries`
check them at the code), refusals and epochs (a batch held of an older epoch is sent as it is,
and told by `Pipeline`'s rules: it is the youngest in flight, taken oldest first as any other).

**Properties.** `SentNeverChanges` (every attempt of a batch is its first attempt's bytes),
`NoOverlap` (one event a sequence), `InOrder`, `NoStrand` (no batch held with fewer than `k`
unanswered: none would send it).

**Rules.** `seal` (a batch sent is no longer held), `contiguous` (events join the batch held only
while their sequence follows its own), `atomic_hold` (sending the batch held before and holding
a new one is one step under the gate's lock, as is an answer's check of `k` and its send: a first
draft of Go's `hold` let the lock go between them).

| Config | Bound | Result |
|---|---|---|
| `MC_coalesce` | 5 flushes, `k` 2, a lost answer, the rules | holds, 576 states |
| `MC_coalesce_unsealed` (expect) | but `seal` | `SentNeverChanges` fails |
| `MC_coalesce_any_join` (expect) | but `contiguous` | `NoOverlap` fails |
| `MC_coalesce_split_hold` (expect) | but `atomic_hold` | `NoStrand` fails |

**At the code.** `model_coalesce` (Rust; Go's `coalesce_test.go` the same four):
`merged_batches_keep_identity_and_order_across_retries` (proptest, 12 runs of 100 to 600 flushes
of 1 to 3 events, some of 300 KiB, compressed or not, each attempt answered after up to 3 ms
and about one in eight answers lost) against a reference that keeps every event sent: the
batches sent cover the events once each in order, in contiguous ranges of the producer's writer
and epoch, every attempt of a range byte-identical, each within the batch limits; it fails with
a retry that sends other bytes. `a_burst_without_linger_while_the_window_is_busy_goes_as_few_batches`
(2,000 flushes, at most 100 batches; failed first: 2,000), `a_flush_below_coalesce_at_goes_at_once`
and the riders' outcomes above. `model_window` and
`TestABatchGoesAtOnceWhileTheWindowHasRoomForIt` take `COALESCE_AT` into their reference.

## Dedup past a gap: `DedupGap` (`private:crates/models/src/dedup_gap.rs`), `model_dedup_gap`

A batch told refused may be stored already, past the refused batch's gap, where no reader reads
it (`Pipeline`'s finding 1). The application sends its events again in the writer's newer epoch
under the same dedup ids; a node held those ids for the stranded copy and dropped the resend as
its duplicate: acked, never read.

**Model.** Writer `P` pipelines `x` (seq 0) and `y` (seq 1) under an earlier change's rules (oldest first,
`fails_younger`); `x` refused, once or for every epoch (a token revoked for good); `P` sends what
it was told refused again in epoch 2. A second feed `Q` (a producer replica) sends `y`, acked
whether stored or dropped as a duplicate. One node holds every copy: its store of slots per
epoch (a slot whose event was dropped is stored empty), its dedup window of who claimed each id.
**Properties.** `OneCopy` (no event read twice), `AckedAreRead` (once nothing moves, every event
acked to `P` or `Q` is read). **Rules.** `release` (option B: a batch of a writer's newer epoch,
on arrival, takes out of the window the ids its older epochs' batches past their gaps claimed)
and `readable_only` (option A: a batch's ids recorded only once it is readable).

| Config | Bound | Result |
|---|---|---|
| `dedup/MC_gap` (expect) | neither rule, the code before an earlier change | `AckedAreRead` fails: `y` dropped against the stranded copy |
| `dedup/MC_gap_release` | `release`, a refusal of `x` alone | holds, 159 states |
| `dedup/MC_gap_readable_only` (expect) | `readable_only` | `OneCopy` fails: `P`'s `y` stored past the gap, `Q`'s `y` stored, `x` fills the gap |
| `dedup/MC_gap_release_for_good` (expect) | `release`, `P` refused for good | `AckedAreRead` fails: the ceiling below |
| `dedup/MC_gap_release_at_fence` (expect) | the same, the stranded ids also released when `P`'s key is revoked (`dead` 1) | `AckedAreRead` fails |
| `dedup/MC_gap_release_on_expiry` (expect) | the same, released once the gap outlives the window (`dead` 2: at any step after the refusal, of an epoch `P` left) | `AckedAreRead` fails |
| `dedup/MC_gap_release_dead` | `release` and `dead` 2, a refusal of `x` alone | holds, 175 states |

Option A breaks dedup between two feeds whenever a pipelined batch is stored before the one ahead
of it, so the code takes B. **At the code:** `Store::stranded_by` (the writer's older logs in RAM
with a gap, when a batch's epoch is newer than any its writer has a durable batch of here) and
`LocalNode::release_stranded` (their batches past the gap leave the window, `Streams::release`),
from `begin_local` and `Node::replicate`, before the batch is stored, once per writer epoch (the
writer's newest epoch here counts only durable batches: each batch of the new epoch in flight
before then released again, and took the id its own readable resend had claimed; a later epoch
releases only the newest held, so a restart cannot release a resend's id either), and not a
log whose gap batch is still on its way; a restart's rebuild of the
window and repair's record skip a batch `Store::stranded` says lies past such a gap. Tests:
`node::model_dedup_gap` (the resend read and a later copy dropped; once an epoch and never a
gap still filling; the release kept across a restart and a later epoch), the cluster's `node::tests::model_dedup_gap` (a replica releasing on the newer epoch's
copy), `features/control.feature` (a key revoked mid-window, the refused events sent again under
their ids with a new key, each read once; it fails on the code before).

**Not verified.** B's ceiling: a writer refused for good never sends a newer epoch, so a second
feed's copy dropped against its stranded copy is acked and never read (the same event is lost
whichever rule: under A it would be read twice instead). Releasing the stranded ids once the
gap can no longer be filled was tried in the model (`dead`): at the fence, when the writer's key
is revoked, and once the gap outlives the window. Both fail `AckedAreRead` the same way: `Q`'s
copy can arrive, and be dropped, before either moment, and what a node dropped as a duplicate it
no longer holds; a release can only spare copies that come after it. (Released at any step, the
gaps of the writer's current epoch, still in flight and bound to fill, broke `OneCopy`: the rule
takes only the epochs it left.) Not built, then: what it spares is a second feed's copy arriving
after the fence or the window, and B already keeps such a copy from being dropped once the
writer's newer epoch arrives. The model has one node: a replica records a peer's ids without
checking them, so its window can hold one id for two copies from two origins (a failover between
them), and a release for the stranded one forgets the readable one's too, letting a later copy in
after a second failover (dedup across nodes is best effort already: an earlier change's `dedup_read`, which the
SDK's consumers apply, drops it on read). The scenario's stranded copy depends on timing (the
revocation reaching a node between a batch and the one after it): it asserts some events were
refused, and failed on the code before in the runs made. A writer's retired log (out of RAM) keeps
its stranded batches' ids till the window ends (`Limitation:` in `stranded_by`). An event told
outcome unknown is unchanged: its copy may be read already, so sending it again may store it twice.

## Deterministic simulation: `private:crates/cluster/tests/sim.rs`

Three real nodes (`Node::run`, as `icecore-node serve` runs one) and a client run in one process
on turmoil's simulated network (turmoil 0.7.2), stepped one millisecond of virtual time at a
time, every choice drawn from one seed. The `sim` feature, dev-only and never on in a build
that ships, is the seam: `icecore-wire`'s `transport` exports turmoil's `TcpListener` and
`TcpStream` in place of tokio's (the node's listener and every dial, a peer's and a client's,
go through it), and `icecore-node` waits for the WAL thread's answer (`Wal::durable`) and runs
its blocking jobs (`blocking`: checkpoints, snapshots, absorbs, scrubs, and the control
plane's commits) on the host's thread, in no virtual time (below). The segment log's files
are on the simulated host's disk (`icecore-storage`'s `sim`, below), the node's and the
cluster's `clock::now` is tokio's (the host's virtual time), and a node's election timeout
(`control_election_ms`) is a range of one millisecond, its own, so that openraft's draw from
it, not seeded, replays. Run it with `RUSTFLAGS="--cfg tokio_unstable"` (the test refuses to
build without it): turmoil then seeds each host's runtime, whose RNG picks `select!`'s branch
order.

- **The seed** gives turmoil's RNG (each message's latency, 1 to 5 ms; which host steps first),
  the faults and the client's workload (its payloads and pauses).
- **The faults**, for the first 20 s of virtual time, every 50 ms on one link (node to node,
  or node to client): held (a partition TCP rides out: segments wait and cross once it
  heals), released, cut (a black hole: segments are dropped, and turmoil's TCP does not send
  them again, so a connection over it stalls for good, as one does whose flow a middlebox
  lost), mended, or slowed (1 to 400 ms). Then every link heals.
- **Crashes and restarts**, one node at a time: at a step the seed draws (0.5 to 6 s after
  the last restart) a node is killed (turmoil's `crash`: its tasks and sockets dropped where
  they stand, at any millisecond), and started again 10 ms to 3 s later (`bounce`, the same
  `Node::run` on the same data directory), every node up once the network heals. In one start
  of two the seed arms the log's `fail_data_sync_after` (the 1st to 99th sync): that group is
  written but not synced, the log refuses all further writes, the node exits
  (`until_fault`, as `icecore-node serve` does for its service manager), and the harness
  crashes and restarts it: what was not synced is lost, torn.
- **The disk** has two layers (turmoil 0.7.2's `unstable-fs`, the shim of `std::fs` the
  segment log's files go through under `sim`): what was written is pending, what was synced
  (`sync_data`, `sync_all`) is durable, and a directory entry is durable once its directory
  is synced. A crash drops what is pending, but for the first of a pending write's 512-byte
  blocks the seed keeps (a torn write), and the files whose entry was never synced. So a
  crash after a failed sync leaves a torn final group, and the open's recovery truncates it
  (or keeps its whole records: each is its own batch).
  `crates/storage/tests/sim_disk.rs` (`model_crash`) runs the log alone on that disk, opened,
  appended to and crashed 20 times a seed: what an append acknowledged is there after every
  crash, in its order; past it only a prefix of the group whose sync failed; what an open
  served survives the next crash; and over the sweep some groups tore and some were lost
  whole (the faults reach what they are for). It fails on a log whose `sync_active` does not
  sync (checked by hand: "damage ... followed by a later group").
  The model's limits: a torn write keeps a prefix of whole blocks counted from the write's own
  start, not the device's sectors, and never a later block without an earlier one (no write
  reordered within a write); `sync_dir(d)` makes `d`'s own creation durable too, which POSIX
  leaves to `d`'s parent; a directory's ancestors are not modelled (the log's directory is
  never lost); no fsync fails but the armed one, no read fails or returns damage, and the disk
  never fills.
- **The workload**: three writers on two streams, each batch asked for at two copies, the same
  bytes again until one is acknowledged; a client creating tenants on the control plane (on, `control: true`:
  `Control::Tenant`, `CreateTenant`, through a node the seed picks, each id once) while the
  faults run, then until one is committed after the network healed; once the network has healed, every node repairs
  (`Control::Repair`; the nodes' own loop is off in this run, below) until a round of passes on every node
  fetches nothing and reaches every peer, and every stream is read from its start on every
  node (`Control::ReadCursor`), as settled reads.
- **The checks** are `history::check`'s (above), which map onto the invariants of
  `private:crates/models` where those say what a client sees: `Lost`, an acknowledged batch a node
  does not serve after repair, is `AckedSurvive` (`Replication`) with `Covered` (`Inventory`:
  a pass that reached a peer's log end holds all of it); `Inconsistent`, an append of unknown
  outcome on one node and not another, is `Covered` for what was never acknowledged;
  `Divergent` is `NoConflictingAcks`; `Duplicate`, `Order`, `Phantom` and `Stray` are the
  store's contract, which no protocol model states. With the crashes, two checks of "no
  acknowledged batch lost": before any repair, every node still holds (`Control::Fetch`, by
  id) every batch whose acknowledgement named it among the nodes with a durable copy
  (`Ack::nodes`), whichever crashes it went through (`held`); and once repair has run, every
  node that should hold a batch serves it. The first is why the nodes' own repair loop is off
  while the faults run (`repair_interval_ms`): a node that lost what it acknowledged would be
  healed from its peer before anything looked. It fails within the pull request's seeds (8 of
  8) on a log that syncs before it writes a group, an acknowledgement before the fsync
  (injected by hand, not kept). The control plane's committed state: every tenant a create
  was acknowledged for (`refused: None`) is listed (`Control::Tenants`) by every node within
  10 s of the reads. And of liveness: a writer whose batch, or a create, is still not
  acknowledged 10 s after the network healed fails the run.
- **A seed replays**: `a_seed_replays_to_the_same_trace` runs one seed twice in one process
  and compares the traces (the client's history with its virtual times, and the verdict).
  It failed first, and found the leaks the harness then closed, one at a time: each host's
  runtime seeded from random (`select!`; `tokio_unstable`); the WAL thread's answer and
  `spawn_blocking`'s landing among the steps when the machine's timing said (now waited for in
  no virtual time); and two reads of `std::time::Instant`, the client's append deadline and a
  node's mark of a peer it could not dial (now tokio's clock, which is the kernel's outside
  a paused or simulated runtime). With crashes it failed again, and found: a crashed node's
  WAL thread writing what was queued to it among the restarted node's steps (now the last
  `Wal` handle closes the log under `sim`, at the crash); tokio's shutdown of a crashed host's
  tasks, which goes shard by shard, a task's shard its process-wide number modulo 4, so a
  seed's second run in a process dropped the node's sockets, and drew their FINs' latencies,
  in another order (each run now starts at a task number that is a multiple of 64,
  `align_task_ids`, and runs one at a time); and, with the control plane on, its commits on
  `spawn_blocking` and the controller's `std::time::Instant` (now `blocking` and tokio's
  clock); and a closed connection's waiters woken in the order of a `HashMap` of pending
  requests (`rpc`), which differs from one map to the next, so two tasks woken in one step
  were polled in another order (now a `BTreeMap`, by request; seed 208, kept in `REPLAYS`,
  which the replay test runs beside the first seed); and, after an earlier change's one fan-out, a repair
  pass re-sending a peer's unconfirmed batches in a `HashMap`'s order of their logs (`Node::under`,
  now a `BTreeMap` by log: `model_acked::a_pass_re_sends_in_its_logs_order`; seed 208 again). A failing seed prints itself; `ICECORE_SIM_SEED=<seed>` replays it, in a process of
  its own or after other seeds; `ICECORE_SIM_SEEDS=<n>` runs seeds 0 to n - 1.

CI: the `sim` job (`private:scripts/ci-changes.sh`: a change to the code its nodes run) runs 8 seeds and the replays, and `sim_disk` at 1,000
seeds in a release build; `nightly.yml` runs 2,000 seeds, the replay of 20 and `sim_disk` at
20,000, in a release build. Checked locally on 2026-11-30: 1,000 seeds of both tests (each seed in a process of its
own), and `sim_disk` at 500.

**Found.** On every seed of the first run, a black hole stalled a node's links to its peers for
good: a request that timed out left its connection in place (by design, `peer::props`: the
answer may still come, and a dial is a handshake), so every later request went down the
stalled connection, and once the network healed no batch reached a second copy and repair
fetched nothing. On a real network the kernel gives up on such a connection only after
minutes of retransmits (`tcp_retries2`), and a flow a conntrack table or a NAT lost stalls the
same way while new connections pass. Now a node drops a peer link that brought nothing back
(`RpcClient::heard`) for a whole request's timeout, and the next request dials again
(`peer_raw`); one that brought another answer meanwhile is kept. (Only a peer link: a gateway
holds a connection's hello until it has a place, so silence there is no stall; the
client's `MeshClient` drops its link on the same rule, below.) Tests that failed first:
`peer::props::a_peer_s_link_is_dialled_again_once_closed_or_silent_for_a_timeout_and_a_failed_dial_waits`
(which asserted the old rule) and seed 0, kept in the test's `REGRESSIONS`; and
`rpc::props::every_frame_read_is_heard_and_a_timed_out_request_is_not` for the count it reads.


**Found with crashes.** A fenced log's WAL thread spun: a failed data sync left its group
counted as unsynced, so `Log::flush_due` stayed in the past, and the thread woke at once, had
the flush refused, logged "storage flush failed" and woke again until the node exited (a core
and the log flooded for the 100 ms and more `until_fault` takes). Now a fenced log has no flush
due. Test that failed first: `log::props_fenced::a_log_whose_sync_failed_has_no_flush_due`.
And the seam's own: `Log::open` asked the kernel, not the log's disk, whether `MANIFEST` and the
next segment exist (`Path::exists`; now `fs::metadata`), which `sim_disk` found as "segments
exist but MANIFEST is missing". No acknowledged batch was lost, read twice or out of order, and
no committed tenant was lost, on 1,000 seeds with crashes.

**Not simulated yet.**

- **The rest of the disk.** Only the segment log's files are on the simulated disk; its `LOCK`
  and every other file of a node (the streams' summaries and the copies' databases, redb; the
  control plane's log and state; the placement and floors files) are on the kernel's, where a
  crash loses nothing that was written: those files are more durable in the run than on a
  machine, so a bug in their syncs is not found here (power cuts are
  `features/lostwrites.feature`'s, on real processes). A crash is at a step, between the host's
  polls: under `sim` a group's write and its sync are one step (`Wal::durable`), so a crash
  between them is only the armed sync's failure; no fsync latency, no I/O error but that one,
  no group commit of more than one caller. The storage threads that seal segments
  (`icecore-seal`, joined at once under `sim`) and prepare spares (none under `sim`: a roll makes
  its own) do not run on their own timing; the sim's segments (1 MiB) do not fill. Write
  caching (`flush_delay_ms > 0`) is not run: its deferred fsync is the WAL thread's timer, on
  the machine's clock. (The log's clock, `icecore_storage::clock`, is the one every node crate
  reads, tokio's under `sim`; the WAL thread has no runtime, so it reads the machine's: a
  simulation of write caching would first give that thread the host's time, an earlier change P0-4.)
- **The wall clock**: `SystemTime` (`clock::system_now`, `since_epoch`) is the machine's: a
  record's append time (retention, dedup windows, `max_age_ms`), writer logs' epochs. The sim's
  nodes keep clear of what reads it (no retention bound, a dedup window longer than a run).
- **openraft's randomness**: each node's election timeout is a range of one millisecond in the
  sim's config (`control_election_ms`), so the library's unseeded draw has one value; leader elections
  with equal timeouts are not run.
- **The node's other randomness**: a boot's incarnation (`rand::random`) is not drawn from the
  seed (it is compared for equality, and its digits change a message's length, so the bytes on
  the wire differ between processes but the steps do not), nor are std's `HashMap` seeds: one
  did change the steps (`rpc`'s, above), and the replay is what finds another.
- **The nodes' own repair loop while the faults run**: it is off (`held` looks before any
  repair), so repair under faults, and a hand-off racing a crash, are not run; repair runs
  once the network has healed.
- **More than one node down at a time**, a crash inside a step (mid-write), a disk that fills,
  TLS, the metrics port (tokio's sockets), more nodes than three, moves, deletes, consumers and
  live feeds: the next steps.
## The codec's `unsafe`, the SDK's API and the dependencies

- **The codec's C ABI and wasm FFI (`clients/codec`) under Miri and AddressSanitizer**
  (`nightly.yml`, `codec-unsafe`, run on dispatch as that workflow is): its three tests, which call every `extern "C"` function, the
  property test at 16 cases under Miri (with `-Zmiri-disable-isolation`: the fixture test
  reads and writes files). Checked locally on 2026-11-29 (4 cases): clean under both, and both
  report a `icecore_out` read after `icecore_encoder_free` that was put in to test them. Not
  verified: the SDKs' side of the ABI (Python's `ctypes`, the TypeScript wasm host), which Miri
  cannot run; the wasm32 build itself, which is not sanitised (ASan runs the x86_64 build of the
  same code). Since the trace codec (format version 2) every encode and decode calls libzstd,
  C, which Miri cannot run: those tests are `#[cfg_attr(miri, ignore)]`, Miri runs the ABI's
  NULL handles and allocations and the varint (checked on 2026-12-05: 2 run, 11 ignored, clean),
  and the encoding paths through the ABI are AddressSanitizer's alone.
- **The Rust SDK's public API (`clients/rust`)**: `cargo semver-checks` of it and of the
  crates it re-exports (published with it), against the PR's base, in
  `rust-client`, when a PR changes one's `src/` or `Cargo.toml` (`private:scripts/ci-changes.sh`,
  `semver`). Checked locally to fail on a `pub fn` made `pub(crate)` in `clients/rust` and on
  `icecore_wire::placement::nodes_of` renamed. Not verified: behaviour
  under an unchanged signature, which is the SDK's own tests'.
- **Dependencies**: `cargo deny check advisories bans licenses sources` (`deny.toml`) on every
  PR: no RustSec advisory, crates.io only; duplicate versions warn. Not verified: the fuzz
  workspaces (`fuzz`, `private:crates/cluster/fuzz`), outside the workspace.

<!-- agents -->
## The brand split's strip and rename: `props` in `tools/brand-strip`

`tools/brand-strip` (the design notes §5.1, stages 2 and 3) deletes the items a brand leaves
out (`cfg(feature = "agents")`, evaluated three-valued: `all(test, feature = "agents")` goes) by
their `syn` byte ranges, and applies the manifest's renames as words. What it cannot decide fails
the file instead of shipping: after the strip, a `feature = "agents"` left anywhere (an
undecided `any(test, feature = "agents")`, a `cfg_attr(unix, cfg(...))`, a macro body such as
`cfg_if!`, a doc) is an error, but in a `cfg` true with the feature off that `drop_cfg_not` does
not remove. An `include!` in a cut item is an error, and the file of a cut `mod x;` (`x.rs`,
`x/mod.rs`, its `#[path]`) must be absent or wholly gated itself, or the tree run fails.

Its `props` generate sources as pieces tagged with what the strip must do to each (items, impl
blocks and their items, modules nested two deep, enum variants, named and tuple fields,
statements, match arms, `use` items, doc comments, the decided `cfg` shapes), 512 cases each:

- the output is exactly the input without the gated pieces (with their own lines and commas):
  everything else is byte-for-byte unchanged, and it parses;
- stripping is idempotent, and a file with no gated item comes back byte-identical;
- an undecided gate anywhere between items fails the file;
- a rename leaves string literals alone unless the manifest sets `rename_strings` (a doc's,
  `///` or `#[doc = "..."]`, is prose and renamed), and byte strings always (§7.1).

A word starts where no letter or digit precedes it, or after an escape's letter (`\n`, `\t`, `\r`:
`"...gauge\nicecore_x 1"`, a metric's text); `private:scripts/brand-export.sh`'s vocabulary scan takes the
same starts, so what the rename misses the scan reports. A unit test (`rename_after_an_escape`),
not a property: the props' generated words never follow a backslash.

`tests` hold a fixture shaped like `crates/node`, the modules and includes a cut hides, and a
tree run twice to the same bytes. Not verified: a module or include inside a macro body is not
seen (the leftover check catches a gate there, not an ungated `mod x;` it holds); a `cfg` on a
function parameter, a generic parameter or an expression other than a statement is not stripped
(it fails the leftover check); an inner `#![cfg]` is honoured on a file and a `mod` only; a
`#[path]` on an inline module is taken as its directory's name. A wholly gated file whose parent
declares it with a plain `mod x;` is kept out, and the export's build then fails on the missing
module: loud, so accepted. The export's build without the feature (§6.2) catches what these
leave.

The tool strips each `Cargo.toml` too (§5.1 stage 2, `strip_manifest`), by `toml`'s byte spans:
the feature's `[features]` entry and the comment lines above it, every element naming it
(`"agents"`, `"x/agents"`, `"x?/agents"`), the optional dependencies it enables with their weak
forwards, every dependency whose `path` is a strip path, and every `[[test]]`, `[[example]]`,
`[[bench]]` or `[[bin]]` whose `required-features` names the feature (with the comment lines above
it). `tests` hold a manifest shaped as phase 1 marks one, stripped to the exact expected bytes, a
manifest that never names the feature coming back unchanged, and what it cannot decide failing
the file: such a target whose file is kept (cargo would find it and build it without the
feature), a dependency to cut that is not `x = ...` (a `[dependencies.x]` table, dotted keys), one
that inherits from `[workspace.dependencies]`, an optional dependency another feature also
enables. It also walks `[workspace.dependencies]` and drops stripped `[workspace] members`. The
output is checked again (`leftovers`): no entry or element names the feature or a dependency it
enabled, and no dependency table holds such a dependency or a stripped path. That check caught the
two bugs an earlier change's review found, overlapping cuts in one array and a dotted dependency's other line,
which `manifest_review_probes` keeps. Its `props` take a feature array losing any mix of its
elements in any layout (one line or one a line, a trailing comma or none), 512 cases: the result
parses and holds exactly the kept elements, in order (it fails on the comma rule the second review
round found). `Cargo.lock` is not edited: the export's prune (`cargo metadata`) drops what no
member uses, and fails if a version moves.

Before anything reads an export, every lockfile in it is cut to what it holds: the workspace's,
and those of the workspaces of their own inside (`fuzz/`, `private:crates/cluster/fuzz`), each failing on a
version the private lockfiles do not pin. The scan and the lock gate read the cut lockfiles, and the
determinism check hashes the cut tree. The self-check runs the whole export on a fixture with such
an inner workspace (`run`).

Markdown uses the same switch (§4.4): a section between a line `<!-- agents -->` and a line
`<!-- /agents -->` goes with its markers, by whole lines (`strip_markdown`). What it cannot decide
fails the file: a marker sharing its line, one not closed, a close with no open, a nested section;
each error names its line. A marker in inline code or inside a fenced block (``` or ~~~, to its
close; unclosed, to the end) is text, so a doc can show the syntax. Its `props` take documents of
plain lines, marked sections, fenced blocks holding markers and inline-code mentions (markers
indented or not, sections empty or not, a last line with no newline), 512 cases: exactly the
sections go, stripping is idempotent, a document with none comes back unchanged.

File and directory names are renamed by the same words (`names_are_renamed`): a binary named by
its file (`src/bin/icecore-node.rs`) leaves under the brand's name, and two entries that would rename to one
name fail the tree; a name that is not UTF-8 fails it too.

The export's byte literals are checked against the repository's (§7.1.1, `bytes`): every
`b".."`, `br#".."#` or `b'.'` in its Rust must be one some source file it was copied from holds.
A byte literal is on disk or on the wire, so a node of one brand reads the other's data only if no
rename touched one; the strip may drop one with a cut item, never change one. The literals are read
past comments, strings and chars, left to right, so a `b"` inside one is not taken for a start.

`private:scripts/brand-export.sh` (§5.1) runs the tool over a brand's copy and scans the result. Its
self-check (`brand-export.sh test`, in the `publication` job) exports a fixture repository: an
allowlisted path is copied and no other, a strip path is left out, a gated item cut, prose renamed
and a byte string not; two exports have one git tree hash and a changed file another; and each
seeded leak fails the scan (a vocabulary word, under any case, after `_`, before a capital, as
a camelCase part; in a binary file too; a credential; a private host as written and as renamed),
as do an exception with no reason, one that excepts nothing under a path the export holds, and a
grep that cannot run (a bad pattern), while a longer word (`agentic`) passes. The tool refuses a
strip path that is not a plain relative path (`./crates/extents/` once exported the crate whole)
or that matches nothing under a directory the tree holds (`a_strip_path_that_matches_nothing_fails`).
Every real export also runs twice and compares tree hashes, on one machine: a difference between
machines (a filesystem's order, a locale) would show only as a changed hash between runs. Its
workspace gates run on a fixture workspace whose agent crate is a strip path: the pruned export's
`Cargo.lock` passes without that crate (renamed) and fails with it; the export's `cargo nextest
list` equals the repository's with the feature off, and fails when a strip path takes a shared
test; a binary's strings fail on a vocabulary word unless excepted for that binary. Not verified
yet: the market-data export holds phase 1's agent code, so its gates run nightly, reporting,
until the `agents` feature lands; markdown markers and overlays are not stripped or applied.

<!-- /agents -->

<!-- agents -->
## The `agents` feature's boundary (the design notes §4)

What a build without `agents` (`icecore-wire`, `icecore-node`, `icecore-cluster` and
`icecore-client` with the feature off) does with an agent setting or request, checked in both
builds:

- `proto::props::a_shared_request_has_the_same_bytes_with_or_without_agents`: every shared
  `Control` request reads back as its pinned bytes, and `read_event` decodes only with the
  feature (a node without it answers it as a request it does not know).
- `node::props_classes::a_node_without_agents_refuses_an_extents_class_before_touching_its_data`:
  an extents class in the config is refused by name at startup, the data directory left empty.
- `tenants::model::a_plane_without_agents_refuses_an_extents_class`: a `SetClass` of an extents
  class is refused, and a state holding one is refused on load, never read as a plain class.
- The acceptance feature of the build without it (tagged so the shards skip it, against the
  nodes built without the feature): the three as an operator and a client see them.

CI (the design notes §6.5): `lint` lints the four crates without the feature on every pull
request and prints the count of `feature = "agents"` sites; for a change to the boundary
(`private:scripts/ci-changes.sh`'s boundary output), one job runs their tests and the formal-coverage
gate without it and another runs that feature and a smoke subset of `not @agents` against the
nodes built without it; nightly.yml runs both in full, every `not @agents` scenario.
Every gate is one the strip (above) decides: an item, a statement, an arm, a field or a whole
file, never `cfg!` or `cfg_attr`.

Not verified: a test that mixes shared and agent behaviour is gated whole (`model_tier_events`,
`model_fork`, `go_fixtures`, `a_tenant_s_streams_are_kept_by_its_class_in_the_control_plane`,
`the_class_an_append_reads_allocates_nothing`), so the build without the feature does not run
its shared half; the build with it does, over the same shared code. The cluster's gateway tests
need the gateway, which needs the feature (`required-features`).

The control plane across the builds (`private:crates/models/src/brands.rs`, `pr`): nodes with the feature and
one without it apply one committed log, and a node with it is rebuilt from any running node's
snapshot. `SameState` (running nodes as far applied hold one state) needs `same`, every build
applying a command alike (`control::State::apply` has no `cfg`: off is this pull request's first
round, where the build without it skipped an extents class, `MC_brands_skipped`); `NoneServedPlain`
(the node without it serves a tenant by no extents class, and by no class older than its plane's)
needs `stop`, that node stopping its plane once one commits (`consensus::Machine::apply`,
`MC_brands_served`), and `forget`, its copy forgotten as it stops (`Plane::stop`, which also
fences the node's storage, so it takes no write, peer's copy or retention pass and exits, 70;
off is the second round's code, which served by its last confirmed copy, `MC_brands_stale`).
At the code:
`tenants::model::a_plane_without_agents_takes_no_copy_that_holds_an_extents_class` (nor one an
answer in flight brings back),
`tenants::model::every_build_applies_an_extents_class_and_one_without_agents_refuses_it_on_load`,
`consensus::model::a_plane_without_agents_stops_once_an_extents_class_is_committed`,
the cluster's test that a node without agents refuses an extents class before it is proposed
(a restore that holds one too), and the acceptance cluster of two nodes with the feature and
one without it, where that node refuses the tenant's append and read with the cluster's own token
(which takes no key's lease) and exits with status 70. Not modelled: a stopped plane is a crashed node to its peers (the
control models' elections cover those); a command forwarded to a leader without the feature commits past its
refusal (the design notes §7.2's operator rule).

## Across the editions: a Core node in a cluster that holds tenants (`private:crates/models/src/editions.rs`)

Clustering moves into Core (the design notes, "Clustering in Core"); tenants stay
Enterprise. The control plane's state is the cluster's (`control::StateOf`: the list of nodes,
`Command::Replace`) and the edition's (`control::Tenancy`: `tenants::Tenants`, or Core's
`NoTenants`). A Core node cannot serve a tenant's command (its keys, class, quotas or audit), so it
must never run on a state that lacks one its log committed. The model (`pr`): two Enterprise nodes
and a Core node on one committed log of the cluster's commands and tenants', each node applying its
next entry or installing a running node's newer snapshot. `Prefix` (a running node's state is the
effect of exactly the entries it applied: running nodes as far applied hold one state, and a
snapshot of one is the log's prefix) needs `halt`, the Core node stopping at a tenant's entry before
it applies it or counts it applied (`consensus::Machine::apply`'s `StateOf::serves`; off it skips
the entry, `MC_editions_skipped`), and `refuse`, the Core node stopping at a snapshot that holds a
tenant rather than read it without (`NoTenants`'s `Deserialize` notes what it cannot serve,
`Tenancy::unserved`, which `State::load` refuses and `Machine::install_snapshot` stops at; off it
reads it as serde reads a field it does not know, `MC_editions_read`). `NoneServedStopped` (the
stopped Core node serves nothing) needs `fence` (`Plane::stop`, now in every build; off,
`MC_editions_served`). 502 states. At the code:
`consensus::model::a_core_node_stops_at_a_tenant_s_command_and_its_peers_go_on` takes the model's
steps on three real consensus nodes, two of each edition's types on one net: the cluster's command
applied alike and the same snapshot bytes; at a tenant's, the Core node fenced, its copy forgotten,
its state the prefix, its part stopped, its peers committing on; started again on its directory,
stopped again; started empty past a snapshot of the tenants, stopped at it (it fails with `halt`
removed, the Core leader answering a refusal its peers applied, and with `refuse` removed, the
node reading the snapshot without the tenant). Its find: the check first asked the edition whether
it serves `Replace`, which Core's does not (`StateOf::serves` asks for the cluster's commands).
`control::props_core::a_core_state_is_an_enterprise_state_of_no_tenant_to_the_byte` (the same list,
bytes and room; each reads the other's),
`control::props_core::a_core_node_applies_no_tenant_command_and_refuses_a_state_of_tenants`,
`control::props_core::a_core_node_refuses_a_field_it_does_not_know` (a later edition's field, a
role, is refused as a tenant is). The snapshot's format is unchanged (`control::VERSION`, 7): a
Core state is written as an Enterprise state of no tenant, so every Enterprise release reads it.
Not modelled: a stopped plane is a crashed node to its peers (the control models' elections cover
those); a Core node's refusal of a client's tenant command before it proposes is a liveness
nicety (an Enterprise node's proposal commits past it). Not yet wired: the Core node of a binary
(`icecore-node-community` clusters in the crate move, the design notes), with its acceptance
scenarios in `features/upgrade.feature`.

## Across the brands: the build without `agents` on the other build's data and beside it

the design notes §7.1. `features/no-agents.feature`, against the nodes built without
`agents` (`ICECORE_NODE_BIN`, ci.yml's shard of them): nodes without agents open the data
directories nodes with them wrote and serve every batch and a reader's committed position
unchanged (§7.1.2); a cluster's nodes are replaced by the build without agents one at a time
under writes, then one is rolled back, and no acknowledged batch is lost, an identical retry is
acknowledged and served once, and a committed position resumes (§7.1.3). `nightly.yml`'s `leader0`
job runs the same scenarios against the binary the full Leader0 export builds (`leader0-node`), so
the renamed binary is held to them too; it passed 6 scenarios, 47 steps, on 2026-12-03, and fails
them when `ICECORE_NODE_BIN` names no binary. `brand-export.sh`'s
`bytes` holds §7.1.1. Not verified: a data directory a node with agents wrote with an extents
class, read by a node without them whose config no longer names the class; it serves the
encoded events as a plain class's, as a node with agents would under the same config.

<!-- /agents -->

## The public SDKs against the Community node (OPEN-CORE-PLAN H2)

The Go, Rust, TypeScript and Python SDKs run against `icecore-node-community` built from the
a brand's public export (`brand-export.sh <brand> public`, run there), not
only against the Enterprise node: CI's `sdk-community` (Go and Rust) and `sdk-clients`
(TypeScript and Python, with the export's gateway). A test of what holds on any cluster runs on
the Community node's one node (Go: `startAny`; Rust: `any_cluster`); a test of what several
nodes do is skipped there, naming the node's own refusal (`--nodes 3 needs the Enterprise
edition`, `peers (2 given) needs the Enterprise edition`: Go's `t.Skip`, and the Rust tests'
`skipped (needs the Enterprise edition)` lines, which the job counts). The testkit reads that
refusal from a node that exited (`testkit::NeedsEnterprise`, `testkit::props`), and fails a
test on any other exit. A test skips only on the run that asks for the Community node
(`ICECORE_EDITION=community`, which only `sdk-community` sets), and only for the refusal of a
cluster: elsewhere that refusal is an Enterprise binary that lost its edition, a failure, and
the node's other refusals (write caching, an archive, `--tenant`) fail a test on any run (Go:
`TestOnlyTheClusterRefusalSkipsAndOnlyOnTheCommunityRun`; the review of an earlier change). On 2026-12-03, against the export's Community node: Go 45 passed, 12
skipped (5 cluster tests run on one node); TypeScript 94 and Python 52 passed. The Rust suite
needs Docker and was not run locally: its first CI run is its record. No SDK test failed on the
Community node for want of something the edition boundary promises.

`ci-changes.sh`'s `community` output skips the `@community` scenarios for a change to the
Enterprise crates alone (`crates/cluster` but its scenarios, its `Cargo.toml` and
`src/history.rs`, which the steps use); the Community
build's unit tests still run, as a change there can break them (`community` in its self-check).

## A node's drain on SIGTERM: `node::model_drain`, the cluster's `node::model_drain`, `Archive`'s Leave

SIGTERM drains a node: it takes no connection and no request more, answers each request
it took before that request's connection closes, hands its streams' archive and export on, and
exits 0, `drain_timeout_ms` (10 s) after the signal at the latest; a second SIGTERM, and the
first while the node recovers, end it at once (icecore-node's `sigterm`). What is checked:

- `node::model_drain::every_request_taken_before_a_drain_is_answered_before_its_connection_closes`
  (proptest, 1 to 4 appends held in the log's fsync when the drain begins): a connection after
  the drain began is refused, the drain does not end while they are held, each is answered
  acknowledged, a frame sent after the drain began is not taken, and the connection ends at the
  end of a frame (the node reads and lets go what the client sent since, so the socket is not
  reset with answers unsent). It failed first on the stub drain (a connection was taken).
- `node::model_drain::a_drain_whose_log_does_not_sync_says_so` (failed first: the drain logged
  the failed sync and said it had drained): the drain's last step syncs the log, and a sync that
  fails is a storage fault, `run` says false and the process exits 70, as at any other fault;
  the metrics port closes with the rest (`a_client_that_reads_its_answer_after_the_drain_gets_it_whole`).
- The cluster's `node::model_drain::a_node_told_to_stop_drains_and_its_run_says_so`: `Node::run`
  drains on `stop` and says so (true), where a storage fault says false
  (`a_node_run_returns_once_its_storage_faults`, now checking false). A heartbeat the store
  will not remove is left to lapse, and the drain goes on
  (`archive::model::a_node_whose_heartbeat_is_not_removed_still_drains`).
- The archive's handover: the Archive model's Leave and Settle, above, and
  `archive::model::a_node_that_drains_hands_its_streams_on_at_the_next_look`.
- `features/drain.feature` on real processes: a client's 3000 appends back to back with SIGTERM
  sent after 200 acknowledgements (every answer an acknowledgement, the connection closed at a
  frame's end, the other two nodes holding exactly what was acknowledged: none lost, none stored
  and left unanswered); the archiver sent SIGTERM under a 60 s takeover bound, taken over within
  20 s; a client that reads no answer holding the drain until a 3 s deadline and no longer; and
  a second SIGTERM; the control plane's leader held in its drain past the lease, a tenant's key
  still taken through each other node (failed first: refused, the followers' copies lapsed); and
  a deferred fsync that fails during a drain held to its deadline, the node exiting 70 (failed
  first: 0). `features/stop.feature` and the SIGTERM-in-recovery scenario still hold.
- The control plane (an earlier change's review): a draining node's peers no longer reach it (its inbound
  connections close) while its own heartbeats go on, so a leader that drained kept its
  followers from both reaching it and electing another, and a lease later every node refused
  every tenant's key. `Consensus::leave` hands the leadership to another voter (`handoff`),
  waits a quarter of a lease at most for another to lead, and stops the node's part
  (`props_control::a_leader_that_drains_hands_the_control_plane_on`, failed first: a command
  through a follower unanswered, "peer marked down"; it is answered within half a lease, and
  each follower's copy stays confirmed).

Not verified: the signal thread itself (`sigterm.rs`, process setup outside the gate: the
acceptance scenarios alone); a connection that has not sent its hello (or finished its TLS
handshake) holds the drain up to its 5 s bound, inside the deadline; a node holds no owned
stream's owner (its clients and the gateway do), so it has none to hand on: an owner's requests
in flight are answered as any other's. The control plane's hand-off is not modelled in
`private:crates/models`: it is the library's own leader transfer (openraft's `transfer_leader`), with
the election timer as the fallback, as `clear_local`'s hand-off; the signal thread's exit
status at the deadline (70 on a storage fault) is checked by the acceptance scenario alone.

## Tamper-evident archive manifests: `ManifestChain` (`private:crates/models/src/manifest_chain.rs`)

`ManifestChain` (the design notes §6) models per-node `PCAM` v1 manifest chains,
cross-node compaction retirement (`Dest::compacts` where a fresh node retires an unfresh node's
pack on its own chain), and periodic `PCAK` v1 scope checkpoints over the packed object-store
archive (composing with `ArchivePack`'s pack-level `Entry::Floor`/`Entry::Tomb` conservation).
Bound: 2 nodes, 3 packs, 2 manifest/checkpoint slots per chain, 1 tear, 1 crash, 1 takeover/zombie
race, and 1 stale checkpoint listing in `pr` (`MC_manifest_chain`: 8,219 distinct states, 0.01 s).
In `nightly`, `Nightly_manifest_chain` raises the bound to 3 nodes, 4 packs, 3 manifest/checkpoint
slots per chain, and 2 of each fault (tears, crashes, races, stale checkpoints): **5,143,579
distinct states in 16.65 s**, finding no new violations (raising further to 5 packs exceeded 4.4 GiB
RSS past 4 minutes on 3 nodes, above the nightly runner's safe per-case memory ceiling).

Each of the six design rules has a switch and a failing off-config in `icecore-models -- pr`:

- `manifest_create` (`MC_manifest_no_create` → `NoFork`): `PCAM` and `PCAK` are written with
  `PutMode::Create`, never overwrite.
- `prev_hash` (`MC_manifest_no_prev_hash` → `LinearChain`): every `seq > 0` links `SHA-256(seq - 1)`
  without gaps.
- `pack_before_manifest` (`MC_manifest_before_pack` → `PackExists`): `put_pack` + read-back
  confirm completes before emitting the `PCAM` that adds it.
- `manifest_before_delete` (`MC_manifest_delete_before_manifest` → `ConserveLive`): compaction
  (same-node or cross-node) deletes `P_old` only after the retiring `PCAM` is durable.
- `checkpoint_monotonic` (`MC_manifest_checkpoint_rollback` → `NoRollback`): `PCAK` merges
  `max(prev.heads[n], observed[n])` per node chain across takeovers.
- `checkpoint_durable_heads` (`MC_manifest_checkpoint_inflight` → `ChainComplete`): `PCAK` commits
  only to durable manifests, never in-flight ones.

Codec verification (`crates/node/src/manifest.rs`):
- `manifest::props_manifest::pcam_round_trips_and_refuses_damage` and
  `manifest::props_manifest::pcak_round_trips_and_refuses_damage` (proptest; failed first on the
  stubbed encoders/decoders): every canonical `PCAM` v1 / `PCAK` v1 value round-trips with
  identical domain-separated SHA-256, and truncation, trailing bytes, or single-bit flips in the
  envelope or digest are refused.
- `manifest::props_manifest::canonical_and_malformed_inputs_are_refused`: exercises every
  canonical and defensive rejection branch (`MAX_MANIFEST`, genesis `prev_hash`, magic/version,
  count overflow, empty/non-UTF-8 strings, unknown `sig` tag/alg, empty `sig`/`tsa`, unsorted or
  duplicate `heads`, CRC-valid / SHA-256-mismatched payloads).
- Kani proofs (`crates/node/src/manifest.rs` `mod proofs`):
  `any_pcam_bytes_are_refused_or_well_formed` and `any_pcak_bytes_are_refused_or_well_formed`
  (arbitrary slices up to 176 bytes, `unwind(4)`, `check_utf8` non-deterministic under Kani):
  `walk_pcam` and `walk_pcak` never panic, enforce `sealed_len < n <= MAX_MANIFEST`,
  magic/version, `seq == 0 => prev_hash == [0; 32]`, and reject truncated or trailing bytes.

Not verified by this model: cryptographic collision resistance of SHA-256 / Ed25519 / RFC 3161
(assumed); S3 Object Lock and lifecycle expiry (checked operationally, `private:results/archive-integrity.md`).

## Not verified, and why

- **A dedup id stored twice** (two producers' copies after a failover retry, a node
  restarted in the window). Write-path dedup stays per node and best effort, and
  no decider fenced by the control plane will be built: the log may hold an id twice, by
  design. Exact within the window: the Rust and Go `Consumer` (`dedup_read`'s `window`,
  `rebuild`, `whole`; `props_seen`, `model_rebuild`), up to the bounds it counts
  (`dedup_overflowed`: ids let go at its cap; `dedup_rebuild_stopped`: a read-back stopped at
  its bound), and its window goes by the nodes' times (below). Not exact, and may show the
  copy: stored bytes, quota and usage, event counts (`Status.events`, group lag), readers
  through the HTTP door and the TypeScript and Python SDKs (no reader state). The off-site
  archive holds an id once within the window (`index`, `identity`, `gap`, `from_archive`;
  `props_ids`, `model_archive`), and two events of one key a window or more apart both
  (`ArchiveBoth`; it skips a copy only within the window of one it kept, by when the nodes took
  them, whichever came first: a pass meets a stream's logs one after another, in no order of
  time). Its bounds are each a copy kept, never an event lost: an id its index let go at its
  cap (`icecore_archive_ids_dropped_total`); a copy more than two windows from the newest the
  pass met, for a backlog that spans more than that across logs (the index lets those go); a
  copy a takeover's rebuild cannot time, its batch not yet on the new node (repair to come:
  it holds an id from when this node took its batch, never when it was put, which may be long
  after); one of no known time (a record that does not read); and a chunk the store holds
  whose put went unanswered and whose ids the index let go before the retry, put again with
  other events dropped: the store holds other bytes under its name, and the log's pass fails,
  loudly, until an operator looks (a chunk is never put over); packed, both packs hold the
  chunk. A restore takes, of two chunks of the same sequences, the longer first (a batch whole
  before one with a copy's event dropped; `a_restore_takes_a_batch_archived_whole_and_with_an_event_dropped_once`).
- **The nodes' dedup secrets** (decided 2026-12-06: a secret per node, not per tenant).
  Each node's digests are its own: a chance collision of two ids (about n / 2^64 against n
  kept) drops an event on one node and not on another, so replicas may disagree on it; not
  checked. No digest leaves its node: the window, a replica's and a repair's records, the
  archive's and an export's indexes, the consumer's window are each built from keys in one
  process's memory. A future feature that sends or stores a digest (a shadow of hashes, an
  index on disk) needs a seed shared by the nodes instead. An id past `MAX_KEY` (1 KiB) travels
  as its 16-byte xxh3, a hash anyone computes, before a node seeds it. The secret seeds `xxh3`,
  not a keyed PRF: the Seed model abstracts the hash as one no producer can collide without the
  seed.
- **An id is its key's 64-bit digest** (`xxh3_64`, seeded by a secret of the process: the
  consumer's window, the archive's index and the node's dedup index alike): two keys of one digest are one id, and a later event of
  the other within the window is skipped, for that reader and in the archive. At random keys,
  about one pair in 2^64; not checked.
- **A consumer's dedup window before a node says its batches' times** (an earlier change's review,
  finding 1). The window goes by when the node took each batch (`ReadCursor::times`, answered
  `Kind::TimedBatches`; a consumer restarted far behind reads back the window before its cursor
  in the nodes' time, and an id sent again after the window is delivered again:
  `model_rebuild::a_lagging_restart_reads_back_the_window_before_its_cursor_by_node_time`,
  `an_id_sent_again_after_the_window_by_node_time_is_delivered`, Go's
  `TestAnIDSentAgainAfterTheWindowByNodeTimeIsDelivered`, and `features/dedup.feature`). A node
  of a version before it ignores the field and says no time, and a batch read from a pack has
  no record stamp: there the consumer's wall clock stands in, counted in `dedup_untimed` (Go
  `DedupUntimed`), and the two outcomes are as before: a lagging restart may deliver a later
  copy (`an_untimed_node_s_copy_older_than_the_consumer_s_window_is_not_read_back`), and a
  re-send read within the consumer's window is skipped; a pack's batch read after a node's time
  goes by the newest one seen, and those read before any by the first that comes
  (`a_batch_with_no_time_goes_by_the_nodes_time_not_the_consumers`). Each batch's time is when it was
  accepted (its first node took it from a producer), carried with it to every node: a replica
  logs it with its origin's time (`Kind::ReplicateTimed`), and a repair with its source's
  (`FetchLog::times`), never when it takes it (`dedup_read`'s `carried`, an earlier change's review;
  `model_accept::every_node_holds_a_batch_by_when_it_was_accepted`, and `features/dedup.feature`'s
  scenarios of copies repaired late). A segment of format 2 holds it in each record
  (`record::MAGIC`; format 1, before it, is refused by name at open, `log::older_format`). The window skips a
  copy within the window of the one it holds, whichever came first (`window gap`;
  `an_id_a_window_before_the_one_held_is_another_event`). What remains: two copies accepted by
  two nodes are a window apart by those nodes' clocks, so clock skew between nodes shifts the
  gap by as much; and a batch from a peer of a version before 7 (a rollout) is logged when this
  node takes it. A rollback across segment format 2 is refused, loudly (`features/upgrade.feature`).
  A node restored from a backup, or from the off-site archive, logs its batches when it restores
  them, until the unified object-store change, which bumps the backup and archive formats,
  carries the accept time in them.
- **String and integer constants on disk or the wire, across the brands' rename.**
  `brand-export.sh`'s `bytes` holds only byte literals (§7.1.1). The export's rename also touches
  `&str` literals (`rename_strings`), and no gate checks that one a format reads came out
  unchanged. Classified by hand on 2026-12-03: every `&str` literal with a `icecore` word in
  `crates/{node,cluster,storage,wire}/src` (200: 102 in test modules, 98 not). Of the 98, none is a
  format (read back from disk, the wire, another node or the other brand): 88 are `/metrics` names
  or messages that name one (renamed on purpose, BRAND-SPLIT §7.2: dashboards and alerts move at
  the cutover); 4 are the build-time env vars `ICECORE_ENTITLEMENT_KEY` and `ICECORE_COMMIT`
  (`option_env!`, so an image built from the Leader0 export is given `LEADER0_*`; without the key the
  build says it trusts none); 3 are thread names (`icecore-wal`, `icecore-seal`, `icecore-prealloc`);
  3 are the CLIs' own name and help. No data-directory file name, lock file, table name, snapshot
  key, archive object key or wire name holds a brand word, so the rename has none to change.
  Integer constants are not words, so no rename reaches them. The renamed binary itself is run
  against Icecore data directories nightly (the `leader0` job: the cross-brand scenarios with the
  full export's `leader0-node`). The engine crates' rename (BRAND-SPLIT
  §13) is held by equal export tree hashes before and after it, which covers every byte. A string
  check of its own is the upgrade if a format file gains a brand word.
- **The secret files the tools write** (finding 13 and the bare-metal renderer):
  `icecore-node init` makes its directory 0700 and each config 0600 whatever the umask, also
  over files that were there (`features/community.feature`), and `private:deploy/bare-metal/render.py`
  writes each config as a new owner-only file put in place, never through a link, in a
  directory no one else may write to (`smoke.sh`). Both binaries' `init` write through
  `icecore_node::node::private_dir` and `private_file` (`props_private`: modes over files that
  were there, a link replaced and not written through); the scenario runs on the Community and
  the Enterprise binary, and the smoke test checks `render.py`.
- **Listeners and the HTTP door's writers under load** (findings 22 and 23, the
  parts built): the node's metrics and RPC accept loops wait `ACCEPT_PAUSE` after a failed
  accept and go on (`retried`, the gateway's, now shared; the metrics loop used to end at
  one), a metrics request has `METRICS_WAIT` to arrive and be answered and the port serves 64
  at once (`props_recovery`, `features/metrics.feature`), and the HTTP door's writers stay at
  `open_streams` when every one is busy (`http::model`). Not built: a bound on unknown keys'
  lookups apart from known ones, the negative cache's scan, a byte reservation for HTTP read
  answers, bounded usage scans and incremental archive and pack listings (accepted risks).

- **The entitlement's limits under concurrent creates.** A tenant is counted on the node's
  copy of the control plane before the create is proposed: creates through several nodes at
  once, or one just after another before the copy is confirmed, can pass `max_tenants` by a
  few. Checking inside `State::apply` would put the clock and the file into the replicated
  state machine, where every node must decide alike. The creates a restore wraps are counted
  like a create (a deleted tenant's id it keeps, created and deleted again, is not:
  `node::props_entitlement`), under the same tolerance.
- **Enrolment by static config.** A node whose config already lists the larger cluster takes
  the grown list itself (`features/entitlement.feature`, the joining node): the nodes that were
  there refuse it, so the cluster's streams stay where they were. A cluster written larger in
  every node's config from the start is not gated. Until the editions split (the design notes,
  steps F to I), a node with no `entitlement` in its config enforces nothing. A build for tests
  without `ICECORE_ENTITLEMENT_KEY` trusts the tests' key; a release build without it trusts
  none, and a node told to go by an entitlement does not start (  `entitlement::props::a_release_built_without_the_vendor_s_key_trusts_none`; the image takes
  the key as a build argument, from the repository variable).

- **Operators' reads and appends in the audit log.** A node sees an operator and a gateway
  as the same unscoped token, and the gateway carries every tenant's requests: the node records
  what that token does to the control plane and to deletes, not what it reads or appends
  (docs/ARCHITECTURE.md, "The audit log"). Named operators' tokens are not built, so there is
  nothing of theirs to model.

- **Retired writer logs across nodes, and their records' growth on disk.** A retired log
  answers every lookup with the frontier it had in RAM (`Retire`, `store::model_dormant`),
  so what a peer, a client or repair sees of it is unchanged and `Replication`'s view of a
  frontier holds as before; no model of several nodes was extended. The records themselves stay
  for good (about 40 B each on disk, read only when a log that is not in RAM is named or a
  stream's logs are listed): bounding them needs a rule for when no peer or writer can name the
  log again, which nothing here gives.

- **Encryption at rest in a protocol model, and on a real dm-crypt device.** It is the volume's, with no
  protocol of the node's; the node only checks at its start that its data directory is on a
  dm-crypt device (`node::encrypted_volume`). `node::props_volume` checks that against a
  reference on made-up sysfs trees (stacks of devices, dm-crypt on every path down, on some or
  on none: an aggregate of an encrypted disk and a plain one is not encrypted) and that a
  node with `require_encrypted_volume` starts on this machine's volume exactly when it is one;
  `features/encryption.feature` checks the refusal on real processes. A real LUKS device is not
  in CI (it needs root and the dm-crypt module), so the yes is checked only on the made-up
  trees. Kani: the check decodes no bytes (a sysfs file's prefix).

- **A sequence never held between two batches of its log in one segment the cap drops.** A
  log keeps one range per segment (`Cold`), so what it drops with a segment is from the lowest
  batch it still has there to the end of the highest (`vacate` narrows it to those): a sequence
  that never reached the node between them goes with the range, refused and passed over as
  gone. The neighbours went too, so this node serves none of that stretch either way; a peer
  that holds it serves it. Exact pieces need several ranges per segment, which every lookup by
  range would have to tell apart (`NeverHeldNotGone` says so). A drop without `vacate` (after
  `VACATE_TRIES` failed passes) drops the range as absorbed: a sequence never held in it goes
  likewise, and what the log holds inside it is still read and a duplicate.
- **Loom for the storage write path.** Writers take the `Log` under one mutex (the WAL thread,
  and under write caching the callers, whose ordering against it is `WalGate`); other
  threads only read through `Reader` (atomics with acquire/release, `RwLock`s, a `Mutex` around the tail cache).
  There is no lock-free protocol for Loom to explore, and the publication order (`next_lsn`
  stored after the entries) is a single release store, covered by
  `readers_see_appends_concurrently_and_hit_the_tail_cache`.
- **Loom for the live feed.** The feed waits on a `tokio::sync::Notify` (registered before it
  checks the store, the documented no-lost-wakeup pattern) and re-reads the store from its
  position on every wake-up; Loom does not model tokio's primitives, and the model above covers
  what the feed computes from the store, at every interleaving of appends with it.
- **The segment cleaner with replacements, in a model.** Copy forward, the drop and a crash
  anywhere are `CleanerCrash` (above). A replacement is serialised with the copy by
  `Node::clean`, each copy group re-checking what is still retained under it, and is checked at
  the code instead: `node::props_cleaner`, the failpoint test at every step between copy and
  drop (`a_crash_anywhere_between_copy_and_delete_keeps_every_retained_batch_once`) and
  `props_majority` in `crates/cluster/tests/cluster.rs`.
- **Stream classes' lookup in a protocol model.** Which config a stream has is a pure function of its name.
  What classes did add is an interleaving: a read now trims its stream from the reader's task,
  between the cleaner's check and its copy's write (`Cleaner` (`private:crates/models/src/store.rs`), below; found in
  review, not by the first version of this record, which said no interleaving was new). The
  reads of idle streams past their age limit are example tests in `node::props_classes`, on the
  wall clock: the trim they call is what `store::model_trim` checks.
- **Scoped tokens in a protocol model.** Authorization is a pure function of a connection's identity and a
  request, checked once where requests enter; no interleaving of messages or crashes changes
  it. `Replication` already assumes what it enforces (only a node replicates).
- **Metrics and position expiry in a protocol model.** Which series a scrape has is a function of one node's
  config and positions; a position expires on each node by the commit's own time and the
  config, with no message between nodes. The one interleaving, a restart that replays an
  expired position from the log, is an operation of the property test.
- **The operating metrics in a protocol model, beside copies below target.** Latencies, counters and the
  volume, memory, request and identity gauges are a node's own counters, added where the event
  happens or read at scrape time; no message between nodes and no crash changes what they mean
  (they start at 0 on restart). The OS reads (`du`, `statvfs`, `/proc/self`) are checked by
  example against `du`, `df` and `getrusage`, not modelled. `Batch::kept` is counted by
  `Batch::parse`, which `proto::props` cover: every format round-trips with its count of kept
  events, and mutated or arbitrary bytes never panic. It has no Kani proof, as the mesh's codecs
  have none (above).
- **The append rate in a protocol model.** The limiter is one number per token under a lock, advanced by a
  pure function of the append's size and the clock; nodes do not coordinate it (which is its
  stated limit, not an interleaving to check).
- **TLS beyond its configuration.** The handshake, certificate parsing and verification are
  rustls's and are not verified here; what is ours is which side uses TLS, with which roots and
  name, and when a certificate is loaded again, and those are tested by example, not modelled:
  the reload is one lock around a pair and two file times.
- **Chunked events in a protocol model or Kani.** A chunk's tag is one byte and the reassembly is a state
  machine over one writer log's events in sequence order, which the broker already delivers;
  its properties are checked for every input shape by the property tests. No new message, no
  new interleaving.
<!-- agents -->
- **The extents decoder under Kani.** Not attempted. `Decoder::decode` returns anyhow errors
  and builds `Vec`s, and `icecore-client` depends on `icecore-mesh`: the mesh codecs' experience
  (the next item) is that Kani does not finish such code, and the `kani` job covers
  `icecore-storage` only. The property tests, the slow-way reference and the fuzz targets cover
  it instead. A decoder over plain slices with no allocation (what a node would use to check a
  recipe's bounds, ARCH-NEXT step 2) is where a Kani proof would fit.
- **An extents stream's retention.** A trim inside an arena makes the rest of the arena's
  events unreadable (a consumer passes them over, a node answers gone; both are checked).
  That the broker never trims inside an arena, and never stores a recipe it cannot rebuild,
  is the recipe-aware class and is not built: `ExtentsRead` assumes a writer that resets,
  and `MC_read_no_resets` is what a writer that does not costs.
<!-- /agents -->
- **`Node::read_event` under concurrent trims at the code.** The model has the interleavings;
  the code's tests trim before the read, not between its store reads (there is no seam to
  stop a read between two of them).
<!-- agents -->
- **The extents producer's failure rule at the code.** `Extents` is the rule; the code's
  side is tested by example on a cluster (a stream deleted under the producer, so its append
  is refused), not by a model test that injects failures into appends at random: the SDK has
  no seam for that, and an append that times out takes 30 seconds.
<!-- /agents -->
- **The mesh codecs under Kani.** They are built on `bytes::Bytes` and anyhow errors; even a
  10-byte `Ack::decode` did not finish in 300 s (atomics, vtables and allocation behind them).
  Property tests above cover them instead, at much larger sizes.
- **P or Stateright for the protocol.** `icecore-models` finds the counterexamples above in seconds
  on models a page long; a second model closer to the Rust code would mean keeping two models in
  step with no new class of bug in reach. Apalache: the state spaces are small enough for
  explicit checking, so symbolic checking buys nothing yet.
- **The summaries' decoders under Kani** (`summary::decode_stream`, `decode_checkpoint`): mesh
  code, like the codecs above; `summary::props` covers them (round trips, every one-byte flip,
  cut and extension refused, any bytes behind a valid checksum, a number longer than it needs or
  past 64 bits refused). redb itself (its pages, its
  commit) is trusted, as the filesystem is: `a_commit_is_read_back_after_a_reopen` and the crash
  tests (`summary:before_commit`, `summary:after_commit`) exercise it.
- **Dormant streams across nodes in a protocol model.** Dormancy is local to a node: a peer's repair wakes
  what it compares (`Inventory` covers what it follows), and `Replication` abstracts a
  node's store as the set of what it holds, which eviction does not change.
- **Index and segment header round trips under Kani.** They need a `File`; their decoders are
  proved panic-free above and the round trips are unit-tested.
- **The node on a current-thread runtime** (`icecore-node serve`'s default; `--runtime
  multi-thread` keeps the worker pool). It changes no protocol, format or invariant: the same tasks
  run, on one thread instead of a worker pool, and the WAL thread hands commits back the same
  way. What it needs, that nothing in the node blocks its runtime thread, is a property of the
  code rather than of an interleaving, and is checked by
  `three_nodes_replicate_on_one_current_thread_runtime` in `crates/cluster/tests/cluster.rs` (three
  nodes and their client on one current-thread runtime); the property and model tests above run
  the same node code on multi-thread runtimes.
- **Resident memory.** What the allocator keeps of freed memory, the page cache, the kernel's
  socket buffers and redb's own allocations are not rules of this code: no property test or
  model can state them. The memory suite covers them by measurement: each scenario runs real
  nodes under a cgroup limit that kills on an overrun and checks the process's peak resident
  memory (`VmHWM`) against a stated bound (`docs/MEMORY.md`, "The suite", has the limits it
  was run at). A scenario that passes says the node survived that workload at that size, not
  that no workload exists that it would not.
- **The streams that cannot leave RAM** (those of the active segment). The budget's rule above
  is stated with them excepted, because the code does except them: `docs/MEMORY.md`, finding
  5, is a design choice not made here. Likewise every row that table calls unbounded (a
  stream's writer logs, a compacted stream's keys, reader groups, a feed's held batches,
  `Status`): there is no rule to check until there is a bound.
- **Kani for the mesh's decoders.** CI runs Kani on `icecore-storage` only; `icecore-mesh` pulls
  in tokio and rustls, which Kani does not finish. The frame's length check is a pure function
  (`rpc::frame_len_ok`) whose property test covers both limits' edges and any 32-bit length;
  `Batch::parse` is covered by `proto::props` (any bytes under a valid CRC) and both by the
  libFuzzer targets `frame`, `batch` and `wire_round_trip` (Fuzzing, above).
- **The public Rust SDK (`clients/rust`) under the formal-coverage gate.** It is a workspace
  of its own (the crate the core repositories publish), outside the one the gate measures. Its wire
  formats, RPC, transport and placement are the node crate's files, byte for byte (CI's
  `rust-client` job compares them), so `proto::props`, `rpc::props` and the rest check them
  there; its own code (the SDK, the testkit) is checked by its model test against a cluster of
  nodes built from the same commit (`model` in `clients/rust/tests/model.rs`, as
  `crates/cluster/tests/sdk_model.rs`) and its example tests, which no gate measures line by line.
  Its copies of the nodes' code it shares are copies with the paths
  changed, not checked against the originals.
- **The Go SDK's owner and fork (`clients/go/owned.go`) under the formal-coverage gate.** Go has
  no proptest gate. Since S5 the Go owner is a thin caller of the node's owner (`Kind::Owner`):
  the protocol's rules run on the node (`crates/node/src/owner.rs`, checked by the cluster's
  `model_owner`, `model_fork` and `model_owner_rpc` walks), and the Go SDK's own code is the
  frame and the answers' words, checked by a unit test against a fake node
  (`TestAnOwnersAnswersReadAsTheNodeSaysThem`) and by `go-client`'s integration tests against
  three real nodes.
- **A damaged index entry read after the open** (`Reader::read` allocates the length the entry
  states; `docs/MEMORY.md`, finding 12). Not fixed and not proved here.
