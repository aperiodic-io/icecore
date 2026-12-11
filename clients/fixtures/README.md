# Golden format corpus

One set of bytes for every format a node or an SDK reads, each with what it reads as. The tests
of each decoder read it, so a format change has to update these files on purpose.

| File | Format | Pinned by | Also read by |
|---|---|---|---|
| `batch.json` | batches: PCB1, PCB2, PCB3, PCZ2 to PCZ5 | `crates/wire/tests/fixtures.rs` | Go (`TestBatchCorpusReads`) |
| `record.json` | storage records: PCR1 to PCR3 | `crates/storage/src/record.rs` (`props_fixtures`) | |
| `archive.json` | the archive's chunk (`PCAR`) and pack (`PCAP`), and other versions refused | `crates/node/tests/fixtures.rs` | |
| `wire.json` | frames, control JSON, xxh3, batches as the Go SDK writes them | `crates/cluster/tests/go_fixtures.rs` | Go |
| `journal.json` | what a session journal replays as a recorded step | the Python and TypeScript SDKs' tests | |
| `go_zstd.json` | the Go producer's PCZ5 batches | Go (`TestGoZstdBatchesForRust`) | `go_fixtures.rs` |

`batch.json`, `record.json` and `archive.json` are named by format and version (`corpus.rs`
checks them). An entry is never changed or removed: old bytes must still read, or be refused
loudly. Each test pins every entry of its file by a digest of its bytes and reading (`PINS`), so
an entry gone, edited, or added without its pin fails the check. Today's encoders must write
exactly the bytes of their entry (for zstd blocks, the same reading). A new format version gets
a new name. `ICECORE_WRITE_FIXTURES=1` adds the new entry and fills in the reading of any entry
that has none yet, such as old bytes pasted in from history; it never rewrites an existing
entry, and the check then names the pin to add. A node reads one archive version, so after an
archive version bump the last version's entries may read as refused, naming their version
(`retired` in `crates/node/tests/fixtures.rs`), unchanged; no other file allows that.
`wire.json` is regenerated whole, as its header says.

<!-- agents -->
`codec.json` pins the trace codec (`clients/codec/src/abi.rs`); the Python and TypeScript SDKs'
tests read it too. It is regenerated whole, as its header says.
<!-- /agents -->
