//! A Community node's backup to one file, and its restore into an empty node
//! (the design notes, B2). The file is a pack of the archive's format (`archive`): its
//! index, then each writer log's chunks (`encode_chunk`), so a file damaged or cut short is
//! refused by the archive's own decoders (`pack_index`, `decode_chunk`; Kani: `walk_index`).
//! A reader group's position is a batch of the positions' log, and comes back with the rest.
//!
//! The restore keeps icecore-models `restore` (`Restore`), a rule each: `verify` (every chunk
//! read before the node is written), `mark` (`RESTORING` durable before the first batch),
//! `unmark_last` (it goes only once all is taken and checkpointed), `refuse` (`unfinished`:
//! `LocalNode::start` does not serve a marked node), `resume` (a restore runs again into a
//! marked node: what it took is taken again as a duplicate), `named` (the marker names its
//! file, and a restore of another is refused) and `digest` (the name is the whole file's
//! digest, `Verified::digest`: two files of one length are two names).

use crate::archive::{
    Entry, MAX_CHUNK, PACK_HEAD, decode_chunk, encode_chunk, pack_head, pack_index,
};
use crate::node::LocalNode;
use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, bail, ensure};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// What a restore leaves in the data directory until all it took is durable.
pub const RESTORING: &str = "restoring";
/// What the marker begins with: its version, 2, and the digest it holds after it (`marker`).
/// Version 1 held the file's size and a CRC-32C of its sealed index, the same for every index:
/// two backups of one length were one name (audit 2026-12-10). It is refused, not read.
const MARKER: &str = "icecore-restore 2 blake3 ";
/// A chunk's batches, about (a chunk holds one batch at least).
const CHUNK_BYTES: usize = 1 << 20;

/// What a backup or a restore did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Done {
    pub logs: u64,
    pub chunks: u64,
    pub batches: u64,
    pub bytes: u64,
    /// Batches a restore did not take: below what the node trimmed or deleted of their log.
    pub dropped: u64,
}

/// Refused: a restore into `dir` began and did not finish (model rule `refuse`).
pub fn unfinished(dir: &Path) -> Result<()> {
    ensure!(
        !dir.join(RESTORING).exists(),
        "{}: a restore of this directory did not finish, and the node holds part of the backup: \
         run the restore again with the same file (it goes on from where it stopped), or empty \
         the directory",
        dir.display()
    );
    Ok(())
}

/// Refused: `dir` holds no log (a new or wrong data directory), which a node opening it would
/// make, and back up empty.
pub fn holds_a_log(dir: &Path) -> Result<()> {
    ensure!(
        dir.join("log/MANIFEST").exists(),
        "{}: holds no log (no log/MANIFEST): is it the node's data directory?",
        dir.display()
    );
    Ok(())
}

/// What a backup of a node with an object store (`NodeConfig::object_store`) says beside what
/// it did: its file holds the node's disk, and what only the store holds is not in it.
pub fn note(cfg: &crate::node::NodeConfig) -> Option<&'static str> {
    cfg.object_store.as_ref().map(|_| {
        "note: the node's object_store is not in this backup: chunks that only the store holds \
         (past what the node keeps on its disk) are not in the file; back the store up with it"
    })
}

/// The node's every writer log, but a deleted one, to the file `to`, made durably: written
/// beside it, fsynced, renamed, then the directory fsynced.
pub async fn backup(node: &LocalNode, to: &Path) -> Result<Done> {
    let streams = node.store.frontiers(None);
    ensure!(
        streams.into_iter().any(|f| !f.log.stream.starts_with('_')),
        "{}: the node holds no stream: is it the node's data directory?",
        node.cfg.data_dir.display()
    );
    // (this process's own, beside `to`; gone at the end whether it wrote `to` or failed. A
    // backup killed leaves them: the runbook says so)
    let with = |ext: &str| PathBuf::from(format!("{}.{}.{ext}", to.display(), std::process::id()));
    let (body, part) = (with("body"), with("part"));
    let done = write(node, to, &body, &part).await;
    for p in [&body, &part] {
        let _ = std::fs::remove_file(p);
    }
    done
}

/// `backup`'s work: the chunks to `body_path`, then its head and they to `part`, renamed `to`.
async fn write(node: &LocalNode, to: &Path, body_path: &Path, part: &Path) -> Result<Done> {
    let mut body = std::io::BufWriter::new(File::create(body_path)?);
    let (mut index, mut done) = (vec![], Done::default());
    let mut put = |log: &LogId, from, to, begin, run: &[(bytes::Bytes, u64)]| -> Result<()> {
        let (batches, times): (Vec<_>, Vec<_>) = run.iter().cloned().unzip();
        let chunk = encode_chunk(log, from, to, begin, &batches, &times);
        body.write_all(&chunk)?;
        let len = chunk.len() as u64;
        let (era, off) = (0, 0);
        let entry = Entry::Chunk {
            from,
            to,
            begin,
            era,
            off,
            len,
        };
        index.push((log.clone(), entry));
        done.chunks += 1;
        done.batches += run.len() as u64;
        done.bytes += len;
        Ok(())
    };
    for f in node.store.frontiers(None) {
        let log = f.log;
        let (floor, deleted_below) = node.store.begins(&log);
        if log.epoch < deleted_below {
            continue;
        }
        done.logs += 1;
        let mut at = floor;
        loop {
            let read =
                (node.store.log_batches(&log, at, CHUNK_BYTES)).map_err(anyhow::Error::msg)?;
            // runs without a gap, each a chunk
            let (mut range, mut run): (Option<(u64, u64)>, Vec<_>) = (None, vec![]);
            let parsed = (read.into_iter())
                .map(|bytes| Ok((Batch::parse(bytes.clone())?, bytes)))
                .collect::<Result<Vec<_>>>()?;
            // (from `at` on: one that ends at or below it is in a chunk already)
            for (b, bytes) in parsed.into_iter().filter(|(b, _)| b.end_seq() > at) {
                let (first, end) = (b.id.first_seq, b.end_seq());
                range = match range {
                    Some((from, to)) if first == to => Some((from, end)),
                    Some((from, to)) => {
                        put(&log, from, to, floor.min(from), &run)?;
                        run.clear();
                        Some((first, end))
                    }
                    None => Some((first, end)),
                };
                // (when the batch was accepted, its record's: a restore keeps it)
                run.push((bytes, node.store.time_of_batch(&b.id).unwrap_or(0)));
            }
            let Some((from, to)) = range else { break };
            put(&log, from, to, floor.min(from), &run)?;
            at = to;
        }
    }
    drop(body.into_inner()?);
    let mut body = File::open(body_path)?;
    {
        let mut out = std::io::BufWriter::new(File::create(part)?);
        out.write_all(&pack_head(&index, false))?;
        std::io::copy(&mut body, &mut out)?;
        out.into_inner()?.sync_all()?;
    }
    std::fs::rename(part, to)?;
    let dir = to.parent().filter(|d| !d.as_os_str().is_empty());
    File::open(dir.unwrap_or(Path::new(".")))?.sync_all()?;
    Ok(done)
}

/// A backup file read whole and checked (`verify`), for a restore to take from. What `verify`
/// read is what the restore takes and names its marker by: a caller cannot change it between
/// them (audit 2026-12-10, follow-up).
///
/// ```compile_fail,E0616
/// let mut v = icecore_node::backup::verify(std::path::Path::new("f")).unwrap();
/// v.index.clear();
/// ```
///
/// ```compile_fail,E0616
/// let mut v = icecore_node::backup::verify(std::path::Path::new("f")).unwrap();
/// v.digest = blake3::hash(b"another file");
/// ```
#[derive(Debug)]
pub struct Verified {
    file: File,
    index: Vec<(LogId, Entry)>,
    /// BLAKE3 of the whole file, as `verify` read it: a restore's marker names the file by it.
    digest: blake3::Hash,
}

/// The backup file at `path`, every chunk of it read and checked: refused if any byte is
/// damaged, or the file is cut short (model rule `verify`), with its digest (rule `digest`).
pub fn verify(path: &Path) -> Result<Verified> {
    let whole = || {
        format!(
            "{}: not a whole backup: damaged or cut short",
            path.display()
        )
    };
    let mut f = File::open(path).with_context(|| format!("{}", path.display()))?;
    let mut digest = blake3::Hasher::new();
    std::io::copy(&mut f, &mut digest).with_context(|| format!("{}", path.display()))?;
    f.seek(SeekFrom::Start(0))?;
    let index = read_index(&mut f).with_context(whole)?;
    for (log, e) in &index {
        read_chunk(&mut f, log, e).with_context(whole)?;
    }
    let digest = digest.finalize();
    Ok(Verified {
        file: f,
        index,
        digest,
    })
}

/// What a restore's marker holds for the file of `digest`. (Two files of one name are one
/// file: a restore of one after the other takes each batch again as a duplicate.)
fn marker(digest: &blake3::Hash) -> String {
    format!("{MARKER}{}", digest.to_hex())
}

/// The file's index.
fn read_index(f: &mut File) -> Result<Vec<(LogId, Entry)>> {
    let size = f.metadata()?.len();
    let mut head = [0; PACK_HEAD];
    f.read_exact(&mut head)?;
    let len = crate::archive::pack_index_len(&head)?;
    ensure!(len as u64 <= size, "an index of {len} bytes in {size}");
    let mut b = vec![0; len];
    f.seek(SeekFrom::Start(0))?;
    f.read_exact(&mut b)?;
    pack_index(&b, size)
}

/// The batches of the chunk `e` of `log` in the file.
fn read_chunk(f: &mut File, log: &LogId, e: &Entry) -> Result<Vec<Batch>> {
    let &Entry::Chunk {
        from, to, off, len, ..
    } = e
    else {
        bail!("{log:?}: a mark, which a backup holds none of");
    };
    ensure!(len <= MAX_CHUNK, "a chunk of {len} bytes");
    let mut b = vec![0; len as usize];
    f.seek(SeekFrom::Start(off))?;
    f.read_exact(&mut b)?;
    decode_chunk(&b, log, from, to)?.parsed()
}

/// The backup file `from` (checked whole by `verify`) restored into `node`, empty or marked by
/// a restore of the same file that did not finish: each chunk's batches taken under
/// their identity (`LocalNode::take`), each log told where it begins (`LocalNode::begin_at`).
/// The node is opened by `LocalNode::open_restoring`. `said` hears of each chunk taken (its
/// number from 1, and of how many); an error from it stops the restore there, as the process
/// killed (the tests').
pub async fn restore(
    node: &LocalNode,
    from: Verified,
    mut said: impl FnMut(usize, usize) -> Result<()>,
) -> Result<Done> {
    let dir = &node.cfg.data_dir;
    let Verified {
        file: mut f,
        index,
        digest,
    } = from;
    let name = marker(&digest);
    let marker = dir.join(RESTORING);
    // Run: into an empty node, or one marked by a restore of this file (rules `resume`, `named`)
    let had = match std::fs::read_to_string(&marker) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        read => Some(read?),
    };
    if let Some(had) = had {
        // (a marker of another version: version 1 cannot tell backups of one length apart)
        ensure!(
            had.starts_with(MARKER),
            "{}: the restore that did not finish here was begun by another version of \
             icecore-node, whose marker ({had:?}) does not say which backup file it was of: empty \
             the directory, then run the restore again",
            dir.display()
        );
        ensure!(
            had == name,
            "{}: the restore that did not finish here was of another backup file (it names \
             {had:?}, this one is {name:?}): run it again with that file, or empty the directory",
            dir.display()
        );
    } else {
        ensure!(
            node.store.durable_len() == 0,
            "{}: the node holds data, and a restore is into an empty node: empty the directory \
             first",
            dir.display()
        );
        // Mark (rule `mark`), naming the file
        crate::node::write_durably(dir, vec![(marker.clone(), name.into_bytes())])?;
    }
    let (mut done, mut first) = (Done::default(), BTreeMap::new());
    // Take
    for (i, (log, e)) in index.iter().enumerate() {
        let batches = read_chunk(&mut f, log, e)?;
        for (b, held) in batches.iter().zip(node.take(&batches).await?) {
            match held {
                Ok(true) => done.batches += 1,
                Ok(false) => done.dropped += 1,
                // (Batch identity: no restore into an empty node meets it)
                Err(e) => {
                    bail!("{log:?}: {e}: the node holds other bytes under a batch's identity")
                }
            }
            done.bytes += b.bytes.len() as u64;
        }
        if let Some(b) = batches.first() {
            let seq = first.entry(log).or_insert(b.id.first_seq);
            *seq = b.id.first_seq.min(*seq);
        }
        done.chunks += 1;
        said(i + 1, index.len())?;
    }
    for (log, seq) in &first {
        node.begin_at(log, *seq).await?;
    }
    done.logs = first.len() as u64;
    // Finish (rule `unmark_last`): all taken is durable, and so is where each log begins
    node.checkpoint().await?;
    std::fs::remove_file(&marker)?;
    File::open(dir)?.sync_all()?;
    Ok(done)
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::node::NodeConfig;
    use crate::store::Cursor;
    use proptest::prelude::*;
    use std::sync::Arc;

    fn cfg(d: &Path) -> NodeConfig {
        let mut c = NodeConfig::single(0, "a", d.to_path_buf(), "tok".into());
        c.target_copies = 1;
        c
    }

    async fn open(d: &Path) -> Arc<LocalNode> {
        LocalNode::open_restoring(cfg(d)).await.unwrap()
    }

    /// Each log's batches as the node holds them, byte for byte.
    fn held(node: &LocalNode) -> BTreeMap<LogId, Vec<bytes::Bytes>> {
        (node.store.frontiers(None).into_iter())
            .filter(|f| !f.log.stream.starts_with('_'))
            .map(|f| {
                let all = node.store.log_batches(&f.log, 0, usize::MAX);
                (f.log, all.unwrap())
            })
            .collect()
    }

    /// Each batch's accept time, as the node holds it.
    fn times(node: &LocalNode) -> Vec<Option<u64>> {
        (held(node).values().flatten())
            .map(|b| {
                node.store
                    .time_of_batch(&Batch::parse(b.clone()).unwrap().id)
            })
            .collect()
    }

    /// A node of `logs` (each its batches' sizes, and a gap after the first if asked), one
    /// reader group's position in the first stream, its backup file in `d`, and its batches'
    /// accept times.
    async fn backed_up(
        d: &Path,
        logs: &[(Vec<usize>, bool)],
    ) -> (
        BTreeMap<LogId, Vec<bytes::Bytes>>,
        Cursor,
        PathBuf,
        Vec<Option<u64>>,
    ) {
        let node = open(&d.join("a")).await;
        let mut cursor = Cursor::new();
        for (i, (sizes, gap)) in logs.iter().enumerate() {
            let log = LogId {
                stream: format!("s{}", i % 2),
                writer: format!("w{i}"),
                epoch: 1,
            };
            for (k, size) in sizes.iter().enumerate() {
                let seq = k as u64 + u64::from(*gap && k > 0);
                let body = vec![k as u8; *size];
                let b = Batch::encode(&log, seq, &[(seq, &body[..])]).unwrap();
                assert!(node.append(1, b).await.is_success());
                cursor.insert(log.clone(), seq);
            }
        }
        cursor.retain(|l, _| l.stream == "s0");
        node.commit_position("g", "s0", &cursor).await.unwrap();
        let file = d.join("node.backup");
        let done = backup(&node, &file).await.unwrap();
        assert!(done.batches >= logs.iter().map(|l| l.0.len() as u64).sum::<u64>());
        (held(&node), cursor, file, times(&node))
    }

    fn logs() -> impl Strategy<Value = Vec<(Vec<usize>, bool)>> {
        let sizes = prop::collection::vec(prop_oneof![1usize..64, 200_000usize..400_000], 1..8);
        prop::collection::vec((sizes, any::<bool>()), 1..4)
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// Why: a backup of the wrong or a new data directory (a config's typo) would succeed
    /// with nothing in it, and the operator then wipe the node they meant to keep. A directory
    /// with no log is refused before a node opens it (which would make one), and a node that
    /// holds no stream is refused, with no file written.
    #[test]
    fn a_backup_of_a_directory_with_no_log_or_no_stream_is_refused() {
        rt().block_on(async {
            let d = tempfile::tempdir().unwrap();
            let a = d.path().join("a");
            let e = holds_a_log(&a).unwrap_err();
            assert!(e.to_string().contains("holds no log"), "{e:#}");
            assert!(!a.exists());
            let node = open(&a).await;
            holds_a_log(&a).unwrap();
            let file = d.path().join("empty.backup");
            let e = backup(&node, &file).await.unwrap_err();
            assert!(e.to_string().contains("holds no stream"), "{e:#}");
            assert!(!file.exists());
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(6))]

        /// Why: a backup is worth what its restore gives back. An empty node restored from it
        /// holds every writer log's batches byte for byte (runs with a gap and chunks of many
        /// batches among them), each with the time the backed-up node accepted it (a dedup
        /// window and retention count from it), and the reader group's position, through a
        /// restart.
        #[test]
        fn a_restored_node_holds_every_batch_and_position_of_its_backup(logs in logs()) {
            rt().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let (want, cursor, file, accepted) = backed_up(d.path(), &logs).await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                let b = d.path().join("b");
                let node = open(&b).await;
                let done = restore(&node, verify(&file).unwrap(), |_, _| Ok(())).await.unwrap();
                assert_eq!(done.dropped, 0);
                assert_eq!(held(&node), want);
                assert_eq!(times(&node), accepted, "each batch's accept time");
                drop(node);
                let node = LocalNode::start(cfg(&b)).await.unwrap();
                assert_eq!(held(&node), want, "after a restart");
                assert_eq!(times(&node), accepted, "each accept time, after a restart");
                assert_eq!(node.position("g", "s0"), Some(cursor));
            });
        }

        /// Why: a damaged backup restored would serve other bytes than were acknowledged, and
        /// one cut short would serve a log short. Each byte of the file is under a checksum or
        /// a length, and the restore refuses it before it writes anything (model rule
        /// `verify`).
        #[test]
        fn a_backup_with_any_byte_changed_or_cut_short_is_refused(
            logs in logs(),
            at in any::<prop::sample::Index>(),
            flip in 1u8..,
        ) {
            rt().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let (_, _, file, _) = backed_up(d.path(), &logs).await;
                let good = std::fs::read(&file).unwrap();
                let i = at.index(good.len());
                let mut bad = good.clone();
                bad[i] ^= flip;
                std::fs::write(&file, &bad).unwrap();
                let e = verify(&file).unwrap_err();
                assert!(format!("{e:#}").contains("damaged or cut short"), "{e:#}");
                std::fs::write(&file, &good[..i]).unwrap();
                assert!(verify(&file).is_err(), "cut at {i} of {}", good.len());
            });
        }

        /// Why: a restore killed in the middle leaves part of the backup on the node. Killed
        /// after any chunk (icecore-models `restore`'s `Crash` at each step), the node refuses
        /// to start (rule `refuse`), and the restore run again (rule `resume`) gives back all
        /// of it; a node that holds data without the marker is refused a restore.
        #[test]
        fn a_restore_killed_after_any_chunk_is_refused_a_start_and_finishes_when_run_again(
            logs in logs(),
            kill in any::<prop::sample::Index>(),
        ) {
            rt().block_on(async {
                let d = tempfile::tempdir().unwrap();
                let (want, _, file, _) = backed_up(d.path(), &logs).await;
                let index = verify(&file).unwrap().index;
                let k = kill.index(index.len()) + 1;
                let b = d.path().join("b");
                let node = open(&b).await;
                let killed = restore(&node, verify(&file).unwrap(), |i, _| {
                    ensure!(i < k, "killed");
                    Ok(())
                });
                assert!(killed.await.is_err());
                drop(node);
                let e = LocalNode::start(cfg(&b)).await.err().expect("refused");
                assert!(e.to_string().contains("did not finish"), "{e:#}");
                // nor does the Enterprise node serve it (model rule `refuse_enterprise`)
                let e = LocalNode::open_with(cfg(&b), Arc::default(), true).await.err();
                assert!(e.expect("refused").to_string().contains("did not finish"));
                let node = open(&b).await;
                // a restore of another backup into it is refused (rule `named`)
                let other = d.path().join("other");
                let o = open(&other).await;
                assert!(o.append(1, batch("another", 0, b"x")).await.is_success());
                let other_file = d.path().join("other.backup");
                backup(&o, &other_file).await.unwrap();
                let e = restore(&node, verify(&other_file).unwrap(), |_, _| Ok(()));
                let e = e.await.unwrap_err().to_string();
                assert!(e.contains("another backup file"), "{e}");
                restore(&node, verify(&file).unwrap(), |_, _| Ok(())).await.unwrap();
                assert_eq!(held(&node), want);
                // and once finished, the node is not empty, and is refused another
                let e = restore(&node, verify(&file).unwrap(), |_, _| Ok(())).await.unwrap_err();
                assert!(e.to_string().contains("holds data"), "{e:#}");
                drop(node);
                let node = LocalNode::start(cfg(&b)).await.unwrap();
                assert_eq!(held(&node), want, "after a restart");
            });
        }
    }

    #[tokio::test]
    async fn a_node_shut_down_lets_its_directory_go_though_its_tasks_still_hold_it() {
        // Why: `icecore dev` (and a test) starts a node again in its process once the first is
        // shut down, while the first's last tasks still hold it: the directory is free then.
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(cfg(d.path())).await.unwrap();
        let kept = Arc::clone(&node);
        node.shutdown().await;
        drop(node);
        let again = LocalNode::start(cfg(d.path())).await;
        assert!(again.is_ok(), "{:#}", again.err().unwrap());
        drop(kept);
    }

    #[tokio::test]
    async fn a_backup_or_restore_of_a_running_node_s_directory_is_refused() {
        // Why: a backup or restore of a directory the node serves from would write under it
        // and read what it changes. The node's log holds its directory (`icecore_storage::LOCK`),
        // and each is refused, by the words a second node is (features/storage.feature).
        let d = tempfile::tempdir().unwrap();
        let node = LocalNode::start(cfg(d.path())).await.unwrap();
        let backup = LocalNode::open_with(cfg(d.path()), Arc::default(), false).await;
        let restore = LocalNode::open_restoring(cfg(d.path())).await;
        for e in [backup.err(), restore.err()] {
            let e = format!("{:#}", e.expect("refused"));
            assert!(e.contains("another node holds this data directory"), "{e}");
        }
        drop(node);
    }

    /// One batch of `stream` (writer "w", epoch 1) at `seq`, its payload `body`.
    fn batch(stream: &str, seq: u64, body: &[u8]) -> bytes::Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let now = crate::store::now_ms() * 1000;
        Batch::encode(&log, seq, &[(now, body)]).unwrap()
    }

    #[tokio::test]
    async fn a_deleted_stream_is_not_in_a_backup() {
        // Why: a delete is for good: a restore must not bring the stream back.
        let d = tempfile::tempdir().unwrap();
        let node = open(&d.path().join("a")).await;
        for s in ["kept", "gone"] {
            assert!(node.append(1, batch(s, 0, b"x")).await.is_success());
        }
        assert!(node.delete_stream("gone").await.unwrap() > 0);
        let file = d.path().join("f");
        backup(&node, &file).await.unwrap();
        let streams: Vec<String> = (verify(&file).unwrap().index.into_iter())
            .map(|(l, _)| l.stream)
            .filter(|s| !s.starts_with("__"))
            .collect();
        assert_eq!(streams, ["kept"]);
    }

    #[tokio::test]
    async fn a_restored_node_refuses_what_a_delete_refused_before_the_backup() {
        // Why: a delete is for good (an older epoch of the stream is refused a write), and a
        // restored node must keep it: the floors' log, with the deletes' records, is in the
        // backup like any other log.
        let d = tempfile::tempdir().unwrap();
        let node = open(&d.path().join("a")).await;
        assert!(node.append(1, batch("gone", 0, b"x")).await.is_success());
        assert!(node.delete_stream("gone").await.unwrap() > 0);
        assert!(!node.append(1, batch("gone", 1, b"y")).await.is_success());
        let file = d.path().join("f");
        backup(&node, &file).await.unwrap();
        let b = open(&d.path().join("b")).await;
        restore(&b, verify(&file).unwrap(), |_, _| Ok(()))
            .await
            .unwrap();
        drop(b);
        let b = LocalNode::start(cfg(&d.path().join("b"))).await.unwrap();
        assert!(!b.append(1, batch("gone", 1, b"y")).await.is_success());
    }

    #[tokio::test]
    async fn a_backup_that_fails_leaves_no_file_of_its_own() {
        // Why: what a backup writes beside its name is its own: one that fails leaves none
        // behind for the operator to clean or take for a backup.
        let d = tempfile::tempdir().unwrap();
        let node = open(&d.path().join("a")).await;
        assert!(node.append(1, batch("s", 0, b"x")).await.is_success());
        let to = d.path().join("out");
        std::fs::create_dir(&to).unwrap();
        std::fs::write(to.join("in the way"), b"").unwrap();
        assert!(backup(&node, &to).await.is_err());
        let names: Vec<_> = (std::fs::read_dir(d.path()).unwrap())
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("out."))
            .collect();
        assert!(names.is_empty(), "{names:?}");
    }

    #[tokio::test]
    async fn a_file_that_holds_a_mark_is_no_backup() {
        // Why: a pack of the archive may hold marks (a floor, a delete) a restore of a backup
        // does not apply: such a file is refused, not restored without them.
        let d = tempfile::tempdir().unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let file = d.path().join("f");
        let pack = crate::archive::encode_pack(&[(log, crate::archive::Item::Tomb)], false);
        std::fs::write(&file, pack).unwrap();
        let e = verify(&file).unwrap_err();
        assert!(format!("{e:#}").contains("a mark"), "{e:#}");
    }

    #[tokio::test]
    async fn a_restore_counts_what_a_delete_drops_and_refuses_other_bytes_under_an_identity() {
        // Why: a restore run again into a marked node may meet what that node did meanwhile
        // or another backup than the one it began with. A batch below what the node deleted
        // of its log is not taken, and the operator is told how many; other bytes under a
        // batch's identity are refused (Batch identity), not mixed.
        let d = tempfile::tempdir().unwrap();
        let node = open(&d.path().join("a")).await;
        assert!(node.append(1, batch("s", 0, b"one")).await.is_success());
        let file = d.path().join("f");
        backup(&node, &file).await.unwrap();
        // (marked by a restore of this file that did not finish)
        let name = marker(&verify(&file).unwrap().digest);
        let mark = |n: &LocalNode| {
            let dir = &n.cfg.data_dir;
            let m = (dir.join(RESTORING), name.clone().into_bytes());
            crate::node::write_durably(dir, vec![m]).unwrap();
        };
        let b = open(&d.path().join("b")).await;
        assert!(b.append(1, batch("s", 0, b"one")).await.is_success());
        assert!(b.delete_stream("s").await.unwrap() > 0);
        mark(&b);
        let done = restore(&b, verify(&file).unwrap(), |_, _| Ok(())).await;
        assert_eq!(done.unwrap().dropped, 1);
        let c = open(&d.path().join("c")).await;
        assert!(c.append(1, batch("s", 0, b"other")).await.is_success());
        mark(&c);
        let e = restore(&c, verify(&file).unwrap(), |_, _| Ok(())).await;
        assert!(e.unwrap_err().to_string().contains("other bytes"));
    }

    /// Two backup files of the same length: one of streams `aa` and `bb` (payload `x`), the
    /// other of `streams` (payload `body`), each one batch a stream.
    async fn two_of_a_length(d: &Path, streams: [&str; 2], body: &[u8]) -> [PathBuf; 2] {
        let mut files = vec![];
        for (n, streams, body) in [("one", ["aa", "bb"], &b"hello"[..]), ("two", streams, body)] {
            let node = open(&d.join(n)).await;
            for s in streams {
                assert!(node.append(1, batch(s, 0, body)).await.is_success());
            }
            let file = d.join(format!("{n}.backup"));
            backup(&node, &file).await.unwrap();
            files.push(file);
        }
        let len = |f: &PathBuf| f.metadata().unwrap().len();
        assert_eq!(
            len(&files[0]),
            len(&files[1]),
            "the premise: files of one length"
        );
        files.try_into().unwrap()
    }

    /// Why: a restore killed and run again with another backup file of the same length (the
    /// marker named a file by its length and a checksum that is the same for every index,
    /// audit 2026-12-10) took the other's streams beside what it took of the first, and the
    /// node served both. Run again with any other file, of other streams or of the same
    /// streams' other bytes, it is refused (model rule `named`, `digest`) before it takes
    /// anything; the first file then finishes, and the node holds its streams alone.
    #[tokio::test]
    async fn a_restore_run_again_with_another_backup_of_the_same_length_is_refused() {
        for (streams, body) in [(["cc", "dd"], &b"hello"[..]), (["aa", "bb"], &b"jello"[..])] {
            let d = tempfile::tempdir().unwrap();
            let [a, b] = two_of_a_length(d.path(), streams, body).await;
            let node = open(&d.path().join("restore")).await;
            let killed = restore(&node, verify(&a).unwrap(), |i, _| {
                ensure!(i < 1, "killed");
                Ok(())
            });
            assert!(killed.await.is_err());
            let e = restore(&node, verify(&b).unwrap(), |_, _| Ok(()))
                .await
                .unwrap_err();
            assert!(
                e.to_string().contains("another backup file"),
                "{streams:?}: {e:#}"
            );
            restore(&node, verify(&a).unwrap(), |_, _| Ok(()))
                .await
                .unwrap();
            let streams: Vec<_> = held(&node).into_keys().map(|l| l.stream).collect();
            assert_eq!(streams, ["aa", "bb"]);
            let want = held(&*open(&d.path().join("one")).await);
            assert_eq!(held(&node), want);
        }
    }

    /// Why: a marker of version 1 (a file's size and its index's checksum) cannot say which
    /// backup the restore it marks was of, and a node marked by one must not take any file.
    /// It is refused, saying what to do, and the node is left as it was.
    #[tokio::test]
    async fn a_restore_into_a_node_marked_by_the_older_marker_is_refused_saying_what_to_do() {
        let d = tempfile::tempdir().unwrap();
        let node = open(&d.path().join("a")).await;
        assert!(node.append(1, batch("s", 0, b"x")).await.is_success());
        let file = d.path().join("f");
        backup(&node, &file).await.unwrap();
        let b = open(&d.path().join("b")).await;
        let m = (b.cfg.data_dir.join(RESTORING), b"96 4867a8c7".to_vec());
        crate::node::write_durably(&b.cfg.data_dir, vec![m]).unwrap();
        let e = restore(&b, verify(&file).unwrap(), |_, _| Ok(())).await;
        let e = e.unwrap_err().to_string();
        assert!(
            e.contains("another version") && e.contains("empty the directory"),
            "{e}"
        );
        assert!(held(&b).is_empty());
    }

    #[tokio::test]
    async fn a_node_with_an_object_store_backs_up_its_disk_and_says_the_store_is_not_in_it() {
        // Why: a node alone with `object_store` puts its log in the store as it goes; its disk
        // is still its own, and backs up as ever. What only the store holds (chunks past what
        // the node keeps) is not in the file, and the operator is told so, not left to
        // believe the file is all.
        let d = tempfile::tempdir().unwrap();
        let mut c = cfg(&d.path().join("n"));
        let url = format!("file://{}", d.path().join("store").display());
        c.object_store = Some(serde_json::from_value(serde_json::json!({ "url": url })).unwrap());
        assert!(note(&c).is_some_and(|n| n.contains("not in this backup")));
        assert_eq!(note(&cfg(&d.path().join("m"))), None);
        let node = LocalNode::open_with(c, Arc::default(), false)
            .await
            .unwrap();
        assert!(node.append(1, batch("s", 0, b"x")).await.is_success());
        let done = backup(&node, &d.path().join("b")).await.unwrap();
        assert_eq!((done.logs, done.batches), (1, 1));
    }
}
