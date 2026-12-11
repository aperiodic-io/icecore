//! Deletes followed to every copy (features/delete.feature; docs/ARCHITECTURE.md, "Deletes
//! followed to every copy"): within the bound an operator configures, nothing of a deleted
//! stream is left in any file of a node that is up, or in the object store (the archive and the
//! cold tier).

use super::*;

#[given(
    regex = r#"^a 3-node cluster with 1 MiB segments, where tenant sessions under "([\w/*-]+)" keep (\d+) seconds and are tiered in the object store it is archived to every second, that follows deletes within (\d+) seconds$"#
)]
async fn followed_cluster(w: &mut Mesh, class: String, secs: u64, within: u64) {
    let none = String::new;
    let s = secs.to_string();
    crate::cluster(
        w,
        3,
        1,
        none(),
        class.clone(),
        none(),
        s,
        "x".into(),
        none(),
        none(),
        none(),
        none(),
        none(),
        none(),
        none(),
        none(),
    )
    .await;
    let store = crate::archive::store(w);
    std::fs::create_dir_all(&store).unwrap();
    // as an operator writes it: one store, the archive of every stream and the cold tier of
    // the sessions' class
    let object_store = serde_json::json!({
        "url": format!("file://{}", store.display()),
        "interval_ms": 1000, "timeout_ms": 2000, "takeover_ms": 6000, "compact_grace_ms": 1000,
    });
    crate::archive::reconfigure(w, |v| {
        v["object_store"] = object_store.clone();
        v["streams"][&class]["tier"] = true.into();
        v["delete_within_ms"] = (within * 1000).into();
    })
    .await;
    crate::archive::start_all(w).await;
}

/// The live chunks the object store holds of `stream`'s logs, by log.
fn stored(
    w: &Mesh,
    stream: &str,
) -> std::collections::BTreeMap<LogId, Vec<crate::archive::Packed>> {
    let mut all = crate::archive::chunks_in(&crate::archive::store(w));
    all.retain(|log, _| log.stream == stream);
    all
}

#[then(
    regex = r#"^within (\d+) seconds the object store holds stream "([\w/-]+)"'s session and no node serves it from disk$"#
)]
async fn session_tiered(w: &mut Mesh, secs: u64, stream: String) {
    let began = Instant::now();
    let epoch = crate::tiered::session_epoch(w, &stream).await;
    let n = w.session.len() as u64;
    let ws = WriterState {
        stream: stream.clone(),
        name: "agent".into(),
        epoch,
        acked: n,
        size: 0,
        copies: 0,
        format_2: false,
    };
    let log = LogId {
        stream: stream.clone(),
        writer: "agent".into(),
        epoch,
    };
    let seqs: Vec<u64> = (0..n).collect();
    loop {
        // (the store's chunks of the session's log reach its end from its start)
        let mut reach = 0;
        for c in stored(w, &stream).remove(&log).unwrap_or_default() {
            if c.from <= reach {
                reach = reach.max(c.to);
            }
        }
        let mut left = vec![];
        for i in 0..w.n {
            let held = w.fetch(i, &ws, &seqs).await.len();
            if held > 0 {
                left.push((i, held));
            }
        }
        if reach >= n && left.is_empty() {
            return;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "the store holds the session to {reach} of {n}; on disk still (node, batches): {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[then(regex = r#"^within (\d+) seconds the object store holds nothing of stream "([\w/-]+)"$"#)]
async fn session_gone(w: &mut Mesh, secs: u64, stream: String) {
    let began = Instant::now();
    while !stored(w, &stream).is_empty() {
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "left: {:?}",
            stored(w, &stream).keys().collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The first bytes of each batch the writers of `stream` appended (its header: the stream,
/// the writer, its epoch, the batch's first sequence), as the batch is stored wherever it is.
fn markers(w: &Mesh, stream: &str) -> Vec<Vec<u8>> {
    let mut out = vec![];
    for ws in w.writers.iter().filter(|ws| ws.stream == stream) {
        let log = LogId {
            stream: ws.stream.clone(),
            writer: ws.name.clone(),
            epoch: ws.epoch,
        };
        for seq in 0..ws.acked {
            let p = payload(&ws.name, seq, ws.size);
            let b = Batch::encode(&log, seq, &[(seq, &p[..])]).unwrap();
            out.push(b[..4 + 2 + stream.len() + 2 + ws.name.len() + 16].to_vec());
        }
    }
    assert!(!out.is_empty(), "no writer appended to stream {stream:?}");
    out
}

/// How many of `markers` some file under `dir` holds.
fn held(dir: &Path, markers: &[Vec<u8>]) -> usize {
    let mut found = vec![false; markers.len()];
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(e.path());
                continue;
            }
            let Ok(b) = std::fs::read(e.path()) else {
                continue;
            };
            let b = unpacked(&e.path(), b);
            // (each marker begins with the batch's magic: look only where it is)
            let magic = &markers[0][..4];
            for at in (0..b.len().saturating_sub(3)).filter(|&i| &b[i..i + 4] == magic) {
                for (k, m) in markers.iter().enumerate() {
                    found[k] |= b[at..].starts_with(m);
                }
            }
        }
    }
    found.iter().filter(|f| **f).count()
}

/// An archive's pack as its batches, decoded (its chunks are put compressed); any other file
/// as it is.
fn unpacked(path: &Path, b: Vec<u8>) -> Vec<u8> {
    use icecore_cluster::archive::{Entry, decode_chunk, pack_index};
    if !path.components().any(|c| c.as_os_str() == "pack") {
        return b;
    }
    let Ok(index) = pack_index(&b, b.len() as u64) else {
        return b;
    };
    let mut out = vec![];
    for (log, entry) in index {
        if let Entry::Chunk {
            from, to, off, len, ..
        } = entry
        {
            let chunk = b
                .get(off as usize..(off + len) as usize)
                .unwrap_or_default();
            if let Ok(c) = decode_chunk(chunk, &log, from, to) {
                c.batches.iter().for_each(|x| out.extend_from_slice(x));
            }
        }
    }
    out
}

/// The directories a step names: each node's that is up, one node's, or the archive's.
fn dirs(w: &Mesh, of: &str) -> Vec<(String, PathBuf)> {
    match of {
        "the archive" => vec![(of.into(), crate::archive::store(w))],
        _ => (crate::archive::up(w).into_iter())
            .map(|i| (format!("node {i}"), w.root().join(format!("n{i}"))))
            .collect(),
    }
}

#[then(
    regex = r#"^the files of (every node that is up|the archive) hold the batches of stream "([\w/-]+)"$"#
)]
async fn files_hold(w: &mut Mesh, of: String, stream: String) {
    let m = markers(w, &stream);
    for (name, dir) in dirs(w, &of) {
        assert_eq!(
            held(&dir, &m),
            m.len(),
            "{name} holds only some of {stream:?}"
        );
    }
}

#[then(
    regex = r#"^within (\d+) seconds the files of (every node that is up|the archive) hold no batch of stream "([\w/-]+)"(, and their metrics say no delete is left to follow)?$"#
)]
async fn files_hold_none(w: &mut Mesh, secs: u64, of: String, stream: String, gauges: String) {
    let m = markers(w, &stream);
    let began = Instant::now();
    loop {
        let mut left = vec![];
        for (name, dir) in dirs(w, &of) {
            match held(&dir, &m) {
                0 => {}
                n => left.push(format!("{name}: {n} batches")),
            }
        }
        for i in crate::archive::up(w)
            .into_iter()
            .filter(|_| !gauges.is_empty())
        {
            let late = crate::archive::series(w, i, "icecore_deleted_oldest_seconds").await;
            if late.values().any(|v| *v > 0.0) {
                left.push(format!("node {i}'s metrics: {late:?}"));
            }
        }
        if left.is_empty() {
            break;
        }
        assert!(
            began.elapsed() < Duration::from_secs(secs),
            "within {secs} s, still: {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    println!(
        "      (gone {:.1} s after the step before)",
        began.elapsed().as_secs_f64()
    );
}
