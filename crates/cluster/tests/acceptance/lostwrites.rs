//! A power cut for a killed node (features/lostwrites.feature): `lostwrites.c` is preloaded
//! into the node and journals what every write replaced; `cut` takes back the writes no sync
//! covered, as a disk that lost power would have. The comparison with dm-flakey,
//! dm-log-writes, a FUSE filesystem and the storage crate's failpoints is in `spec/README.md`.

use std::collections::HashMap;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Command;

/// The shim, compiled once a test run.
pub fn shim() -> PathBuf {
    static SO: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    SO.get_or_init(|| {
        // (`cargo test` makes the directory; a suite binary run on its own, as CI's shards do, does not)
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"));
        std::fs::create_dir_all(dir).unwrap();
        let so = dir.join("lostwrites.so");
        let src = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acceptance/lostwrites.c");
        let out = Command::new("cc")
            .args(["-shared", "-fPIC", "-O1", "-Wall", "-Werror", "-o"])
            .arg(&so)
            .args([src, "-ldl"])
            .output()
            .expect("cc");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        so
    })
    .clone()
}

/// Where the journal of the process whose data is in `dir` goes.
pub fn journal(dir: &Path) -> PathBuf {
    dir.with_extension("journal")
}

/// Runs `cmd` on a filesystem that loses the unsynced writes under `dir` at the next `cut`.
pub fn preload(cmd: &mut Command, dir: &Path) {
    cmd.env("LD_PRELOAD", shim())
        .env("ICECORE_LOST_WRITES", journal(dir))
        .env("ICECORE_LOST_WRITES_DIR", dir);
}

enum Op {
    /// (inode, offset, what was there, the file's size before)
    Write(u64, u64, Vec<u8>, u64),
    Create(u64, PathBuf),
    Rename(PathBuf, PathBuf, String),
    Unlink(PathBuf, String),
}

/// How much of what was not synced a cut takes back.
#[derive(Clone, Copy, PartialEq)]
pub enum Lose {
    /// Every unsynced write: the disk had written none of them.
    All,
    /// Of each file's unsynced writes the disk had written the first few (not all) and part of the next
    /// (whole 512-byte sectors of it): a torn write.
    Some,
}

/// The power cut: what the killed process wrote under `dir` and did not sync is taken back.
/// Returns how many writes and how many directory entries that was.
///
/// Limitation: unsynced writes reach the disk in order here (a prefix of them, in `Lose::Some`);
/// a disk may keep any subset. Unsynced directory entries are always all lost.
pub fn cut(dir: &Path, lose: Lose) -> (usize, usize) {
    let j = journal(dir);
    let (ops, synced, synced_dirs) = parse(&std::fs::read(&j).unwrap_or_default());
    let dir_synced = |p: &Path, at: usize| {
        synced_dirs
            .get(p.parent().unwrap())
            .is_some_and(|&s| s > at)
    };
    // directory entries first, newest first
    let mut entries = 0;
    for (at, op) in ops.iter().rev() {
        match op {
            Op::Create(ino, p) if !dir_synced(p, *at) && !synced.contains_key(ino) => {
                let _ = std::fs::remove_file(p);
            }
            Op::Rename(old, new, copy) if !dir_synced(new, *at) => {
                std::fs::rename(new, old).unwrap();
                if copy != "-" {
                    std::fs::hard_link(copy, new).unwrap();
                }
            }
            Op::Unlink(p, copy) if !dir_synced(p, *at) => std::fs::hard_link(copy, p).unwrap(),
            _ => continue,
        }
        entries += 1;
    }
    // then the files' bytes, each file's unsynced writes newest first
    let mut paths = HashMap::new();
    walk(dir, &mut paths);
    let mut unsynced: HashMap<u64, Vec<&Op>> = HashMap::new();
    for op in unsynced_writes(&ops, &synced) {
        if let Op::Write(ino, ..) = op {
            unsynced.entry(*ino).or_default().push(op);
        }
    }
    let mut writes = 0;
    for (ino, mut ops) in unsynced {
        let Some(path) = paths.get(&ino) else {
            continue; // the file itself is gone
        };
        let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        // the disk had written `kept` of them, and `torn` bytes of the next
        let (kept, torn) = match lose {
            Lose::All => (0, 0),
            Lose::Some => (
                rand::random::<u64>() as usize % ops.len(),
                512 * (rand::random::<u64>() % 16),
            ),
        };
        writes += ops.len() - kept;
        for (k, op) in ops.drain(kept..).enumerate().rev() {
            let Op::Write(_, off, before, size) = op else {
                unreachable!()
            };
            // (a write past the file's end has nothing under it and is lost whole)
            let torn = if k == 0 {
                torn.min(before.len() as u64)
            } else {
                0
            };
            f.write_all_at(&before[torn as usize..], off + torn)
                .unwrap();
            f.set_len(*size).unwrap();
        }
    }
    for e in std::fs::read_dir(j.parent().unwrap()).unwrap() {
        let p = e.unwrap().path();
        let copies = format!("{}.copy.", j.display());
        if p == j || p.to_string_lossy().starts_with(&copies) {
            std::fs::remove_file(p).unwrap();
        }
    }
    (writes, entries)
}

/// What a journal says: each record with where it starts in it, and how far each file's and
/// each directory's last sync reached.
#[allow(clippy::type_complexity)]
fn parse(
    data: &[u8],
) -> (
    Vec<(usize, Op)>,
    HashMap<u64, usize>,
    HashMap<PathBuf, usize>,
) {
    let (mut ops, mut at) = (vec![], 0);
    let mut synced: HashMap<u64, usize> = HashMap::new();
    let mut synced_dirs: HashMap<PathBuf, usize> = HashMap::new();
    while let Some(n) = data[at..].iter().position(|&b| b == b'\n') {
        let line = String::from_utf8_lossy(&data[at..at + n]).into_owned();
        let f: Vec<&str> = line.split(' ').collect();
        let num = |i: usize| f[i].parse::<u64>().unwrap();
        let mut next = at + n + 1;
        match f[0] {
            "W" => {
                let len = num(3) as usize;
                if next + len > data.len() {
                    break; // killed while it wrote this record: the write did not happen
                }
                let before = data[next..next + len].to_vec();
                ops.push((at, Op::Write(num(1), num(2), before, num(4))));
                next += len;
            }
            "S" => {
                let e = synced.entry(num(1)).or_default();
                *e = (*e).max(num(2) as usize);
            }
            "D" => {
                let e = synced_dirs.entry(f[1].into()).or_default();
                *e = (*e).max(num(2) as usize);
            }
            "C" => ops.push((at, Op::Create(num(1), f[2].into()))),
            "R" => ops.push((at, Op::Rename(f[1].into(), f[2].into(), f[3].into()))),
            "U" => ops.push((at, Op::Unlink(f[1].into(), f[2].into()))),
            x => panic!("journal record {x:?}"),
        }
        at = next;
    }
    (ops, synced, synced_dirs)
}

/// The writes no sync covered.
fn unsynced_writes<'a>(
    ops: &'a [(usize, Op)],
    synced: &'a HashMap<u64, usize>,
) -> impl Iterator<Item = &'a Op> {
    ops.iter().filter_map(|(at, op)| match op {
        Op::Write(ino, ..) if synced.get(ino).is_none_or(|&s| s <= *at) => Some(op),
        _ => None,
    })
}

/// Whether a cut now would take back a write of the process whose data is in `dir`: one that
/// no sync covered, to a file that is there and whose creation the cut keeps (it was not
/// created since the journal began, or it was synced). Asked of a stopped process, it holds
/// until the cut.
pub fn unsynced(dir: &Path) -> bool {
    let (ops, synced, _) = parse(&std::fs::read(journal(dir)).unwrap_or_default());
    let mut paths = HashMap::new();
    walk(dir, &mut paths);
    let created: std::collections::HashSet<u64> = (ops.iter())
        .filter_map(|(_, op)| match op {
            Op::Create(ino, _) => Some(*ino),
            _ => None,
        })
        .collect();
    unsynced_writes(&ops, &synced).any(|op| {
        matches!(op, Op::Write(ino, ..) if paths.contains_key(ino)
            && (!created.contains(ino) || synced.contains_key(ino)))
    })
}

fn walk(dir: &Path, paths: &mut HashMap<u64, PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        let m = e.metadata().unwrap();
        if m.is_dir() {
            walk(&e.path(), paths);
        } else {
            paths.insert(m.ino(), e.path());
        }
    }
}
