//! The trace codec: an event stored as one zstd frame (level 3) that has its writer log's
//! previous event as its prefix (docs/ARCHITECTURE.md, "Context extents"). Opt-in per stream
//! (`Producer::set_extents`, `Consumer::set_extents`); the broker stores the result as any
//! events. An agent's request that repeats the conversation so far costs what is new in it
//! (results/codecs.md: about 1.6 times fewer bytes than the extents codec it replaces).
//!
//! The events of a writer log form *chains*: each event's frame names the bytes of the one
//! before it, and a *root* names nothing. A chain does not grow for ever: a root starts a new
//! one after `Extents::reset_events` events or `Extents::arena_bytes` bytes. Every event says
//! how far back its chain's root is, so a reader that begins anywhere goes back to the root,
//! and one whose root is gone (retention) passes over to the next root.
//!
//! One event's bytes (before the chunk tag of `Producer::set_chunked`, which this mode uses):
//!
//! ```text
//! VERSION (1 byte) | back | one zstd frame
//! ```
//!
//! `back` is a LEB128 varint: the distance in sequence numbers from this event's first chunk to
//! the first chunk of its chain's root (0: this event is the root). The frame is one standard
//! frame and nothing after it: it says the event's length (at most `MAX_EVENT_BYTES`), carries
//! its checksum, and names no dictionary (`frame`). Version 1 was the extents codec's
//! (arena recipes); its events are refused, with their version named.
//!
//! This crate is also the SDKs' codec: `abi` (feature `abi`) is the encoder behind a C ABI.
#![deny(unsafe_code)]

use anyhow::{Context, Result, anyhow, ensure};
use zstd::zstd_safe::{CCtx, CParameter, DCtx, DParameter, ResetDirective};

#[cfg(any(test, feature = "abi"))]
pub mod abi;

/// The largest event: a reader holds an event whole (and a chunked one in chunks until its
/// last), and a writer that never ends one must not grow it for ever.
pub const MAX_EVENT_BYTES: usize = 256 << 20;
/// The first byte of every event of this mode. A change to the format above changes it, and a
/// reader refuses a version it does not know (1: the extents codec's).
pub const VERSION: u8 = 2;
/// A zstd frame's magic number.
const MAGIC: [u8; 4] = 0xFD2F_B528u32.to_le_bytes();
/// The window a frame may need: an event and its prefix, two of `MAX_EVENT_BYTES` (2^29),
/// within what a 32-bit build of libzstd takes (wasm, the TypeScript SDK's).
const WINDOW_LOG_MAX: u32 = 30;
/// How much of a prefix level 3 indexes (its tables' reach); past it, long-distance matching.
const PREFIX_INDEXED: usize = 1 << 20;
/// The largest compressed block a frame may hold (RFC 8878, `Block_Maximum_Size`).
const BLOCK_MAX: usize = 128 << 10;

/// When a producer starts a new chain. Both bound what a reader that starts in the middle reads
/// first, and what a retention trim inside a chain makes unreadable (the rest of that chain's
/// events, per writer log).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extents {
    /// A root after this many events.
    pub reset_events: u32,
    /// A root once the chain's events hold this many bytes.
    pub arena_bytes: usize,
}

impl Default for Extents {
    fn default() -> Extents {
        Extents {
            reset_events: 64,
            arena_bytes: 32 << 20,
        }
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    // (ten bytes hold 64 bits: a loop that cannot run on, whatever is done to its test)
    for _ in 0..10 {
        if v < 0x80 {
            break;
        }
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// A varint at `b[*i..]`: at most 10 bytes, and no bits past the 64th.
fn read_varint(b: &[u8], i: &mut usize) -> Result<u64, &'static str> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let c = *b.get(*i).ok_or("an event ends inside a number")?;
        *i += 1;
        if shift == 63 && c > 1 {
            return Err("a number over 64 bits");
        }
        v |= ((c & 0x7f) as u64) << shift;
        if c < 0x80 {
            break;
        }
    }
    Ok(v)
}

/// The window log for matches across `span` bytes.
fn window_log(span: usize) -> u32 {
    (usize::BITS - span.max(2).saturating_sub(1).leading_zeros()).clamp(10, WINDOW_LOG_MAX)
}

std::thread_local! {
    // (a thread's contexts, reused: one built an event costs its tables, a few hundred KiB, on
    // every event. Limitation: one pair a thread, held while it lives (a few MiB after a
    // long-distance frame), as `icecore_wire::proto`'s; a pool if threads come and go)
    static ZSTD: std::cell::RefCell<(CCtx<'static>, DCtx<'static>)> =
        std::cell::RefCell::new((CCtx::create(), DCtx::create()));
}

/// `f` with this thread's contexts, reset (their parameters, and the prefix a frame before may
/// have left: a context drops it when it starts a frame, not when it ends one), for a prefix
/// that outlives the call alone.
fn with_zstd<'p, T>(f: impl FnOnce(&mut CCtx<'p>, &mut DCtx<'p>) -> Result<T>) -> Result<T> {
    ZSTD.with_borrow_mut(|(c, d)| {
        c.reset(ResetDirective::SessionAndParameters)
            .map_err(zstd_err)?;
        d.reset(ResetDirective::SessionAndParameters)
            .map_err(zstd_err)?;
        #[allow(
            unsafe_code,
            reason = "a context names the prefix it borrows for one frame alone, and is reset \
                      above before another frame, so no prefix of 'p is read after 'p: \
                      the lifetime is the type's, not the context's"
        )]
        // SAFETY: as the reason says; `f` cannot keep the references past the call.
        let (c, d) = unsafe {
            (
                std::mem::transmute::<&mut CCtx<'static>, &mut CCtx<'p>>(c),
                std::mem::transmute::<&mut DCtx<'static>, &mut DCtx<'p>>(d),
            )
        };
        f(c, d)
    })
}

fn zstd_err(code: usize) -> anyhow::Error {
    anyhow!("zstd: {}", zstd::zstd_safe::get_error_name(code))
}

/// One writer log's encoder: its previous event, and how far its chain has come.
#[derive(Debug)]
pub struct Encoder {
    cfg: Extents,
    prev: Vec<u8>,
    /// The bytes of the chain's events so far.
    chain: usize,
    /// Events since the root, and the root's sequence number. `None`: the next event is one.
    since: Option<(u32, u64)>,
}

impl Encoder {
    pub fn new(cfg: Extents) -> Encoder {
        Encoder {
            cfg,
            prev: vec![],
            chain: 0,
            since: None,
        }
    }

    /// Forgets the chain: the next event is a root. For a stream that has gone idle.
    pub fn park(&mut self) {
        *self = Encoder::new(self.cfg);
    }

    /// The bytes this encoder holds between events.
    pub fn bytes(&self) -> usize {
        self.prev.capacity()
    }

    /// The event as it is stored. `seq`: the sequence number its first chunk gets; a log's
    /// events are encoded in sequence order, and every one encoded must be appended (the next
    /// one names its bytes).
    pub fn encode(&mut self, seq: u64, ev: &[u8]) -> Result<Vec<u8>> {
        ensure!(
            ev.len() <= MAX_EVENT_BYTES,
            "an event of {} bytes is over {MAX_EVENT_BYTES}",
            ev.len()
        );
        let (n, base) = match self.since {
            Some((n, base))
                if n < self.cfg.reset_events && self.chain < self.cfg.arena_bytes && seq > base =>
            {
                (n, base)
            }
            _ => {
                self.park();
                (0, seq)
            }
        };
        let mut out = vec![VERSION];
        put_varint(&mut out, seq - base);
        let span = self.prev.len() + ev.len();
        let prev = &self.prev;
        let frame = with_zstd(|c, _| {
            for p in [
                CParameter::CompressionLevel(3),
                CParameter::ChecksumFlag(true),
                CParameter::WindowLog(window_log(span)),
            ] {
                c.set_parameter(p).map_err(zstd_err)?;
            }
            // (level 3 indexes only about the last MiB of a prefix: a request that repeats a
            // longer one would find a third of it; long-distance matching indexes all of it,
            // and costs a small request more, so it is on only past that)
            if prev.len() > PREFIX_INDEXED {
                c.set_parameter(CParameter::EnableLongDistanceMatching(true))
                    .map_err(zstd_err)?;
            }
            c.set_pledged_src_size(Some(ev.len() as u64))
                .map_err(zstd_err)?;
            if !prev.is_empty() {
                c.ref_prefix(prev).map_err(zstd_err)?;
            }
            let mut frame = Vec::with_capacity(zstd::zstd_safe::compress_bound(ev.len()));
            c.compress2(&mut frame, ev).map_err(zstd_err)?;
            Ok(frame)
        })?;
        out.extend_from_slice(&frame);
        self.since = Some((n + 1, base));
        self.chain += ev.len();
        self.prev.clear();
        self.prev.extend_from_slice(ev);
        Ok(out)
    }
}

/// How far back an event's chain's root is, and the rest of the event (its frame).
pub fn header(payload: &[u8]) -> Result<(u64, &[u8])> {
    let version = *payload.first().context("an event without a version")?;
    ensure!(
        version == VERSION,
        "trace codec version {version}, this reader knows {VERSION} (1 was the extents codec's)"
    );
    split(payload).map_err(anyhow::Error::msg)
}

fn split(payload: &[u8]) -> Result<(u64, &[u8]), &'static str> {
    let (&version, _) = payload.split_first().ok_or("an event without a version")?;
    if version != VERSION {
        return Err("a trace codec version this reader does not know");
    }
    let mut i = 1;
    let back = read_varint(payload, &mut i)?;
    Ok((back, &payload[i..]))
}

/// The event's length, if `b` is one zstd frame as this format has it and nothing else: it says
/// the event's length (at most `MAX_EVENT_BYTES`), carries a checksum, names no dictionary, and
/// its blocks end where `b` does. libzstd takes more (skippable and concatenated frames, a
/// frame without its length or checksum): an SDK's decoder may not, and a node would store
/// what they cannot read. The bytes are a stranger's: any are read or refused, nothing is
/// allocated.
pub fn frame(b: &[u8]) -> Result<usize, &'static str> {
    if !b.starts_with(&MAGIC) {
        return Err("not a zstd frame");
    }
    let fhd = *b.get(4).ok_or("a frame ends inside its header")?;
    let single = fhd & 0x20 != 0;
    // (bits 4 and 3: unused and reserved; 1 and 0: a dictionary's id)
    if fhd & 0x1b != 0 {
        return Err("a frame with a dictionary or a reserved bit");
    }
    if fhd & 0x04 == 0 {
        return Err("a frame without its checksum");
    }
    let size_len = match fhd >> 6 {
        0 => usize::from(single),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    if size_len == 0 {
        return Err("a frame that does not say its length");
    }
    // a window descriptor unless the frame is a single segment, whose window is its length
    let window = match single {
        true => None,
        false => {
            let w = *b.get(5).ok_or("a frame ends inside its header")?;
            let base = 1u64 << (10 + (w >> 3));
            Some(base + (base >> 3) * u64::from(w & 7))
        }
    };
    let mut i = 5 + usize::from(!single);
    let size = b
        .get(i..i + size_len)
        .ok_or("a frame ends inside its header")?;
    let mut n = size.iter().rev().fold(0u64, |v, &x| v << 8 | u64::from(x));
    if size_len == 2 {
        n += 256;
    }
    if n > MAX_EVENT_BYTES as u64 {
        return Err("an event over MAX_EVENT_BYTES");
    }
    // (what a decoder takes: `Decoder::decode` holds it to WINDOW_LOG_MAX)
    let window = window.unwrap_or(n);
    if window > 1 << WINDOW_LOG_MAX {
        return Err("a frame whose window is over what a decoder takes");
    }
    // (RFC 8878: no block of a frame is larger than its window, nor than 128 KiB)
    let block_max = window.min(BLOCK_MAX as u64) as usize;
    i += size_len;
    // (every block takes at least its 3-byte header: the walk ends whatever `b` holds)
    while let Some(h) = b.get(i..i + 3) {
        let h = u32::from(h[0]) | u32::from(h[1]) << 8 | u32::from(h[2]) << 16;
        i += 3;
        let size = (h >> 3) as usize;
        if size > block_max {
            return Err("a block larger than its frame's window or 128 KiB");
        }
        let len = match (h >> 1) & 3 {
            0 | 2 => size,
            1 => 1,
            _ => return Err("a block type this format does not have"),
        };
        i = i
            .checked_add(len)
            .filter(|&e| e <= b.len())
            .ok_or("a frame ends inside a block")?;
        if h & 1 == 1 {
            return match b.len() - i {
                4 => Ok(n as usize),
                _ => Err("a frame that does not end in its checksum"),
            };
        }
    }
    Err("a frame ends inside a block's header")
}

/// Whether `payload` (what `Encoder::encode` makes) is an event its writer log may hold at
/// sequence `seq`, as far as the bytes alone say: the version, a root inside the log, and one
/// frame as `frame` has it. The bytes are a stranger's (the HTTP door's
/// `Http::append_encoded`): any are checked or refused, nothing is allocated. Whether the frame
/// rebuilds the event from its prefix needs the chain: a decoder of the log refuses an event
/// that fails it (and its reader passes over to the next root). What a decoder accepts,
/// `check` accepts (`props`). Ok: the event's length, as a decoder rebuilds it.
pub fn check(payload: &[u8], seq: u64) -> Result<usize, &'static str> {
    let (back, rest) = split(payload)?;
    if back > seq {
        return Err("a chain whose root is before its log");
    }
    frame(rest)
}

/// One writer log's decoder: the previous event. After an error it is of no use: the log is
/// read again from a root.
#[derive(Debug, Default)]
pub struct Decoder {
    prev: Vec<u8>,
}

impl Decoder {
    /// The bytes this decoder holds.
    pub fn bytes(&self) -> usize {
        self.prev.capacity()
    }

    /// The event of a frame (`header`'s rest), which must be the log's next. The bytes are a
    /// writer's: any are decoded or refused. The frame is checked (`frame`) before a byte is
    /// allocated, the event takes the room its frame says and no more, and it is yielded only
    /// if it is that long and its checksum holds.
    pub fn decode(&mut self, body: &[u8]) -> Result<Vec<u8>> {
        let n = frame(body).map_err(anyhow::Error::msg)?;
        let mut out = Vec::new();
        out.try_reserve_exact(n)?;
        let prev = &self.prev;
        with_zstd(|_, d| {
            d.set_parameter(DParameter::WindowLogMax(WINDOW_LOG_MAX))
                .map_err(zstd_err)?;
            if !prev.is_empty() {
                d.ref_prefix(prev).map_err(zstd_err)?;
            }
            d.decompress(&mut out, body).map_err(zstd_err)
        })?;
        // (libzstd checks the frame's length itself: this keeps it so whatever it does)
        ensure!(out.len() == n, "an event shorter than its frame says");
        self.prev.clone_from(&out);
        Ok(out)
    }
}

#[cfg(any(test, feature = "sessions"))]
#[doc(hidden)]
pub mod sessions {
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    pub enum Turn {
        /// the conversation gets a message
        Say(Vec<u8>),
        /// a byte of its header changes
        Edit(u8),
        /// its oldest message is dropped
        Forget,
        /// the other conversation goes on in this stream
        Switch,
        /// an event that shares nothing
        Other(Vec<u8>),
        /// the same request again
        Again,
        /// the producer lets go of its chain
        Park,
    }

    pub fn turns(n: usize) -> impl Strategy<Value = Vec<Turn>> {
        let bytes = |n| prop::collection::vec(any::<u8>(), 0..n);
        prop::collection::vec(
            prop_oneof![
                8 => bytes(260).prop_map(Turn::Say),
                1 => any::<u8>().prop_map(Turn::Edit),
                1 => Just(Turn::Forget),
                2 => Just(Turn::Switch),
                1 => bytes(400).prop_map(Turn::Other),
                1 => Just(Turn::Again),
                1 => Just(Turn::Park),
            ],
            0..n,
        )
    }

    /// The events of `turns` (`None`: a park before the next one).
    pub fn events(turns: &[Turn]) -> Vec<Option<Vec<u8>>> {
        let mut convs = [(vec![b'a'; 70], vec![]), (vec![b'b'; 90], vec![])];
        let (mut at, mut last) = (0, vec![]);
        let mut out = vec![];
        for t in turns {
            let (head, msgs): &mut (Vec<u8>, Vec<Vec<u8>>) = &mut convs[at];
            match t {
                Turn::Say(m) => msgs.push(m.clone()),
                Turn::Edit(b) => head[3] = *b,
                Turn::Forget => drop((!msgs.is_empty()).then(|| msgs.remove(0))),
                Turn::Switch => at = 1 - at,
                Turn::Other(_) | Turn::Again => {}
                Turn::Park => {
                    out.push(None);
                    continue;
                }
            }
            let (head, msgs) = &convs[at];
            last = match t {
                Turn::Other(b) => b.clone(),
                Turn::Again => last,
                _ => [&head[..], &msgs.concat()[..], b"]}"].concat(),
            };
            out.push(Some(last.clone()));
        }
        out
    }

    pub fn limits() -> impl Strategy<Value = super::Extents> {
        (1u32..7, 0usize..3000).prop_map(|(reset_events, arena_bytes)| super::Extents {
            reset_events,
            arena_bytes,
        })
    }
}

/// The codec as properties: whatever a session's events and the producer's limits, they come
/// back byte for byte; whatever bytes a reader is handed, it rebuilds an event or refuses, a
/// damaged event is refused (never rebuilt as another), and `check` takes what a decoder takes.
#[cfg(test)]
mod props {
    use super::sessions::*;
    use super::*;
    use proptest::prelude::*;

    /// Encodes `events` as one writer log's, a sequence number each: what is stored.
    fn stored(cfg: Extents, events: &[Option<Vec<u8>>]) -> Vec<Vec<u8>> {
        let mut enc = Encoder::new(cfg);
        let mut out = vec![];
        for e in events {
            match e {
                Some(e) => out.push(enc.encode(out.len() as u64, e).unwrap()),
                None => enc.park(),
            }
        }
        out
    }

    /// A decoder that has read `stored`.
    fn replay(stored: &[Vec<u8>]) -> Decoder {
        let mut dec = Decoder::default();
        for s in stored {
            let (back, body) = header(s).unwrap();
            if back == 0 {
                dec = Decoder::default();
            }
            dec.decode(body).unwrap();
        }
        dec
    }

    /// What libzstd alone makes of a frame, with the decoder's window bound.
    fn libzstd(b: &[u8]) -> Option<Vec<u8>> {
        let mut d = DCtx::create();
        d.set_parameter(DParameter::WindowLogMax(WINDOW_LOG_MAX))
            .ok()?;
        let mut out = Vec::with_capacity(1 << 16);
        d.decompress(&mut out, b).ok()?;
        Some(out)
    }

    /// `check_takes_what_an_encoder_makes_and_refuses_only_what_a_decoder_refuses`'s case: the
    /// events of `turns`, each taken at its sequence number, and the last damaged at `at(len)`.
    fn damaged(
        turns: &[Turn],
        cfg: Extents,
        at: impl Fn(usize) -> usize,
        flip: u8,
        how: u8,
        junk: &[u8],
        seq_less: u64,
    ) -> Result<(), TestCaseError> {
        let events = events(turns);
        let stored = stored(cfg, &events);
        for (seq, e) in stored.iter().enumerate() {
            let len = events.iter().flatten().nth(seq).unwrap().len();
            prop_assert_eq!(check(e, seq as u64), Ok(len), "event {}", seq);
        }
        let Some((last, before)) = stored.split_last() else {
            return Ok(());
        };
        let seq = before.len() as u64;
        let back = header(last).unwrap().0;
        let at = at(last.len());
        let mut bad = last.clone();
        match how {
            0 => bad.truncate(at),
            1 => bad[at] ^= flip,
            2 => bad.extend(junk),
            _ => bad = junk.to_vec(),
        }
        // (a damaged back-reference can name an event that is no root: no reader of the log
        // decodes from there, and there is nothing to replay)
        if let Ok((b, body)) = header(&bad)
            && b <= seq
            && let from = &before[(seq - b) as usize..]
            && from
                .first()
                .is_none_or(|r| header(r).is_ok_and(|(back, _)| back == 0))
        {
            let mut dec = replay(from);
            if let Ok(event) = dec.decode(body) {
                prop_assert_eq!(check(&bad, seq), Ok(event.len()));
            }
        }
        // a root before the log is not one
        if back > 0 {
            prop_assert!(check(last, back - 1 - seq_less.min(back - 1)).is_err());
        }
        prop_assert!(check(&[], seq).is_err() && check(&[VERSION + 1], seq).is_err());
        Ok(())
    }

    /// Why: proptest shrank a failure of the property above to this case, the last
    /// event's byte flipped (3). Every byte of it is tried.
    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn a_damaged_event_of_issue_852_is_checked_as_a_decoder_would() {
        let turns = [
            Turn::Say(vec![0, 0, 0, 0, 1, 0, 0, 0, 0, 0]),
            Turn::Say(vec![0]),
            Turn::Edit(0),
        ];
        let cfg = Extents {
            reset_events: 3,
            arena_bytes: 166,
        };
        let len = stored(cfg, &events(&turns)).last().unwrap().len();
        for at in 0..len {
            damaged(&turns, cfg, |_| at, 3, 1, &[], 0).unwrap();
        }
    }

    proptest! {
        /// Why: the mode is only of use if every event comes back as it was sent, whatever
        /// the session did (grew, changed near the top, dropped old output, interleaved,
        /// repeated) and wherever the producer's limits made it start a new chain; and the
        /// limits must hold: a root at least every `reset_events` events, and a chain that
        /// goes on only while it holds under `arena_bytes`.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn any_session_round_trips_within_its_limits(turns in turns(40), cfg in limits()) {
            let events = events(&turns);
            let sent = events.iter().flatten().count();
            let mut enc = Encoder::new(cfg);
            let (mut dec, mut seq, mut chain) = (Decoder::default(), 0u64, 0usize);
            for e in &events {
                let Some(e) = e else {
                    enc.park();
                    continue;
                };
                let s = enc.encode(seq, e).unwrap();
                let (back, body) = header(&s).unwrap();
                prop_assert!(back < cfg.reset_events as u64 && back <= seq);
                if back == 0 {
                    (dec, chain) = (Decoder::default(), 0);
                }
                prop_assert!(back == 0 || chain < cfg.arena_bytes, "{} of {}", chain, cfg.arena_bytes);
                prop_assert_eq!(&dec.decode(body).unwrap(), e);
                prop_assert_eq!(check(&s, seq), Ok(e.len()));
                chain += e.len();
                prop_assert_eq!(enc.bytes(), enc.prev.capacity());
                prop_assert_eq!(dec.bytes(), dec.prev.capacity());
                seq += 1;
            }
            prop_assert_eq!(seq as usize, sent);
        }

        /// Why: a thread's encoders and decoders share its zstd contexts (`with_zstd`): one
        /// log's parameters, window or prefix must not reach another's frame. Two logs taken
        /// in turns on one thread store what each stores on a thread of its own, and read back.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn logs_taken_in_turns_on_a_thread_store_what_each_does_alone(
            a in turns(30),
            b in turns(30),
            cfg in limits(),
            picks in prop::collection::vec(any::<bool>(), 60),
        ) {
            let logs = [events(&a), events(&b)];
            let alone = logs.clone().map(|e| std::thread::spawn(move || stored(cfg, &e)).join().unwrap());
            let mut encs = [Encoder::new(cfg), Encoder::new(cfg)];
            let mut decs = [Decoder::default(), Decoder::default()];
            let mut at = [0, 0];
            let mut seqs = [0u64, 0];
            for i in picks.into_iter().map(usize::from).chain([0, 1].into_iter().cycle().take(120)) {
                let Some(e) = logs[i].get(at[i]) else { continue };
                at[i] += 1;
                let Some(e) = e else {
                    encs[i].park();
                    continue;
                };
                let s = encs[i].encode(seqs[i], e).unwrap();
                prop_assert_eq!(&s, &alone[i][seqs[i] as usize], "log {} event {}", i, seqs[i]);
                let (back, body) = header(&s).unwrap();
                if back == 0 {
                    decs[i] = Decoder::default();
                }
                prop_assert_eq!(&decs[i].decode(body).unwrap(), e);
                seqs[i] += 1;
            }
            prop_assert_eq!(at, [logs[0].len(), logs[1].len()]);
        }

        /// Why: the reader's bytes are a writer's, over a network. Whatever they are, an event
        /// is rebuilt or refused, never a panic; and where a decoder takes them, `check` takes
        /// them too, with the length the decoder rebuilt.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn any_bytes_are_decoded_or_refused(
            turns in turns(6), bytes in prop::collection::vec(any::<u8>(), 0..200), cut: prop::sample::Index,
        ) {
            let dec = replay(&stored(Extents::default(), &events(&turns)));
            for body in [&bytes[..], &bytes[cut.index(bytes.len() + 1)..]] {
                let mut d = Decoder { prev: dec.prev.clone() };
                if let Ok(e) = d.decode(body) {
                    prop_assert_eq!(frame(body), Ok(e.len()));
                }
                let _ = header(body).map(|(_, b)| Decoder::default().decode(b));
            }
        }

        /// Why: the frame's checksum and length are what stand between a damaged event and a
        /// reader's caller. Any one byte changed, or the end cut off, and the event is refused
        /// (or is still the same event: a bit no reader reads), never rebuilt as another.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn a_damaged_event_is_refused(
            turns in turns(8), at: prop::sample::Index, flip in 1u8..=255, cut: bool,
        ) {
            let events = events(&turns);
            let sent: Vec<&Vec<u8>> = events.iter().flatten().collect();
            let stored = stored(Extents::default(), &events);
            let Some((last, before)) = stored.split_last() else { return Ok(()) };
            let back = header(last).unwrap().0 as usize;
            let at = at.index(last.len());
            let mut bad = last.clone();
            match cut {
                true => bad.truncate(at),
                false => bad[at] ^= flip,
            }
            // the decoder the event's chain gives it
            let mut dec = replay(&before[before.len() - back..]);
            let got = header(&bad).and_then(|(_, body)| dec.decode(body));
            prop_assert!(!cut || got.is_err(), "an event cut at {} of {}", at, last.len());
            if let Ok(e) = got {
                prop_assert_eq!(&e, *sent.last().unwrap());
            }
        }

        /// Why: the HTTP door takes a stranger's encoded events and checks them with no chain
        /// (`check`). It must take every event an encoder makes, at its sequence number, and
        /// refuse only what no decoder of its log would take: wherever a decoder of the log
        /// takes damaged bytes (changed, cut, grown, or others), `check` does too.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn check_takes_what_an_encoder_makes_and_refuses_only_what_a_decoder_refuses(
            turns in turns(8), cfg in limits(), at: prop::sample::Index, flip in 1u8..=255,
            how in 0u8..4, junk in prop::collection::vec(any::<u8>(), 0..40), seq_less in 0u64..3,
        ) {
            damaged(&turns, cfg, |len| at.index(len), flip, how, &junk, seq_less)?;
        }

        /// Why: `check` is the door's word that an event can be read, and must be libzstd's
        /// word on a frame of this format. A frame it takes and no reader can decode is stored
        /// for good and wedges its log's chain (found by review: a window log over the
        /// decoder's 30 was taken); one it refuses that libzstd decodes is a client's event
        /// refused for nothing. Frames made by hand, with any header byte (or one of the flags
        /// this format asks for) and window descriptor, a length field of any size, raw and RLE
        /// blocks of any size and the right checksum: wherever `frame` takes one the decoder
        /// rebuilds it, and wherever libzstd decodes one with this format's flags and blocks
        /// within RFC 8878's bound `frame` takes it.
        #[test]
        #[cfg_attr(miri, ignore)] // (libzstd is C)
        fn a_frame_check_takes_is_one_libzstd_decodes_and_no_other(
            content in prop::collection::vec(any::<u8>(), 0..20_000),
            fhd: u8, ours: bool, window: u8, block in 1usize..20_000, rle in prop::collection::vec(any::<bool>(), 1..8),
        ) {
            // (the flags this format asks for: a checksum, no dictionary, no reserved bit)
            let fhd = if ours { fhd & !0x1b | 0x04 } else { fhd };
            let single = fhd & 0x20 != 0;
            let size_len = |fhd: u8| match fhd >> 6 { 0 => usize::from(single), 1 => 2, 2 => 4, _ => 8 };
            let n = content.len() as u64;
            let field = |fhd| if size_len(fhd) == 2 { n.wrapping_sub(256) } else { n };
            let fits = |fhd| size_len(fhd) == 8 || field(fhd) < 1 << (8 * size_len(fhd));
            // (a length its field cannot hold goes in four bytes)
            let fhd = if fits(fhd) { fhd } else { fhd & 0x3f | 0x80 };
            let (size_len, field) = (size_len(fhd), field(fhd));
            let mut b = MAGIC.to_vec();
            b.push(fhd);
            if !single {
                b.push(window);
            }
            b.extend(&field.to_le_bytes()[..size_len]);
            // the blocks, some of them RLE (their bytes all the first's), and what they hold
            let mut parts: Vec<Vec<u8>> = content.chunks(block).map(<[u8]>::to_vec).collect();
            if parts.is_empty() {
                parts.push(vec![]);
            }
            let last = parts.len() - 1;
            let mut held = vec![];
            for (i, part) in parts.iter_mut().enumerate() {
                let is_rle = rle[i % rle.len()] && !part.is_empty();
                let h = (part.len() as u32) << 3 | u32::from(is_rle) << 1 | u32::from(i == last);
                b.extend(&h.to_le_bytes()[..3]);
                if is_rle {
                    let x = part[0];
                    part.fill(x);
                    b.push(x);
                } else {
                    b.extend(&part[..]);
                }
                held.extend(&part[..]);
            }
            b.extend(&(xxhash_rust::xxh64::xxh64(&held, 0) as u32).to_le_bytes());
            let took = frame(&b);
            if let Ok(len) = took {
                prop_assert_eq!(len, held.len());
                let got = Decoder::default().decode(&b);
                prop_assert_eq!(got.as_deref().ok(), Some(&held[..]), "{:?}", got.as_ref().err());
            }
            // (libzstd holds only a compressed block to the frame's window, and a one-shot
            // decode takes a window log up to 31; RFC 8878 holds every block to the window, and
            // this format a window to 2^30 (its encoder's, and a 32-bit decoder's): the converse
            // is of those frames)
            let w = match single {
                true => n,
                false => {
                    let base = 1u64 << (10 + (window >> 3));
                    base + (base >> 3) * u64::from(window & 7)
                }
            };
            let rfc = parts.iter().all(|p| p.len() as u64 <= w.min(128 << 10));
            let ours = ours && size_len > 0 && rfc && w <= 1 << WINDOW_LOG_MAX;
            if ours && libzstd(&b).as_deref() == Some(&held[..]) {
                prop_assert_eq!(took, Ok(held.len()), "libzstd decodes it");
            }
        }

        /// Why: block type 3 is reserved (RFC 8878): no decoder can read one, so a frame
        /// that holds one is refused, wherever it is and whatever else it says.
        #[test]
        fn a_frame_with_a_reserved_block_is_refused(
            before in 0usize..3, size in 0u32..1024, last: bool, rest in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            // (a 4-byte length, a 1 MiB window; `before` empty raw blocks, then the reserved one)
            let mut b = [&MAGIC[..], &[0x84, 0x50], &[0; 4]].concat();
            b.extend([0, 0, 0].repeat(before));
            let h = size << 3 | 3 << 1 | u32::from(last);
            b.extend(&h.to_le_bytes()[..3]);
            b.extend(&rest);
            prop_assert_eq!(frame(&b), Err("a block type this format does not have"));
        }

        /// Why: a frame's length is what a reader makes room for. One that claims more than
        /// `MAX_EVENT_BYTES` is refused before a byte is allocated, whatever follows it.
        #[test]
        fn a_frame_that_claims_more_than_an_event_is_refused(
            claim in (MAX_EVENT_BYTES as u64 + 1)..=u64::MAX, rest in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            let b = [&MAGIC[..], &[0xe4], &claim.to_le_bytes(), &rest].concat();
            prop_assert_eq!(frame(&b), Err("an event over MAX_EVENT_BYTES"));
        }

        /// Why: `back` is a varint: it must come back as written, and a reader must not take
        /// bytes that encode no 64-bit number for one.
        #[test]
        fn a_number_round_trips_and_one_over_64_bits_is_refused(v: u64, more in 0u8..3) {
            let mut b = vec![];
            put_varint(&mut b, v);
            let mut i = 0;
            prop_assert_eq!(read_varint(&b, &mut i), Ok(v));
            prop_assert_eq!(i, b.len());
            prop_assert!(read_varint(&b[..b.len() - 1], &mut 0).is_err(), "cut short");
            // 9 full bytes, then a 10th that says more than the 64th bit, or goes on
            let mut long = vec![0xff; 9];
            long.push([2, 0x81, 0x7f][more as usize]);
            long.push(0);
            prop_assert!(read_varint(&long, &mut 0).is_err());
        }
    }

    /// `n` bytes that share nothing, from `seed`.
    fn noise(n: usize, seed: u64) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn a_frame_s_window_reaches_as_far_back_as_its_chain_and_its_own_bytes() {
        // Why: a frame finds what it repeats only within its window and what zstd indexes of
        // its prefix. A request that repeats the one before it, 3 MiB back, costs a few bytes
        // only if both reach it (level 3's own window is 2 MiB, and it indexes about the last
        // MiB of a prefix: 2 MiB of 3 were stored again, found here); and a root that repeats
        // itself 200 KiB back costs one copy.
        let big = noise(3 << 20, 1);
        let mut enc = Encoder::new(Extents::default());
        enc.encode(0, &big).unwrap();
        let again = enc.encode(1, &big).unwrap();
        assert!(again.len() < big.len() / 256, "{} bytes", again.len());
        assert_eq!(
            replay(&[
                Encoder::new(Extents::default()).encode(0, &big).unwrap(),
                again
            ])
            .prev,
            big
        );
        // (and one that puts 1.5 MiB of its own before the 1 MiB it repeats: 2.5 MiB back)
        let last = noise(1 << 20, 4);
        let mut enc = Encoder::new(Extents::default());
        enc.encode(0, &last).unwrap();
        let next = [noise(3 << 19, 5), last].concat();
        let stored = enc.encode(1, &next).unwrap();
        assert!(
            stored.len() < (3 << 19) + (16 << 10),
            "{} bytes",
            stored.len()
        );
        let chunk = noise(200 << 10, 2);
        let root = chunk.repeat(5);
        let stored = Encoder::new(Extents::default()).encode(0, &root).unwrap();
        assert!(stored.len() < 300 << 10, "{} bytes", stored.len());
    }

    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn a_root_after_a_long_prefix_on_its_thread_is_stored_as_on_its_own() {
        // Why: long-distance matching is on only past `PREFIX_INDEXED`; the thread's context
        // must not keep it for the next log's root (`with_zstd` resets it).
        let root = [noise(3 << 19, 7), noise(1 << 19, 8).repeat(3)].concat();
        let alone = {
            let root = root.clone();
            std::thread::spawn(move || Encoder::new(Extents::default()).encode(0, &root).unwrap())
                .join()
                .unwrap()
        };
        let long = noise(PREFIX_INDEXED + 1, 6);
        let mut enc = Encoder::new(Extents::default());
        enc.encode(0, &long).unwrap();
        enc.encode(1, &[&long[..], b"!"].concat()).unwrap();
        assert_eq!(
            Encoder::new(Extents::default()).encode(0, &root).unwrap(),
            alone
        );
    }

    #[test]
    fn a_frame_at_its_bounds_is_taken() {
        // Why: the bounds are what a decoder takes, not one short: a frame that says
        // `MAX_EVENT_BYTES`, and a window of exactly 2^30.
        let at_max = [
            &MAGIC[..],
            &[0xe4],
            &(MAX_EVENT_BYTES as u64).to_le_bytes(),
            &[1, 0, 0],
            &[0; 4],
        ]
        .concat();
        assert_eq!(frame(&at_max), Ok(MAX_EVENT_BYTES));
        let wide = [&MAGIC[..], &[0x84, 0xa0], &[0; 4], &[1, 0, 0], &[0; 4]].concat();
        assert_eq!(frame(&wide), Ok(0));
        let wider = [&MAGIC[..], &[0x84, 0xa1], &[0; 4], &[1, 0, 0], &[0; 4]].concat();
        assert!(frame(&wider).is_err());
    }

    fn session(calls: usize) -> Vec<Vec<u8>> {
        // a conversation of `calls` requests, each the one before and 300 new bytes
        let mut x = 7u64;
        let mut rand = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        };
        let mut conv = b"{\"system\":\"you are an agent\",\"messages\":[".to_vec();
        (0..calls)
            .map(|_| {
                conv.extend((0..300).map(|_| rand()));
                [&conv[..], b"]}"].concat()
            })
            .collect()
    }

    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn a_conversation_that_grows_is_stored_about_once() {
        // Why: this is what the mode is for. 40 requests of a conversation that grows by 300
        // random bytes hold 250 KB; what is new in them is 12 KB. Stored: that, a header per
        // event, and the conversation again at each root.
        let events = session(40);
        let logical: usize = events.iter().map(|e| e.len()).sum();
        let stored = |reset_events| {
            let mut enc = Encoder::new(Extents {
                reset_events,
                ..Default::default()
            });
            let stored = (events.iter().enumerate()).map(|(i, e)| enc.encode(i as u64, e).unwrap());
            stored.map(|s| s.len()).sum::<usize>()
        };
        assert_eq!(logical, 247_720);
        assert!(stored(64) < 12_000 + 40 * 30, "{}", stored(64));
        // a root every 8 events stores the conversation so far 5 times
        assert!((30_000..45_000).contains(&stored(8)), "{}", stored(8));
        // an event that shares nothing costs itself and under 30 bytes
        let mut enc = Encoder::new(Extents::default());
        assert!(enc.encode(0, &events[0]).unwrap().len() < events[0].len() + 30);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn an_event_over_the_readers_bound_is_not_encoded_and_a_sequence_that_goes_back_resets() {
        // Why: a reader refuses an event over `MAX_EVENT_BYTES`, so a producer must not store
        // one; and an encoder handed a sequence number at or below its root's (a caller's
        // mistake) must start a new chain rather than write a distance back that is wrong.
        let mut enc = Encoder::new(Extents::default());
        assert!(enc.encode(0, &vec![0; MAX_EVENT_BYTES + 1]).is_err());
        assert_eq!(enc.bytes(), 0, "and nothing is kept of it");
        // (bytes that do not compress alone: an encoder that wrongly kept its chain would
        // name its prefix, which a reader that starts here does not have)
        let e = noise(200, 3);
        let back = |enc: &mut Encoder, seq| header(&enc.encode(seq, &e).unwrap()).unwrap().0;
        assert_eq!(
            [back(&mut enc, 5), back(&mut enc, 9), back(&mut enc, 5)],
            [0, 4, 0]
        );
        // (the same number again is a new chain too: a reader starts one at distance 0)
        let again = enc.encode(5, &e).unwrap();
        assert_eq!(replay(&[again]).prev, e);
        // and the chain is cut once it holds `arena_bytes`
        let mut enc = Encoder::new(Extents {
            reset_events: 64,
            arena_bytes: 400,
        });
        let backs: Vec<u64> = (0..5).map(|s| back(&mut enc, s)).collect();
        assert_eq!(backs, [0, 1, 0, 1, 0]);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // (libzstd is C)
    fn a_frame_libzstd_takes_and_this_format_does_not_is_refused() {
        // Why: libzstd decodes more than one frame of this format: a frame without its
        // checksum or its length, a skippable frame before or after one, two frames. An SDK's
        // decoder may not, and a node would store what its readers cannot read; and a reader
        // must not take an event of the extents codec (version 1) for one of this.
        let ev = b"an event, an event, an event".to_vec();
        let ok = Encoder::new(Extents::default()).encode(0, &ev).unwrap();
        let (_, body) = header(&ok).unwrap();
        assert_eq!(frame(body), Ok(ev.len()));
        let with = |f: &dyn Fn(&mut zstd::bulk::Compressor)| {
            let mut c = zstd::bulk::Compressor::new(3).unwrap();
            f(&mut c);
            c.compress(&ev).unwrap()
        };
        let plain = with(&|_| {});
        let summed = with(&|c| c.include_checksum(true).unwrap());
        let sizeless = with(&|c| {
            c.include_checksum(true).unwrap();
            c.include_contentsize(false).unwrap()
        });
        let skippable = [&0x184D_2A50u32.to_le_bytes()[..], &[1, 0, 0, 0, 9]].concat();
        for (what, bad) in [
            ("no checksum", plain),
            ("no length", sizeless),
            (
                "a skippable frame first",
                [&skippable[..], &summed].concat(),
            ),
            ("two frames", [&summed[..], &summed].concat()),
            (
                "a skippable frame after",
                [&summed[..], &skippable].concat(),
            ),
        ] {
            let got = zstd::stream::decode_all(&bad[..]).unwrap();
            assert!(got.starts_with(&ev), "{what}: libzstd takes it");
            assert!(frame(&bad).is_err(), "{what}");
            assert!(Decoder::default().decode(&bad).is_err(), "{what}");
        }
        assert_eq!(frame(&summed), Ok(ev.len()));
        // a window no decoder takes (log 41: FHD 0x44, window 0xf8), and a block over a 1 KiB
        // window (found by review: both were taken and stored, and no reader decodes them)
        let wide = [&MAGIC[..], &[0x44, 0xf8, 0], &[1, 0, 0], &[0; 4]].concat();
        assert!(frame(&wide).is_err());
        let block = [
            &MAGIC[..],
            &[0x84, 0],
            &2000u32.to_le_bytes(),
            &[0x81, 0x3e, 0],
        ]
        .concat();
        assert!(frame(&[&block[..], &[0; 2000], &[0; 4]].concat()).is_err());
        // version 1: refused, by its name
        let v1 = [1, 0, 1, 1, 1, b'x', 1];
        let err = header(&v1).unwrap_err().to_string();
        assert!(err.contains("version 1"), "{err}");
        assert!(check(&v1, 0).is_err());
        // an empty event is a frame too
        let empty = Encoder::new(Extents::default()).encode(0, b"").unwrap();
        assert_eq!(check(&empty, 0), Ok(0));
        assert_eq!(replay(&[empty]).prev, b"");
    }
}

/// `check` over every byte pattern of a short event (Kani): it never panics, ends, and takes
/// only an event of this version whose frame is long enough for its smallest form (version,
/// back, magic, header, a size byte, an empty last block and the checksum: 15 bytes).
#[cfg(kani)]
mod proofs {
    #[kani::proof]
    #[kani::unwind(18)]
    fn check_is_total_and_takes_only_a_whole_event() {
        let bytes: [u8; 16] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        let seq: u64 = kani::any();
        if let Ok(n) = super::check(&bytes[..len], seq) {
            assert!(len >= 15 && bytes[0] == super::VERSION && n <= super::MAX_EVENT_BYTES);
        }
    }

    /// `frame` alone over every 16 bytes: no panic, and it takes only a zstd frame (its magic)
    /// of at least its smallest form (magic, header, a size byte, an empty block, the
    /// checksum: 13 bytes) and a window a decoder takes.
    #[kani::proof]
    #[kani::unwind(18)]
    fn frame_is_total_and_takes_only_a_whole_frame() {
        let bytes: [u8; 16] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= bytes.len());
        if let Ok(n) = super::frame(&bytes[..len]) {
            assert!(len >= 13 && bytes[..4] == super::MAGIC && n <= super::MAX_EVENT_BYTES);
        }
    }
}
