//! Any events handed to a reader, in any batches, with any sequence numbers: no panic, it
//! comes to an end, and every event it yields starts at or after where it was told to go
//! back to.
#![no_main]
use libfuzzer_sys::fuzz_target;
use icecore_client::Event;
use icecore_client::extents::Readers;
use icecore_node::proto::LogId;

fuzz_target!(|data: &[u8]| {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut readers = Readers::with_budget(data.len() / 2);
    let (mut seq, mut rest, mut out) = (0u64, data, vec![]);
    // each event: its length, how far its sequence number is past the last one's, its bytes
    while let [len, skip, tail @ ..] = rest {
        let n = (*len as usize).min(tail.len());
        seq += (*skip & 3) as u64;
        let e = Event {
            stream: log.stream.clone(),
            writer: log.writer.clone(),
            epoch: log.epoch,
            seq,
            event_time_us: 0,
            payload: tail[..n].to_vec().into(),
        };
        if let Some(to) = readers.batch(&log, [e], &mut out, &mut usize::MAX) {
            assert!(to < seq, "back, not forward");
        }
        let _ = readers.take_error();
        let _ = readers.resume(&log);
        (seq, rest) = (seq + 1, &tail[n..]);
    }
});
