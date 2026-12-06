//! Any bytes handed to the trace codec's decoder in the middle of a real chain are decoded or
//! refused: no panic, no allocation the bytes only claim (libFuzzer's memory limit is the
//! check), and what it decodes `frame` takes, at the length it decoded.
#![no_main]
use libfuzzer_sys::fuzz_target;
use icecore_client::extents::{Decoder, Encoder, Extents, frame, header};

fuzz_target!(|data: &[u8]| {
    let Some((&split, data)) = data.split_first() else {
        return;
    };
    // the first part is a session the decoder has read; the rest is the event under test
    let (session, event) = data.split_at((split as usize).min(data.len()));
    let (mut enc, mut dec) = (Encoder::new(Extents::default()), Decoder::default());
    for (i, e) in session.chunks(61).enumerate() {
        let stored = enc.encode(i as u64, &[e, e, e].concat()).unwrap();
        dec.decode(header(&stored).unwrap().1).unwrap();
    }
    let held = dec.bytes();
    if let Ok((_, body)) = header(event) {
        let _ = dec.decode(body);
    }
    if let Ok(e) = dec.decode(event) {
        assert!(e.len() <= icecore_client::MAX_EVENT_BYTES);
        assert_eq!(frame(event), Ok(e.len()));
    }
    assert!(dec.bytes() <= held + 2 * (event.len() + icecore_client::MAX_EVENT_BYTES));
});
