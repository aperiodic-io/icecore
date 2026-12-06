//! Any events, cut from the input and repeated as a session repeats itself, with any limits,
//! come back from the decoder byte for byte.
#![no_main]
use libfuzzer_sys::fuzz_target;
use icecore_client::extents::{Decoder, Encoder, Extents, header};

fuzz_target!(|data: &[u8]| {
    let [reset, arena, data @ ..] = data else {
        return;
    };
    let mut enc = Encoder::new(Extents {
        reset_events: 1 + (*reset & 15) as u32,
        arena_bytes: (*arena as usize) << 4,
    });
    let (mut dec, mut conv) = (Decoder::default(), vec![]);
    for (i, part) in data.chunks(1 + (*reset >> 4) as usize * 9).enumerate() {
        // by turns: the conversation grows, loses its start, or is another event altogether
        match part[0] & 3 {
            0 => conv.clear(),
            1 => drop(conv.drain(..conv.len() / 3)),
            _ => {}
        }
        conv.extend_from_slice(part);
        conv.extend_from_slice(part);
        let stored = enc.encode(i as u64, &conv).unwrap();
        let (back, body) = header(&stored).unwrap();
        if back == 0 {
            dec = Decoder::default();
        }
        assert_eq!(dec.decode(body).unwrap(), conv);
    }
});
