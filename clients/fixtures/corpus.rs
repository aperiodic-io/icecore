// One file of the golden format corpus (clients/fixtures/README.md), as the tests of the crates
// whose decoders read it check it (`include!`d by each).

use serde_json::{Map, Value, json};

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// An entry's pin: a digest (FNV-1a 64) of its bytes and its reading, keys in order.
pub fn digest(entry: &Value) -> String {
    fn canon(v: &Value) -> String {
        match v {
            Value::Object(m) => {
                let mut kv: Vec<_> = m.iter().collect();
                kv.sort_by(|a, b| a.0.cmp(b.0));
                let kv: Vec<_> = kv.iter().map(|(k, v)| format!("{}:{}", json!(k), canon(v))).collect();
                format!("{{{}}}", kv.join(","))
            }
            Value::Array(a) => format!("[{}]", a.iter().map(canon).collect::<Vec<_>>().join(",")),
            v => v.to_string(),
        }
    }
    let text = format!("{}\0{}", entry["hex"], canon(&entry["reads"]));
    let h = (text.bytes()).fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3));
    format!("{h:016x}")
}

/// Checks `file` of the corpus: every entry is the one `pins` (`(name, digest)`, in the test)
/// pins, none gone and none unpinned; its bytes read (`read`) to what the entry says, or, where
/// `retired(name, reading)` allows it, as refused (a version a node reads no more, as an archive
/// node reads one); and each of `made` (`(name, bytes, exact)`: today's encoders' bytes) is the
/// entry of its name, byte for byte where `exact` (a zstd level is no format: else by its
/// reading). `ICECORE_WRITE_FIXTURES=1` adds a `made` entry the file does not hold (a new
/// format's, its name new as its version is) and the reading of one with none yet (an old
/// format's bytes pasted in), and never changes or removes one; the check then names the pin
/// to add.
pub fn check(
    file: &str,
    pins: &[(&str, &str)],
    made: &[(String, Vec<u8>, bool)],
    read: impl Fn(&[u8]) -> Value,
    retired: impl Fn(&str, &Value) -> bool,
) {
    // (a file not there yet is empty; one that does not read or parse is refused, never taken
    // for empty and written over)
    let text = match std::fs::read_to_string(file) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => "{}".to_string(),
        read => read.unwrap_or_else(|e| panic!("{file}: {e}")),
    };
    let mut all: Map<String, Value> =
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{file} does not parse: {e}"));
    if std::env::var_os("ICECORE_WRITE_FIXTURES").is_some() {
        for (name, b, _) in made {
            all.entry(name.clone())
                .or_insert_with(|| json!({ "hex": hex(b) }));
        }
        for v in all.values_mut() {
            if v.get("reads").is_none() {
                v["reads"] = read(&unhex(v["hex"].as_str().unwrap()));
            }
        }
        let out = serde_json::to_string_pretty(&all).unwrap() + "\n";
        std::fs::write(file, out).unwrap();
    }
    for (name, pin) in pins {
        let v = all.get(*name).unwrap_or_else(|| panic!("{file}: {name} was removed"));
        assert_eq!(digest(v), *pin, "{file}: {name} was changed: an entry never is");
    }
    let unpinned: Vec<_> = (all.iter())
        .filter(|(name, _)| !pins.iter().any(|p| p.0 == name.as_str()))
        .map(|(name, v)| format!("(\"{name}\", \"{}\")", digest(v)))
        .collect();
    assert!(unpinned.is_empty(), "{file}: pin the new entries in its test: {}", unpinned.join(", "));
    assert!(!all.is_empty(), "{file}: no fixtures");
    for (name, v) in &all {
        let got = read(&unhex(v["hex"].as_str().unwrap()));
        let made_today = made.iter().any(|m| &m.0 == name);
        assert!(
            got == v["reads"] || (!made_today && retired(name, &got)),
            "{file}: {name} no longer reads as it did: {got}"
        );
    }
    for (name, b, exact) in made {
        let v = all.get(name).unwrap_or_else(|| {
            panic!("{file}: no {name}, a new format's: ICECORE_WRITE_FIXTURES=1 adds it")
        });
        match exact {
            true => assert_eq!(
                hex(b),
                v["hex"],
                "{file}: today's encoder writes other bytes as {name}: a format change bumps its version"
            ),
            false => assert_eq!(read(b), v["reads"], "{file}: {name}"),
        }
    }
}
