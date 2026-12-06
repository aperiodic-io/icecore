//! Fixed-bucket histograms for `/metrics` (the design notes, Conventions): an observation is two
//! relaxed atomic adds, so the append path can afford one per batch.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Upper bounds of append, replicate, fsync and retention durations, in ns: 0.5 ms to 5 s.
pub const SECONDS: &[u64] = &[
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
];

/// Upper bounds of a group commit's bytes: powers of 4 from 4 KiB to 64 MiB.
pub const BYTES: &[u64] = &[
    4 << 10,
    16 << 10,
    64 << 10,
    256 << 10,
    1 << 20,
    4 << 20,
    16 << 20,
    64 << 20,
];

#[derive(Debug)]
pub struct Histogram {
    bounds: &'static [u64],
    /// Observations per bucket (not cumulative); the last one is past every bound.
    counts: Box<[AtomicU64]>,
    sum: AtomicU64,
}

impl Histogram {
    pub fn new(bounds: &'static [u64]) -> Histogram {
        Histogram {
            bounds,
            counts: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum: AtomicU64::new(0),
        }
    }

    /// Counts `v` (ns or bytes) in the first bucket whose bound is at least `v`.
    pub fn observe(&self, v: u64) {
        let i = self.bounds.partition_point(|&b| b < v);
        self.counts[i].fetch_add(1, Relaxed);
        self.sum.fetch_add(v, Relaxed);
    }

    pub fn observe_since(&self, t: std::time::Instant) {
        self.observe(crate::clock::elapsed(t).as_nanos() as u64);
    }

    /// The exposition format's `_bucket`, `_sum` and `_count` series, with `labels` (`a="x"` or
    /// empty) and the values divided by `unit` (1e9 for seconds).
    pub fn render(&self, out: &mut String, name: &str, labels: &str, unit: f64) {
        let sep = if labels.is_empty() { "" } else { "," };
        let mut n = 0;
        for (i, c) in self.counts.iter().enumerate() {
            n += c.load(Relaxed);
            let le = match self.bounds.get(i) {
                Some(&b) => (b as f64 / unit).to_string(),
                None => "+Inf".into(),
            };
            out.push_str(&format!("{name}_bucket{{{labels}{sep}le=\"{le}\"}} {n}\n"));
        }
        let sum = self.sum.load(Relaxed) as f64 / unit;
        let braces = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        out.push_str(&format!(
            "{name}_sum{braces} {sum}\n{name}_count{braces} {n}\n"
        ));
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: an alert on p99 append latency reads these buckets; a value counted one bucket
        /// off moves the quantile by a whole bucket. Each `le` bucket counts exactly the values
        /// at or below its bound, `+Inf` and `_count` all of them, `_sum` their total.
        #[test]
        fn buckets_count_the_values_at_or_below_their_bound(
            vs in prop::collection::vec(prop_oneof![
                0u64..6_000_000_000,
                prop::sample::select(SECONDS.to_vec()),
                prop::sample::select(SECONDS.to_vec()).prop_map(|b| b + 1),
            ], 0..40),
            labels in prop_oneof![Just(""), Just("outcome=\"ok\"")],
        ) {
            let h = Histogram::new(SECONDS);
            for &v in &vs {
                h.observe(v);
            }
            let mut out = String::new();
            h.render(&mut out, "x", labels, 1e9);
            let sep = if labels.is_empty() { "" } else { "," };
            let braces = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
            let mut want = String::new();
            for &b in SECONDS {
                let n = vs.iter().filter(|&&v| v <= b).count();
                want.push_str(&format!("x_bucket{{{labels}{sep}le=\"{}\"}} {n}\n", b as f64 / 1e9));
            }
            let total: u64 = vs.iter().sum();
            want.push_str(&format!(
                "x_bucket{{{labels}{sep}le=\"+Inf\"}} {n}\nx_sum{braces} {}\nx_count{braces} {n}\n",
                total as f64 / 1e9,
                n = vs.len()
            ));
            prop_assert_eq!(out, want);
        }
    }

    #[test]
    fn bounds_are_the_doc_s() {
        let fours: Vec<u64> = (0..8).map(|i| 4096 << (2 * i)).collect();
        assert_eq!(BYTES, &fours[..], "powers of 4 from 4 KiB to 64 MiB");
        let s: Vec<f64> = SECONDS.iter().map(|&b| b as f64 / 1e9).collect();
        let want = [
            0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
        ];
        assert_eq!(s, want);
    }

    #[test]
    fn bounds_print_as_the_doc_names_them() {
        let mut out = String::new();
        Histogram::new(SECONDS).render(&mut out, "s", "", 1e9);
        Histogram::new(BYTES).render(&mut out, "b", "", 1.0);
        for le in ["0.0005", "0.0025", "5", "+Inf", "4096", "67108864"] {
            assert!(
                out.contains(&format!("le=\"{le}\"}} 0\n")),
                "{le} in\n{out}"
            );
        }
        let t = crate::clock::now() - std::time::Duration::from_millis(3);
        let h = Histogram::new(SECONDS);
        h.observe_since(t);
        let mut out = String::new();
        h.render(&mut out, "s", "", 1e9);
        assert!(out.contains("s_bucket{le=\"0.0025\"} 0\n"), "{out}");
        assert!(out.contains("s_bucket{le=\"0.005\"} 1\n"), "{out}");
    }
}
