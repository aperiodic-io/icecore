use super::*;

/// Why: an operator, and the probes, read where a recovery is while it moves from one
/// phase to the next. A position past its phase's end ("6000 of 0 records"), or one
/// phase's name with another's count, is a line that says nothing true.
#[test]
fn a_recovery_s_position_is_read_with_its_own_phase_s_end() {
    let rec = Arc::new(Recovery::default());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (rec, stop) = (rec.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Relaxed) {
                rec.phase("full", "records", 10);
                rec.at(10);
                rec.phase("empty", "records", 0);
            }
        })
    };
    for _ in 0..200_000 {
        let Some(said) = rec.status() else { continue };
        let ok = ["full: 0 of 10", "full: 10 of 10", "empty: 0 of 0"];
        assert!(ok.iter().any(|o| said.starts_with(o)), "{said}");
    }
    stop.store(true, Relaxed);
    writer.join().unwrap();
}
