//! The derived Parquet + Delta Log export (features/export.feature): an export class as an
//! operator writes it, and its table read as an engine reads it, by DuckDB's `delta_scan` or
//! by the Delta log replayed and its live Parquet files read (`icecore_node::export::scan`),
//! from the directory alone.

use super::*;
use icecore_node::export::{Row, escape, scan};

fn table(w: &Mesh) -> PathBuf {
    w.root().join("table")
}

/// The table of `stream`: a node alone's at the directory, a cluster's under it by the
/// stream's tenant (`_`: none).
fn table_of(w: &Mesh, stream: &str) -> PathBuf {
    match table(w).join("_delta_log").exists() {
        true => table(w),
        false => table(w).join(icecore_node::archive::scope(stream)),
    }
}

/// The rows of `stream` the table holds now (none while it has no log yet).
async fn rows(w: &Mesh, stream: &str) -> Vec<Row> {
    let url = format!("file://{}", table_of(w, stream).display());
    let all = scan(&url).await.unwrap_or_default();
    let mut got: Vec<Row> = (all.into_iter())
        .filter(|(p, r)| p.topic == stream && r.stream == stream)
        .map(|(_, r)| r)
        .collect();
    got.sort_by(|a, b| (&a.writer, a.epoch, a.seq).cmp(&(&b.writer, b.epoch, b.seq)));
    got
}

/// Waits up to `secs` for `ok` of the rows of `stream`, and says what it last saw.
async fn within(w: &Mesh, secs: u64, stream: &str, ok: impl Fn(&[Row]) -> bool) -> Vec<Row> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got = rows(w, stream).await;
        if ok(&got) {
            return got;
        }
        let seqs: Vec<(String, u64, u64)> = got
            .iter()
            .map(|r| (r.writer.clone(), r.epoch, r.seq))
            .collect();
        assert!(
            Instant::now() < deadline,
            "stream {stream:?} in the table: {seqs:?}; node 0: {}",
            w.node_log(0)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[given(
    regex = r#"^the operator exports (extents )?class "([\w./*-]+)" of node (\d+) to a directory every (\d+) ms(?:, partitioned by the JSON field "([^"]+)" as "(\w+)" with at most (\d+) partitions a commit, with the double "(\w+)" from "([^"]+)")?(?:, merging a partition's files once it holds (\d+))?(, with a checkpoint every commit)?$"#
)]
#[allow(clippy::too_many_arguments)]
async fn exports(
    w: &mut Mesh,
    extents: String,
    class: String,
    i: usize,
    ms: u64,
    field: String,
    name: String,
    most: String,
    col: String,
    col_from: String,
    merge: String,
    checkpoint: String,
) {
    let (p, mut v) = node_config(w, i);
    v["export"] = serde_json::json!({
        "url": format!("file://{}", table(w).display()),
        "interval_ms": ms,
        "max_delay_ms": 0,
        "dedup_window_ms": 300_000,
        "compact_grace_ms": 0,
    });
    if !merge.is_empty() {
        v["export"]["compact_files"] = merge.parse::<u64>().unwrap().into();
    }
    if !checkpoint.is_empty() {
        v["export"]["checkpoint_interval"] = 1.into();
    }
    if !field.is_empty() {
        v["export"]["key"] = serde_json::json!({ "name": name, "from": { "json": field } });
        v["export"]["max_open_partitions"] = most.parse::<u64>().unwrap().into();
        v["export"]["columns"] =
            serde_json::json!([{ "name": col, "from": { "json": col_from }, "type": "double" }]);
    }
    v["streams"][&class] = match extents.is_empty() {
        true => serde_json::json!({ "export": true }),
        false => serde_json::json!({ "export": true, "extents": true, "retention_ms": 3_600_000 }),
    };
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the export table reads stream "([\w./-]+)"'s (\d+) events once each, under topic "([\w./-]+)" and day "([\d-]+)", the one with no event time under the day it was accepted$"#
)]
async fn duckdb_reads(
    w: &mut Mesh,
    secs: u64,
    stream: String,
    n: usize,
    topic: String,
    day: String,
) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let sql = format!(
        "INSTALL delta; LOAD delta; SELECT topic, dt, stream, writer, seq, octet_length(payload) AS len \
         FROM delta_scan('{}') WHERE topic = '{stream}' ORDER BY seq",
        table(w).display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let out = Command::new("duckdb")
            .args(["-json", "-c", &sql])
            .output()
            .expect("the duckdb CLI on PATH (scripts/duckdb.sh)");
        let text = String::from_utf8_lossy(&out.stdout);
        let got: Vec<serde_json::Value> = serde_json::from_str(text.trim()).unwrap_or_default();
        let want: Vec<u64> = (0..n as u64).collect();
        let seqs: Vec<u64> = got.iter().map(|r| r["seq"].as_u64().unwrap()).collect();
        if seqs == want {
            // (the writer's event times are its sequences: the first's is 0, none, and its
            // day is the one it was accepted, today's or, across midnight, yesterday's)
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let accepted = [now, now - 120_000_000].map(|t| icecore_node::export::day_hour(t).0);
            for r in &got {
                let dt = r["dt"].as_str().unwrap();
                match r["seq"].as_u64() {
                    Some(0) => assert!(accepted.iter().any(|d| d == dt), "{dt}"),
                    _ => assert_eq!(dt, day),
                }
                assert_eq!(
                    (&r["topic"], &r["stream"]),
                    (&topic.clone().into(), &stream.clone().into())
                );
                assert_eq!(
                    (&r["writer"], &r["len"]),
                    (&ws.name.clone().into(), &ws.size.into())
                );
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DuckDB read {seqs:?}: {}{}",
            text,
            String::from_utf8_lossy(&out.stderr)
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^node (\d+) is killed (\d+) times at a moment of its passes as it compacts the export table, the writer appending (\d+) batches a pass apart before each, and started again$"#
)]
async fn killed_compacting(w: &mut Mesh, i: usize, times: usize, batches: u64) {
    use rand::Rng;
    let writer = w.writers.len() - 1;
    for _ in 0..times {
        // (a pass every 100 ms: each commits a file of what came, and merges it with the
        // partition's file, so the node is killed within a compaction or close to one)
        for _ in 0..batches {
            w.append(writer, 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let at = rand::rng().random_range(0..150);
        tokio::time::sleep(Duration::from_millis(at)).await;
        w.kill(i);
        w.start(i);
        w.wait_ready(i).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds each of the export table's partitions of stream "([\w./-]+)" is one file$"#
)]
async fn one_file(w: &mut Mesh, secs: u64, stream: String) {
    let url = format!("file://{}", table(w).display());
    let dir = format!("topic={}/", escape(&stream));
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let live = icecore_node::export::live_files(&url).await.unwrap();
        let of: Vec<&String> = live.iter().filter(|f| f.starts_with(&dir)).collect();
        let mut parts: Vec<&str> = of.iter().map(|f| f.rsplit_once('/').unwrap().0).collect();
        parts.dedup();
        if !of.is_empty() && parts.len() == of.len() {
            return;
        }
        assert!(Instant::now() < deadline, "live files: {of:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(
    regex = r#"^within (\d+) seconds the export table's Delta log holds a checkpoint, and its commits up to it are deleted as Delta's log cleanup does$"#
)]
async fn log_cleaned(w: &mut Mesh, secs: u64) {
    let log = table(w).join("_delta_log");
    let deadline = Instant::now() + Duration::from_secs(secs);
    let last = loop {
        if let Ok(b) = std::fs::read(log.join("_last_checkpoint")) {
            break serde_json::from_slice::<serde_json::Value>(&b).unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "no checkpoint: {}",
            w.node_log(0)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let v = last["version"].as_u64().unwrap();
    assert!(log.join(format!("{v:020}.checkpoint.parquet")).exists());
    for e in std::fs::read_dir(&log).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let commit = name
            .strip_suffix(".json")
            .and_then(|n| n.parse::<u64>().ok());
        if commit.is_some_and(|n| n <= v) {
            std::fs::remove_file(e.path()).unwrap();
        }
    }
    assert!(!log.join(format!("{:020}.json", 0)).exists());
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the export table reads stream "([\w./-]+)"'s (\d+) events once each$"#
)]
async fn duckdb_reads_once(w: &mut Mesh, secs: u64, stream: String, n: u64) {
    let sql = format!(
        "SELECT seq FROM delta_scan('{}') WHERE topic = '{stream}' ORDER BY seq",
        table(w).display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got: Vec<u64> = duckdb(&sql)
            .iter()
            .map(|r| r["seq"].as_u64().unwrap())
            .collect();
        if got == (0..n).collect::<Vec<_>>() {
            return;
        }
        assert!(Instant::now() < deadline, "DuckDB read {got:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^node (\d+) is killed once the export table holds a file of stream "([\w./-]+)"$"#
)]
async fn killed_mid_export(w: &mut Mesh, i: usize, stream: String) {
    within(w, 30, &stream, |r| !r.is_empty()).await;
    w.kill(i);
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds the writer's (\d+) events of stream "([\w./-]+)", each once$"#
)]
async fn holds_the_writers(w: &mut Mesh, secs: u64, n: usize, stream: String) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let (name, epoch, size) = (ws.name.clone(), ws.epoch, ws.size);
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let want: Vec<(String, u64, u64, Vec<u8>)> = (0..n as u64)
        .map(|seq| (name.clone(), epoch, seq, payload(&name, seq, size)))
        .collect();
    let got: Vec<(String, u64, u64, Vec<u8>)> = got
        .into_iter()
        .map(|r| (r.writer, r.epoch, r.seq, r.payload))
        .collect();
    assert_eq!(got, want);
}

async fn holds(w: &Mesh, secs: u64, n: usize, stream: &str, key: &str) {
    let got = within(w, secs, stream, |r| r.len() == n).await;
    if !key.is_empty() {
        assert!(got.iter().all(|r| r.key == key.as_bytes()), "{got:?}");
    }
    // (and stays so: a later pass adds no copy)
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(rows(w, stream).await.len(), n);
}

#[when(
    regex = r#"^within (\d+) seconds the export table holds (\d+) events? of stream "([\w./-]+)"$"#
)]
async fn holds_when(w: &mut Mesh, secs: u64, n: usize, stream: String) {
    holds(w, secs, n, &stream, "").await;
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds (\d+) events? of stream "([\w./-]+)", with dedup key "(\w+)"$"#
)]
async fn holds_keyed(w: &mut Mesh, secs: u64, n: usize, stream: String, key: String) {
    holds(w, secs, n, &stream, &key).await;
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds no event of stream "([\w./-]+)" and (\d+) of stream "([\w./-]+)"$"#
)]
async fn holds_none_of(w: &mut Mesh, secs: u64, gone: String, n: usize, other: String) {
    within(w, secs, &gone, |r| r.is_empty()).await;
    assert_eq!(rows(w, &other).await.len(), n);
}

fn files(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return vec![];
    };
    let mut out = vec![];
    for e in rd.flatten() {
        match e.path().is_dir() {
            true => out.extend(files(&e.path())),
            false => out.push(e.path()),
        }
    }
    out
}

#[then(
    regex = r#"^within (\d+) seconds no Parquet file of stream "([\w./-]+)" is left in the export directory$"#
)]
async fn no_file_left(w: &mut Mesh, secs: u64, stream: String) {
    let dir = format!("topic={}", escape(&stream));
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let left: Vec<PathBuf> = (files(&table(w)).into_iter())
            .filter(|p| {
                p.to_string_lossy().contains(&dir) && p.extension().is_some_and(|x| x == "parquet")
            })
            .collect();
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "left: {left:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w./-]+)"'s session, its requests byte for byte, each once$"#
)]
async fn holds_session(w: &mut Mesh, secs: u64, stream: String) {
    let n = w.session.len();
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let payloads: Vec<Vec<u8>> = got.into_iter().map(|r| r.payload).collect();
    assert_eq!(payloads.len(), n, "each once");
    assert!(payloads == w.session, "the session's requests, in order");
}

#[when(
    regex = r#"^a writer appends (\d+) batches of (\d+) JSON events, each of another symbol, to stream "([\w./-]+)"$"#
)]
async fn symbols(w: &mut Mesh, batches: u64, each: u64, stream: String) {
    let mut writer = Writer::new(w.client(), &stream, "bomb", 1, 0, 1);
    for b in 0..batches {
        let events: Vec<(u64, Vec<u8>)> = (0..each)
            .map(|j| {
                let n = b * each + j;
                let e = serde_json::json!({ "symbol": format!("S{n}"), "price": n as f64 + 0.5 });
                (n, serde_json::to_vec(&e).unwrap())
            })
            .collect();
        let refs: Vec<(u64, &[u8])> = events.iter().map(|(t, p)| (*t, &p[..])).collect();
        writer.append(&refs).await.unwrap();
    }
}

/// A metric's value in node `i`'s `/metrics`.
async fn metric(w: &Mesh, i: usize, name: &str) -> f64 {
    let body = scrape(w, i).await;
    let line = body.lines().find(|l| l.starts_with(&format!("{name} ")));
    line.and_then(|l| l.split(' ').nth(1)?.parse().ok())
        .unwrap_or_else(|| panic!("{name} in {body}"))
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w./-]+)"'s (\d+) events, each with its price, in at most (\d+) "(\w+)" partitions a commit and the rest under "_other"$"#
)]
async fn bomb_held(w: &mut Mesh, secs: u64, stream: String, n: usize, most: usize, name: String) {
    let url = format!("file://{}", table(w).display());
    within(w, secs, &stream, |r| r.len() >= n).await;
    let all = scan(&url).await.unwrap();
    assert_eq!(all.len(), n, "each once");
    let mut other = 0;
    for (p, r) in &all {
        let doc: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
        let price = doc["price"].as_f64().unwrap();
        assert_eq!(r.cols, vec![Some(icecore_node::export::Val::Double(price))]);
        let (key, v) = p.key.clone().unwrap();
        assert_eq!(key, name);
        let v = v.unwrap();
        if v == "_other" {
            other += 1;
            continue;
        }
        assert_eq!(v, doc["symbol"].as_str().unwrap(), "its own partition");
    }
    // (the files a commit put, from the directory: `<min>-<max>-<node>-<version>_<n>-<r>.parquet`)
    let mut per: std::collections::BTreeMap<String, usize> = Default::default();
    for f in files(&table(w))
        .iter()
        .filter(|f| f.extension().is_some_and(|x| x == "parquet"))
    {
        let s = f.to_string_lossy();
        if s.contains(&format!("{name}=_other")) {
            continue;
        }
        let file = f.file_name().unwrap().to_string_lossy().to_string();
        let version = file
            .rsplit('-')
            .nth(1)
            .unwrap()
            .split('_')
            .next()
            .unwrap()
            .to_string();
        *per.entry(version).or_default() += 1;
    }
    assert!(
        per.values().all(|&k| k <= most),
        "key partitions a commit: {per:?}"
    );
    assert!(
        other >= n - per.values().sum::<usize>(),
        "{other} under _other"
    );
    assert!(other > 0, "the bomb lands in _other");
}

#[then(
    regex = r"^node (\d+)'s metrics count (\d+) rows exported, in at most (\d+) files a commit$"
)]
async fn puts_bounded(w: &mut Mesh, i: usize, rows: u64, most: u64) {
    assert_eq!(metric(w, i, "icecore_export_rows_total").await as u64, rows);
    let files = metric(w, i, "icecore_export_files_total").await as u64;
    let commits = metric(w, i, "icecore_export_commits_total").await as u64;
    assert!(
        commits > 0 && files <= most * commits,
        "{files} files in {commits} commits"
    );
    assert_eq!(metric(w, i, "icecore_export_skipped_total").await, 0.0);
}

// ---- a cluster's export (features/export-cluster.feature) ----

#[given(
    regex = r#"^every node exports (the gateway's spans as otel_traces, )?class "([\w./*-]+)" to the export table every (\d+) ms$"#
)]
async fn every_node_exports(w: &mut Mesh, spans: String, class: String, ms: u64) {
    let url = format!("file://{}", table(w).display());
    crate::archive::reconfigure(w, |v| {
        v["export"] = serde_json::json!({
            "url": url, "interval_ms": ms, "max_delay_ms": 0, "compact_grace_ms": 0,
        });
        v["streams"][&class] = serde_json::json!({ "export": true });
        if !spans.is_empty() {
            // (the gateway stores the spans encoded, as every event it writes)
            v["export"]["kind"] = "otel_traces".into();
            v["streams"][&class]["extents"] = true.into();
            v["streams"][&class]["retention_ms"] = 3_600_000.into();
        }
    })
    .await;
    crate::archive::start_all(w).await;
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^tenant "(\w+)" appends (\d+) JSON events to stream "([\w/-]+)" through the gateway's HTTP door$"#
)]
async fn appends_over_http(w: &mut Mesh, tenant: String, n: usize, stream: String) {
    for i in 0..n {
        let event = format!(r#"{{"order":{i},"note":"{}"}}"#, "same so far ".repeat(8));
        let path = format!("/v1/streams/{stream}/events");
        let args = [
            "-X",
            "POST",
            "-H",
            "Content-Type: application/json",
            "--data-binary",
            &event,
        ];
        let (status, said) = crate::curl(w, &tenant, &args, &path);
        assert_eq!(status, 200, "{said}");
        w.exported.events.push(event);
    }
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w/-]+)"'s events as the tenant sent them, each once$"#
)]
async fn holds_as_sent(w: &mut Mesh, secs: u64, stream: String) {
    let n = w.exported.events.len();
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let got: Vec<String> = (got.iter())
        .map(|r| String::from_utf8_lossy(&r.payload).into_owned())
        .collect();
    assert_eq!(got, w.exported.events);
}

/// The rows a node's `/metrics` says it exported.
async fn exported_rows(w: &Mesh, i: usize) -> u64 {
    let m = crate::scrape(w, i).await;
    (m.lines())
        .find_map(|l| l.strip_prefix("icecore_export_rows_total "))
        .map_or(0, |n| n.trim().parse().unwrap())
}

#[when(
    regex = r#"^the node that exports stream "([\w./-]+)" is killed once the export table holds a file of it$"#
)]
async fn exporter_killed(w: &mut Mesh, stream: String) {
    within(w, 60, &stream, |r| !r.is_empty()).await;
    let mut exporters = vec![];
    for i in 0..w.n {
        if exported_rows(w, i).await > 0 {
            exporters.push(i);
        }
    }
    assert_eq!(exporters.len(), 1, "one node exports it: {exporters:?}");
    w.kill(exporters[0]);
    w.killed = Some(exporters[0]);
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^the OpenTelemetry Python SDK of service "([\w-]+)" exports (\d+) GenAI spans of conversation "([\w-]+)" as tenant "(\w+)"$"#
)]
async fn sdk_exports(
    w: &mut Mesh,
    service: String,
    n: usize,
    conversation: String,
    tenant: String,
) {
    let url = format!("http://127.0.0.1:{}/v1/traces", w.http_port.unwrap());
    let script = format!(
        "{}/crates/cluster/tests/acceptance/otlp_export.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .arg(script)
        .args([
            url,
            format!("tok-{tenant}"),
            conversation,
            n.to_string(),
            service,
        ])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "the exporter failed: {said}");
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let lines: Vec<&str> = text.lines().collect();
    let (trace, spans) = lines.split_last().unwrap();
    w.exported.spans = spans.iter().map(|s| s.to_string()).collect();
    w.exported.trace = trace.strip_prefix("trace ").unwrap().into();
    assert_eq!(w.exported.spans.len(), n);
}

/// DuckDB's answer to `sql`, as JSON rows (none while the table has no log yet).
fn duckdb(sql: &str) -> Vec<serde_json::Value> {
    let out = Command::new("duckdb")
        .args(["-json", "-c", &format!("INSTALL delta; LOAD delta; {sql}")])
        .output()
        .expect("the duckdb CLI on PATH (scripts/duckdb.sh)");
    serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap_or_default()
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of tenant "(\w+)"'s table finds the exporter's span of no conversation by its trace id, and each of its (\d+) spans once by service "([\w-]+)"$"#
)]
async fn duckdb_finds_spans(w: &mut Mesh, secs: u64, tenant: String, n: usize, service: String) {
    let at = table(w).join(&tenant).join("spans");
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let by_trace = duckdb(&format!(
            "SELECT service_name, trace_id FROM delta_scan('{}') WHERE trace_id = '{}'",
            at.display(),
            w.exported.trace
        ));
        let by_service = duckdb(&format!(
            "SELECT span_id FROM delta_scan('{}') WHERE service_name = '{service}'",
            at.display()
        ));
        let mut spans: Vec<String> = (by_service.iter())
            .map(|r| r["span_id"].as_str().unwrap().to_string())
            .collect();
        spans.sort();
        let mut want = w.exported.spans.clone();
        if by_trace.len() == 1 && spans.len() == n {
            assert_eq!(by_trace[0]["service_name"], service.as_str());
            spans.dedup();
            assert_eq!(spans.len(), n, "a span twice");
            want.sort();
            assert!(
                want.iter().all(|s| spans.contains(s)),
                "{spans:?} lacks one of {want:?}"
            );
            return;
        }
        assert!(
            Instant::now() < deadline,
            "by trace id: {by_trace:?}; by service: {} of {n}",
            spans.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of tenant "(\w+)"'s table reads the exporter's span by its trace id, with its attributes, event, link and messages, and its log record with its reply$"#
)]
async fn duckdb_reads_the_whole_call(w: &mut Mesh, secs: u64, tenant: String) {
    let at = table(w).join(&tenant).join("spans");
    let msgs = table(w).join(&tenant).join("messages");
    let deadline = Instant::now() + Duration::from_secs(secs);
    // (a message by its hash: the first of a list, from the messages table)
    let first = |list: &str| {
        format!(
            "(SELECT json_extract_string(m.content, '$.parts[0].content') FROM delta_scan('{}') m \
             WHERE m.hash = {list}[1])",
            msgs.display()
        )
    };
    let sql = format!(
        "SELECT signal, span_id, service_name, span_attributes['app.user.tier'] AS tier, \
         span_attributes['app.retries'] AS retries, request_model, input_tokens, \
         json_extract_string(events, '$[0].name') AS event, \
         json_extract_string(links, '$[0].traceId') AS link, \
         {} AS input, {} AS output \
         FROM delta_scan('{}') WHERE trace_id = '{}' ORDER BY signal NULLS FIRST",
        first("input_messages"),
        first("output_messages"),
        at.display(),
        w.exported.trace
    );
    loop {
        let rows = duckdb(&sql);
        if rows.len() == 2 {
            let (span, log) = (&rows[0], &rows[1]);
            let e = &w.exported;
            assert_eq!(span["span_id"], e.spans[0].as_str(), "{rows:?}");
            assert_eq!(span["service_name"], "checkout", "{rows:?}");
            assert_eq!(
                (&span["tier"], &span["retries"]),
                (&"gold".into(), &"2".into()),
                "{rows:?}"
            );
            assert_eq!(
                (&span["request_model"], &span["input_tokens"]),
                (&"gpt-5".into(), &3.into()),
                "{rows:?}"
            );
            assert_eq!(
                (&span["event"], &span["link"]),
                (&"app.cache.miss".into(), &e.link.as_str().into()),
                "{rows:?}"
            );
            assert_eq!(span["input"], "hello", "{rows:?}");
            assert_eq!(
                (&log["signal"], &log["span_id"], &log["output"]),
                (&"log".into(), &e.spans[0].as_str().into(), &"reply".into()),
                "{rows:?}"
            );
            return;
        }
        assert!(Instant::now() < deadline, "by trace id: {rows:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^the OpenTelemetry Python SDK of service "([\w-]+)" exports conversation "([\w-]+)" of (\d+) model calls, each sending the conversation so far, as tenant "(\w+)"$"#
)]
async fn sdk_exports_conversation(
    w: &mut Mesh,
    service: String,
    conversation: String,
    n: usize,
    tenant: String,
) {
    let url = format!("http://127.0.0.1:{}/v1/traces", w.http_port.unwrap());
    let script = format!(
        "{}/crates/cluster/tests/acceptance/otlp_conversation.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .arg(script)
        .args([
            url,
            format!("tok-{tenant}"),
            conversation,
            n.to_string(),
            service,
        ])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the exporter failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    w.exported.spans = text.lines().map(|s| s.to_string()).collect();
    assert_eq!(w.exported.spans.len(), n);
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^within (\d+) seconds DuckDB rebuilds each of conversation "([\w-]+)"'s (\d+) calls from tenant "(\w+)"'s spans and messages tables, and the messages table holds each of its (\d+) messages once$"#
)]
async fn duckdb_rebuilds(
    w: &mut Mesh,
    secs: u64,
    conversation: String,
    n: usize,
    tenant: String,
    distinct: usize,
) {
    let (spans, msgs) = (
        table(w).join(&tenant).join("spans"),
        table(w).join(&tenant).join("messages"),
    );
    // (a call's input rebuilt: its hashes in order, each joined to its message in the
    // partition its span is in, the conversation's topic and day)
    let rebuilt = format!(
        "WITH s AS (SELECT span_id, topic, dt, unnest(input_messages) AS hash, \
         generate_subscripts(input_messages, 1) AS i FROM delta_scan('{}') \
         WHERE conversation_id = '{conversation}') \
         SELECT s.span_id, to_json(list(m.role ORDER BY s.i)) AS roles, \
         to_json(list(json_extract_string(m.content, '$.parts[0].content') ORDER BY s.i)) AS texts \
         FROM s JOIN delta_scan('{}') m USING (topic, dt, hash) GROUP BY s.span_id",
        spans.display(),
        msgs.display()
    );
    let stored = format!(
        "SELECT count(*) AS n, count(DISTINCT hash) AS d FROM delta_scan('{}') \
         WHERE conversation_id = '{conversation}'",
        msgs.display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let calls = duckdb(&rebuilt);
        let counts = duckdb(&stored);
        let full = calls.len() == n && counts.first().is_some_and(|c| c["d"] == distinct);
        if full {
            assert_eq!(
                counts[0]["n"], distinct,
                "a message stored twice: {counts:?}"
            );
            // (call k sends the system prompt, then k turns and k - 1 replies, in order)
            for (k, id) in w.exported.spans.iter().enumerate() {
                let c = calls.iter().find(|c| c["span_id"] == id.as_str()).unwrap();
                let roles: Vec<&str> = c["roles"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap())
                    .collect();
                let texts: Vec<&str> = c["texts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r.as_str().unwrap())
                    .collect();
                assert_eq!(roles.len(), 2 * k + 2, "call {k}: {roles:?}");
                assert_eq!(roles[0], "system");
                for j in 0..=k {
                    assert_eq!(
                        (roles[2 * j + 1], texts[2 * j + 1]),
                        (
                            "user",
                            format!("step {j}: run the tests and fix what fails").as_str()
                        )
                    );
                    if j < k {
                        assert_eq!(
                            (roles[2 * j + 2], texts[2 * j + 2]),
                            (
                                "assistant",
                                format!("step {j}: the tests ran; {j} failures fixed").as_str()
                            )
                        );
                    }
                }
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "calls rebuilt: {}; messages: {counts:?}",
            calls.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(feature = "agents")]
#[when(
    regex = r#"^the OpenTelemetry Python SDK exports the agent runs the design notes queries, as tenant "(\w+)"$"#
)]
async fn sdk_exports_agent_runs(w: &mut Mesh, tenant: String) {
    let url = format!("http://127.0.0.1:{}", w.http_port.unwrap());
    let script = format!(
        "{}/crates/cluster/tests/acceptance/otlp_agent_runs.py",
        crate::otlp::REPO
    );
    let out = Command::new("python3")
        .args([script, url, format!("tok-{tenant}")])
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the exporter failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[cfg(feature = "agents")]
#[then(
    regex = r#"^within (\d+) seconds the design notes's DuckDB, Polars, pyarrow and DataFusion examples, run as printed against tenant "(\w+)"'s tables, give the answers those runs make$"#
)]
async fn query_docs_answer(w: &mut Mesh, secs: u64, tenant: String) {
    assert_eq!(tenant, "acme", "the page's tenant");
    let repo = crate::otlp::REPO;
    let out = Command::new("python3")
        .arg(format!(
            "{repo}/crates/cluster/tests/acceptance/query_docs.py"
        ))
        .arg(format!("{repo}/the design notes"))
        .arg(table(w))
        .arg(secs.to_string())
        .output()
        .unwrap_or_else(|e| panic!("python3 does not run (is it installed?): {e}"));
    assert!(
        out.status.success(),
        "the page's examples: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
