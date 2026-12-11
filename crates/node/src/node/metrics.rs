//! `/metrics`: the Prometheus exposition and its HTTP port.

use super::*;

impl LocalNode {
    /// Prometheus text exposition of `status()`.
    pub fn metrics(&self) -> String {
        let s = self.counters();
        let w = &self.wal.stats;
        let h = self.store.hot_stats();
        let rows: [(&str, &str, u64); 20] = [
            ("icecore_batches", "gauge", s.batches),
            ("icecore_events", "gauge", s.events),
            ("icecore_bytes", "gauge", s.bytes),
            ("icecore_wal_bytes", "gauge", s.wal_bytes),
            ("icecore_fsyncs_total", "counter", s.fsyncs),
            ("icecore_segments", "gauge", s.segments),
            (
                "icecore_spares_zeroed_total",
                "counter",
                w.spares_zeroed.load(Ordering::Relaxed),
            ),
            (
                "icecore_recovery_scanned_bytes",
                "gauge",
                s.recovery_scanned_bytes,
            ),
            ("icecore_dedup_window_seconds", "gauge", s.dedup_window_s),
            (
                "icecore_dedup_rebuild_unread_total",
                "counter",
                self.dedup_rebuild_unread,
            ),
            ("icecore_fatal", "gauge", self.is_fatal() as u64),
            (
                "icecore_log_bytes",
                "gauge",
                w.log_bytes.load(Ordering::Relaxed),
            ),
            (
                "icecore_retention_copied_bytes_total",
                "counter",
                self.copied_bytes.load(Ordering::Relaxed),
            ),
            (
                "icecore_retention_copied_batches_total",
                "counter",
                self.copied_batches.load(Ordering::Relaxed),
            ),
            ("icecore_streams_hot", "gauge", h.hot),
            ("icecore_streams_dormant", "gauge", h.dormant),
            // 1: over the streams' budget with no room to make; streams not in RAM wait
            (
                "icecore_streams_crowded",
                "gauge",
                self.crowded.load(Ordering::Relaxed) as _,
            ),
            ("icecore_stream_loads_total", "counter", h.loads),
            ("icecore_stream_evictions_total", "counter", h.evictions),
            // the time of the loads, in µs (a rate of it over the loads' is their mean)
            (
                "icecore_stream_load_microseconds_total",
                "counter",
                h.load_ns / 1000,
            ),
        ];
        let mut out = String::new();
        for (name, kind, v) in rows {
            out.push_str(&format!("# TYPE {name} {kind}\n{name} {v}\n"));
        }
        // what the index holds in RAM, by kind (docs/MEMORY.md, finding 16)
        let x = self.store.index_stats();
        out.push_str("# TYPE icecore_index_entries gauge\n");
        for (kind, n) in [
            ("writer_log", x.logs),
            ("log_segment", x.log_segments),
            ("stream_segment", x.stream_segments),
            ("batch", x.batches),
            ("pending", x.pending),
            ("dead", x.dead),
        ] {
            out.push_str(&format!("icecore_index_entries{{kind=\"{kind}\"}} {n}\n"));
        }
        self.render_ops(&mut out);
        out.push_str("# TYPE icecore_retention_forced_total counter\n");
        for (stream, n) in self.forced.lock().iter() {
            let stream = label(stream);
            out.push_str(&format!(
                "icecore_retention_forced_total{{stream=\"{stream}\"}} {n}\n"
            ));
        }
        out.push_str("# TYPE icecore_retention_vacate_errors_total counter\n");
        out.push_str(&format!(
            "icecore_retention_vacate_errors_total {}\n",
            self.vacate_errors.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE icecore_retention_trimmed_batches_total counter\n");
        for (key, n) in self.trimmed.lock().iter() {
            let key = label(key);
            out.push_str(&format!(
                "icecore_retention_trimmed_batches_total{{stream=\"{key}\"}} {n}\n"
            ));
        }
        // the write gate: whether it is closed now, what it refused, for what, and what it does
        // not know (a volume of no size, no memory figure: that half open)
        let closed = self.gate.closed();
        for (name, kind) in [
            ("icecore_write_gate_closed", "gauge"),
            ("icecore_write_gate_refused_total", "counter"),
            ("icecore_write_gate_unknown", "gauge"),
        ] {
            out.push_str(&format!("# TYPE {name} {kind}\n"));
            for (i, r) in crate::gate::RESOURCES.iter().enumerate() {
                let v = match name {
                    "icecore_write_gate_closed" => (closed == Some(i)) as u64,
                    "icecore_write_gate_unknown" => self.gate.unknown(i) as u64,
                    _ => self.gate.refused[i].load(Ordering::Relaxed),
                };
                out.push_str(&format!("{name}{{resource=\"{r}\"}} {v}\n"));
            }
        }
        let deletes = self.deletes.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_stream_deletes_total counter\nicecore_stream_deletes_total {deletes}\n"
        ));
        if let Some(x) = self.ext() {
            x.metrics(&mut out);
        }
        if let Some(u) = self.uploads() {
            u.metrics(&mut out);
        }
        #[cfg(feature = "export")]
        if let Some(x) = &self.exporter {
            x.metrics(&mut out);
        }
        // the deletion bound: how long ago the oldest delete was made that each copy this
        // node keeps still holds bytes of (its disk), or has yet to be removed from (the
        // archive's destinations, the object store); 0: none
        let now = crate::store::now_ms();
        let archive = (self.ext().and_then(|x| x.oldest_deleted()))
            .or_else(|| self.uploads().and_then(|u| u.oldest_deleted()));
        out.push_str("# TYPE icecore_deleted_oldest_seconds gauge\n");
        for (copy, at) in [("disk", self.store.oldest_doomed()), ("archive", archive)] {
            let age = at.map_or(0.0, |t| now.saturating_sub(t).max(1) as f64 / 1000.0);
            out.push_str(&format!(
                "icecore_deleted_oldest_seconds{{copy=\"{copy}\"}} {age}\n"
            ));
        }
        let within = self.cfg.delete_within_ms as f64 / 1000.0;
        out.push_str(&format!(
            "# TYPE icecore_delete_within_seconds gauge\nicecore_delete_within_seconds {within}\n"
        ));
        let waits = self.rewrite_waits.load(Ordering::Relaxed);
        out.push_str(&format!(
            "# TYPE icecore_deleted_rewrite_waiting_bytes gauge\n\
             icecore_deleted_rewrite_waiting_bytes {waits}\n"
        ));
        // per client token, under its prefixes (never the token: a secret); tokens with the
        // same prefixes count together
        let mut by_token: BTreeMap<String, [u64; 7]> = BTreeMap::new();
        for (i, t) in self.traffic.iter().enumerate() {
            let name = match i.checked_sub(1) {
                Some(i) => self.cfg.tokens[i].prefixes.join(","),
                None => "*".into(),
            };
            let all = [
                &t.appends,
                &t.append_bytes,
                &t.requests,
                &t.sent_bytes,
                &t.refused,
                &t.over_rate,
                &t.rate_wait_us,
            ];
            let sum = by_token.entry(name).or_default();
            for (s, v) in sum.iter_mut().zip(all) {
                *s += v.load(Ordering::Relaxed);
            }
        }
        let names = [
            "appends",
            "append_bytes",
            "requests",
            "sent_bytes",
            "refused",
            "over_rate",
            "rate_wait_microseconds",
        ];
        for (i, what) in names.iter().enumerate() {
            out.push_str(&format!("# TYPE icecore_token_{what}_total counter\n"));
            for (name, v) in &by_token {
                let (name, v) = (label(name), v[i]);
                out.push_str(&format!(
                    "icecore_token_{what}_total{{token=\"{name}\"}} {v}\n"
                ));
            }
        }
        // readers: events not yet covered by a group's committed position, and how long ago it
        // committed (what kafka-exporter gives a Kafka deployment's alerts). Per group and stream
        // for a stream the config names or no class covers; a class's streams are counted
        // under the class, however many there are, and only those in RAM count towards its
        // lag (a scrape loads no stream).
        // Limitation: a scrape still visits every position; counts kept as positions are
        // committed and expire if that shows.
        let positions: Vec<(Vec<u8>, u64, Bytes)> =
            self.compact.lock().get(POSITIONS).map_or(vec![], |m| {
                m.iter()
                    .map(|(k, (_, lsn, p))| (k.clone(), *lsn, p.clone()))
                    .collect()
            });
        out.push_str(
            "# TYPE icecore_group_lag_events gauge\n# TYPE icecore_group_commit_age_seconds gauge\n",
        );
        let now = crate::store::now_ms();
        let in_ram: HashSet<String> = match self.classes {
            true => self.store.streams_in_ram().into_iter().collect(),
            false => HashSet::new(),
        };
        let mut classes: BTreeMap<String, (u64, u64)> = (self.cfg.streams.keys())
            .filter(|k| k.ends_with('*'))
            .map(|k| (k.clone(), (0, 0)))
            .collect();
        for (key, lsn, payload) in positions {
            let Some((group, stream)) = std::str::from_utf8(&key)
                .ok()
                .and_then(|k| k.split_once('\0'))
            else {
                continue;
            };
            // (a tenant's class too: one series a class, as the design notes says)
            let class = (self.classed(stream))
                .filter(|(k, _)| k.is_class())
                .and_then(|(k, _)| k.label(stream))
                .map(|k| classes.entry(k).or_default());
            let class = match class {
                Some(c) if !in_ram.contains(stream) => {
                    c.0 += 1;
                    continue;
                }
                c => c,
            };
            let Ok((_, entries)) = crate::node::decode_position(&payload) else {
                continue;
            };
            let at: HashMap<(String, u64), u64> =
                entries.into_iter().map(|(w, e, s)| ((w, e), s)).collect();
            let lag: u64 = self
                .store
                .frontiers(Some(stream))
                .iter()
                .map(|f| {
                    f.high.saturating_sub(
                        at.get(&(f.log.writer.clone(), f.log.epoch))
                            .copied()
                            .unwrap_or(0),
                    )
                })
                .sum();
            if let Some(c) = class {
                (c.0, c.1) = (c.0 + 1, c.1 + lag);
                continue;
            }
            let labels = format!("group=\"{}\",stream=\"{}\"", label(group), label(stream));
            out.push_str(&format!("icecore_group_lag_events{{{labels}}} {lag}\n"));
            let at = self.wal.reader.entries(lsn, 1).unwrap_or_else(|e| {
                tracing::error!("reading the log's index at lsn {lsn}: {e}");
                vec![]
            });
            if let Some(e) = at.first().filter(|e| e.lsn == lsn) {
                let age = now.saturating_sub(e.meta.time_ms) / 1000;
                out.push_str(&format!(
                    "icecore_group_commit_age_seconds{{{labels}}} {age}\n"
                ));
            }
        }
        out.push_str("# TYPE icecore_class_positions gauge\n# TYPE icecore_class_lag_events gauge\n");
        for (class, (n, lag)) in classes {
            let class = label(&class);
            out.push_str(&format!(
                "icecore_class_positions{{stream=\"{class}\"}} {n}\n\
                 icecore_class_lag_events{{stream=\"{class}\"}} {lag}\n"
            ));
        }
        out
    }

    /// What operating a node needs beside the store's totals (the design notes): latencies,
    /// ingest per stream, copies, the volume, memory, requests and identity.
    fn render_ops(&self, out: &mut String) {
        use std::fmt::Write;
        let w = &self.wal.stats;
        out.push_str("# TYPE icecore_append_seconds histogram\n");
        for (h, o) in self.append_seconds.iter().zip(OUTCOMES) {
            h.render(
                out,
                "icecore_append_seconds",
                &format!("outcome=\"{o}\""),
                1e9,
            );
        }
        out.push_str("# TYPE icecore_fsync_seconds histogram\n");
        w.commits
            .seconds
            .render(out, "icecore_fsync_seconds", "", 1e9);
        out.push_str("# TYPE icecore_fsync_batch_bytes histogram\n");
        w.commits
            .bytes
            .render(out, "icecore_fsync_batch_bytes", "", 1.0);
        let waits = [(&w.waits, ""), (&w.waits_out, "_out")];
        for (n, which) in waits {
            let name = format!("icecore_commit_delay_waits{which}_total");
            let n = n.load(Ordering::Relaxed);
            let _ = writeln!(out, "# TYPE {name} counter\n{name} {n}");
        }
        out.push_str("# TYPE icecore_retention_seconds histogram\n");
        self.retention_seconds
            .render(out, "icecore_retention_seconds", "", 1e9);
        // per stream, under its config key
        type Field = fn(&StreamCounts) -> u64;
        let fields: [(&str, Field); 6] = [
            ("appended_events", |c| c.appended_events),
            ("appended_bytes", |c| c.appended_bytes),
            ("replicated_events", |c| c.replicated_events),
            ("replicated_bytes", |c| c.replicated_bytes),
            ("dedup_dropped", |c| c.dedup_dropped),
            ("read_bytes", |c| c.read_bytes),
        ];
        {
            let g = self.per_stream.lock();
            let mut keys: Vec<&String> = g.keys().collect();
            keys.sort_unstable();
            for (what, f) in fields {
                let _ = writeln!(out, "# TYPE icecore_{what}_total counter");
                for k in &keys {
                    let (k, v) = (label(k), f(&g[*k]));
                    let _ = writeln!(out, "icecore_{what}_total{{stream=\"{k}\"}} {v}");
                }
            }
        }
        // copies and peers
        if let Some(x) = self.ext() {
            x.peer_metrics(out);
        }
        // the volume
        let dir = &self.cfg.data_dir;
        let _ = writeln!(
            out,
            "# TYPE icecore_data_dir_bytes gauge\nicecore_data_dir_bytes {}",
            du(dir)
        );
        if let Some((free, capacity)) = volume(dir) {
            let _ = writeln!(
                out,
                "# TYPE icecore_data_dir_free_bytes gauge\nicecore_data_dir_free_bytes {free}\n\
                 # TYPE icecore_data_dir_capacity_bytes gauge\nicecore_data_dir_capacity_bytes {capacity}"
            );
        }
        if let Some(limit) = self.cfg.retention_bytes {
            let _ = writeln!(
                out,
                "# TYPE icecore_retention_bytes_limit gauge\nicecore_retention_bytes_limit {limit}"
            );
        }
        // writer logs held at a gap for at least `gap_held_ms`
        let held = {
            let (now, gapped) = (crate::store::now_ms(), self.store.gapped());
            let mut gaps = self.gaps.lock();
            let gapped: HashSet<LogId> = gapped.into_iter().collect();
            gaps.retain(|l, _| gapped.contains(l));
            for l in gapped {
                gaps.entry(l).or_insert(now);
            }
            let long = |&&since: &&u64| now.saturating_sub(since) >= self.cfg.gap_held_ms;
            gaps.values().filter(long).count()
        };
        let _ = writeln!(
            out,
            "# TYPE icecore_logs_held_at_gap gauge\nicecore_logs_held_at_gap {held}"
        );
        // memory
        let ((indexed, pending), memory, (window, second)) = (self.dedup.lock().as_ref())
            .map_or(((0, 0), 0, (0, 0)), |d| {
                (d.entries(), d.memory_bytes(), d.capped)
            });
        let _ = writeln!(
            out,
            "# TYPE icecore_dedup_entries gauge\n\
             icecore_dedup_entries{{state=\"indexed\"}} {indexed}\n\
             icecore_dedup_entries{{state=\"pending\"}} {pending}\n\
             # TYPE icecore_dedup_memory_bytes gauge\nicecore_dedup_memory_bytes {memory}\n\
             # TYPE icecore_dedup_capped_ids_total counter\n\
             icecore_dedup_capped_ids_total{{dropped=\"window\"}} {window}\n\
             icecore_dedup_capped_ids_total{{dropped=\"second\"}} {second}"
        );
        if let Some((cpu, rss, fds)) = process() {
            let _ = writeln!(
                out,
                "# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total {cpu}\n\
                 # TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {rss}\n\
                 # TYPE process_open_fds gauge\nprocess_open_fds {fds}"
            );
        }
        // clients
        let [clients, peers] = self
            .connections
            .each_ref()
            .map(|c| c.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# TYPE icecore_connections gauge\n\
             icecore_connections{{role=\"client\"}} {clients}\n\
             icecore_connections{{role=\"peer\"}} {peers}"
        );
        let frames = self.replicate_frames.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE icecore_replicate_frames_total counter\nicecore_replicate_frames_total {frames}"
        );
        let frames = self.append_frames.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# TYPE icecore_append_frames_total counter\nicecore_append_frames_total {frames}"
        );
        out.push_str("# TYPE icecore_requests_total counter\n");
        for (kind, by) in KINDS.iter().zip(&self.requests) {
            for (outcome, n) in RESULTS.iter().zip(by) {
                let n = n.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "icecore_requests_total{{kind=\"{kind}\",outcome=\"{outcome}\"}} {n}"
                );
            }
        }
        // identity
        let commit = option_env!("ICECORE_COMMIT").unwrap_or("unknown");
        let _ = writeln!(
            out,
            "# TYPE icecore_build_info gauge\nicecore_build_info{{version=\"{}\",commit=\"{}\"}} 1\n\
             # TYPE icecore_node_info gauge\nicecore_node_info{{node=\"{}\",domain=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION"),
            label(commit),
            self.cfg.id,
            label(&self.cfg.domain),
        );
    }

    pub(super) async fn serve_http(self: Arc<Self>, mut s: tokio::net::TcpStream) -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buf = vec![0u8; 8192];
        let mut n = 0;
        while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            anyhow::ensure!(n < buf.len(), "request too large");
            let k = s.read(&mut buf[n..]).await?;
            anyhow::ensure!(k > 0, "closed");
            n += k;
        }
        let path = std::str::from_utf8(&buf[..n])?
            .split(' ')
            .nth(1)
            .unwrap_or("");
        let unready = self.ext().and_then(|x| x.unready());
        let (code, body) = match path {
            "/metrics" => {
                // (the walk holds its place to its end: a scrape cut short at
                // `METRICS_WAIT` leaves it running on its blocking thread)
                let place = self.admin.clone().acquire_owned().await?;
                let node = self.clone();
                let walk = move || {
                    let _place = place;
                    node.metrics()
                };
                ("200 OK", blocking(walk).await?)
            }
            // (`/live`: what a node answers while it recovers too, where `/health` does not)
            "/health" | "/live" if self.is_fatal() => (UNAVAILABLE, "storage fenced\n".into()),
            "/health" if let Some(why) = unready => (UNAVAILABLE, format!("{why}\n")),
            "/health" | "/live" => ("200 OK", "ok\n".into()),
            _ => ("404 Not Found", String::new()),
        };
        s.write_all(http_answer(code, &body).as_bytes()).await?;
        Ok(())
    }
}

impl LocalNode {
    /// Counts towards a stream's series, under its config key (its name, or its class): a
    /// class is one series however many streams it has, and so are the streams no config
    /// covers (`*`, as a class of every stream would be). The node's own keep their names.
    pub fn count(&self, stream: &str, f: impl FnOnce(&mut StreamCounts)) {
        let key = match self.cfg.stream(stream) {
            Some((k, _)) => k,
            None if stream.starts_with("__") => stream,
            None => "*",
        };
        let mut g = self.per_stream.lock();
        match g.get_mut(key) {
            Some(c) => f(c),
            None => f(g.entry(key.to_string()).or_default()),
        }
    }
}
