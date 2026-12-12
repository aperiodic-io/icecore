//! What the doors ask of tenancy (the design notes, step T). The Community gateway's is
//! `Operator`: the operator's tokens, each with its prefixes, and nothing else. The Enterprise
//! gateway's (`icecore_tenancy::Tenants`) adds a tenant's rate and quotas, the usage ledger and
//! the control plane's keys (`pk_<tenant>_<key>_<secret>`).

use crate::Config;
use icecore_node::node::TokenConfig;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// A future of the doors' tenancy: `Sync` too, as a tail's body holds it (hyper's `BoxBody`).
pub type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + Sync + 'a>>;

/// What a tenant used, as its ledger counts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Use {
    Requests,
    /// Events acknowledged as stored, and their bytes as a reader gets them back.
    AppendedEvents,
    AppendedBytes,
    /// What the appends carried: an HTTP request's body, a frame's batch.
    AppendedWireBytes,
    /// The logical bytes of the events sent to readers and feeds.
    ReadBytes,
}

/// Why an append is not admitted: the tenant is at a quota (it stores no more, and reads and
/// deletes as before), or over its rate past the longest wait.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    Quota(String),
    Rate,
}

/// One tenant's tenancy, which both doors' tenants hold.
pub trait Held: Send + Sync {
    /// Admits `bytes` more to `stream`: within the tenant's quotas, and its rate (it waits its
    /// turn first).
    fn admit<'a>(&'a self, stream: &'a str, bytes: u64) -> Fut<'a, Result<(), Refused>>;
    /// Counts `bytes` against the tenant's rate alone (a seek: it waits its turn first).
    fn rate(&self, bytes: u64) -> Fut<'_, Result<(), Refused>>;
    /// Adds `n` to what the tenant used.
    fn meter(&self, what: Use, n: u64);
    /// Whether it counts what a request carries (`Use::AppendedEvents` and the bytes): a door
    /// works that out (parses the batches) only for a tenancy that does.
    fn meters(&self) -> bool;
}

/// A tenant a key names: its scope as a token, and its tenancy.
pub type Grant = (TokenConfig, Arc<dyn Held>);

/// The gateway's tenancy: one for both doors (`frames::Shared`).
pub trait Admit: Send + Sync {
    /// Whether this gateway serves `cfg`: Err names what it does not.
    fn check(&self, cfg: &Config) -> anyhow::Result<()>;
    /// The tenancy of the tenant under `prefix` (a config's token, or a share link's), held to
    /// `rate` (bytes a second, counted under its key) if given.
    fn held(&self, prefix: &str, rate: Option<(String, u64)>) -> Arc<dyn Held>;
    /// The tenant a key names. Ok(None): not a key, or one no node takes. Err: no node could say.
    fn key<'a>(&'a self, token: &'a str) -> Fut<'a, anyhow::Result<Option<Grant>>>;
    /// As `key`, the key named by its tenant, its id and the digest of its secret, as a share
    /// link holds it.
    fn key_of<'a>(
        &'a self,
        tenant: &'a str,
        key: &'a str,
        digest: [u8; 32],
    ) -> Fut<'a, anyhow::Result<Option<Grant>>>;
    /// What the tenant under `prefix` used in `[from_ms, to_ms)` (`GET /v1/usage`). None: this
    /// gateway keeps no ledger.
    fn usage<'a>(
        &'a self,
        prefix: &'a str,
        from_ms: u64,
        to_ms: u64,
    ) -> Fut<'a, Option<anyhow::Result<serde_json::Value>>>;
    /// Starts what runs beside the doors, if anything (the ledger's writer).
    fn spawn(&self, cfg: &Config);
}

/// The Community gateway's tenancy: the operator's tokens, with no rate, quota, ledger or key.
pub struct Operator;

/// The tenancy of a token of the operator's: nothing to admit or count.
struct Free;

impl Held for Free {
    fn admit<'a>(&'a self, _: &'a str, _: u64) -> Fut<'a, Result<(), Refused>> {
        Box::pin(async { Ok(()) })
    }

    fn rate(&self, _: u64) -> Fut<'_, Result<(), Refused>> {
        Box::pin(async { Ok(()) })
    }

    fn meter(&self, _: Use, _: u64) {}

    fn meters(&self) -> bool {
        false
    }
}

impl Admit for Operator {
    fn check(&self, cfg: &Config) -> anyhow::Result<()> {
        let enterprise = "the Enterprise gateway's (icecore-gateway)";
        for t in &cfg.tokens {
            anyhow::ensure!(
                t.append_bytes_per_s.is_none(),
                "a token's append_bytes_per_s is a tenant's rate: {enterprise}"
            );
        }
        let usage = (cfg.usage_interval_ms, cfg.stored_interval_ms);
        anyhow::ensure!(
            usage == (crate::usage_interval_ms(), crate::stored_interval_ms()),
            "usage_interval_ms and stored_interval_ms are the usage ledger's: {enterprise}"
        );
        Ok(())
    }

    fn held(&self, _: &str, _: Option<(String, u64)>) -> Arc<dyn Held> {
        Arc::new(Free)
    }

    fn key<'a>(&'a self, _: &'a str) -> Fut<'a, anyhow::Result<Option<Grant>>> {
        Box::pin(async { Ok(None) })
    }

    fn key_of<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: [u8; 32],
    ) -> Fut<'a, anyhow::Result<Option<Grant>>> {
        Box::pin(async { Ok(None) })
    }

    fn usage<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        _: u64,
    ) -> Fut<'a, Option<anyhow::Result<serde_json::Value>>> {
        Box::pin(async { None })
    }

    fn spawn(&self, _: &Config) {}
}

/// A tenancy for the doors' tests: what each tenant used, a rate counted here (`Limiter`, as
/// the Enterprise gateway counts one while no node answers), and quotas a test sets.
#[cfg(any(test, feature = "testkit"))]
pub mod testing {
    use super::*;
    use icecore_node::node::Limiter;
    use std::collections::{BTreeSet, HashMap};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// What a tenant used, by `Use`.
    type Used = [AtomicU64; 5];

    /// A tenancy `quota` made, with what it used.
    type Own = (Arc<dyn Held>, Arc<Used>);

    fn at(what: Use) -> usize {
        what as usize
    }

    /// The doors' tests' tenancy (`Admit`).
    #[derive(Default)]
    pub struct Counted {
        used: parking_lot::Mutex<HashMap<String, Arc<Used>>>,
        /// The key of each rate `held` made, with the tenancy it made.
        rates: parking_lot::Mutex<Vec<(String, Arc<dyn Held>)>>,
        /// The tenancies `quota` made, each with what it used.
        own: parking_lot::Mutex<Vec<Own>>,
        /// No node can say what a key opens (as with no node up); else no key is taken but
        /// those `grant` gave.
        unsaid: bool,
        /// The keys `grant` gave: each one's tenant's prefix, and its room.
        keys: parking_lot::Mutex<HashMap<String, (String, Room)>>,
        /// The prefixes whose key's tenancy counts no bytes (`Held::meters`).
        unmetered: parking_lot::Mutex<BTreeSet<String>>,
    }

    impl Counted {
        pub fn new() -> Arc<Counted> {
            Arc::default()
        }

        /// A tenancy no node can say anything of a key to.
        pub fn unsaid() -> Arc<Counted> {
            Arc::new(Counted {
                unsaid: true,
                ..Default::default()
            })
        }

        /// Takes `key` (`pk_<tenant>_<id>_<secret>`) as the tenant of `prefix`'s, held to `room`.
        pub fn grant(&self, key: &str, prefix: &str, room: Room) {
            self.keys.lock().insert(key.into(), (prefix.into(), room));
        }

        /// The tenancy of `prefix`'s key counts no bytes (as a Community gateway's, `Free`).
        pub fn unmetered(&self, prefix: &str) {
            self.unmetered.lock().insert(prefix.into());
        }

        /// What is said of the key the first of the given ones `grant` gave names.
        fn said(&self, named: impl Fn(&str) -> bool) -> anyhow::Result<Option<Grant>> {
            if self.unsaid {
                anyhow::bail!("no node could say whether the key is good");
            }
            let keys = self.keys.lock();
            let Some((prefix, room)) = keys.iter().find(|(k, _)| named(k)).map(|e| e.1.clone())
            else {
                return Ok(None);
            };
            let cfg = TokenConfig {
                token: String::new(),
                prefixes: vec![prefix.clone()],
                read: true,
                write: true,
                append_bytes_per_s: None,
            };
            let held: Arc<dyn Held> = Arc::new(Tenant {
                used: self.of(&prefix),
                rate: None,
                quota: room,
                streams: Default::default(),
                meters: !self.unmetered.lock().contains(&prefix),
            });
            Ok(Some((cfg, held)))
        }

        /// What the tenant under `prefix` used of `what`.
        pub fn used(&self, prefix: &str, what: Use) -> u64 {
            self.of(prefix)[at(what)].load(Ordering::Relaxed)
        }

        /// The key of the rate `held` made `t` with, if it made it with one.
        pub fn rate_of(&self, t: &Arc<dyn Held>) -> Option<String> {
            let rates = self.rates.lock();
            rates
                .iter()
                .find(|(_, h)| Arc::ptr_eq(h, t))
                .map(|(k, _)| k.clone())
        }

        fn of(&self, prefix: &str) -> Arc<Used> {
            self.used.lock().entry(prefix.into()).or_default().clone()
        }

        /// A tenancy held to `quota`, which counts what it uses apart (`used_by`).
        pub fn quota(&self, quota: Room) -> Arc<dyn Held> {
            let used = Arc::<Used>::default();
            let held: Arc<dyn Held> = Arc::new(Tenant {
                used: used.clone(),
                rate: None,
                quota,
                streams: Default::default(),
                meters: true,
            });
            self.own.lock().push((held.clone(), used));
            held
        }

        /// What the tenancy `quota` made as `t` used of `what`.
        pub fn used_by(&self, t: &Arc<dyn Held>, what: Use) -> u64 {
            let own = self.own.lock();
            let (_, used) = own
                .iter()
                .find(|(h, _)| Arc::ptr_eq(h, t))
                .expect("quota's");
            used[at(what)].load(Ordering::Relaxed)
        }
    }

    /// What a test tenant has room to store: nothing more (`Full`), or this many streams.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub enum Room {
        #[default]
        None,
        Full,
        Streams(usize),
    }

    struct Tenant {
        used: Arc<Used>,
        rate: Option<(Limiter, u64, std::time::Instant)>,
        quota: Room,
        streams: parking_lot::Mutex<BTreeSet<String>>,
        meters: bool,
    }

    impl Held for Tenant {
        fn admit<'a>(&'a self, stream: &'a str, bytes: u64) -> Fut<'a, Result<(), Refused>> {
            let fits = {
                let mut streams = self.streams.lock();
                let fits = match self.quota {
                    Room::None => true,
                    Room::Full => false,
                    Room::Streams(n) => streams.contains(stream) || streams.len() < n,
                };
                if fits {
                    streams.insert(stream.into());
                }
                fits
            };
            Box::pin(async move {
                if !fits {
                    return Err(Refused::Quota(format!("at its quota: {stream}")));
                }
                self.rate(bytes).await
            })
        }

        fn rate(&self, bytes: u64) -> Fut<'_, Result<(), Refused>> {
            Box::pin(async move {
                if let Some((l, rate, start)) = &self.rate {
                    let now = crate::clock::elapsed(*start).as_nanos() as u64;
                    let wait = l.admit_at(bytes, now, *rate).ok_or(Refused::Rate)?;
                    tokio::time::sleep(std::time::Duration::from_nanos(wait)).await;
                }
                Ok(())
            })
        }

        fn meter(&self, what: Use, n: u64) {
            self.used[at(what)].fetch_add(n, Ordering::Relaxed);
        }

        fn meters(&self) -> bool {
            self.meters
        }
    }

    impl Admit for Counted {
        fn check(&self, _: &Config) -> anyhow::Result<()> {
            Ok(())
        }

        fn held(&self, prefix: &str, rate: Option<(String, u64)>) -> Arc<dyn Held> {
            let key = rate.as_ref().map(|(k, _)| k.clone());
            let rate = rate.map(|(_, r)| (Limiter::new(r), r, crate::clock::now()));
            let held: Arc<dyn Held> = Arc::new(Tenant {
                used: self.of(prefix),
                rate,
                quota: Room::None,
                streams: Default::default(),
                meters: true,
            });
            if let Some(k) = key {
                self.rates.lock().push((k, held.clone()));
            }
            held
        }

        fn key<'a>(&'a self, token: &'a str) -> Fut<'a, anyhow::Result<Option<Grant>>> {
            Box::pin(async move { self.said(|k| k == token) })
        }

        fn key_of<'a>(
            &'a self,
            tenant: &'a str,
            key: &'a str,
            _: [u8; 32],
        ) -> Fut<'a, anyhow::Result<Option<Grant>>> {
            let named = format!("pk_{tenant}_{key}_");
            Box::pin(async move { self.said(|k| k.starts_with(&named)) })
        }

        fn usage<'a>(
            &'a self,
            _: &'a str,
            _: u64,
            _: u64,
        ) -> Fut<'a, Option<anyhow::Result<serde_json::Value>>> {
            Box::pin(async { None })
        }

        fn spawn(&self, _: &Config) {}
    }
}

#[cfg(test)]
mod props {
    use super::*;

    fn config(tokens: serde_json::Value, more: serde_json::Value) -> Config {
        let mut c = serde_json::json!({"nodes": ["tcp://127.0.0.1:1"], "node_token": "tok",
            "tokens": tokens});
        for (k, v) in more.as_object().unwrap() {
            c[k] = v.clone();
        }
        serde_json::from_value(c).unwrap()
    }

    /// Why: the Community gateway serves the operator's tokens and no tenancy (docs/
    /// the design notes, step T). A config that asks for a tenant's rate or the usage ledger
    /// must not start it as though it had them: it is refused, naming the Enterprise gateway;
    /// and what it does serve admits and counts nothing, knows no key and keeps no ledger.
    #[tokio::test]
    async fn the_operator_s_gateway_serves_its_tokens_and_refuses_a_tenant_s_rate_and_ledger() {
        let token = serde_json::json!([{"token": "acme", "prefixes": ["acme/"]}]);
        let rated = serde_json::json!([{"token": "acme", "prefixes": ["acme/"],
            "append_bytes_per_s": 1000}]);
        let none = serde_json::json!({});
        assert!(Operator.check(&config(token.clone(), none.clone())).is_ok());
        let e = Operator
            .check(&config(rated, none))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("append_bytes_per_s") && e.contains("Enterprise"),
            "{e}"
        );
        for more in [
            serde_json::json!({"usage_interval_ms": 1000}),
            serde_json::json!({"stored_interval_ms": 1000}),
        ] {
            let e = Operator.check(&config(token.clone(), more)).unwrap_err();
            assert!(e.to_string().contains("usage ledger"), "{e}");
        }
        let held = Operator.held("acme/", Some(("k".into(), 1)));
        assert_eq!(held.admit("acme/s", u64::MAX).await, Ok(()));
        assert_eq!(held.rate(u64::MAX).await, Ok(()));
        held.meter(Use::Requests, 1);
        assert!(!held.meters(), "no batch is parsed to count nothing");
        assert!(Operator.key("pk_acme_k1_s3cret").await.unwrap().is_none());
        assert!(
            Operator
                .key_of("acme", "k1", [1; 32])
                .await
                .unwrap()
                .is_none()
        );
        assert!(Operator.usage("acme/", 0, u64::MAX).await.is_none());
        Operator.spawn(&config(token, serde_json::json!({})));
    }
}
