//! Tenants' keys as a connection presents them, and the names a tenant's streams have: what
//! a node reads of the control plane's terms without keeping the plane (`icecore-cluster`'s
//! `control` builds the plane on these).

/// The usage ledgers' streams (the gateway's, one a tenant: `_usage/<prefix>`). No token
/// other than the nodes' own reaches them, on either door, and no scoped token is given a
/// prefix that would (a token's prefix of "_" read and wrote every tenant's meter).
pub const LEDGER: &str = "_usage/";

/// Whether a token's `prefix` reaches the usage ledgers: one under them, or one they are under.
pub fn reaches_ledger(prefix: &str) -> bool {
    prefix.starts_with(LEDGER) || LEDGER.starts_with(prefix)
}

/// Tenants and keys are named by ids of 1 to 32 of `a-z`, `0-9` and `-`.
pub fn is_id(s: &str) -> bool {
    let ok = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    (1..=32).contains(&s.len()) && s.bytes().all(ok)
}

/// A tenant's audit stream: its records, which it reads with its keys and nobody writes.
pub fn audit_stream(tenant: &str) -> String {
    format!("{tenant}/_audit")
}

/// Whether `stream` is a tenant's audit stream.
pub fn is_audit(stream: &[u8]) -> bool {
    stream
        .strip_suffix(b"/_audit")
        .is_some_and(|t| std::str::from_utf8(t).is_ok_and(is_id))
}

/// A key's parts: (tenant, key, secret). None for anything that is not shaped as a key.
pub fn parse_key(token: &str) -> Option<(&str, &str, &str)> {
    let mut parts = token.strip_prefix("pk_")?.splitn(3, '_');
    let (tenant, key, secret) = (parts.next()?, parts.next()?, parts.next()?);
    (is_id(tenant) && is_id(key) && !secret.is_empty()).then_some((tenant, key, secret))
}

/// How long a node takes keys after it asked the leader how far the log is committed and
/// applied its copy up to the answer (the KeyLease model in crates/models/src/control.rs): a revoked key is taken
/// nowhere this long after its revocation was committed. Each node counts it on its own
/// monotonic clock (`Instant`), from its own question: no node's wall clock enters it, nor
/// what two nodes' clocks differ by. What remains is the clock's rate, and that Linux's
/// monotonic clock stands still while the machine is suspended: a node frozen and thawed
/// takes keys for what was left of its lease.
pub const LEASE_MS: u64 = 10_000;
/// How often a node asks the leader to confirm its copy, and a parked key feed asks for its
/// key again: a quarter of a lease, so one question lost or late does not lapse the lease.
pub const CONFIRM_MS: u64 = LEASE_MS / 4;
/// How long a node waits to confirm its copy before it says there is no such key (the KeyLease model,
/// CheckNo), after which it cannot say: well below a gateway's timeout for the question
/// (`icecore_gateway::Config::rpc_timeout_ms`, 1.5 s by default), so that a node whose leader is slow
/// or gone does not hold the gateway's question, and the other keys' questions behind it.
pub const SAY_NO_MS: u64 = 500;

/// The digest of a key's secret that the state holds (SHA-256: the secret is 32 random
/// bytes, so one pass is enough; results/control.md has why this library).
pub fn digest(secret: &[u8]) -> [u8; 32] {
    let d = ring::digest::digest(&ring::digest::SHA256, secret);
    d.as_ref().try_into().expect("32 bytes")
}

/// Whether two secrets are the same, in a time that depends on neither where they differ nor
/// their lengths: their digests (fixed length) are compared, every byte of them (`black_box`:
/// no early exit the optimizer could add). A configured token may be short and guessable, so
/// even the prefix of its digest a timing leak would give away is not given.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let (a, b) = (digest(a), digest(b));
    let diff = a.iter().zip(&b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

/// A key as a connection presented it: what `Plane::scope` looks up at every request, so that
/// a key revoked while its connection is open stops there too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Presented {
    pub tenant: ([u8; 32], u8),
    pub key: ([u8; 32], u8),
    pub digest: [u8; 32],
}

impl Presented {
    /// The key `token` is shaped as, with the digest of its secret (`digest`: the hash).
    pub fn parse(token: &str, digest: impl Fn(&[u8]) -> [u8; 32]) -> Option<Presented> {
        let (tenant, key, secret) = parse_key(token)?;
        Presented::of(tenant, key, digest(secret.as_bytes()))
    }

    /// A key named by its tenant, its id and the digest of its secret, as a share link holds
    /// it (`Control::ScopeOf`): never its secret. None if an id is not one (`is_id`).
    pub fn of(tenant: &str, key: &str, digest: [u8; 32]) -> Option<Presented> {
        let id = |s: &str| {
            let mut b = [0u8; 32];
            b[..s.len()].copy_from_slice(s.as_bytes());
            (b, s.len() as u8)
        };
        (is_id(tenant) && is_id(key)).then(|| Presented {
            tenant: id(tenant),
            key: id(key),
            digest,
        })
    }

    pub fn ids(&self) -> (&str, &str) {
        // (made from strs: `parse`)
        fn id(b: &[u8; 32], n: u8) -> &str {
            std::str::from_utf8(&b[..n as usize]).unwrap_or("")
        }
        (
            id(&self.tenant.0, self.tenant.1),
            id(&self.key.0, self.key.1),
        )
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a share link names its key by its tenant, id and digest (`Presented::of`), and
        /// the nodes look the key up by exactly that. Whatever the token, the key it names is
        /// the one its parts name; and a part that is no id names no key, never a key of
        /// another tenant.
        #[test]
        fn a_key_named_by_its_parts_is_the_key_its_token_names(
            tenant in "[a-z0-9-]{1,32}", key in "[a-z0-9-]{1,32}", secret in "[a-z0-9_]{1,40}",
            other in ".{0,40}",
        ) {
            let token = format!("pk_{tenant}_{key}_{secret}");
            let parsed = Presented::parse(&token, digest).unwrap();
            let named = Presented::of(&tenant, &key, digest(secret.as_bytes())).unwrap();
            prop_assert_eq!((parsed.ids(), parsed.digest), (named.ids(), named.digest));
            prop_assert_eq!(named.ids(), (tenant.as_str(), key.as_str()));
            if !is_id(&other) {
                prop_assert!(Presented::of(&other, &key, [0; 32]).is_none());
                prop_assert!(Presented::of(&tenant, &other, [0; 32]).is_none());
            }
        }
    }
}
