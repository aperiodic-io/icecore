//! Share links and the origins a page may call the HTTP door from (the design notes).
//!
//! - **A share** is a read-only token for one stream: the claims `{t: tenant, s: stream, e:
//!   expiry, k?: key}` as base64url JSON, a `.`, and their HMAC-SHA256 under the gateway's
//!   `share_secret`, base64url. The claims are signed, not encrypted: whoever holds a link
//!   reads them. It lives a week at most (`MOST_TTL_S`). The door takes it in a
//!   `Icecore-Share` header, or as `?share=` (`EventSource` sets no header), on a read, a tail
//!   and a digest of exactly its stream.
//! - **A link a key gave dies with the key.** It names the key (`KeyOf`: tenant, id, SHA-256
//!   of the secret), never holds its secret, and the door asks the nodes about it on every
//!   request and before every read of a tail, as it asks about a key presented to it. The
//!   digest is no credential: nothing opens for it. A config's token is no key: its links
//!   live until they expire or the secret changes.
//! - **A new `share_secret` revokes every link at once**: the emergency stop (a gateway
//!   restarts for it, which ends its tails). Every gateway behind one balancer holds the same.
//!   Limitation: no revocation of one link alone; a list of revoked link ids, asked as a key is,
//!   if one link must die before the rest.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::hmac;
use serde::{Deserialize, Serialize};

/// The most bytes of a share: every link this door gives fits (`props`), and a longer one is
/// refused before anything of it is decoded.
pub const MAX_SHARE: usize = 8 << 10;

/// The longest a share lives, in seconds: a week.
pub const MOST_TTL_S: u64 = 7 * 24 * 3600;

/// What a share says: the tenant it is metered to (its first prefix), the stream it reads,
/// and when it expires (Unix seconds).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claims {
    pub t: String,
    pub s: String,
    pub e: u64,
    /// The key that gave it, if a key did: the link dies with it (`KeyOf`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k: Option<KeyOf>,
}

/// The key that gave a link, by its tenant, its id and the digest of its secret (base64url):
/// what the door asks the nodes about while the link is used (`Keys::tenant_of`, the nodes'
/// `Control::ScopeOf`). Whoever holds the link reads all three (the claims are signed, not
/// encrypted). Never the secret, which is 32 random bytes, so its digest gives nothing back;
/// and the digest is never taken as a credential: no node or door opens anything for it, and
/// only the cluster's token may ask the nodes about it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyOf {
    pub t: String,
    pub k: String,
    pub d: String,
}

impl KeyOf {
    /// The key a token is, by name; None for a token that is no key (a config's).
    pub fn of_token(token: &str) -> Option<KeyOf> {
        let (t, k, secret) = icecore_node::keys::parse_key(token)?;
        let d = URL_SAFE_NO_PAD.encode(icecore_node::keys::digest(secret.as_bytes()));
        Some(KeyOf {
            t: t.into(),
            k: k.into(),
            d,
        })
    }

    /// The digest it names; None if `d` is not 32 bytes of base64url.
    pub fn digest(&self) -> Option<[u8; 32]> {
        URL_SAFE_NO_PAD.decode(&self.d).ok()?.try_into().ok()
    }
}

fn key(secret: &[u8]) -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, secret)
}

/// The share of `claims`, signed under `secret`.
pub fn sign(secret: &[u8], claims: &Claims) -> String {
    let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("claims are JSON"));
    let tag = hmac::sign(&key(secret), body.as_bytes());
    format!("{body}.{}", URL_SAFE_NO_PAD.encode(tag.as_ref()))
}

/// The claims of `share` if it was signed under `secret` and has not expired at `now_s`;
/// None for any other string. The signature is checked (in constant time) before the claims
/// are read.
pub fn verify(secret: &[u8], share: &str, now_s: u64) -> Option<Claims> {
    if share.len() > MAX_SHARE {
        return None;
    }
    let (body, tag) = share.split_once('.')?;
    let tag = URL_SAFE_NO_PAD.decode(tag).ok()?;
    hmac::verify(&key(secret), body.as_bytes(), &tag).ok()?;
    let claims: Claims = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(body).ok()?).ok()?;
    (now_s < claims.e).then_some(claims)
}

/// Whether a page from `origin` may call the door: `origins` (`Config::cors_origins`) names
/// it, or holds `*`.
pub fn allowed(origins: &[String], origin: &str) -> bool {
    origins.iter().any(|o| o == "*" || o == origin)
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: the cap is on what a link may be, not one byte under it: a link of exactly
    /// `MAX_SHARE` bytes reads (a longer one does not: the property below).
    #[test]
    fn a_link_of_the_most_bytes_reads() {
        let secret = [7u8; 32];
        let at = |n: usize, m: usize| {
            let claims = Claims {
                t: "t".repeat(n),
                s: "s".repeat(m),
                e: u64::MAX,
                k: None,
            };
            (sign(&secret, &claims), claims)
        };
        // (a byte more of a name is a byte or two more of a link: some length hits it)
        let (most, claims) = (6000..MAX_SHARE)
            .flat_map(|n| (0..3).map(move |m| at(n, m)))
            .find(|(l, _)| l.len() == MAX_SHARE)
            .expect("a link of exactly MAX_SHARE bytes");
        assert_eq!(verify(&secret, &most, 0), Some(claims));
    }

    proptest! {
        /// Why: a share is how a page reads a stream with no token. Whatever it names, it
        /// must read as it was signed until the second it expires, and not after.
        #[test]
        fn a_share_reads_as_it_was_signed_until_it_expires(
            t in "[^\\x00]{0,20}", s in "[^\\x00]{1,40}", e in any::<u64>(), now in any::<u64>(),
            secret in prop::collection::vec(any::<u8>(), 32..64),
        ) {
            let claims = Claims { t, s, e, k: None };
            let share = sign(&secret, &claims);
            prop_assert!(share.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)));
            let want = (now < e).then(|| claims.clone());
            prop_assert_eq!(verify(&secret, &share, now), want);
            prop_assert_eq!(verify(&secret, &share, e), None);
            if e > 0 {
                prop_assert_eq!(verify(&secret, &share, e - 1), Some(claims));
            }
        }

        /// Why: a share leaves the service in a URL anyone may edit. One changed in any byte
        /// (its stream, its expiry, its signature), cut short, or signed under another secret
        /// reads nothing.
        #[test]
        fn a_share_changed_in_any_byte_or_signed_under_another_secret_is_refused(
            s in "[a-z/]{1,20}", at in any::<prop::sample::Index>(), to in any::<u8>(),
            secret in prop::collection::vec(any::<u8>(), 32..64),
            other in prop::collection::vec(any::<u8>(), 32..64),
        ) {
            let claims = Claims { t: "acme/".into(), s, e: u64::MAX, k: None };
            let share = sign(&secret, &claims).into_bytes();
            let i = at.index(share.len());
            prop_assume!(share[i] != to);
            let mut changed = share.clone();
            changed[i] = to;
            if let Ok(changed) = String::from_utf8(changed) {
                prop_assert_eq!(verify(&secret, &changed, 0), None, "{}", changed);
            }
            let share = String::from_utf8(share).unwrap();
            prop_assert_eq!(verify(&secret, &share[..i], 0), None);
            prop_assume!(secret != other);
            prop_assert_eq!(verify(&other, &share, 0), None);
            prop_assert_eq!(verify(&other, &sign(&other, &claims), 0), Some(claims));
        }

        /// Why: a link names the key that gave it so that it dies with the key, and is read by
        /// anyone who holds it. It names the key by its tenant, id and the digest of its
        /// secret, which comes back as it was, and never holds the secret; a config's token
        /// names no key; and a digest that is not 32 bytes of base64url names none.
        #[test]
        fn a_link_names_its_key_by_digest_and_never_by_its_secret(
            t in "[a-z0-9-]{1,32}", k in "[a-z0-9-]{1,32}", secret in "[a-z0-9]{16,64}",
            junk in ".{0,60}",
        ) {
            let named = KeyOf::of_token(&format!("pk_{t}_{k}_{secret}")).unwrap();
            prop_assert_eq!((&named.t, &named.k), (&t, &k));
            prop_assert_eq!(named.digest(), Some(icecore_node::keys::digest(secret.as_bytes())));
            let claims = Claims { t: format!("{t}/"), s: "s".into(), e: u64::MAX, k: Some(named.clone()) };
            let link = sign(&[7; 32], &claims);
            let json = serde_json::to_string(&claims).unwrap();
            prop_assert!(!link.contains(&secret) && !json.contains(&secret));
            prop_assert_eq!(verify(&[7; 32], &link, 0), Some(claims));
            prop_assert_eq!(KeyOf::of_token("acme"), None);
            let bad = KeyOf { d: junk.clone(), ..named };
            if URL_SAFE_NO_PAD.decode(&junk).map(|d| d.len()) != Ok(32) {
                prop_assert_eq!(bad.digest(), None);
            }
        }

        /// Why: a link rides in a URL, and `?share=` is a stranger's bytes: a huge one must be
        /// refused before it is decoded, however it was signed. Every link this door gives
        /// (a stream and a prefix of the most bytes a name has, each byte one JSON escapes
        /// six times over, and the longest key it can name) fits within `MAX_SHARE`; one past it
        /// reads nothing.
        #[test]
        fn a_link_past_the_most_bytes_reads_nothing_and_every_link_given_fits(
            pad in 1usize..4096, secret in prop::collection::vec(any::<u8>(), 32..64),
        ) {
            let worst = "\u{1}".repeat(crate::http::MAX_NAME);
            let longest = KeyOf::of_token(&format!("pk_{}_{}_s", "t".repeat(32), "k".repeat(32)));
            let claims = Claims { t: worst.clone(), s: worst, e: u64::MAX, k: longest };
            let given = sign(&secret, &claims);
            prop_assert!(given.len() <= MAX_SHARE, "{}", given.len());
            prop_assert_eq!(verify(&secret, &given, 0), Some(claims));
            let huge = Claims { t: "t".repeat(MAX_SHARE + pad), s: "s".into(), e: u64::MAX, k: None };
            prop_assert_eq!(verify(&secret, &sign(&secret, &huge), 0), None);
        }

        /// Why: `?share=` is a stranger's bytes. Any string, and any string shaped as a share
        /// (two base64url parts), reads nothing and never panics.
        #[test]
        fn junk_never_panics_and_reads_nothing(
            junk in ".{0,200}", a in prop::collection::vec(any::<u8>(), 0..80),
            b in prop::collection::vec(any::<u8>(), 0..40),
        ) {
            let secret = [7u8; 32];
            prop_assert_eq!(verify(&secret, &junk, 0), None);
            let shaped = format!("{}.{}", URL_SAFE_NO_PAD.encode(&a), URL_SAFE_NO_PAD.encode(&b));
            prop_assert_eq!(verify(&secret, &shaped, 0), None);
        }

        /// Why: a page's origin is what the browser says it is, and the operator lists the
        /// pages that may call the door. An origin is allowed when it is listed exactly or
        /// the list holds `*`: never a prefix, a suffix or a case of one listed.
        #[test]
        fn an_origin_is_allowed_when_listed_exactly_or_by_a_star(
            listed in prop::collection::vec("https://[a-z]{1,8}\\.example", 0..4),
            origin in "https://[a-z]{1,8}\\.example",
        ) {
            prop_assert_eq!(allowed(&listed, &origin), listed.contains(&origin));
            for near in [format!("{origin}.evil"), origin.to_uppercase(), origin[..origin.len() - 1].to_string()] {
                prop_assert!(!allowed(std::slice::from_ref(&origin), &near) || near == origin);
            }
            let mut star = listed.clone();
            star.push("*".into());
            prop_assert!(allowed(&star, &origin));
            prop_assert!(!allowed(&[], &origin));
        }
    }
}
