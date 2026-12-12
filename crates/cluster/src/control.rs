//! The control plane's state: the cluster's own (the list of nodes, `Command::Replace`) and
//! what an edition adds to it (`Tenancy`: the Enterprise edition's tenants, `tenants::Tenants`,
//! or none in Core, `NoTenants`; the design notes, "Clustering in Core"). It is a log of
//! `Command`s applied in order (`State::apply`), the same on every node: the nodes replicate
//! the log among themselves and each answers from its own copy. Nothing here knows how the log
//! is replicated.
//!
//! - A command that cannot be applied is refused the same way on every node (`apply` reads
//!   nothing but the state and the command), and leaves the state as it was.
//! - A command an edition does not serve (a tenant's, on a Core node) is never applied there:
//!   the node's plane stops before it (`consensus::Machine::apply`), and a snapshot that holds
//!   one is refused on load (`NoTenants`). The Editions model in crates/models/src/editions.rs,
//!   `halt` and `refuse`.
//! - The snapshot's bytes are the edition's fields, then the cluster's, as one JSON object: a
//!   Core state is an Enterprise state of no tenant, byte for byte (`NoTenants`'s `Serialize`).

use crate::proto::{Member, Rules};
use serde::de::{DeserializeOwned, Deserializer, IgnoredAny, MapAccess};
use serde::ser::{SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
// (the clock a test of the lease moves by hand: the machine's monotonic clock otherwise)
use tokio::time::Instant;

/// The snapshot's format (`State::encode`): bumped when its fields change. (2: the deleted
/// tenants' ids; 3: the list of nodes the control plane gave, `Command::Replace`; 4: the audit
/// records pending and each tenant's count of them; 5: the archive's destination a tenant
/// names, `Command::SetArchive`; 6: a tenant's quota of streams, `Class::streams`; 7: how long
/// the object store keeps a tier class's streams, `Class::remote_retention_ms`; 8: the reader
/// groups a tenant may commit under, `Class::position_groups_max`. Cumulative: a reader
/// of a format reads every one before it, and `encode` writes the lowest that holds the state.
/// A snapshot of an older format has none of the later fields and reads as it is.)
pub const VERSION: u8 = 8;

pub use icecore_node::keys::{
    CONFIRM_MS, LEASE_MS, Presented, SAY_NO_MS, audit_stream, constant_time_eq, digest, is_audit,
    is_id, parse_key,
};
pub use icecore_wire::control::{Class, Command, Scope};
// (the Enterprise edition's, and Core's answers where Core has none: `tenants`)
pub type Edition = NoTenants;
/// The state and the plane of a node.
pub type State = StateOf<Edition>;
pub type Plane = PlaneOf<Edition>;

pub(crate) const LEASE: std::time::Duration = std::time::Duration::from_millis(LEASE_MS);

/// The list of nodes the control plane gave last (`Command::Replace`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct List {
    pub version: u64,
    pub nodes: Vec<Member>,
    pub rules: Rules,
}

/// The most a state takes as a snapshot (`State::encode`): every node keeps it in RAM, and a
/// node far behind is sent it in one message, which is one frame (`consensus::Msg::Snapshot`).
/// A command that would grow the state past this is refused. It is some 25,000 tenants of
/// one key each at the least (ids, digests and numbers at their longest), about twice that
/// as they come.
/// Limitation: send a snapshot in parts when a cluster has more tenants than this holds.
pub const MAX_STATE_BYTES: usize = 12 << 20;
/// A list of nodes at its longest (`Command::Replace`): 32 nodes of some 500 bytes.
pub(crate) const LIST_BYTES: usize = 16 << 10;
pub(crate) const FULL: &str = "the state is full: delete a tenant";

/// What an edition adds to the control plane's state: every command but the cluster's own
/// (`Command::Replace`), and the fields they make, which the snapshot holds beside the
/// cluster's. The hook between Core and the Enterprise edition (the design notes).
pub trait Tenancy:
    Clone
    + Default
    + PartialEq
    + Eq
    + std::fmt::Debug
    + Serialize
    + DeserializeOwned
    + Send
    + Sync
    + 'static
{
    /// Whether this edition applies `c`, a command not the cluster's own. A node's plane stops
    /// at a committed one it does not (`consensus::Machine::apply`; Editions, `halt`).
    fn serves(c: &Command) -> bool;
    /// Applies `c`, or refuses it and changes nothing; `base`: what the rest of the state
    /// takes of `MAX_STATE_BYTES`.
    fn apply(&mut self, c: &Command, base: usize) -> Result<(), &'static str>;
    /// The snapshot format it is written in: 7, the release before's, unless it holds what a
    /// newer one added (`VERSION`).
    fn format(&self) -> u8;
    /// No less than what it takes in a snapshot.
    fn bytes(&self) -> usize;
    /// `bytes` counted again, for a state just read.
    fn recount(&mut self) {}
    /// Why this build cannot serve the state, if it cannot: its plane stops at it, and a
    /// snapshot that holds it is refused.
    fn unserved(&self) -> Option<String>;
}

/// Core's: no tenant. It serves no command but the cluster's, and writes the fields of an
/// Enterprise state of no tenant. Read, it notes anything else it finds (a tenant, a deleted
/// tenant's id, an audit record, a field it does not know), which it cannot serve: a node
/// refuses such a snapshot, and stops its plane at one a leader sends (Editions, `refuse`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NoTenants {
    /// The first field read that holds what this edition cannot serve.
    held: Option<String>,
}

pub(crate) const NEEDS_ENTERPRISE: &str = "a tenant's command needs the Enterprise edition";

impl Tenancy for NoTenants {
    fn serves(_: &Command) -> bool {
        false
    }
    fn apply(&mut self, _: &Command, _: usize) -> Result<(), &'static str> {
        Err(NEEDS_ENTERPRISE)
    }
    fn format(&self) -> u8 {
        7
    }
    fn bytes(&self) -> usize {
        0
    }
    fn unserved(&self) -> Option<String> {
        (self.held.as_ref()).map(|k| {
            format!("a state that holds {k}: its control plane needs the Enterprise edition")
        })
    }
}

impl Serialize for NoTenants {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("NoTenants", 2)?;
        st.serialize_field("tenants", &BTreeMap::<String, ()>::new())?;
        st.serialize_field("deleted", &[(); 0])?;
        st.end()
    }
}

impl<'de> Deserialize<'de> for NoTenants {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = NoTenants;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a state")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<NoTenants, A::Error> {
                let mut held = None;
                while let Some(k) = m.next_key::<String>()? {
                    let empty = match k.as_str() {
                        "tenants" => m.next_value::<BTreeMap<String, IgnoredAny>>()?.is_empty(),
                        "deleted" | "pending" => m.next_value::<Vec<IgnoredAny>>()?.is_empty(),
                        _ => m.next_value::<IgnoredAny>().map(|_| false)?,
                    };
                    if !empty && held.is_none() {
                        held = Some(k);
                    }
                }
                Ok(NoTenants { held })
            }
        }
        d.deserialize_map(Visitor)
    }
}

/// The control plane's state: the edition's part, then the list of nodes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateOf<T> {
    #[serde(flatten)]
    ext: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list: Option<List>,
}

/// The edition's part (`Tenants`: its tenants, keys and audit records).
impl<T> std::ops::Deref for StateOf<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.ext
    }
}

impl<T: Tenancy> StateOf<T> {
    /// Whether this edition applies `c`: the cluster's own commands, and the edition's
    /// (`Tenancy::serves`). A node's plane stops at a committed one it does not
    /// (`consensus::Machine::apply`; Editions, `halt`).
    pub fn serves(c: &Command) -> bool {
        matches!(c, Command::Replace { .. }) || T::serves(c)
    }

    /// Applies `c`, or refuses it and changes nothing.
    pub fn apply(&mut self, c: &Command) -> Result<(), &'static str> {
        let Command::Replace { from, nodes, rules } = c else {
            return self.ext.apply(c, self.list_bytes());
        };
        // (the Replace model, Commit: two leaders never give two lists of one version, and
        // one that looked at a list older than the last one given gives none)
        if self.list.as_ref().is_some_and(|l| *from < l.version) {
            return Err("a list was given from a newer one");
        }
        if nodes.is_empty() {
            return Err("a list of no nodes");
        }
        let len = serde_json::to_vec(&(nodes, rules)).map_or(usize::MAX, |b| b.len());
        if len > LIST_BYTES {
            return Err("a list too long");
        }
        if self.list.is_none() && self.ext.bytes() + LIST_BYTES > MAX_STATE_BYTES {
            return Err(FULL);
        }
        self.list = Some(List {
            version: from + 1,
            nodes: nodes.clone(),
            rules: rules.clone(),
        });
        Ok(())
    }

    /// The list of nodes the control plane gave last, if it gave one.
    pub fn list(&self) -> Option<&List> {
        self.list.as_ref()
    }

    fn list_bytes(&self) -> usize {
        LIST_BYTES * self.list.is_some() as usize
    }

    /// No less than what `encode` gives: the sum of what each part takes at its longest.
    pub fn bytes(&self) -> usize {
        self.ext.bytes() + self.list_bytes()
    }



    /// The state as a snapshot: its version, then the state. Until 1.0 a node reads the
    /// formats of its release and the one before: a state is written as format 7 (the release
    /// before reads it, so a cluster rolls back to it) unless it holds what 8 added.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![self.ext.format()];
        serde_json::to_writer(&mut out, self).expect("a state is JSON");
        out
    }

    /// The state a snapshot holds; None for anything else (another version, damage).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        Self::decode_as(bytes, VERSION).ok()
    }

    /// `decode`, saying why not: what a node that opens or is handed a snapshot reports.
    pub fn load(bytes: &[u8]) -> Result<Self, String> {
        Self::decode_as(bytes, VERSION)
    }

    /// `decode` by a version of the node that knows the formats up to `newest`: each holds
    /// what those below it hold, and a newer one is refused, never read without what it adds.
    pub(crate) fn decode_as(bytes: &[u8], newest: u8) -> Result<Self, String> {
        let state = Self::read_as(bytes, newest)?;
        // (a state this build cannot serve is refused, never served without what it holds)
        match state.ext.unserved() {
            Some(why) => Err(why),
            None => Ok(state),
        }
    }

    /// The state a snapshot holds, whether or not this build serves it (`Tenancy::unserved`):
    /// Err only for what is no state of a format it reads. A node handed one it cannot serve
    /// stops its plane (`consensus`), where one that is damaged is refused for its sender.
    pub fn read(bytes: &[u8]) -> Result<Self, String> {
        Self::read_as(bytes, VERSION)
    }

    fn read_as(bytes: &[u8], newest: u8) -> Result<Self, String> {
        let (&version, body) = bytes.split_first().ok_or("no bytes")?;
        // (format 1 was never written; 2 to 7 are the release before's, the lowest that held
        // the state)
        if !(2..=newest).contains(&version) {
            return Err(format!(
                "a state of format {version}, which this version does not read"
            ));
        }
        let mut state: Self = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        state.ext.recount();
        Ok(state)
    }
}

/// What a node's copy says of a presented key: the KeyLease model's Take and CheckNo, on the
/// plane's copy and the question it was confirmed as of (`PlaneOf`).
pub trait KeyLease {
    /// What a presented key lets its holder do now, `now_ms` by the wall clock (a key's
    /// expiry is a date); None if there is no such key, or the node's copy is not confirmed
    /// recently enough to say (the KeyLease model, Take).
    fn scope(&self, k: &Presented, now_ms: u64) -> Option<Scope> {
        self.said(k, None, now_ms).flatten()
    }

    /// `scope` at the instant `at` of the clock the lease is counted on.
    fn scope_at(&self, k: &Presented, at: Instant, now_ms: u64) -> Option<Scope> {
        self.said_at(k, at, None, now_ms).flatten()
    }

    /// What the node's copy says of a presented key now: what it opens, or that there is
    /// no such key (Some(None)). None: the copy is not confirmed recently enough to say
    /// either, or it would say no and was confirmed by a question asked before `since`. A
    /// gateway is told the two apart (`Control::Scope`): a key that cannot be checked is not
    /// a bad key, and a copy confirmed before a key was issued does not hold it, so it says
    /// no only as of a question asked after the gateway's came (the KeyLease model, CheckNo).
    fn said(&self, k: &Presented, since: Option<Instant>, now_ms: u64) -> Option<Option<Scope>> {
        self.said_at(k, crate::clock::tokio_now(), since, now_ms)
    }

    /// `said` at the instant `at` of the clock the lease is counted on.
    fn said_at(
        &self,
        k: &Presented,
        at: Instant,
        since: Option<Instant>,
        now_ms: u64,
    ) -> Option<Option<Scope>>;
}

/// What a node of a cluster without tenants says of a key: no such key, as of any copy of its
/// own (Core's clients present the operator's tokens, which a node checks itself).
impl KeyLease for PlaneOf<NoTenants> {
    fn said_at(
        &self,
        _: &Presented,
        _: Instant,
        _: Option<Instant>,
        _: u64,
    ) -> Option<Option<Scope>> {
        Some(None)
    }
}

/// What a cluster without tenants answers of them: none, as an empty Enterprise state does.
impl NoTenants {
    pub fn pending(&self) -> &[Pending] {
        &[]
    }
    pub fn scope(&self, _: &str, _: &str, _: &[u8; 32], _: u64) -> Option<Scope> {
        None
    }
    pub fn class(&self, _: &str) -> Option<Class> {
        None
    }
    pub fn tenants(&self) -> Vec<(String, usize)> {
        vec![]
    }
    pub fn deleted(&self) -> Vec<String> {
        vec![]
    }
    pub fn is_deleted(&self, _: &str) -> bool {
        false
    }
    pub fn archive_of(&self, _: &str) -> Option<&str> {
        None
    }
    pub fn archives(&self) -> Vec<(String, String)> {
        vec![]
    }
}

/// An audit record is a tenant's: a cluster without tenants has none to hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending {
    pub tenant: String,
    pub seq: u64,
}

pub fn audit_batch(_: &Pending) -> anyhow::Result<bytes::Bytes> {
    anyhow::bail!("an audit record is a tenant's: this edition has none")
}

/// A node's copy of the control plane's state, and the latest question to the leader that
/// it was confirmed as of (none since the node started: it answers for no key).
pub struct PlaneOf<T> {
    copy: parking_lot::RwLock<(std::sync::Arc<StateOf<T>>, Option<Instant>)>,
    /// The node's storage fence (`LocalNode::fence`), which the plane sets as it stops
    /// (`stop`).
    fence: std::sync::OnceLock<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl<T: Default> Default for PlaneOf<T> {
    fn default() -> Self {
        PlaneOf {
            copy: Default::default(),
            fence: Default::default(),
        }
    }
}

impl<T: Tenancy> PlaneOf<T> {
    /// The node's copy is `state`, which holds everything the leader had committed when it
    /// answered a question the node asked at `asked` (the KeyLease model, Apply: the lease runs
    /// from the question, since the answer says nothing of what was committed after it).
    pub fn confirmed(&self, asked: Instant, state: std::sync::Arc<StateOf<T>>) {
        // (a node takes no copy it cannot serve: its plane stops at one, `stop`, and an answer
        // in flight then does not bring it back)
        if state.unserved().is_some() {
            return;
        }
        let mut copy = self.copy.write();
        // (an answer to an older question than the one the copy answers changes nothing: its
        // state may be older, and must not stand under the newer question's lease)
        if copy.1.is_none_or(|held| asked >= held) {
            *copy = (state, Some(asked));
        }
    }


    pub fn state(&self) -> std::sync::Arc<StateOf<T>> {
        self.copy.read().0.clone()
    }

    /// The node's copy, if it was confirmed within the lease: what the leader had committed
    /// no longer ago than that. What the archive keeps of the control plane
    /// (`Node::archive_pass`): a copy that may be older is not put over a newer one.
    pub fn confirmed_state(&self) -> Option<std::sync::Arc<StateOf<T>>> {
        self.confirmed_state_at(crate::clock::tokio_now())
    }

    /// `confirmed_state` at the instant `at` of the clock the lease is counted on.
    pub fn confirmed_state_at(&self, at: Instant) -> Option<std::sync::Arc<StateOf<T>>> {
        let copy = self.copy.read();
        let fresh = |asked: Instant| at.saturating_duration_since(asked) < LEASE;
        copy.1.is_some_and(fresh).then(|| copy.0.clone())
    }

    /// The plane that stopped at what it cannot serve (`consensus::Machine::apply`): its copy
    /// is no state, confirmed by nothing, as a node's that has started and asked none
    /// (crates/models/src/brands.rs, `forget`; crates/models/src/editions.rs, `fence`).
    pub(crate) fn stop(&self) {
        *self.copy.write() = Default::default();
        // and fences the node's storage as a fatal error does: it takes no write or replicate
        // and runs no retention pass, and the node exits (`LocalNode::until_fault`, 70), so it
        // neither stores nor cuts the tenant's data by a state that lacks what it cannot
        // serve; started again, it replays the entry and stops again, or refuses the state on
        // load (`decode`)
        if let Some(f) = self.fence.get() {
            f.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// The node's storage fence, which `stop` sets.
    pub(crate) fn fence_with(&self, fence: std::sync::Arc<std::sync::atomic::AtomicBool>) {
        let _ = self.fence.set(fence);
    }



    /// When the node asked the latest question its copy was confirmed as of; None if it has
    /// confirmed none since it started, and its copy is no state at all.
    pub fn asked(&self) -> Option<Instant> {
        self.copy.read().1
    }
}

#[cfg(test)]
mod props_core {
    use super::*;

    type Core = StateOf<NoTenants>;

    fn replace(from: u64, n: u32) -> Command {
        Command::Replace {
            from,
            nodes: (0..n)
                .map(|id| Member {
                    id,
                    domain: format!("d{id}"),
                    addr: format!("tcp://n{id}:7000"),
                })
                .collect(),
            rules: Rules {
                scheme: 1,
                target_copies: 3,
                copies: Default::default(),
            },
        }
    }



    /// Why: a later edition's field (a grant, a role) that Core read without would leave it
    /// running on a state that lacks it: refused, as a tenant is.
    #[test]
    fn a_core_node_refuses_a_field_it_does_not_know() {
        let snap = |format: u8, json: &str| [&[format][..], json.as_bytes()].concat();
        let e = Core::load(&snap(2, r#"{"tenants":{},"deleted":[],"roles":{}}"#)).unwrap_err();
        assert_eq!(
            e,
            "a state that holds roles: its control plane needs the Enterprise edition"
        );
        assert_eq!(
            Core::load(&snap(3, r#"{"tenants":{},"deleted":[],"pending":[]}"#)),
            Ok(Core::default())
        );
        // (read, it is a state: a node handed it stops its plane rather than refuse it to
        // its sender as damage)
        let read = Core::read(&snap(2, r#"{"tenants":{"acme":{}},"deleted":[]}"#)).unwrap();
        assert!(read.unserved().unwrap().contains("holds tenants"));
        // (nor is what is no state's fields taken for one)
        let e = serde_json::from_str::<NoTenants>("[]")
            .unwrap_err()
            .to_string();
        assert!(e.contains("expected a state"), "{e}");
        // (the cluster's own command is the state's, never an edition's to apply)
        let replace = replace(0, 1);
        assert_eq!(
            NoTenants::default().apply(&replace, 0),
            Err(NEEDS_ENTERPRISE)
        );
    }
}
