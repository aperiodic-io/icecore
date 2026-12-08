//! The owners this door holds (`Owners`), by stream and epoch.

use super::*;

/// The owners this door holds (the design notes, decision 3 and O2): a stream's, of
/// its newest claim through this door, under that claim's epoch. A request of another epoch
/// is never served by it (model rule `epoch_key`, `MC_owned_gateway_stream_key`), nor by an
/// owner rebuilt at its epoch (O2, `MC_owned_resume`): below the epoch held it is `fenced`,
/// else `reclaim` (`MC_owned_reclaim`).
pub(super) struct Owners<T> {
    pub(super) held: HashMap<String, Entry<T>>,
    pub(super) uses: u64,
    /// The owners a tenant holds at most (`Config::open_streams`); with the streams whose
    /// newest epoch it keeps with no owner, twice that.
    pub(super) most: usize,
}

/// A stream's newest epoch here, the tenant that claimed it, its owner (None: it failed or
/// was put out, and its client claims again), and when it was last used (a count of uses).
pub(super) struct Entry<T> {
    pub(super) tenant: String,
    pub(super) epoch: u64,
    pub(super) owner: Option<Pen<T>>,
    pub(super) used: u64,
}

/// An owner a request holds while it appends.
pub(super) type Pen<T> = Arc<tokio::sync::Mutex<T>>;

/// What an owned request finds (`Owners::get`).
pub(super) enum Found<T> {
    Held(Pen<T>),
    /// A newer epoch's.
    Fenced(u64),
    Reclaim,
}

impl<T> Owners<T> {
    pub(super) fn new(most: usize) -> Owners<T> {
        Owners {
            held: HashMap::new(),
            uses: 0,
            most,
        }
    }

    /// The stream of `tenant`'s used longest ago that `pick` takes, if any.
    fn oldest(&self, tenant: &str, pick: impl Fn(&Entry<T>) -> bool) -> Option<String> {
        (self.held.iter())
            .filter(|(_, e)| e.tenant == tenant && pick(e))
            .min_by_key(|(_, e)| e.used)
            .map(|(s, _)| s.clone())
    }

    /// Holds `owner`, of `tenant`'s claim of `stream` at `epoch`; Err: a newer epoch's is
    /// known (the claim is superseded). Past `most` owners of the tenant's, its one used
    /// longest ago that no request holds is put out (its client claims again), and its epoch
    /// kept, so that a client it superseded is still fenced; past `2 * most` streams of the
    /// tenant's, the epoch with no owner used longest ago is forgotten. One tenant's claims put out none of another's.
    /// Limitation: looks at every stream for the one to put out; an order by last use per
    /// tenant if claims churn at the limit.
    pub(super) fn claimed(
        &mut self,
        tenant: &str,
        stream: &str,
        epoch: u64,
        owner: T,
    ) -> Result<(), u64> {
        if let Some(e) = self.held.get(stream).filter(|e| e.epoch > epoch) {
            return Err(e.epoch);
        }
        self.uses += 1;
        let other = |e: &Entry<T>| e.owner.is_some();
        let live = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && other(e) && *s != stream)
            .count();
        if live >= self.most {
            let idle = |e: &Entry<T>| e.owner.as_ref().is_some_and(|o| Arc::strong_count(o) == 1);
            if let Some(s) = self.oldest(tenant, idle).filter(|s| s != stream) {
                self.held.get_mut(&s).expect("held").owner = None;
            }
        }
        let all = (self.held.iter())
            .filter(|(s, e)| e.tenant == tenant && *s != stream)
            .count();
        if all >= 2 * self.most
            && let Some(s) = self.oldest(tenant, |e| e.owner.is_none())
        {
            self.held.remove(&s);
        }
        let entry = Entry {
            tenant: tenant.into(),
            epoch,
            owner: Some(Arc::new(tokio::sync::Mutex::new(owner))),
            used: self.uses,
        };
        self.held.insert(stream.into(), entry);
        Ok(())
    }

    /// The epoch of the owner held of `stream`, if one is.
    pub(super) fn newest(&self, stream: &str) -> Option<u64> {
        (self.held.get(stream)).and_then(|e| e.owner.as_ref().map(|_| e.epoch))
    }

    pub(super) fn get(&mut self, stream: &str, epoch: u64) -> Found<T> {
        self.uses += 1;
        match self.held.get_mut(stream) {
            Some(e) if e.epoch > epoch => Found::Fenced(e.epoch),
            Some(e) if e.epoch == epoch && e.owner.is_some() => {
                e.used = self.uses;
                Found::Held(e.owner.clone().expect("an owner"))
            }
            _ => Found::Reclaim,
        }
    }

    /// The epoch of the owner of `stream` held, if one is.
    pub(super) fn epoch_of(&self, stream: &str) -> Option<u64> {
        let e = self.held.get(stream)?;
        e.owner.is_some().then_some(e.epoch)
    }

    /// The owner of `stream` at `epoch` failed: its client claims again. `fence`: the epoch
    /// the nodes said fences it (its own if they did not), which the epochs below are fenced by.
    pub(super) fn failed(&mut self, stream: &str, epoch: u64, fence: u64) {
        if let Some(e) = self.held.get_mut(stream).filter(|e| e.epoch == epoch) {
            (e.epoch, e.owner) = (fence.max(epoch), None);
        }
    }
}

/// The most bytes of one owner's event to `stream`: one batch, in a `Control::Own` a node
/// takes (one frame, `MAX_FRAME_BYTES`), where a batch is JSON numbers, up to four bytes a
/// byte, and a MiB is left for the rest of the request (its runs).
/// Limitation: about 3.75 MiB; a binary frame for an owner's batch (`Control::Own`) if larger
/// events are wanted.
pub(crate) fn most_owned(stream: &str) -> usize {
    use icecore_wire::proto::MAX_FRAME_BYTES;
    (MAX_FRAME_BYTES - (1 << 20)) / 4 - 44 - stream.len() - OWNER.len()
}
