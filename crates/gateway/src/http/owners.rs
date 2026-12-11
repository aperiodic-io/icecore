//! The owners this door holds (`Owners`), by stream and epoch.

use super::*;
use crate::lru::Lru;

/// The owners this door holds (the design notes, decision 3 and O2): a stream's, of
/// its newest claim through this door, under that claim's epoch. A request of another epoch
/// is never served by it (model rule `epoch_key`, `MC_owned_gateway_stream_key`), nor by an
/// owner rebuilt at its epoch (O2, `MC_owned_resume`): below the epoch held it is `fenced`,
/// else `reclaim` (`MC_owned_reclaim`).
pub(super) struct Owners<T> {
    /// Each tenant's streams, by the tenant's first prefix.
    tenants: HashMap<String, Streams<T>>,
    /// Each stream's tenant.
    tenant_of: HashMap<String, String>,
    /// The owners a tenant holds at most (`Config::open_streams`); with the streams whose
    /// newest epoch it keeps with no owner, twice that.
    most: usize,
}

/// A tenant's streams, each in order of last use: those it holds an owner of, at the newest
/// epoch, and those whose newest epoch it keeps with none (it failed or was put out, and its
/// client claims again).
struct Streams<T> {
    live: Lru<String, (u64, Pen<T>)>,
    gone: Lru<String, u64>,
}

impl<T> Default for Streams<T> {
    fn default() -> Self {
        let (live, gone) = Default::default();
        Streams { live, gone }
    }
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
        let (tenants, tenant_of) = Default::default();
        Owners {
            tenants,
            tenant_of,
            most,
        }
    }

    fn streams(&mut self, stream: &str) -> Option<&mut Streams<T>> {
        self.tenants.get_mut(self.tenant_of.get(stream)?)
    }

    /// `stream`'s newest epoch here, and whether its owner is held.
    pub(super) fn entry(&self, stream: &str) -> Option<(u64, bool)> {
        let s = self.tenants.get(self.tenant_of.get(stream)?)?;
        let live = s.live.peek(stream).map(|(e, _)| (*e, true));
        live.or_else(|| s.gone.peek(stream).map(|e| (*e, false)))
    }

    /// Holds `owner`, of `tenant`'s claim of `stream` at `epoch`; Err: a newer epoch's is
    /// known (the claim is superseded). Past `most` owners of the tenant's, its one used
    /// longest ago that no request holds is put out (its client claims again), and its epoch
    /// kept, so that a client it superseded is still fenced; past `2 * most` streams of the
    /// tenant's, the epoch kept with no owner longest is forgotten. One tenant's claims put
    /// out none of another's.
    pub(super) fn claimed(
        &mut self,
        tenant: &str,
        stream: &str,
        epoch: u64,
        owner: T,
    ) -> Result<(), u64> {
        if let Some((e, _)) = self.entry(stream).filter(|(e, _)| *e > epoch) {
            return Err(e);
        }
        if let Some(s) = self.streams(stream) {
            s.live.remove(stream);
            s.gone.remove(stream);
        }
        let most = self.most;
        let s = self.tenants.entry(tenant.into()).or_default();
        if s.live.len() >= most {
            let idle = |(_, o): &(u64, Pen<T>)| Arc::strong_count(o) == 1;
            if let Some((out, (e, _))) = s.live.put_out(idle) {
                s.gone.insert(out, e);
            }
        }
        if s.live.len() + s.gone.len() >= 2 * most
            && let Some((out, _)) = s.gone.put_out(|_| true)
        {
            self.tenant_of.remove(&out);
        }
        let owner = Arc::new(tokio::sync::Mutex::new(owner));
        s.live.insert(stream.into(), (epoch, owner));
        self.tenant_of.insert(stream.into(), tenant.into());
        Ok(())
    }

    /// The epoch of the owner of `stream` held, if one is.
    pub(super) fn epoch_of(&self, stream: &str) -> Option<u64> {
        self.entry(stream).filter(|(_, live)| *live).map(|(e, _)| e)
    }

    pub(super) fn get(&mut self, stream: &str, epoch: u64) -> Found<T> {
        match self.entry(stream) {
            Some((e, _)) if e > epoch => Found::Fenced(e),
            Some((e, true)) if e == epoch => {
                let s = self.streams(stream).expect("held");
                Found::Held(s.live.get(stream).expect("held").1.clone())
            }
            _ => Found::Reclaim,
        }
    }

    /// The owner of `stream` at `epoch` failed: its client claims again. `fence`: the epoch
    /// the nodes said fences it (its own if they did not), which the epochs below are fenced by.
    pub(super) fn failed(&mut self, stream: &str, epoch: u64, fence: u64) {
        let Some(s) = self.streams(stream) else {
            return;
        };
        if s.live.peek(stream).is_some_and(|(e, _)| *e == epoch) {
            s.live.remove(stream);
            s.gone.insert(stream.into(), fence.max(epoch));
        } else if let Some(e) = s.gone.peek_mut(stream).filter(|e| **e == epoch) {
            *e = fence.max(epoch);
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
