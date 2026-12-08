//! The HTTP door's connections, around hyper's: one an answer's body can cut (`Cut`), on a
//! socket whose writes are bounded in time (`icecore_node::stalled::Stalled`).
use std::sync::Arc;
use tokio::sync::Notify;

/// A connection's cut, in each of its requests' extensions: a body that cannot end as it
/// should (`proxy`: the copy of an answer let go of an agent left behind) cuts its
/// connection, which ends with no end of the answer and gives back its place among the door's.
#[derive(Clone, Default)]
pub(crate) struct Cut(Arc<Notify>);

impl Cut {
    pub(crate) fn cut(&self) {
        self.0.notify_one();
    }

    /// `served`, until the connection is cut (its connection then dropped).
    pub(crate) async fn or<E>(&self, served: impl Future<Output = Result<(), E>>) -> Result<(), E> {
        tokio::select! {
            r = served => r,
            () = self.0.notified() => Ok(()),
        }
    }
}
