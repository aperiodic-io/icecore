//! A connection's live feeds: admission by one rule, for the node's listener and the gateway's.
use super::*;
use std::future::Future;

/// A connection's live feeds. Each is a task that lives as long as its connection, so a
/// connection carries a bounded number (`MAX_FEEDS_PER_CONN`); the feeds of several streams
/// are open by request id, and a change of one's set (`Kind::SubscribeMany` on its id) goes to
/// it before any admission, so it works at the limit. The feeds end with the connection: the
/// tasks are dropped with this, not when one next has a batch to send (a feed of an idle
/// stream would never find out).
pub struct Feeds {
    limit: usize,
    room: Arc<Semaphore>,
    tasks: tokio::task::JoinSet<()>,
    many: HashMap<u64, mpsc::Sender<Frame>>,
}

/// How many changes of a many-stream feed's set wait for it: its reader waits for room beyond
/// that, and reads no next frame until then.
const CHANGES: usize = 16;

impl Feeds {
    pub fn new(limit: usize) -> Feeds {
        Feeds {
            limit,
            room: Arc::new(Semaphore::new(limit)),
            tasks: Default::default(),
            many: HashMap::new(),
        }
    }

    /// `f` if it is not a change of an open many-stream feed's set; else sent to that feed
    /// (its feed reads them in order; one that ended takes none), and none.
    pub async fn change(&mut self, f: Frame) -> Option<Frame> {
        if f.kind != Kind::SubscribeMany {
            return Some(f);
        }
        let Some(open) = self.many.get(&f.req_id).filter(|c| !c.is_closed()) else {
            return Some(f);
        };
        let _ = open.send(f).await;
        None
    }

    /// Starts the feed `f` asks for (`Kind::Subscribe`, or `Kind::SubscribeMany`: then it is
    /// open for changes by its id) as `run(f, its changes)`, or tells `tx`, on its id, that
    /// the connection carries too many.
    pub async fn start<Fut>(
        &mut self,
        f: Frame,
        tx: &Out,
        run: impl FnOnce(Frame, mpsc::Receiver<Frame>) -> Fut,
    ) where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let id = f.req_id;
        let Ok(permit) = self.room.clone().try_acquire_owned() else {
            let said = format!("more than {} live feeds on a connection", self.limit);
            let _ = tx
                .send(Frame::new(Kind::Error, id, Bytes::from(said)), &mut None)
                .await;
            return;
        };
        // (those that ended)
        self.many.retain(|_, c| !c.is_closed());
        while self.tasks.try_join_next().is_some() {}
        let (to, changes) = mpsc::channel(CHANGES);
        if f.kind == Kind::SubscribeMany {
            self.many.insert(id, to);
        }
        let feed = run(f, changes);
        self.tasks.spawn(async move {
            feed.await;
            drop(permit);
        });
    }

    /// Ends every feed, and waits for them (a drain: nothing it sends is left to write).
    pub async fn shutdown(&mut self) {
        self.many.clear();
        self.tasks.shutdown().await;
    }
}

#[cfg(test)]
mod props_feeds {
    use super::*;

    fn frame(kind: Kind, id: u64) -> Frame {
        Frame::new(kind, id, Bytes::new())
    }

    /// A feed that holds its place until told to end, and counts the changes it is sent.
    fn holding(
        seen: Arc<AtomicUsize>,
        end: oneshot::Receiver<()>,
    ) -> impl FnOnce(Frame, mpsc::Receiver<Frame>) -> BoxFuture<'static, ()> {
        move |_, mut changes| {
            Box::pin(async move {
                let mut end = end;
                loop {
                    tokio::select! {
                        _ = &mut end => return,
                        Some(_) = changes.recv() => { seen.fetch_add(1, Ordering::SeqCst); }
                    }
                }
            })
        }
    }

    /// Why: a connection's live feeds are tasks that live as long as it does, so it carries a
    /// bounded number: past it a feed is told so, on its own request id, and a feed that ended
    /// leaves its place to the next (audit 2026-12-10, "Unify per-connection feed admission":
    /// the node's listener and the gateway's admit by this one rule).
    #[tokio::test]
    async fn a_feed_past_the_limit_is_refused_by_its_id_and_an_ended_one_leaves_its_place() {
        let (to, mut out) = mpsc::channel(8);
        let tx = Out::from(to);
        let mut feeds = Feeds::new(2);
        let seen = Arc::new(AtomicUsize::new(0));
        let (ends, held): (Vec<_>, Vec<_>) = (0..2).map(|_| oneshot::channel::<()>()).unzip();
        for (i, end) in held.into_iter().enumerate() {
            let f = frame(Kind::Subscribe, 10 + i as u64);
            feeds.start(f, &tx, holding(seen.clone(), end)).await;
        }
        feeds
            .start(frame(Kind::Subscribe, 12), &tx, |_, _| Box::pin(async {}))
            .await;
        let refused = out.recv().await.unwrap();
        assert_eq!((refused.kind, refused.req_id), (Kind::Error, 12));
        assert_eq!(
            refused.body,
            Bytes::from("more than 2 live feeds on a connection")
        );
        // (one ends: its place is free)
        let mut ends = ends.into_iter();
        let _ = ends.next().unwrap().send(());
        let end = crate::clock::now() + Duration::from_secs(5);
        let started = Arc::new(AtomicUsize::new(0));
        while started.load(Ordering::SeqCst) == 0 {
            assert!(
                crate::clock::now() < end,
                "an ended feed's place was not freed"
            );
            let s = started.clone();
            feeds
                .start(frame(Kind::Subscribe, 13), &tx, move |_, _| {
                    Box::pin(async move {
                        s.fetch_add(1, Ordering::SeqCst);
                    })
                })
                .await;
            while let Ok(e) = out.try_recv() {
                assert_eq!(e.kind, Kind::Error);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // (and a shutdown ends the one still held, whatever it is waiting for)
        feeds.shutdown().await;
        assert!(
            ends.next().unwrap().is_closed(),
            "a feed outlived the shutdown"
        );
    }

    /// Why: a change of an open many-stream feed's set is sent to that feed before any
    /// admission, so it works at the limit; a frame that is none comes back; a feed whose
    /// task ended is no feed to change, and its request id starts a new one.
    #[tokio::test]
    async fn a_change_of_an_open_many_feed_is_sent_to_it_at_the_limit_and_to_no_other() {
        let (to, mut out) = mpsc::channel(8);
        let tx = Out::from(to);
        let mut feeds = Feeds::new(2);
        let seen = Arc::new(AtomicUsize::new(0));
        let (end, held) = oneshot::channel::<()>();
        feeds
            .start(
                frame(Kind::SubscribeMany, 7),
                &tx,
                holding(seen.clone(), held),
            )
            .await;
        // (another starts beside it, and the first stays open: a start lets go of the ended only)
        let (_other, held_other) = oneshot::channel::<()>();
        feeds
            .start(
                frame(Kind::SubscribeMany, 8),
                &tx,
                holding(seen.clone(), held_other),
            )
            .await;
        // at the limit now: a change is taken, whatever the room
        assert!(feeds.change(frame(Kind::SubscribeMany, 7)).await.is_none());
        // the request of a feed of one stream, or of an id no feed has, is not a change
        assert!(feeds.change(frame(Kind::Subscribe, 7)).await.is_some());
        assert!(feeds.change(frame(Kind::SubscribeMany, 9)).await.is_some());
        let at = crate::clock::now() + Duration::from_secs(5);
        while seen.load(Ordering::SeqCst) < 1 {
            assert!(crate::clock::now() < at, "the feed was not sent the change");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(out.try_recv().is_err(), "a change was refused as a feed");
        // (it ends: its id is no open feed, and a new one is admitted in its place)
        let _ = end.send(());
        let at = crate::clock::now() + Duration::from_secs(5);
        loop {
            if feeds.change(frame(Kind::SubscribeMany, 7)).await.is_some() {
                break;
            }
            assert!(
                crate::clock::now() < at,
                "an ended feed still takes changes"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
