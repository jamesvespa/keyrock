//! Latest-value handoff between pipeline tasks, with two interchangeable
//! implementations selected at runtime (`--handoff`).
//!
//! Both are one-slot conflating channels: a send replaces the current value,
//! a receiver that falls behind sees only the newest state. The difference is
//! the synchronisation primitive:
//!
//! * [`Kind::Watch`] — `tokio::sync::watch`. Value and waiter list live
//!   behind the channel's internal lock; reads (`borrow`) take that lock.
//! * [`Kind::ArcSwap`] — `arc_swap::ArcSwapOption` + a version counter +
//!   `tokio::sync::Notify`. Reads are lock-free (`load_full`), and the writer
//!   never contends with readers on the data itself. Waking parked readers
//!   still goes through `Notify`, which briefly locks its waiter list — the
//!   same class of lock `watch` takes — so "lock-free" here means the *data
//!   handoff*, not the wakeup.
//!
//! Payloads are `Option<Arc<T>>` in both backends so they are
//! apples-to-apples under benchmarks (`benches/handoff.rs`) and so N
//! subscribers clone an `Arc`, not the payload. `None` means "no live value"
//! (e.g. a disconnected feed withdrawing its book).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use futures::future::Either;
use futures::Stream;
use tokio::sync::{watch, Notify};
use tokio_stream::wrappers::WatchStream;

/// Which handoff implementation to use (the `--handoff` flag).
#[derive(clap::ValueEnum, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    /// `tokio::sync::watch`: idiomatic single-slot channel.
    #[default]
    Watch,
    /// `ArcSwap` + `Notify`: lock-free reads and data handoff.
    #[value(name = "arcswap")]
    ArcSwap,
}

/// The sender was dropped and every published value has been observed
/// (mirrors `watch::error::RecvError`).
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("handoff sender dropped")]
pub struct Closed;

/// Create a linked sender/receiver pair backed by `kind`. The channel starts
/// empty: receivers wait for the first send.
pub fn channel<T>(kind: Kind) -> (Sender<T>, Receiver<T>) {
    match kind {
        Kind::Watch => {
            let (tx, rx) = watch::channel(None);
            (
                Sender(SenderInner::Watch(tx)),
                Receiver(ReceiverInner::Watch(rx)),
            )
        }
        Kind::ArcSwap => {
            let slot = Arc::new(Slot {
                value: ArcSwapOption::empty(),
                version: AtomicU64::new(0),
                notify: Notify::new(),
                closed: AtomicBool::new(false),
            });
            let rx = ArcSwapReceiver {
                slot: Arc::clone(&slot),
                seen: 0,
            };
            (
                Sender(SenderInner::ArcSwap(ArcSwapSender(slot))),
                Receiver(ReceiverInner::ArcSwap(rx)),
            )
        }
    }
}

/// Single-producer handle: [`send`](Sender::send) replaces the current value
/// and wakes every waiting receiver. Dropping the sender closes the channel.
pub struct Sender<T>(SenderInner<T>);

enum SenderInner<T> {
    Watch(watch::Sender<Option<Arc<T>>>),
    ArcSwap(ArcSwapSender<T>),
}

impl<T> Sender<T> {
    /// Replace the current value (conflating: an unread previous value is
    /// simply gone) and wake all receivers.
    pub fn send(&self, value: Option<T>) {
        let value = value.map(Arc::new);
        match &self.0 {
            SenderInner::Watch(tx) => {
                tx.send_replace(value);
            }
            SenderInner::ArcSwap(tx) => tx.send(value),
        }
    }
}

/// Receiving handle: cheap to clone, one per consumer task.
pub struct Receiver<T>(ReceiverInner<T>);

enum ReceiverInner<T> {
    Watch(watch::Receiver<Option<Arc<T>>>),
    ArcSwap(ArcSwapReceiver<T>),
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Receiver(match &self.0 {
            ReceiverInner::Watch(rx) => ReceiverInner::Watch(rx.clone()),
            ReceiverInner::ArcSwap(rx) => ReceiverInner::ArcSwap(rx.clone()),
        })
    }
}

impl<T> Receiver<T> {
    /// The latest value, without marking it seen by [`changed`](Self::changed).
    pub fn borrow(&self) -> Option<Arc<T>> {
        match &self.0 {
            ReceiverInner::Watch(rx) => rx.borrow().clone(),
            ReceiverInner::ArcSwap(rx) => rx.slot.value.load_full(),
        }
    }

    /// Wait for a publish this receiver has not yet observed. Multiple
    /// publishes while not waiting conflate into one `Ok`. Returns
    /// [`Closed`] once the sender is dropped *and* the last value has been
    /// observed (a final value sent just before the drop is delivered first).
    pub async fn changed(&mut self) -> Result<(), Closed> {
        match &mut self.0 {
            ReceiverInner::Watch(rx) => rx.changed().await.map_err(|_| Closed),
            ReceiverInner::ArcSwap(rx) => rx.changed().await,
        }
    }

    /// Owned stream of values: the current state is delivered immediately on
    /// first poll (`None` if nothing was ever published), then every
    /// subsequent change (conflated). Ends when the sender is dropped. `None`
    /// items ("no live value") are passed through for the consumer to
    /// interpret. Both backends yield the same items for the same sends.
    pub fn into_stream(self) -> impl Stream<Item = Option<Arc<T>>> + Send
    where
        T: Send + Sync + 'static,
    {
        match self.0 {
            ReceiverInner::Watch(rx) => Either::Left(WatchStream::new(rx)),
            ReceiverInner::ArcSwap(mut rx) => {
                rx.mark_changed();
                Either::Right(futures::stream::unfold(rx, |mut rx| async move {
                    rx.changed()
                        .await
                        .ok()
                        .map(|()| (rx.slot.value.load_full(), rx))
                }))
            }
        }
    }
}

/// Shared state of the ArcSwap backend.
struct Slot<T> {
    value: ArcSwapOption<T>,
    /// 0 = nothing ever sent; bumped after every store. Receivers compare
    /// against their `seen` counter — monotonic, so no ABA hazard.
    version: AtomicU64,
    notify: Notify,
    closed: AtomicBool,
}

impl<T> Slot<T> {
    /// Load `closed` then `version` — in that order. `closed` is sticky and
    /// stored (Release) after the final send's version bump, so observing it
    /// guarantees the version load below sees that publish (delivered before
    /// `Closed` — watch parity). The reverse order can swallow a final value
    /// racing the sender drop; see `final_send_racing_drop_is_never_lost`.
    fn state(&self) -> (bool, u64) {
        let closed = self.closed.load(Ordering::Acquire);
        (closed, self.version.load(Ordering::Acquire))
    }
}

struct ArcSwapSender<T>(Arc<Slot<T>>);

impl<T> ArcSwapSender<T> {
    fn send(&self, value: Option<Arc<T>>) {
        self.0.value.store(value);
        // Release: a receiver that observes this bump also observes the
        // store above.
        self.0.version.fetch_add(1, Ordering::AcqRel);
        self.0.notify.notify_waiters();
    }
}

impl<T> Drop for ArcSwapSender<T> {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.notify.notify_waiters();
    }
}

struct ArcSwapReceiver<T> {
    slot: Arc<Slot<T>>,
    /// Version of the last publish this handle observed via `changed`.
    seen: u64,
}

impl<T> Clone for ArcSwapReceiver<T> {
    fn clone(&self) -> Self {
        Self {
            slot: Arc::clone(&self.slot),
            seen: self.seen,
        }
    }
}

impl<T> ArcSwapReceiver<T> {
    /// Make the next [`changed`](Self::changed) resolve immediately with the
    /// current state (the arcswap analogue of `watch::Receiver::mark_changed`).
    fn mark_changed(&mut self) {
        self.seen = self.slot.version.load(Ordering::Acquire).wrapping_sub(1);
    }

    /// `notify_waiters` stores no permit and wakes only *currently
    /// registered* waiters, so the order here is load-bearing: register
    /// (`enable`) first, *then* check state. Any send that lands after our
    /// version load necessarily calls `notify_waiters` after our
    /// registration, so it cannot be lost.
    async fn changed(&mut self) -> Result<(), Closed> {
        // Fast path: a publish is already pending — no waiter registration
        // (and `closed` is irrelevant until everything sent was observed).
        let version = self.slot.version.load(Ordering::Acquire);
        if version != self.seen {
            self.seen = version;
            return Ok(());
        }
        let mut notified = std::pin::pin!(self.slot.notify.notified());
        loop {
            notified.as_mut().enable();
            let (closed, version) = self.slot.state();
            if version != self.seen {
                self.seen = version;
                return Ok(());
            }
            if closed {
                return Err(Closed);
            }
            notified.as_mut().await;
            notified.set(self.slot.notify.notified());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use futures::StreamExt;
    use tokio::time::timeout;

    const BOTH: [Kind; 2] = [Kind::Watch, Kind::ArcSwap];
    const TICK: Duration = Duration::from_millis(50);
    const WAIT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn borrow_is_none_before_first_send() {
        for kind in BOTH {
            let (_tx, rx) = channel::<u32>(kind);
            assert_eq!(rx.borrow(), None, "{kind:?}");
        }
    }

    #[tokio::test]
    async fn changed_waits_for_first_send() {
        for kind in BOTH {
            let (_tx, mut rx) = channel::<u32>(kind);
            let pending = timeout(TICK, rx.changed()).await;
            assert!(
                pending.is_err(),
                "{kind:?}: changed() on a fresh channel must wait"
            );
        }
    }

    #[tokio::test]
    async fn delivers_current_value_on_subscribe() {
        for kind in BOTH {
            let (tx, rx) = channel::<u32>(kind);
            tx.send(Some(7));
            let mut stream = Box::pin(rx.into_stream());
            let first = timeout(WAIT, stream.next()).await.expect("timed out");
            assert_eq!(first.flatten().as_deref(), Some(&7), "{kind:?}");
        }
    }

    #[tokio::test]
    async fn conflates_to_latest() {
        for kind in BOTH {
            let (tx, mut rx) = channel::<u32>(kind);
            for v in 1..=5 {
                tx.send(Some(v));
            }
            timeout(WAIT, rx.changed())
                .await
                .expect("timed out")
                .unwrap();
            assert_eq!(rx.borrow().as_deref(), Some(&5), "{kind:?}");
            // All five sends were consumed by one changed(); no phantom
            // wakeups may be queued.
            let pending = timeout(TICK, rx.changed()).await;
            assert!(pending.is_err(), "{kind:?}: expected no further change");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_lost_wakeup_under_stress() {
        for kind in BOTH {
            let (tx, mut rx) = channel::<u32>(kind);
            let reader = tokio::spawn(async move {
                let mut last = 0u32;
                while rx.changed().await.is_ok() {
                    let v = *rx.borrow().expect("value after change");
                    // A send can land between the wake and the borrow, so the
                    // same (newest) value may be observed twice — never an
                    // older one.
                    assert!(
                        v >= last,
                        "observed values must not decrease: {v} after {last}"
                    );
                    last = v;
                }
                last
            });
            for v in 1..=1000 {
                tx.send(Some(v));
                if v % 10 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            drop(tx);
            let last = timeout(WAIT, reader).await.expect("timed out").unwrap();
            assert_eq!(last, 1000, "{kind:?}: final value must always be observed");
        }
    }

    #[tokio::test]
    async fn stream_yields_initial_none_before_first_send() {
        // Both backends must agree: a stream over a never-sent channel
        // yields the current state (`None`) once, then ends on sender drop.
        for kind in BOTH {
            let (tx, rx) = channel::<u32>(kind);
            let mut stream = Box::pin(rx.into_stream());
            let first = timeout(WAIT, stream.next()).await.expect("timed out");
            assert_eq!(first, Some(None), "{kind:?}: initial state is 'no value'");
            drop(tx);
            let end = timeout(WAIT, stream.next()).await.expect("timed out");
            assert!(end.is_none(), "{kind:?}: stream must end after drop");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn final_send_racing_drop_is_never_lost() {
        // Regression smoke test (probabilistic, not a proof): the arcswap
        // changed() used to load `version` before `closed`, so a value sent
        // immediately before the sender dropped could be swallowed by
        // Err(Closed) under this interleaving.
        for kind in BOTH {
            for _ in 0..100 {
                let (tx, mut rx) = channel::<u32>(kind);
                let reader = tokio::spawn(async move {
                    let mut got = None;
                    while rx.changed().await.is_ok() {
                        got = rx.borrow().as_deref().copied();
                    }
                    got
                });
                // spawn_blocking: a distinct OS thread, so the send + drop
                // truly race the parked reader.
                tokio::task::spawn_blocking(move || tx.send(Some(42)))
                    .await
                    .unwrap();
                let got = timeout(WAIT, reader).await.expect("timed out").unwrap();
                assert_eq!(got, Some(42), "{kind:?}: final value lost at close");
            }
        }
    }

    #[tokio::test]
    async fn closed_on_sender_drop() {
        for kind in BOTH {
            // A pending changed() wakes with Closed when the sender drops.
            let (tx, mut rx) = channel::<u32>(kind);
            let waiter = tokio::spawn(async move { rx.changed().await });
            tokio::task::yield_now().await;
            drop(tx);
            let res = timeout(WAIT, waiter).await.expect("timed out").unwrap();
            assert_eq!(res, Err(Closed), "{kind:?}");

            // A value sent just before the drop is still delivered first.
            let (tx, mut rx) = channel::<u32>(kind);
            tx.send(Some(9));
            drop(tx);
            timeout(WAIT, rx.changed())
                .await
                .expect("timed out")
                .unwrap();
            assert_eq!(rx.borrow().as_deref(), Some(&9), "{kind:?}");
            assert_eq!(rx.changed().await, Err(Closed), "{kind:?}");
        }
    }

    #[tokio::test]
    async fn stream_terminates_on_sender_drop() {
        for kind in BOTH {
            let (tx, rx) = channel::<u32>(kind);
            tx.send(Some(1));
            drop(tx);
            let items: Vec<_> = timeout(WAIT, rx.into_stream().collect())
                .await
                .expect("timed out");
            assert_eq!(
                items.into_iter().flatten().map(|a| *a).collect::<Vec<_>>(),
                vec![1],
                "{kind:?}"
            );
        }
    }
}
