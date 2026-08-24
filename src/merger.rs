//! The merger task: single owner of "latest snapshot per exchange".
//!
//! Wakes on any feed change, merges the latest snapshots, and publishes the
//! resulting proto `Summary` into an output handoff channel that every gRPC
//! subscriber streams from. Because both hops are latest-value channels, a
//! burst of feed updates or a slow subscriber can never queue up stale books:
//! consumers always see the newest state (bounded latency, which is the
//! behaviour you want from a price feed).

use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, MissedTickBehavior};
use tracing::error;

use crate::exchange::FeedRx;
use crate::handoff;
use crate::merge::{merge, MergedBook};
use crate::proto::{Level as ProtoLevel, Summary};
use crate::types::{fixed_to_f64, BookSnapshot, SCALE};

pub type SummaryTx = handoff::Sender<Summary>;
pub type SummaryRx = handoff::Receiver<Summary>;

/// One feed input tracked by the merger.
struct Feed {
    rx: FeedRx,
    /// When the current value was received; used for the staleness cut-off.
    updated_at: Instant,
    /// Set when the feed task has gone away entirely (sender dropped).
    closed: bool,
}

impl Feed {
    fn new(rx: FeedRx) -> Self {
        Self {
            rx,
            updated_at: Instant::now(),
            closed: false,
        }
    }

    /// The feed's current book, unless it is closed or stale.
    fn book(&self, now: Instant, staleness: Duration) -> Option<Arc<BookSnapshot>> {
        if self.closed || now.duration_since(self.updated_at) > staleness {
            return None;
        }
        self.rx.borrow()
    }
}

/// Run until both feed senders are dropped (in practice: forever).
///
/// `staleness` guards against a connection that hangs without closing: a book
/// with no update for that long is withdrawn from the merge.
pub async fn run_merger(a: FeedRx, b: FeedRx, out: SummaryTx, staleness: Duration) {
    let mut feeds = [Feed::new(a), Feed::new(b)];
    let mut ticker = tokio::time::interval(staleness / 2);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut last_published: Option<Summary> = None;

    loop {
        {
            let (a_open, b_open) = (!feeds[0].closed, !feeds[1].closed);
            let [a, b] = &mut feeds;
            tokio::select! {
                res = a.rx.changed(), if a_open => mark(a, res),
                res = b.rx.changed(), if b_open => mark(b, res),
                _ = ticker.tick() => {} // re-evaluate staleness
            }
        }
        if feeds.iter().all(|f| f.closed) {
            error!("all exchange feeds closed, merger stopping");
            return;
        }

        let now = Instant::now();
        let books = [feeds[0].book(now, staleness), feeds[1].book(now, staleness)];
        let refs: Vec<&BookSnapshot> = books.iter().flatten().map(|a| a.as_ref()).collect();
        let summary = to_summary(&merge(&refs));

        // Don't publish the empty book at startup — subscribers wait for real
        // data. (Becoming empty after having data is a real event: it tells
        // subscribers the liquidity they saw is gone.)
        if last_published.is_none() && summary.bids.is_empty() && summary.asks.is_empty() {
            continue;
        }
        // The handoff notifies on every send; skip no-op publishes so
        // subscribers only wake on actual book changes (and staleness ticks
        // stay silent).
        if last_published.as_ref() != Some(&summary) {
            last_published = Some(summary.clone());
            out.send(Some(summary));
        }
    }
}

fn mark(feed: &mut Feed, res: Result<(), handoff::Closed>) {
    match res {
        Ok(()) => feed.updated_at = Instant::now(),
        Err(_) => feed.closed = true,
    }
}

/// Convert to the wire type. This is the single place floats appear — the
/// (given) proto schema mandates `double` — and the only per-update heap
/// allocation in the pipeline.
pub fn to_summary(book: &MergedBook) -> Summary {
    let to_proto = |levels: &[crate::types::Level]| -> Vec<ProtoLevel> {
        levels
            .iter()
            .map(|l| ProtoLevel {
                exchange: l.exchange.name().to_string(),
                price: fixed_to_f64(l.price.0),
                amount: fixed_to_f64(l.qty.0),
            })
            .collect()
    };
    Summary {
        // Undefined (a side is empty) is encoded as 0.0; proto3 doubles have
        // no optionality and NaN is hostile to downstream consumers.
        spread: book
            .spread()
            .map(|s| s as f64 / SCALE as f64)
            .unwrap_or(0.0),
        bids: to_proto(&book.bids),
        asks: to_proto(&book.asks),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge::merge;
    use crate::types::{Exchange, Level, Px, Qty};

    #[test]
    fn summary_converts_fixed_point_exactly() {
        let mut snap = BookSnapshot::default();
        snap.bids.push(Level {
            price: Px(6_823_311),  // 0.06823311
            qty: Qty(150_000_000), // 1.5
            exchange: Exchange::Binance,
        });
        snap.asks.push(Level {
            price: Px(6_823_411),
            qty: Qty(50_000_000),
            exchange: Exchange::Bitstamp,
        });
        let summary = to_summary(&merge(&[&snap]));
        assert_eq!(summary.bids[0].price, 0.06823311);
        assert_eq!(summary.bids[0].amount, 1.5);
        assert_eq!(summary.bids[0].exchange, "binance");
        assert_eq!(summary.spread, 0.000001);
    }

    #[test]
    fn empty_book_has_zero_spread() {
        let summary = to_summary(&MergedBook::default());
        assert_eq!(summary.spread, 0.0);
        assert!(summary.bids.is_empty() && summary.asks.is_empty());
    }
}
