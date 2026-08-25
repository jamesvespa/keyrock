//! Exchange websocket feeds.
//!
//! Each exchange implements [`ExchangeFeed`] (URL, optional subscribe
//! handshake, frame parsing); [`run_feed`] provides the shared connect /
//! read / reconnect-with-backoff loop. Parsed snapshots are published into a
//! latest-value handoff channel ([`crate::handoff`]): a single-slot,
//! conflating handoff, so a slow merger never causes a queue to build up
//! behind a fast feed.

pub mod binance;
pub mod bitstamp;

use std::time::Duration;

use arrayvec::ArrayVec;
use futures::{SinkExt, StreamExt};
use serde::de::{self, Deserializer, IgnoredAny, SeqAccess, Visitor};
use tokio::time::Instant;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::types::{parse_fixed, BookSnapshot, Exchange, Level, Px, Qty, FEED_DEPTH};

/// Latest-snapshot channel from one exchange feed. `None` means "no live
/// book" (not yet connected, or disconnected — never advertise stale levels).
pub type FeedTx = crate::handoff::Sender<BookSnapshot>;
pub type FeedRx = crate::handoff::Receiver<BookSnapshot>;

/// Outcome of parsing one websocket text frame.
///
/// `Book` is ~1 KB but lives only on the stack for one hop; boxing it would
/// trade that memcpy for a per-frame heap allocation.
#[allow(clippy::large_enum_variant)]
pub enum FeedEvent {
    Book(BookSnapshot),
    /// Protocol chatter (subscription acks, heartbeats).
    Ignore,
    /// The server asked us to reconnect (Bitstamp `bts:request_reconnect`).
    Reconnect,
}

pub trait ExchangeFeed {
    const EXCHANGE: Exchange;

    /// Websocket URL for the given (lowercase) symbol.
    fn ws_url(symbol: &str) -> String;

    /// Message to send after connecting, if the exchange requires a subscribe
    /// handshake.
    fn subscribe_message(symbol: &str) -> Option<String>;

    /// Parse one text frame.
    fn parse(text: &str) -> Result<FeedEvent, serde_json::Error>;
}

const BACKOFF_INITIAL: Duration = Duration::from_millis(250);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A connection that lived this long resets the backoff.
const BACKOFF_RESET_AFTER: Duration = Duration::from_secs(60);

/// Drive one exchange feed forever: connect, stream snapshots into `tx`,
/// reconnect with exponential backoff on any failure.
pub async fn run_feed<F: ExchangeFeed>(symbol: String, tx: FeedTx) {
    let exchange = F::EXCHANGE.name();
    let mut backoff = BACKOFF_INITIAL;
    loop {
        let connected_at = Instant::now();
        match connect_and_stream::<F>(&symbol, &tx).await {
            Ok(()) => info!(exchange, "connection closed, reconnecting"),
            Err(err) => warn!(exchange, %err, "feed error, reconnecting"),
        }
        // While disconnected our book is unknown: withdraw it from the merge.
        tx.send(None);

        if connected_at.elapsed() >= BACKOFF_RESET_AFTER {
            backoff = BACKOFF_INITIAL;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

async fn connect_and_stream<F: ExchangeFeed>(
    symbol: &str,
    tx: &FeedTx,
) -> Result<(), Box<tokio_tungstenite::tungstenite::Error>> {
    let exchange = F::EXCHANGE.name();
    let (mut ws, _) = connect_async(F::ws_url(symbol)).await?;
    if let Some(msg) = F::subscribe_message(symbol) {
        ws.send(Message::Text(msg)).await?;
    }
    info!(exchange, symbol, "connected");

    while let Some(msg) = ws.next().await {
        match msg? {
            Message::Text(text) => match F::parse(&text) {
                Ok(FeedEvent::Book(mut snapshot)) => {
                    snapshot.ensure_sorted();
                    tx.send(Some(snapshot));
                }
                Ok(FeedEvent::Ignore) => {}
                Ok(FeedEvent::Reconnect) => {
                    info!(exchange, "server requested reconnect");
                    return Ok(());
                }
                Err(err) => warn!(exchange, %err, "skipping unparseable frame"),
            },
            Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
            Message::Close(_) => break,
            _ => {}
        }
    }
    Ok(())
}

/// One `[price, amount]` pair as sent by both exchanges, already fixed-point.
#[derive(Clone, Copy, Debug)]
pub struct RawLevel {
    pub price: Px,
    pub qty: Qty,
}

impl RawLevel {
    pub fn tag(self, exchange: Exchange) -> Level {
        Level {
            price: self.price,
            qty: self.qty,
            exchange,
        }
    }
}

/// Deserialize a JSON array of `["price", "amount"]` string pairs straight
/// into a fixed-capacity array of fixed-point levels — no intermediate `Vec`,
/// no `String`s, no `f64`. Levels beyond [`FEED_DEPTH`] are skipped (Bitstamp
/// sends 100 per side; we only ever need the best 20 to build a top-10 merge
/// of two books).
pub fn de_levels<'de, D>(deserializer: D) -> Result<ArrayVec<RawLevel, FEED_DEPTH>, D::Error>
where
    D: Deserializer<'de>,
{
    struct LevelsVisitor;

    impl<'de> Visitor<'de> for LevelsVisitor {
        type Value = ArrayVec<RawLevel, FEED_DEPTH>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an array of [price, amount] string pairs")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut levels = ArrayVec::new();
            while !levels.is_full() {
                let Some((price, qty)) = seq.next_element::<(&str, &str)>()? else {
                    return Ok(levels);
                };
                let price = parse_fixed(price)
                    .ok_or_else(|| de::Error::custom(format!("invalid price {price:?}")))?;
                let qty = parse_fixed(qty)
                    .ok_or_else(|| de::Error::custom(format!("invalid amount {qty:?}")))?;
                levels.push(RawLevel {
                    price: Px(price),
                    qty: Qty(qty),
                });
            }
            // Drain the rest of the (longer) array without materialising it.
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(levels)
        }
    }

    deserializer.deserialize_seq(LevelsVisitor)
}

/// Captured websocket frames used by tests and benches (crate-root relative).
#[doc(hidden)]
pub const BINANCE_FIXTURE: &str = "tests/fixtures/binance_depth20.json";
#[doc(hidden)]
pub const BITSTAMP_FIXTURE: &str = "tests/fixtures/bitstamp_order_book.json";

/// Parse a captured websocket frame from `path` into a [`BookSnapshot`].
/// Test/bench helper; panics on any failure.
#[doc(hidden)]
pub fn fixture_book<F: ExchangeFeed>(path: &str) -> BookSnapshot {
    let text = std::fs::read_to_string(path).expect("read fixture");
    match F::parse(&text).expect("parse fixture") {
        FeedEvent::Book(snap) => snap,
        _ => panic!("fixture is not a book frame"),
    }
}

/// Build a tagged [`BookSnapshot`] from raw parsed sides.
pub fn snapshot_from(exchange: Exchange, bids: &[RawLevel], asks: &[RawLevel]) -> BookSnapshot {
    let mut snap = BookSnapshot::default();
    snap.bids.extend(bids.iter().map(|l| l.tag(exchange)));
    snap.asks.extend(asks.iter().map(|l| l.tag(exchange)));
    snap
}
