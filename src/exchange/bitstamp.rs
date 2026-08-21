//! Bitstamp websocket API v2, `order_book_<symbol>` channel.
//!
//! After an explicit subscribe handshake the channel pushes full top-100
//! snapshots on every book change. Frames arrive in an envelope whose `event`
//! field distinguishes book data from protocol chatter; the payload is only
//! parsed for `data` events (via `RawValue`, so chatter costs one shallow
//! scan). Bitstamp may ask clients to reconnect with `bts:request_reconnect`.

use arrayvec::ArrayVec;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{de_levels, snapshot_from, ExchangeFeed, FeedEvent, RawLevel};
use crate::types::{Exchange, FEED_DEPTH};

pub struct Bitstamp;

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    event: &'a str,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct OrderBookData {
    #[serde(deserialize_with = "de_levels")]
    bids: ArrayVec<RawLevel, FEED_DEPTH>,
    #[serde(deserialize_with = "de_levels")]
    asks: ArrayVec<RawLevel, FEED_DEPTH>,
}

impl ExchangeFeed for Bitstamp {
    const EXCHANGE: Exchange = Exchange::Bitstamp;

    fn ws_url(_symbol: &str) -> String {
        "wss://ws.bitstamp.net".to_string()
    }

    fn subscribe_message(symbol: &str) -> Option<String> {
        Some(format!(
            r#"{{"event":"bts:subscribe","data":{{"channel":"order_book_{symbol}"}}}}"#
        ))
    }

    fn parse(text: &str) -> Result<FeedEvent, serde_json::Error> {
        let envelope: Envelope = serde_json::from_str(text)?;
        match envelope.event {
            "data" => {
                let Some(data) = envelope.data else {
                    return Ok(FeedEvent::Ignore);
                };
                let book: OrderBookData = serde_json::from_str(data.get())?;
                Ok(FeedEvent::Book(snapshot_from(
                    Self::EXCHANGE,
                    &book.bids,
                    &book.asks,
                )))
            }
            "bts:request_reconnect" => Ok(FeedEvent::Reconnect),
            // bts:subscription_succeeded, bts:heartbeat, ...
            _ => Ok(FeedEvent::Ignore),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_order_book_event() {
        let text = std::fs::read_to_string("tests/fixtures/bitstamp_order_book.json").unwrap();
        let FeedEvent::Book(snap) = Bitstamp::parse(&text).unwrap() else {
            panic!("expected a book event");
        };
        // Bitstamp sends 100 levels; we keep the best FEED_DEPTH.
        assert_eq!(snap.bids.len(), FEED_DEPTH);
        assert_eq!(snap.asks.len(), FEED_DEPTH);
        assert!(snap.bids[0].price > snap.bids[19].price);
        assert!(snap.asks[0].price < snap.asks[19].price);
        assert!(snap.bids[0].price < snap.asks[0].price);
        assert!(snap.bids.iter().all(|l| l.exchange == Exchange::Bitstamp));
    }

    #[test]
    fn ignores_protocol_chatter() {
        let ack =
            r#"{"event":"bts:subscription_succeeded","channel":"order_book_ethbtc","data":{}}"#;
        assert!(matches!(Bitstamp::parse(ack), Ok(FeedEvent::Ignore)));
    }

    #[test]
    fn honours_reconnect_request() {
        let msg = r#"{"event":"bts:request_reconnect","channel":"","data":""}"#;
        assert!(matches!(Bitstamp::parse(msg), Ok(FeedEvent::Reconnect)));
    }
}
