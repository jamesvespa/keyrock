//! Binance partial-book depth stream.
//!
//! `<symbol>@depth20@100ms` pushes a self-contained top-20 snapshot every
//! 100 ms. Compared with the `@depth` *diff* stream this trades ~100 ms of
//! update granularity for a much simpler and more robust pipeline: no REST
//! snapshot bootstrap, no sequence-number resync, and every frame is
//! internally consistent. For a top-10-of-two-books aggregate the snapshot
//! stream is the right tool; the diff-stream upgrade path is discussed in the
//! README.

use arrayvec::ArrayVec;
use serde::Deserialize;

use super::{de_levels, snapshot_from, ExchangeFeed, FeedEvent, RawLevel};
use crate::types::{Exchange, FEED_DEPTH};

pub struct Binance;

#[derive(Deserialize)]
struct DepthSnapshot {
    #[serde(deserialize_with = "de_levels")]
    bids: ArrayVec<RawLevel, FEED_DEPTH>,
    #[serde(deserialize_with = "de_levels")]
    asks: ArrayVec<RawLevel, FEED_DEPTH>,
}

impl ExchangeFeed for Binance {
    const EXCHANGE: Exchange = Exchange::Binance;

    fn ws_url(symbol: &str) -> String {
        format!("wss://stream.binance.com:9443/ws/{symbol}@depth20@100ms")
    }

    fn subscribe_message(_symbol: &str) -> Option<String> {
        None // subscription is encoded in the URL
    }

    fn parse(text: &str) -> Result<FeedEvent, serde_json::Error> {
        let depth: DepthSnapshot = serde_json::from_str(text)?;
        Ok(FeedEvent::Book(snapshot_from(
            Self::EXCHANGE,
            &depth.bids,
            &depth.asks,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{fixed_to_f64, Px};

    #[test]
    fn parses_depth_snapshot() {
        let text = std::fs::read_to_string("tests/fixtures/binance_depth20.json").unwrap();
        let FeedEvent::Book(snap) = Binance::parse(&text).unwrap() else {
            panic!("expected a book event");
        };
        assert_eq!(snap.bids.len(), 20);
        assert_eq!(snap.asks.len(), 20);
        assert!(snap.bids[0].price >= snap.bids[19].price);
        assert!(snap.asks[0].price <= snap.asks[19].price);
        assert!(snap.bids[0].price < snap.asks[0].price);
        assert!(snap.bids.iter().all(|l| l.exchange == Exchange::Binance));
        // Spot-check exact fixed-point parsing against the fixture's first bid.
        let first_bid: serde_json::Value = serde_json::from_str(&text).unwrap();
        let price_str = first_bid["bids"][0][0].as_str().unwrap();
        assert_eq!(
            fixed_to_f64(snap.bids[0].price.0),
            price_str.parse::<f64>().unwrap()
        );
        assert_eq!(
            snap.bids[0].price,
            Px(crate::types::parse_fixed(price_str).unwrap())
        );
    }

    #[test]
    fn rejects_garbage() {
        assert!(Binance::parse("not json").is_err());
        assert!(Binance::parse(r#"{"bids": [["x","1"]], "asks": []}"#).is_err());
    }
}
