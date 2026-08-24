//! End-to-end integration test: inject exchange snapshots into the pipeline
//! (feeds → merger → gRPC server) and assert what a real tonic client
//! receives, including a follow-up update. Runs once per handoff backend.

use std::time::Duration;

use tokio_stream::wrappers::TcpListenerStream;

use orderbook_aggregator::exchange::{
    binance::Binance, bitstamp::Bitstamp, ExchangeFeed, FeedEvent,
};
use orderbook_aggregator::grpc::AggregatorService;
use orderbook_aggregator::handoff::{self, Kind};
use orderbook_aggregator::merger::run_merger;
use orderbook_aggregator::proto::orderbook_aggregator_client::OrderbookAggregatorClient;
use orderbook_aggregator::proto::Empty;
use orderbook_aggregator::types::{BookSnapshot, Px};

fn fixture_book<F: ExchangeFeed>(path: &str) -> BookSnapshot {
    let text = std::fs::read_to_string(path).unwrap();
    match F::parse(&text).unwrap() {
        FeedEvent::Book(snap) => snap,
        _ => panic!("fixture is not a book frame"),
    }
}

#[tokio::test]
async fn streams_merged_summaries_watch() {
    streams_merged_summaries(Kind::Watch).await;
}

#[tokio::test]
async fn streams_merged_summaries_arcswap() {
    streams_merged_summaries(Kind::ArcSwap).await;
}

async fn streams_merged_summaries(kind: Kind) {
    let (binance_tx, binance_rx) = handoff::channel(kind);
    let (bitstamp_tx, bitstamp_rx) = handoff::channel(kind);
    let (summary_tx, summary_rx) = handoff::channel(kind);
    tokio::spawn(run_merger(
        binance_rx,
        bitstamp_rx,
        summary_tx,
        Duration::from_secs(60),
    ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(AggregatorService::server(summary_rx))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let binance_book = fixture_book::<Binance>("tests/fixtures/binance_depth20.json");
    let bitstamp_book = fixture_book::<Bitstamp>("tests/fixtures/bitstamp_order_book.json");
    binance_tx.send(Some(binance_book.clone()));
    bitstamp_tx.send(Some(bitstamp_book.clone()));

    let mut client = OrderbookAggregatorClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let mut stream = client.book_summary(Empty {}).await.unwrap().into_inner();

    let summary = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("timed out waiting for first summary")
        .unwrap()
        .expect("stream ended unexpectedly");

    assert_eq!(summary.bids.len(), 10);
    assert_eq!(summary.asks.len(), 10);
    // Best deals first.
    assert!(summary.bids.windows(2).all(|w| w[0].price >= w[1].price));
    assert!(summary.asks.windows(2).all(|w| w[0].price <= w[1].price));
    // The fixtures overlap in price, so both exchanges should appear.
    for side in [&summary.bids, &summary.asks] {
        assert!(side.iter().any(|l| l.exchange == "binance"), "{side:?}");
        assert!(side.iter().any(|l| l.exchange == "bitstamp"), "{side:?}");
    }
    // Spread is computed in fixed point then converted, so compare within an
    // ulp of the f64 round trip rather than exactly.
    let expected_spread = summary.asks[0].price - summary.bids[0].price;
    assert!(
        (summary.spread - expected_spread).abs() < 1e-12,
        "{summary:?}"
    );

    // Push an improved Binance bid that beats everyone; the client must see
    // an updated summary with it on top.
    let mut improved = binance_book.clone();
    let new_best = Px(improved.asks[0].price.0 - 1);
    improved.bids[0].price = new_best;
    improved.ensure_sorted();
    binance_tx.send(Some(improved));

    let updated = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("timed out waiting for updated summary")
        .unwrap()
        .expect("stream ended unexpectedly");
    assert_eq!(updated.bids[0].exchange, "binance");
    assert_eq!(
        updated.bids[0].price,
        orderbook_aggregator::types::fixed_to_f64(new_best.0)
    );

    // A disconnect (feed publishes None) withdraws that exchange entirely.
    binance_tx.send(None);
    let without_binance = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .expect("timed out waiting for post-disconnect summary")
        .unwrap()
        .expect("stream ended unexpectedly");
    assert!(without_binance
        .bids
        .iter()
        .chain(&without_binance.asks)
        .all(|l| l.exchange == "bitstamp"));
}
