//! The aggregator service: wires feeds → merger → gRPC server.

use std::time::Duration;

use clap::Parser;
use tracing::info;
use tracing_subscriber::EnvFilter;

use orderbook_aggregator::config::Config;
use orderbook_aggregator::exchange::{binance::Binance, bitstamp::Bitstamp, run_feed};
use orderbook_aggregator::grpc::AggregatorService;
use orderbook_aggregator::handoff;
use orderbook_aggregator::merger::run_merger;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    // rustls 0.23 requires the process to pick a crypto provider explicitly.
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("install rustls crypto provider");
    let config = Config::parse();
    info!(?config, "starting orderbook aggregator");

    let (binance_tx, binance_rx) = handoff::channel(config.handoff);
    let (bitstamp_tx, bitstamp_rx) = handoff::channel(config.handoff);
    let (summary_tx, summary_rx) = handoff::channel(config.handoff);

    tokio::spawn(run_feed::<Binance>(config.symbol.clone(), binance_tx));
    tokio::spawn(run_feed::<Bitstamp>(config.symbol.clone(), bitstamp_tx));
    tokio::spawn(run_merger(
        binance_rx,
        bitstamp_rx,
        summary_tx,
        Duration::from_secs(config.staleness_secs),
    ));

    info!(listen = %config.listen, "serving gRPC");
    tonic::transport::Server::builder()
        .add_service(AggregatorService::server(summary_rx))
        .serve_with_shutdown(config.listen, async {
            let _ = tokio::signal::ctrl_c().await;
            info!("shutting down");
        })
        .await?;
    Ok(())
}
