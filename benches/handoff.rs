//! Head-to-head benchmarks of the two handoff backends (`--handoff`):
//! `tokio::sync::watch` vs `ArcSwap` + `Notify`.
//!
//! Every benchmark goes through `handoff::Sender`/`Receiver` — the exact
//! code the server runs — with the realistic payload: a proto `Summary`
//! built from the same exchange fixtures the integration test uses.
//! Run with `cargo bench --bench handoff`.

use std::time::{Duration, Instant};

use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion};
use tokio::sync::mpsc;

use orderbook_aggregator::exchange::{
    binance::Binance, bitstamp::Bitstamp, ExchangeFeed, FeedEvent,
};
use orderbook_aggregator::handoff::{self, Kind};
use orderbook_aggregator::merge::merge;
use orderbook_aggregator::merger::to_summary;
use orderbook_aggregator::proto::Summary;
use orderbook_aggregator::types::BookSnapshot;

const KINDS: [(Kind, &str); 2] = [(Kind::Watch, "watch"), (Kind::ArcSwap, "arcswap")];

fn book(text: &str, parse: fn(&str) -> Result<FeedEvent, serde_json::Error>) -> BookSnapshot {
    match parse(text).unwrap() {
        FeedEvent::Book(snap) => snap,
        _ => panic!("fixture is not a book frame"),
    }
}

/// The payload the real pipeline publishes: a top-10 merged `Summary` of the
/// two fixture books (10+10 levels, one string per level).
fn realistic_summary() -> Summary {
    let binance_frame = std::fs::read_to_string("tests/fixtures/binance_depth20.json").unwrap();
    let bitstamp_frame =
        std::fs::read_to_string("tests/fixtures/bitstamp_order_book.json").unwrap();
    let binance_book = book(&binance_frame, Binance::parse);
    let bitstamp_book = book(&bitstamp_frame, Bitstamp::parse);
    to_summary(&merge(&[&binance_book, &bitstamp_book]))
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Cost of one publish with no parked reader: watch's `send_replace` (lock,
/// swap, scan the waiter list) vs arcswap's `store` + version bump +
/// `notify_waiters`. The `Summary` clone is excluded via `iter_batched`; the
/// `Arc::new` inside `send` is identical for both.
fn publish(c: &mut Criterion) {
    let summary = realistic_summary();
    let mut group = c.benchmark_group("handoff_publish");
    for (kind, name) in KINDS {
        let (tx, _rx) = handoff::channel::<Summary>(kind);
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter_batched(
                || summary.clone(),
                |s| tx.send(Some(s)),
                BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}

/// Cost of reading the latest value: watch's `borrow` (channel lock + Arc
/// clone) vs arcswap's lock-free `load_full`.
fn read_latest(c: &mut Criterion) {
    let summary = realistic_summary();
    let mut group = c.benchmark_group("handoff_read_latest");
    for (kind, name) in KINDS {
        let (tx, rx) = handoff::channel::<Summary>(kind);
        tx.send(Some(summary.clone()));
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter(|| rx.borrow())
        });
    }
    group.finish();
}

/// Full cross-task wake: publish on the bench thread, a reader task does
/// `changed` -> `borrow` and acks over an mpsc (identical for both backends,
/// so its cost cancels out of the comparison). Lockstep: the next publish
/// waits for the ack, so every send is observed.
fn wake_roundtrip(c: &mut Criterion) {
    let summary = realistic_summary();
    let rt = runtime();
    let mut group = c.benchmark_group("handoff_wake_roundtrip");
    for (kind, name) in KINDS {
        let (tx, mut rx) = handoff::channel::<Summary>(kind);
        let (ack_tx, mut ack_rx) = mpsc::channel::<()>(1);
        rt.spawn(async move {
            while rx.changed().await.is_ok() {
                let _seen = rx.borrow();
                if ack_tx.send(()).await.is_err() {
                    break;
                }
            }
        });
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter_custom(|iters| {
                rt.block_on(async {
                    let start = Instant::now();
                    for _ in 0..iters {
                        tx.send(Some(summary.clone()));
                        ack_rx.recv().await.unwrap();
                    }
                    start.elapsed()
                })
            })
        });
    }
    group.finish();
}

/// One publish fanning out to N subscriber tasks (the gRPC-subscriber
/// shape): time until all N have woken, read, and acked.
fn fanout_wake(c: &mut Criterion) {
    let summary = realistic_summary();
    let rt = runtime();
    let mut group = c.benchmark_group("handoff_fanout_wake");
    // Fan-out wakes are inherently noisier; give criterion more time.
    group.measurement_time(Duration::from_secs(10));
    for (kind, name) in KINDS {
        for n in [1usize, 4, 16] {
            let (tx, rx) = handoff::channel::<Summary>(kind);
            let (ack_tx, mut ack_rx) = mpsc::channel::<()>(n);
            for _ in 0..n {
                let mut rx = rx.clone();
                let ack_tx = ack_tx.clone();
                rt.spawn(async move {
                    while rx.changed().await.is_ok() {
                        let _seen = rx.borrow();
                        if ack_tx.send(()).await.is_err() {
                            break;
                        }
                    }
                });
            }
            drop(ack_tx);
            group.bench_function(BenchmarkId::new(name, n), |b| {
                b.iter_custom(|iters| {
                    rt.block_on(async {
                        let start = Instant::now();
                        for _ in 0..iters {
                            tx.send(Some(summary.clone()));
                            for _ in 0..n {
                                ack_rx.recv().await.unwrap();
                            }
                        }
                        start.elapsed()
                    })
                })
            });
        }
    }
    group.finish();
}

criterion_group!(
    benches_group,
    publish,
    read_latest,
    wake_roundtrip,
    fanout_wake
);
criterion_main!(benches_group);
