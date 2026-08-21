//! Hot-path microbenchmarks: parse one exchange frame, merge two books.
//!
//! These back the latency claims in the README. Run with `cargo bench`.

use criterion::{black_box, criterion_group, criterion_main, Criterion};

use orderbook_aggregator::exchange::{
    binance::Binance, bitstamp::Bitstamp, ExchangeFeed, FeedEvent,
};
use orderbook_aggregator::merge::merge;
use orderbook_aggregator::types::BookSnapshot;

fn book(text: &str, parse: fn(&str) -> Result<FeedEvent, serde_json::Error>) -> BookSnapshot {
    match parse(text).unwrap() {
        FeedEvent::Book(snap) => snap,
        _ => panic!("fixture is not a book frame"),
    }
}

fn benches(c: &mut Criterion) {
    let binance_frame = std::fs::read_to_string("tests/fixtures/binance_depth20.json").unwrap();
    let bitstamp_frame =
        std::fs::read_to_string("tests/fixtures/bitstamp_order_book.json").unwrap();
    let binance_book = book(&binance_frame, Binance::parse);
    let bitstamp_book = book(&bitstamp_frame, Bitstamp::parse);

    c.bench_function("parse_binance_depth20_frame", |b| {
        b.iter(|| Binance::parse(black_box(&binance_frame)).unwrap())
    });
    c.bench_function("parse_bitstamp_order_book_frame", |b| {
        b.iter(|| Bitstamp::parse(black_box(&bitstamp_frame)).unwrap())
    });
    c.bench_function("merge_two_books_top10", |b| {
        b.iter(|| merge(black_box(&[&binance_book, &bitstamp_book])))
    });
}

criterion_group!(benches_group, benches);
criterion_main!(benches_group);
