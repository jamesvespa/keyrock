//! Hot-path microbenchmarks: parse one exchange frame, merge two books.
//!
//! These back the latency claims in the README. Run with `cargo bench`.

use criterion::{black_box, criterion_group, criterion_main, Criterion};

use orderbook_aggregator::exchange::{
    binance::Binance, bitstamp::Bitstamp, fixture_book, ExchangeFeed, BINANCE_FIXTURE,
    BITSTAMP_FIXTURE,
};
use orderbook_aggregator::merge::merge;

fn benches(c: &mut Criterion) {
    // The parse benches need the raw frame text; the merge bench only the books.
    let binance_frame = std::fs::read_to_string(BINANCE_FIXTURE).unwrap();
    let bitstamp_frame = std::fs::read_to_string(BITSTAMP_FIXTURE).unwrap();
    let binance_book = fixture_book::<Binance>(BINANCE_FIXTURE);
    let bitstamp_book = fixture_book::<Bitstamp>(BITSTAMP_FIXTURE);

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
