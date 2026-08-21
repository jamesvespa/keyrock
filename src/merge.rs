//! Merging per-exchange snapshots into the combined book.
//!
//! Each side of each snapshot is already sorted best-first, so combining two
//! books is a single two-pointer merge pass: O(depth) comparisons, no
//! allocation, output written into a fixed-capacity array.

use arrayvec::ArrayVec;

use crate::types::{BookSnapshot, Level};

/// Number of levels published per side, per the challenge spec.
pub const MERGED_DEPTH: usize = 10;

/// The combined order book: top levels across all exchanges, best deals first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MergedBook {
    /// Highest price first; ties broken by larger amount.
    pub bids: ArrayVec<Level, MERGED_DEPTH>,
    /// Lowest price first; ties broken by larger amount.
    pub asks: ArrayVec<Level, MERGED_DEPTH>,
}

impl MergedBook {
    /// Best ask minus best bid, in fixed-point units. `None` if either side is
    /// empty. May be negative when the books of two exchanges cross.
    pub fn spread(&self) -> Option<i64> {
        let bid = self.bids.first()?.price.0;
        let ask = self.asks.first()?.price.0;
        Some(ask as i64 - bid as i64)
    }
}

/// Merge any number of per-exchange snapshots (each sorted best-first) into
/// the combined top-`MERGED_DEPTH` book.
pub fn merge(books: &[&BookSnapshot]) -> MergedBook {
    let mut merged = MergedBook::default();
    match books {
        [] => {}
        [only] => {
            take_top(&mut merged.bids, &only.bids);
            take_top(&mut merged.asks, &only.asks);
        }
        [a, b] => {
            merge_side(&mut merged.bids, &a.bids, &b.bids, bid_before);
            merge_side(&mut merged.asks, &a.asks, &b.asks, ask_before);
        }
        // The challenge is two exchanges; more would generalise to a k-way
        // heap merge, unnecessary here.
        _ => unreachable!("merge supports at most two books"),
    }
    merged
}

/// "Best deal first" ordering for bids: higher price wins; at the same price
/// the larger amount is the better deal.
fn bid_before(a: &Level, b: &Level) -> bool {
    (a.price, a.qty) > (b.price, b.qty)
}

/// Asks: lower price wins; at the same price the larger amount is better.
fn ask_before(a: &Level, b: &Level) -> bool {
    a.price < b.price || (a.price == b.price && a.qty > b.qty)
}

fn take_top(out: &mut ArrayVec<Level, MERGED_DEPTH>, side: &[Level]) {
    out.extend(side.iter().take(MERGED_DEPTH).copied());
}

fn merge_side(
    out: &mut ArrayVec<Level, MERGED_DEPTH>,
    a: &[Level],
    b: &[Level],
    before: fn(&Level, &Level) -> bool,
) {
    let (mut i, mut j) = (0, 0);
    while out.len() < MERGED_DEPTH {
        match (a.get(i), b.get(j)) {
            (Some(x), Some(y)) => {
                if before(x, y) {
                    out.push(*x);
                    i += 1;
                } else {
                    out.push(*y);
                    j += 1;
                }
            }
            (Some(x), None) => {
                out.push(*x);
                i += 1;
            }
            (None, Some(y)) => {
                out.push(*y);
                j += 1;
            }
            (None, None) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Exchange, Px, Qty};

    fn level(exchange: Exchange, price: u64, qty: u64) -> Level {
        Level {
            price: Px(price),
            qty: Qty(qty),
            exchange,
        }
    }

    fn snapshot(bids: &[(u64, u64)], asks: &[(u64, u64)], exchange: Exchange) -> BookSnapshot {
        let mut snap = BookSnapshot::default();
        snap.bids
            .extend(bids.iter().map(|&(p, q)| level(exchange, p, q)));
        snap.asks
            .extend(asks.iter().map(|&(p, q)| level(exchange, p, q)));
        snap
    }

    #[test]
    fn merges_interleaved_levels_best_first() {
        let binance = snapshot(
            &[(100, 1), (98, 1)],
            &[(101, 1), (103, 1)],
            Exchange::Binance,
        );
        let bitstamp = snapshot(
            &[(99, 1), (97, 1)],
            &[(102, 1), (104, 1)],
            Exchange::Bitstamp,
        );

        let merged = merge(&[&binance, &bitstamp]);

        let bid_prices: Vec<u64> = merged.bids.iter().map(|l| l.price.0).collect();
        let ask_prices: Vec<u64> = merged.asks.iter().map(|l| l.price.0).collect();
        assert_eq!(bid_prices, [100, 99, 98, 97]);
        assert_eq!(ask_prices, [101, 102, 103, 104]);
    }

    #[test]
    fn equal_prices_rank_larger_amount_first() {
        let binance = snapshot(&[(100, 5)], &[(101, 2)], Exchange::Binance);
        let bitstamp = snapshot(&[(100, 9)], &[(101, 7)], Exchange::Bitstamp);

        let merged = merge(&[&binance, &bitstamp]);

        assert_eq!(merged.bids[0].exchange, Exchange::Bitstamp);
        assert_eq!(merged.bids[0].qty, Qty(9));
        assert_eq!(merged.asks[0].exchange, Exchange::Bitstamp);
        assert_eq!(merged.asks[0].qty, Qty(7));
    }

    #[test]
    fn truncates_to_ten_levels() {
        let many: Vec<(u64, u64)> = (0..20).map(|i| (1000 - i, 1)).collect();
        let binance = snapshot(&many, &[], Exchange::Binance);
        let bitstamp = snapshot(&many, &[], Exchange::Bitstamp);

        let merged = merge(&[&binance, &bitstamp]);

        assert_eq!(merged.bids.len(), MERGED_DEPTH);
        // Both exchanges quote the same prices, so the top 10 covers 995..=1000
        // with each price appearing twice.
        assert_eq!(merged.bids[0].price, Px(1000));
        assert_eq!(merged.bids[1].price, Px(1000));
        assert_eq!(merged.bids[9].price, Px(996));
    }

    #[test]
    fn single_book_passes_through() {
        let binance = snapshot(&[(100, 1)], &[(101, 1)], Exchange::Binance);
        let merged = merge(&[&binance]);
        assert_eq!(merged.bids.len(), 1);
        assert_eq!(merged.asks.len(), 1);
        assert_eq!(merged.spread(), Some(1));
    }

    #[test]
    fn empty_and_one_sided_books() {
        assert_eq!(merge(&[]), MergedBook::default());
        assert_eq!(MergedBook::default().spread(), None);

        let bids_only = snapshot(&[(100, 1)], &[], Exchange::Binance);
        let merged = merge(&[&bids_only]);
        assert_eq!(merged.spread(), None);
    }

    #[test]
    fn crossed_books_yield_negative_spread() {
        let binance = snapshot(&[(105, 1)], &[(110, 1)], Exchange::Binance);
        let bitstamp = snapshot(&[(100, 1)], &[(103, 1)], Exchange::Bitstamp);
        let merged = merge(&[&binance, &bitstamp]);
        assert_eq!(merged.spread(), Some(-2));
    }
}
