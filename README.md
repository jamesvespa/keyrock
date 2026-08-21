# Orderbook Aggregator

Connects to the **Binance** and **Bitstamp** websocket feeds for a configurable
trading pair, merges their order books, and streams the **spread + top-10 bids
+ top-10 asks** of the combined book over a **gRPC** server (schema in
[`proto/orderbook.proto`](proto/orderbook.proto)), on every change of either
book.

```mermaid
flowchart LR
    BN["Binance wss<br/>depth20 snapshot / 100 ms"]
    BS["Bitstamp wss<br/>order_book snapshot / change"]

    subgraph SRV["server · one tokio process"]
        direction LR
        subgraph INT["integer domain · u64 ticks ×1e-8 · no floats · no locks · no per-frame alloc"]
            direction LR
            FB["binance feed task<br/>parse → u64 · ≈2.9 µs<br/>reconnect + backoff"]
            FS["bitstamp feed task<br/>parse → u64 · ≈36 µs<br/>keeps best 20 of 100"]
            WB(["watch · latest BookSnapshot"])
            WS(["watch · latest BookSnapshot"])
            MG["merger task<br/>latest book per venue<br/>merge → top 10 · ≈66 ns<br/>spread · skip unchanged<br/>staleness watchdog"]
        end
        WO(["watch · latest Summary"])
        G["gRPC · tonic<br/>BookSummary → stream Summary"]
    end

    C1["TUI client"]
    C2["grpcurl"]
    C3["any gRPC client"]

    BN -->|wss| FB
    BS -->|wss| FS
    FB -->|"BookSnapshot · None on disconnect"| WB
    FS -->|"BookSnapshot · None on disconnect"| WS
    WB -->|latest only| MG
    WS -->|latest only| MG
    MG -->|"u64 → f64 · Summary, on change only"| WO
    WO --> G
    G -->|"stream · latest-wins per subscriber"| C1
    G --> C2
    G --> C3

    classDef ext stroke-dasharray: 5 5;
    class BN,BS,C1,C2,C3 ext
```

Every hop is a single-writer task handing the latest value through a one-slot
`tokio::sync::watch` channel; floats and per-update allocation exist only past
the merger, at the proto boundary.

## Running it

```sh
# the aggregator (defaults: --symbol ethbtc --listen 127.0.0.1:50051)
cargo run --release -- --symbol ethbtc

# live TUI ladder (colour-coded by exchange), in another terminal
cargo run --release --bin client

# or grab a single summary as JSON (handy for scripts / smoke tests)
cargo run --release --bin client -- --once

# or with grpcurl
grpcurl -plaintext -d '{}' 127.0.0.1:50051 orderbook.OrderbookAggregator/BookSummary
```

| Flag | Default | Meaning |
|---|---|---|
| `--symbol` | `ethbtc` | pair symbol as used by both exchanges |
| `--listen` | `127.0.0.1:50051` | gRPC listen address |
| `--staleness-secs` | `10` | withdraw an exchange's book if it goes quiet this long |

Docker: `docker build -t orderbook-aggregator . && docker run -p 50051:50051 orderbook-aggregator`

## Design

Speed is the operational priority, so the design keeps the hot path — websocket
frame → parsed book → merge → published summary — allocation-free, float-free,
and lock-free by construction, while staying idiomatic enough to review and
maintain. Every claim below is backed by a measurement (`cargo bench`).

### No floats on the hot path

Both exchanges send prices and amounts as **decimal strings**. These are parsed
digit-by-digit straight into fixed-point `u64` values scaled by 1e8
(`src/types.rs`) — they never route through `f64`. That makes level comparisons
exact integer comparisons (no epsilon logic, no rounding surprises at the tick
size) and keeps a `Level` a 24-byte `Copy` struct. Floats appear exactly once,
at the gRPC boundary, because the challenge's proto schema mandates `double`.

### Snapshot streams, not diff streams

- **Binance**: `<symbol>@depth20@100ms` — a self-contained top-20 snapshot
  every 100 ms.
- **Bitstamp**: the `order_book_<symbol>` channel — a top-100 snapshot on every
  book change (we keep the best 20; 20 + 20 sorted inputs are more than enough
  to build a top-10 combined book).

Snapshots make every frame internally consistent: no REST bootstrap, no
sequence-number resynchronisation, no torn books after a dropped message.
Binance's `@depth` diff stream would cut the 100 ms cadence but brings a whole
protocol of failure modes; for a top-10 aggregate the snapshot stream is the
right trade and the diff stream is the natural upgrade path if finer
granularity is ever needed.

### Zero-copy-ish parsing

Levels deserialize via a custom serde visitor (`de_levels` in
`src/exchange/mod.rs`) directly into stack-allocated `ArrayVec`s: no
intermediate `Vec<Vec<String>>`, no per-level heap allocation. Bitstamp's 80
levels beyond the 20 we keep are skipped with `IgnoredAny` rather than
materialised.

### Concurrency: single-writer tasks + conflating channels

Every piece of state has exactly one writer — feed tasks own their connection,
the merger owns "latest book per exchange" — and hand-offs use
`tokio::sync::watch`, a single-slot *latest-value* channel:

- writers never block on slow readers;
- a burst of updates or a slow gRPC subscriber conflates to the newest book
  instead of growing a queue — **bounded latency**, which is what you want from
  a price feed (a stale intermediate book has no value once a newer one
  exists);
- new subscribers receive the current book immediately on connect.

There is no `Mutex`/`RwLock` in application code. To be precise rather than
buzzwordy: `watch` internally uses a small, in practice uncontended lock; a
fully lock-free handoff (`arc_swap::ArcSwap` + `Notify`) would be a drop-in
swap behind the same interfaces, but the measurements below show the handoff is
noise against microsecond-scale parsing and a 100 ms network cadence, so the
simpler primitive wins until a profile says otherwise.

The merger deduplicates: identical consecutive summaries (e.g. a deep-book
change outside the top 10) are not re-published, so subscribers only wake for
real changes.

### Robustness

- Per-exchange reconnect loop with exponential backoff (250 ms → 30 s, reset
  after a healthy minute).
- On disconnect an exchange's book is **withdrawn** from the merge — the
  service never advertises liquidity it can't see. The stream keeps flowing
  with the surviving exchange.
- A `--staleness-secs` watchdog catches connections that hang without closing.
- Bitstamp's `bts:request_reconnect` is honoured; websocket pings are answered.
- Malformed frames are logged and skipped, never panic the feed.
- A crossed combined book (one venue's bid above the other's ask — real
  arbitrage moments) yields a negative spread, deliberately.

## Performance

`cargo bench` on this machine (WSL2):

| Operation | Time |
|---|---|
| Parse a Binance depth20 frame (20+20 levels) | ~2.9 µs |
| Parse a Bitstamp order_book frame (100+100 levels, keep 20) | ~36 µs |
| Merge two books → top-10 combined | ~66 ns |

End-to-end added latency from frame arrival to summary publication is
microseconds — dwarfed by network transit and Binance's 100 ms snapshot
cadence. The Bitstamp cost is dominated by scanning its ~15 KB frames; if that
ever mattered, `simd-json` or the diff-stream approach would be the levers.

## Testing

```sh
cargo test          # unit + integration
cargo bench         # criterion hot-path benchmarks
cargo clippy --all-targets -- -D warnings
```

- **Unit**: fixed-point parser (malformed input, truncation, overflow), merge
  ordering (interleaving, price ties broken by larger amount, truncation to 10,
  one-sided/empty/crossed books), exchange frame parsing against **fixtures
  captured from the live exchanges**.
- **Integration** (`tests/grpc_stream.rs`): injects fixture books into the real
  pipeline (merger + tonic server over TCP) and asserts what a real gRPC client
  streams — including update propagation and disconnect withdrawal.
- CI runs fmt, clippy (warnings deny), tests, and a release build.

## Layout

```
proto/orderbook.proto      given gRPC schema
src/types.rs               fixed-point Px/Qty, Level, BookSnapshot
src/exchange/              feed trait + reconnect loop; binance.rs, bitstamp.rs
src/merge.rs               pure merge + spread (the most-tested code)
src/merger.rs              merger task, proto conversion
src/grpc.rs                tonic service over a WatchStream
src/bin/server.rs          wiring + CLI
src/bin/client.rs          ratatui TUI / --once JSON client
benches/hot_path.rs        criterion benchmarks
tests/grpc_stream.rs       end-to-end integration test
```
