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
        subgraph INT["integer domain · u64 ticks ×1e-8 · no floats · one Arc per frame"]
            direction LR
            FB["binance feed task<br/>parse → u64 · ≈2.9 µs<br/>reconnect + backoff"]
            FS["bitstamp feed task<br/>parse → u64 · ≈36 µs<br/>keeps best 20 of 100"]
            WB(["handoff · latest BookSnapshot<br/>watch | arcswap"])
            WS(["handoff · latest BookSnapshot<br/>watch | arcswap"])
            MG["merger task<br/>latest book per venue<br/>merge → top 10 · ≈66 ns<br/>spread · skip unchanged<br/>staleness watchdog"]
        end
        WO(["handoff · latest Summary<br/>watch | arcswap"])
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
conflating channel (`src/handoff.rs`) — `tokio::sync::watch` by default, or a
lock-free-read `ArcSwap` + `Notify` cell with `--handoff arcswap`, both
measured head-to-head below. Values travel as `Arc`s (one small allocation per
published snapshot); floats and per-level allocation exist only past the
merger, at the proto boundary.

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
| `--handoff` | `watch` | latest-value channel implementation: `watch` or `arcswap` |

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
the merger owns "latest book per exchange" — and hand-offs use a single-slot
*latest-value* channel (`src/handoff.rs`):

- writers never block on slow readers;
- a burst of updates or a slow gRPC subscriber conflates to the newest book
  instead of growing a queue — **bounded latency**, which is what you want from
  a price feed (a stale intermediate book has no value once a newer one
  exists);
- new subscribers receive the current book immediately on connect.

There is no `Mutex`/`RwLock` in application code, and the channel itself comes
in two flavours behind one interface (`src/handoff.rs`), selected at runtime
with `--handoff`:

- **`watch`** (default) — `tokio::sync::watch`: value and waiter list behind
  the channel's small internal lock.
- **`arcswap`** — `arc_swap::ArcSwapOption` + a version counter +
  `tokio::sync::Notify`: reads are lock-free and the writer never contends
  with readers on the data itself. To be precise rather than buzzwordy: the
  *data handoff* is lock-free, but waking parked readers still goes through
  `Notify`, which briefly locks its waiter list — the same class of lock
  `watch` takes.

The `watch` version came first — it is the idiomatic single-slot channel and
it got the pipeline working end to end. The open question it left was its
internal lock: every `borrow` takes it, so one publish fanning out to N
subscribers serialises N reads against the writer. The `arcswap` backend was
written to test that — an atomic pointer swap plus a version counter in
place of the shared lock, so readers load the current `Arc` lock-free,
without touching the writer's state at all. Both were kept behind one
interface and measured head-to-head (`cargo bench --bench handoff`, table
below) rather than chosen by intuition. The verdict: `arcswap` earns its
keep only on wide fanout, so `watch` stays the default.

Uncontended, `watch` is actually marginally faster — an uncontended
lock is cheap, while `ArcSwap` pays a full-fence store plus its read-side
bookkeeping — and cross-task wake latency is identical because it is dominated
by the tokio scheduler, not the channel. `arcswap` pulls ahead only when one
publish fans out to many subscribers (~16 % faster at 16, with tighter tail
latency), where readers no longer touch a shared lock. Both are noise against
microsecond-scale parsing and a 100 ms network cadence.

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

The two handoff backends, measured through the production `Sender`/`Receiver`
API with a realistic merged `Summary` payload (`cargo bench --bench handoff`,
medians shown — wake numbers include the full tokio cross-task wake, which is
what dominates them):

| Benchmark | `watch` | `arcswap` |
|---|---|---|
| Publish, no parked reader | ~596 ns | ~699 ns |
| Read latest (`borrow`) | ~22.5 ns | ~25.1 ns |
| Cross-task wake round-trip | ~73.7 µs | ~74.9 µs |
| Publish → 4 subscribers woken | ~76.3 µs | ~74.8 µs |
| Publish → 16 subscribers woken | ~92.1 µs | ~77.5 µs |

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
- **Handoff** (`src/handoff.rs`): both channel backends against the same
  semantic contract — current-value-on-subscribe, conflation to the newest
  value, no lost wakeups under a 1000-send stress, and closed-on-drop parity
  with `watch` (a final value sent just before the drop is still delivered).
- **Integration** (`tests/grpc_stream.rs`): injects fixture books into the real
  pipeline (merger + tonic server over TCP) and asserts what a real gRPC client
  streams — including update propagation and disconnect withdrawal. Runs once
  per handoff backend.
- CI runs fmt, clippy (warnings deny), tests, and a release build.

## Layout

```
proto/orderbook.proto      given gRPC schema
src/types.rs               fixed-point Px/Qty, Level, BookSnapshot
src/exchange/              feed trait + reconnect loop; binance.rs, bitstamp.rs
src/handoff.rs             latest-value channel: watch + arcswap backends
src/merge.rs               pure merge + spread (the most-tested code)
src/merger.rs              merger task, proto conversion
src/grpc.rs                tonic service streaming from the handoff
src/bin/server.rs          wiring + CLI
src/bin/client.rs          ratatui TUI / --once JSON client
benches/hot_path.rs        criterion benchmarks: parse + merge
benches/handoff.rs         criterion benchmarks: watch vs arcswap
tests/grpc_stream.rs       end-to-end integration test
```

## Future improvements

The pipeline adds microseconds against a latency floor set by network transit
and Binance's 100 ms snapshot cadence, so further work is ordered by what
would actually move that floor:

- **Diff streams** — Binance's `@depth` diff feed to break the 100 ms
  cadence, at the cost of the REST bootstrap and sequence-number
  resynchronisation deliberately avoided here.
- **Faster Bitstamp parsing** — `simd-json` for its ~15 KB frames; the
  ~36 µs parse is dominated by scanning them.
- **Allocation-free publishing** — buffer pooling to remove the one small
  `Arc` allocation per published snapshot.
- **True HFT tier** — pinned threads instead of a work-stealing runtime,
  busy-polling instead of scheduler wakeups (the ~74 µs wake round-trip is
  scheduler-dominated), and kernel-bypass networking. A different
  cost/benefit tier than a top-10 aggregate over public websockets needs.
