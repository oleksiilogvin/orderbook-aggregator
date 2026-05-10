# orderbook-aggregator

Connects to Binance and Bitstamp websocket order-book feeds, merges them into a top-of-book view, and streams `spread`, top-10 bids, and top-10 asks over gRPC.

## Requirements

- Rust 1.75 or newer (edition 2024 is used; toolchain bundled with Rust 1.85+ supports it natively).
- A working internet connection: the server connects to public WS endpoints at Binance and Bitstamp.
- `protoc` is **not** required; the build uses `tonic-build` with the bundled `prost` codegen.

## Build

```
cargo build --release
```

## Run the server

```
cargo run --release --bin server -- --pair ethbtc
```

Available flags:

| Flag | Default | Description |
|---|---|---|
| `--pair` | `ethbtc` | Trading pair. Accepts `ETH/BTC`, `eth-btc`, `ETHBTC`, etc. (slashes/dashes/underscores stripped, lowercased). |
| `--grpc-port` | `50051` | TCP port the gRPC server listens on (binds `0.0.0.0`). |
| `--broadcast-capacity` | `64` | Per-subscriber buffer capacity. If a subscriber falls this far behind, lagged summaries are dropped (subscriber stays connected). |
| `--log-level` | `info` | `tracing` env filter. Override via `RUST_LOG` environment variable. |

The server logs `starting orderbook-aggregator` once the WS connections are dialled and the gRPC port is bound. Press Ctrl-C for a graceful shutdown.

## Subscribe to the stream

A small demo client is included so you can verify the stream without installing extra tooling:

```
# Pretty terminal table, refreshed in place
cargo run --release --bin subscribe

# Or one JSON object per line, suitable for piping to jq
cargo run --release --bin subscribe -- --format json | jq .
```

Flags:

| Flag | Default | Description |
|---|---|---|
| `--addr` | `http://localhost:50051` | gRPC server URL. |
| `--format` | `table` | `table` or `json`. |

If you prefer `grpcurl`:

```
grpcurl -plaintext \
  -import-path proto -proto proto/orderbook.proto \
  localhost:50051 orderbook.OrderbookAggregator/BookSummary
```

## Tests and lints

```
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

All parsers, the merge logic, the spread computation, the proto conversion, and the CLI normaliser are covered by inline unit tests. End-to-end correctness is verified by running the server against the live exchange feeds and inspecting the subscribed stream.

Hot-path microbenchmarks (criterion) live in `benches/hot_path.rs`. Run with `cargo bench`. See [BENCHMARKS.md](BENCHMARKS.md) for the numbers and the architectural trade-offs they justify.

## Design notes

- **No sort on ingestion.** Both WS endpoints (`<pair>@depth20@100ms` on Binance, `order_book_<pair>` on Bitstamp) deliver pre-sorted snapshots. Per-exchange state is held in an `ArcSwapOption<LiveSnapshot>` (the snapshot plus its ingest `Instant`) and overwritten on each frame.
- **Event-driven emission.** A `tokio::sync::Notify` wakes the emitter task on every ingest; it merges, broadcasts, and waits again. With both feeds at 100 ms cadence the emit rate sits naturally around 50 ms, so no explicit rate-limit floor is applied — adding more or faster feeds in the future would be the trigger to introduce one.
- **Stale snapshots are filtered.** Each merge skips per-exchange snapshots whose `received_at` is older than `STALE_AFTER` (5 s). If one exchange dies after delivering data, its last known book stops contributing to the broadcast view within 5 s; once it reconnects, the next ingest replaces the stale slot.
- **Merge, don't sort.** A two-pointer k-way merge over the per-exchange sorted lists extracts the top 10 each side in `O(top_n × num_exchanges)` time. No heap, no sort.
- **Fan-out via `broadcast`.** Each gRPC `BookSummary` RPC subscribes a fresh `broadcast::Receiver`, so every connected client sees every emitted summary. Lagged subscribers are silently skipped (top-of-book is a "latest matters" feed, not a log).
- **Spread.** Computed as `asks[0].price - bids[0].price`. Negative spreads (cross-book) are emitted as-is — they're a real signal across venues. The proto schema's `spread` field is non-optional `double`; when either side is empty (an exchange just disconnected, no snapshots yet), `0.0` is emitted; clients should gate spread display on non-empty `bids`/`asks`.

## Layout

```
proto/orderbook.proto        # service + message schema
src/book.rs                  # Level, Snapshot, Summary, ExchangeId
src/exchange.rs              # Exchange trait + reconnect/backoff helper
src/binance.rs               # Binance WS client + parse_depth
src/bitstamp.rs              # Bitstamp WS client + parse_message
src/aggregator.rs            # state, merge, emitter
src/grpc.rs                  # tonic service implementation
src/config.rs                # server CLI config
src/bin/server.rs            # server binary
src/bin/subscribe.rs         # demo gRPC client
build.rs                     # tonic-build for proto
```
