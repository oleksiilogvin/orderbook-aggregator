# Benchmarks

Hot-path microbenchmarks live in `benches/hot_path.rs` (criterion). Run with:

```
cargo bench --bench hot_path
```

All numbers below are from a 2024 MacBook Pro (M4, release build).

## Parse and merge

| Benchmark                                | Time   |
|------------------------------------------|--------|
| `parse_depth_binance_20` (2 KB JSON, 20+20 levels) | ~2.8 µs |
| `parse_message_bitstamp_100` (10 KB JSON, 100+100 levels, all parsed) | ~11.8 µs |
| `merge_2_exchanges_20_levels_top10`      | ~213 ns |
| `merge_5_exchanges_20_levels_top10`      | ~284 ns |
| `ingest_single`                          | ~76 ns  |

The merge cost grows roughly linearly in the number of exchanges (213 ns → 284 ns when going from 2 to 5 sources), matching the `O(top_n × num_exchanges)` k-way merge bound. Even for 5 exchanges the merge is two orders of magnitude faster than the JSON parse, so parse cost is the dominant per-frame work.

Adding the parse and merge per emit at the current 100 ms cadence: ≈ (2.8 + 11.8 + 0.2) µs per emit ≈ 15 µs of work, vs 100 000 µs of wall time between frames. CPU headroom is ~6 700×.

### Parser-side experiments (both regressed)

The per-frame budget breaks down roughly as: ~1 µs JSON tokenisation + ~3 µs `f64::from_str` for Binance (20 levels), ~5 µs JSON tokenisation + ~3 µs `f64::from_str` for Bitstamp (top-20 of the 100-level payload). `f64::from_str` is comparable to or larger than the JSON parse on both. Two attempts to shorten that critical path:

**1. SIMD JSON parser (sonic-rs).** Swapped `serde_json::from_slice` for `sonic_rs::from_slice` — same SIMD class as `simd-json`, drop-in `&[u8]` API.

| Benchmark                   | `serde_json` | `sonic-rs` | Δ              |
|-----------------------------|--------------|------------|----------------|
| `parse_depth_binance_20`    | ~3.3 µs      | ~2.8 µs    | regressed +5%  |
| `parse_message_bitstamp_100`| ~8.9 µs      | ~9.8 µs    | regressed +12% |

**2. Specialised f64 parser (fast-float2).** Replaced `str::parse::<f64>()` with `fast_float2::parse::<f64, _>(...)` — implementation of Daniel Lemire's "Fast Float Parsing in Practice" algorithm.

| Benchmark                   | `f64::from_str` | `fast-float2` | Δ              |
|-----------------------------|-----------------|---------------|----------------|
| `parse_depth_binance_20`    | ~3.3 µs         | ~3.6 µs       | regressed +28% |
| `parse_message_bitstamp_100`| ~8.9 µs         | ~16.8 µs      | regressed +73% |

Same lesson both times. These libraries are designed to amortise their setup cost over **large** inputs — multi-megabyte JSON for sonic-rs, long numeric strings (many digits, scientific notation, etc.) for fast-float. Our payloads are the wrong shape: 2-10 KB frames with 5-10 character price strings like `"0.02871"`. The std-lib path is already well-tuned for the small-input case; the specialised parsers' setup overhead exceeds anything they save.

**3. Hand-rolled fixed-point integer parser.** The next idea was to skip `f64::from_str` entirely by parsing prices as `i64` × 10^8 (sat-precision fixed point). Even before refactoring `Level` to hold `i64`, I added a `parse_fixed_8` helper and benched it head-to-head against `f64::from_str` on representative price/amount strings:

| String                      | `f64::from_str` | `i64` × 10⁸ fixed | Winner          |
|-----------------------------|-----------------|-------------------|-----------------|
| `"0.02871"` (5 frac digits) | 10.9 ns         | 12.6 ns           | f64 (-16%)      |
| `"0.02871588"` (8 frac digits) | 14.7 ns      | 10.6 ns           | fixed (-28%)    |
| `"1.5"`                     | 6.7 ns          | 6.4 ns            | tie             |
| `"100"`                     | 6.1 ns          | 6.2 ns            | tie             |

The win is only on the longest strings, and only ~4 ns. Across 40 parses per Binance frame the absolute saving is **~160 ns out of 3300 ns** (≈ 5%). Against that, refactoring `Level` to `i64` would touch every test, the proto conversion (proto's `spread`/`price`/`amount` are `double`, so we'd convert back to `f64` for the wire), the subscribe binary's formatting code, and would introduce a precision-loss edge case for any quote with more than 8 fractional digits. Not worth it.

All three experiments reverted. The takeaway: profile before swapping `serde_json` / `f64::from_str` / numeric storage for "faster" alternatives — **payload size and string length are the variables that decide, not the library's headline benchmarks**. If we later ingested much larger frames (full-depth book snapshots in the MB range), longer numeric strings (scientific-notation prices), or pushed the system to thousands of frames per second per pair, the answers might flip; for the current shape the canonical std-lib path is the right call.

### Aggregator-side: drop the `LiveSnapshot` wrap (win)

`Aggregator::ingest` originally wrapped the incoming `Arc<Snapshot>` once more: `Arc::new(LiveSnapshot { snapshot: Arc<Snapshot>, received_at: Instant })`. The wrap existed only to bundle the receive time alongside the snapshot for atomic publish via `ArcSwapOption`. Two heap allocs per ingest (the inner `Arc<Snapshot>` arriving from the WS layer, plus the outer `Arc<LiveSnapshot>`), with `Instant::now()` paid in `ingest`.

An earlier experiment kept `Snapshot` clean and moved the timestamp to a parallel `[AtomicU64; N]` of nanos-since-anchor. That removed the alloc but added an `AtomicU64` store + Release/Acquire ordering + sentinel handling + anchor field — strictly more code with no net perf delta. Reverted.

The shipped version is simpler: `received_at: Instant` lives on `Snapshot` itself, set by the parser at frame completion (parsers already produce one `Snapshot` per WS frame, so this is the natural attach point). `Aggregator::state` becomes `[ArcSwapOption<Snapshot>; N]`; `ingest` is now just `state[i].store(Some(snap)); notify.notify_one()` — no wrap, no `Instant::now()` on the aggregator path.

| Benchmark                   | Before   | After    | Δ              |
|-----------------------------|----------|----------|----------------|
| `ingest_single`             | ~108 ns  | ~70 ns   | **-35%**       |
| `parse_depth_binance_20`    | ~2.86 µs | ~2.96 µs | unchanged      |
| `parse_message_bitstamp_100`| ~7.5 µs  | ~7.6 µs  | unchanged      |

The `Instant::now()` call shifted from aggregator to parser but is amortised inside the ~3-8 µs parse cost, so neither parse bench moves. The 38 ns saving on `ingest_single` is the dropped `Arc::new(LiveSnapshot { ... })` heap alloc + the call-site shuffling. At 40 ingests/sec this is ~1.5 µs/sec — invisible on a wall-clock basis, but the change paid for itself in code: net **−14 lines** (struct definition gone, `is_empty`/`Default` on `Snapshot` were unused and removed, wrap line gone from `ingest`).

### gRPC fan-out experiment (not implemented)

**Pre-convert `Summary` → `PbSummary` in the emitter, broadcast `Arc<PbSummary>`.** Today each gRPC subscriber's `BroadcastStream` filter independently calls `domain_to_proto(&s)` per emit, which runs 20× `as_str().to_owned()` (one `String` heap alloc per `Level`) plus two `Vec<PbLevel>` allocations. Hypothesis: convert once in the emitter, share via `Arc<PbSummary>`, save the conversion `N` ways. Microbench (`grpc_encode_per_subscriber`):

| Subscribers | `convert_per_sub` (today) | `convert_once + clone` | Δ      |
|-------------|---------------------------|------------------------|--------|
| 1           | ~570 ns                   | ~1.21 µs               | -113%  |
| 10          | ~6.1 µs                   | ~6.5 µs                | +6%    |
| 50          | ~29.5 µs                  | ~30.0 µs               | ±0%    |
| 100         | ~64.6 µs                  | ~60.2 µs               | -7%    |

The hoped-for amortisation doesn't materialise. Reason: tonic's stream item type is `PbSummary` by value, so each subscriber still pays `(*arc).clone()` — which itself does the 2 Vec allocs + 20 String clones. Moving `domain_to_proto` upstream only saves the *iterator/closure* overhead, not the per-receiver allocations. The single-subscriber case actually regresses (one alloc + one clone instead of one direct convert). The crossover point sits past N = 50, and even at N = 100 the win is ~7% — within bench noise on this machine.

The real win would require eliminating the per-receiver `String` clones, which means either changing the proto schema (`exchange` field from `string` to enum int) — a wire breaking change — or installing a custom tonic codec that broadcasts pre-encoded `Bytes`. Both are larger surgeries than this codebase warrants at ≤ 40 emits/sec × small N. Not implemented; the bench is kept in `benches/hot_path.rs` as the justification.

## Broadcast fan-out: `Arc<Summary>` vs `Summary`

The `fanout_arc` and `fanout_value` benches send one summary into a `tokio::sync::broadcast` channel and wait for N concurrent subscribers to receive it. They quantify the trade-off between paying one heap allocation per emit (`Arc::new(summary)`) versus paying a `Summary` clone per receiver (two `Vec<Level>` mallocs + memcpy of ~340 bytes).

| Subscribers | `Arc<Summary>` payload | `Summary` payload | Difference |
|-------------|------------------------|-------------------|------------|
| 1           | ~6.9 µs                | ~4.7 µs           | value 32% faster |
| 10          | ~10.0 µs               | ~9.2 µs           | value 8% faster  |
| 50          | ~36.0 µs               | ~42.5 µs          | arc 15% faster   |
| 100         | ~66.3 µs               | ~98.2 µs          | arc 32% faster   |

Crossover sits around N ≈ 30. Below that, the Arc allocation overhead exceeds the saved clones. Above that, the saved clones dominate. Per-receiver slope is ~0.66 µs for arc vs ~0.98 µs for value — the ~0.32 µs delta is the cost of one `Summary` clone, matching the back-of-envelope estimate.

For the original spec (single client streaming) the broadcast payload could be plain `Summary`. The current code uses `Arc<Summary>` as a preemptive choice for future fan-out (more subscribers, multiple symbols sharing one aggregator). The bench makes the trade-off explicit rather than relying on hand-waving.

## WS-to-aggregator conduit: `watch` vs `mpsc` vs `ArcSwap + Notify`

The `conduit_single_msg` and `conduit_burst_to_latest` groups compare three primitives in a 1-producer / 1-consumer setup. `single_msg` is one send + one recv; `burst_to_latest` queues 100 items then reads only the latest (the situation in production: most snapshots become obsolete the moment a newer one arrives). All three benches use an `Arc<u64>` payload so the per-send allocation cost is identical across primitives.

| Scenario                                | `watch`   | `mpsc`    | `ArcSwap + Notify` |
|-----------------------------------------|-----------|-----------|--------------------|
| `conduit_single_msg`                    | ~600 ns   | ~273 ns   | **~180 ns**        |
| `conduit_burst_to_latest` (100 items)   | ~10.6 µs  | **~5.5 µs** | ~8.5 µs          |

Three observations:

- `ArcSwap + Notify` is the fastest **single-message** primitive — about 3× faster than `watch` and 1.5× faster than `mpsc`. The win comes from a lock-free atomic pointer swap (`ArcSwap::store`) plus a fire-and-forget wake (`Notify::notify_one`) without any of `watch`'s `RwLock` or version-counter bookkeeping.
- `mpsc` wins **burst-to-latest** because its lock-free queue is cheaper to enqueue into than `ArcSwap::store + Notify::notify_one` repeated 100 times. But the burst case is a stress test, not the production rate.
- `watch` is the slowest of the three because of the `RwLock` plus the version-counter / waker-list machinery it ships with — features we aren't using here.

**Why the code still uses `watch` rather than the faster `ArcSwap + Notify`:**

Production rate is ~40 sends/sec total across both feeds. At 180 ns each, `ArcSwap + Notify` would consume ~7 µs/sec of CPU; `watch` consumes ~24 µs/sec. The gap is ~17 µs/sec — invisible at this scale. Against that, `watch` is a stdlib primitive that any tokio user recognises immediately, while `ArcSwap + Notify` is custom code we'd have to maintain. `watch::Sender::subscribe()` also gives multi-consumer fan-out for free if a future metrics task wants the same stream; the same with `ArcSwap + Notify` requires plumbing `Notify::notify_waiters()` and reasoning about lost wakeups.

If profiling later showed the conduit as a hot spot, the swap is mechanical (~30 LOC) and the bench numbers are sitting here as the justification. For now we pay the small CPU tax to use the conventional primitive.

`mpsc` was the original choice and we moved away from it for **semantic** reasons that the microbench cannot see:

- **No backpressure on the WS read loop.** `mpsc::send().await` blocks when the queue is full; if the drain task stalls, the WS task pauses, the kernel's TCP buffer fills, and the exchange eventually disconnects us for being a slow reader. `watch::send_replace` is synchronous and never blocks.
- **No queue of stale snapshots.** `mpsc` preserves every send. If the drain task pauses for 50 ms while five snapshots arrive, those five sit in the queue and have to be processed in order, even though the merge step is going to use only the last one. `watch` keeps a single slot that the producer overwrites in place.
- **Future metrics task / second consumer.** `watch` natively supports multiple receivers. Adding a Prometheus-style metrics scraper that wants the latest snapshot per exchange is one extra `subscribe()` call. With `mpsc`, single-consumer is hard-wired into the type.
