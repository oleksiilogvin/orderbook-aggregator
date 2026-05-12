use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwapOption;
use criterion::{BenchmarkId, Criterion, black_box, criterion_group, criterion_main};
use orderbook_aggregator::aggregator::{Aggregator, merge_snapshots};
use orderbook_aggregator::exchange::binance::parse_depth;
use orderbook_aggregator::exchange::bitstamp::parse_message;
use orderbook_aggregator::book::{ExchangeId, Level, Snapshot, Summary};
use orderbook_aggregator::grpc::domain_to_proto;
use tokio::runtime::Runtime;
use tokio::sync::{Notify, broadcast, mpsc, watch};

struct LatestSlot<T> {
    value: ArcSwapOption<T>,
    notify: Notify,
}

impl<T> LatestSlot<T> {
    fn new() -> Self {
        Self {
            value: ArcSwapOption::default(),
            notify: Notify::new(),
        }
    }

    fn send(&self, val: Arc<T>) {
        self.value.store(Some(val));
        self.notify.notify_one();
    }

    async fn recv(&self) -> Option<Arc<T>> {
        self.notify.notified().await;
        self.value.load_full()
    }
}

fn binance_fixture() -> Vec<u8> {
    let mut out = String::from(r#"{"lastUpdateId":160,"bids":["#);
    for i in 0..20 {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"["{:.6}","{:.4}"]"#,
            0.028710 - 0.000001 * i as f64,
            1.5 + i as f64
        ));
    }
    out.push_str(r#"],"asks":["#);
    for i in 0..20 {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"["{:.6}","{:.4}"]"#,
            0.028720 + 0.000001 * i as f64,
            1.5 + i as f64
        ));
    }
    out.push_str("]}");
    out.into_bytes()
}

fn bitstamp_fixture(depth: usize) -> Vec<u8> {
    let mut out = String::from(
        r#"{"event":"data","channel":"order_book_ethbtc","data":{"timestamp":"1","microtimestamp":"1","bids":["#,
    );
    for i in 0..depth {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"["{:.8}","{:.4}"]"#,
            0.02871500 - 0.00000001 * i as f64,
            0.5 + i as f64
        ));
    }
    out.push_str(r#"],"asks":["#);
    for i in 0..depth {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            r#"["{:.8}","{:.4}"]"#,
            0.02872500 + 0.00000001 * i as f64,
            0.5 + i as f64
        ));
    }
    out.push_str("]}}");
    out.into_bytes()
}

fn synth_snapshot(exchange: ExchangeId, n: usize, base_bid: f64, base_ask: f64) -> Arc<Snapshot> {
    let bids: Vec<Level> = (0..n)
        .map(|i| Level::new(exchange, base_bid - 0.000001 * i as f64, 1.0))
        .collect();
    let asks: Vec<Level> = (0..n)
        .map(|i| Level::new(exchange, base_ask + 0.000001 * i as f64, 1.0))
        .collect();
    Arc::new(Snapshot { bids, asks, received_at: std::time::Instant::now() })
}

fn bench_parse(c: &mut Criterion) {
    let bin = binance_fixture();
    c.bench_function("parse_depth_binance_20", |b| {
        b.iter(|| parse_depth(black_box(&bin)).unwrap())
    });

    let bts100 = bitstamp_fixture(100);
    c.bench_function("parse_message_bitstamp_100", |b| {
        b.iter(|| parse_message(black_box(&bts100)).unwrap())
    });
}

fn bench_merge(c: &mut Criterion) {
    let bin = synth_snapshot(ExchangeId::Binance, 20, 0.028710, 0.028720);
    let bts = synth_snapshot(ExchangeId::Bitstamp, 20, 0.0287095, 0.0287205);
    let snaps_2 = vec![bin.clone(), bts.clone()];
    c.bench_function("merge_2_exchanges_20_levels_top10", |b| {
        b.iter(|| merge_snapshots(black_box(&snaps_2), 10))
    });

    let bin5: Vec<Arc<Snapshot>> = (0..5)
        .map(|i| {
            let base = 0.028710 - 0.0000001 * i as f64;
            synth_snapshot(ExchangeId::Binance, 20, base, base + 0.000010)
        })
        .collect();
    c.bench_function("merge_5_exchanges_20_levels_top10", |b| {
        b.iter(|| merge_snapshots(black_box(&bin5), 10))
    });
}

fn fixture_summary() -> Summary {
    Summary {
        spread: Some(0.0001),
        bids: (0..10)
            .map(|i| Level::new(ExchangeId::Binance, 100.0 - i as f64, 1.0))
            .collect(),
        asks: (0..10)
            .map(|i| Level::new(ExchangeId::Binance, 101.0 + i as f64, 1.0))
            .collect(),
    }
}

fn bench_fanout_arc(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("fanout_arc");
    for &n in &[1usize, 10, 50, 100] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let (tx, _) = broadcast::channel::<Arc<Summary>>(256);
            let counter = Arc::new(AtomicU64::new(0));
            for _ in 0..n {
                let mut rx = tx.subscribe();
                let counter = counter.clone();
                rt.spawn(async move {
                    while let Ok(_msg) = rx.recv().await {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }

            let summary = fixture_summary();
            b.to_async(&rt).iter(|| {
                let counter = counter.clone();
                let tx = tx.clone();
                let payload = Arc::new(summary.clone());
                async move {
                    let target = counter.load(Ordering::Relaxed) + n as u64;
                    tx.send(payload).unwrap();
                    while counter.load(Ordering::Relaxed) < target {
                        tokio::task::yield_now().await;
                    }
                }
            });
        });
    }
    group.finish();
}

fn bench_fanout_value(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("fanout_value");
    for &n in &[1usize, 10, 50, 100] {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            let (tx, _) = broadcast::channel::<Summary>(256);
            let counter = Arc::new(AtomicU64::new(0));
            for _ in 0..n {
                let mut rx = tx.subscribe();
                let counter = counter.clone();
                rt.spawn(async move {
                    while let Ok(_msg) = rx.recv().await {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }

            let summary = fixture_summary();
            b.to_async(&rt).iter(|| {
                let counter = counter.clone();
                let tx = tx.clone();
                let payload = summary.clone();
                async move {
                    let target = counter.load(Ordering::Relaxed) + n as u64;
                    tx.send(payload).unwrap();
                    while counter.load(Ordering::Relaxed) < target {
                        tokio::task::yield_now().await;
                    }
                }
            });
        });
    }
    group.finish();
}

fn bench_conduit_single_msg(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("conduit_single_msg");

    group.bench_function("watch", |b| {
        b.to_async(&rt).iter(|| async {
            let (tx, mut rx) = watch::channel::<Option<Arc<u64>>>(None);
            tx.send_replace(Some(Arc::new(42)));
            rx.changed().await.unwrap();
            let _ = (*rx.borrow_and_update()).clone();
        });
    });

    group.bench_function("mpsc", |b| {
        b.to_async(&rt).iter(|| async {
            let (tx, mut rx) = mpsc::channel::<Arc<u64>>(8);
            tx.send(Arc::new(42)).await.unwrap();
            let _ = rx.recv().await.unwrap();
        });
    });

    group.bench_function("arcswap_notify", |b| {
        b.to_async(&rt).iter(|| async {
            let slot: LatestSlot<u64> = LatestSlot::new();
            slot.send(Arc::new(42));
            let _ = slot.recv().await;
        });
    });

    group.finish();
}

fn bench_conduit_burst_to_latest(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("conduit_burst_to_latest");

    group.bench_function("watch_100", |b| {
        b.to_async(&rt).iter(|| async {
            let (tx, mut rx) = watch::channel::<Option<Arc<u64>>>(None);
            for i in 0..100u64 {
                tx.send_replace(Some(Arc::new(i)));
            }
            rx.changed().await.unwrap();
            let _ = (*rx.borrow_and_update()).clone();
        });
    });

    group.bench_function("mpsc_100", |b| {
        b.to_async(&rt).iter(|| async {
            let (tx, mut rx) = mpsc::channel::<Arc<u64>>(128);
            for i in 0..100u64 {
                tx.send(Arc::new(i)).await.unwrap();
            }
            let mut latest: Option<Arc<u64>> = None;
            while let Ok(v) = rx.try_recv() {
                latest = Some(v);
            }
            black_box(latest);
        });
    });

    group.bench_function("arcswap_notify_100", |b| {
        b.to_async(&rt).iter(|| async {
            let slot: LatestSlot<u64> = LatestSlot::new();
            for i in 0..100u64 {
                slot.send(Arc::new(i));
            }
            let _ = slot.recv().await;
        });
    });

    group.finish();
}

fn parse_fixed_8(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let (sign, mut idx) = match bytes[0] {
        b'-' => (-1i64, 1usize),
        b'+' => (1, 1),
        _ => (1, 0),
    };
    let mut int_part: i64 = 0;
    let mut frac_part: i64 = 0;
    let mut frac_digits: u32 = 0;
    let mut saw_digit = false;

    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
        int_part = int_part.checked_mul(10)?.checked_add((bytes[idx] - b'0') as i64)?;
        saw_digit = true;
        idx += 1;
    }

    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        while idx < bytes.len() && frac_digits < 8 && bytes[idx].is_ascii_digit() {
            frac_part = frac_part * 10 + (bytes[idx] - b'0') as i64;
            frac_digits += 1;
            saw_digit = true;
            idx += 1;
        }
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
    }

    if !saw_digit || idx != bytes.len() {
        return None;
    }

    let pad = 10i64.pow(8 - frac_digits);
    let result = int_part.checked_mul(100_000_000)?.checked_add(frac_part * pad)?;
    Some(sign * result)
}

fn bench_number_parse(c: &mut Criterion) {
    let mut group = c.benchmark_group("number_parse");
    let s_short = "0.02871";
    let s_long = "0.02871588";
    let s_amount = "1.5";
    let s_int = "100";

    group.bench_function("f64_short", |b| {
        b.iter(|| black_box(s_short).parse::<f64>().unwrap())
    });
    group.bench_function("fixed_short", |b| {
        b.iter(|| parse_fixed_8(black_box(s_short)).unwrap())
    });
    group.bench_function("f64_long", |b| {
        b.iter(|| black_box(s_long).parse::<f64>().unwrap())
    });
    group.bench_function("fixed_long", |b| {
        b.iter(|| parse_fixed_8(black_box(s_long)).unwrap())
    });
    group.bench_function("f64_amount", |b| {
        b.iter(|| black_box(s_amount).parse::<f64>().unwrap())
    });
    group.bench_function("fixed_amount", |b| {
        b.iter(|| parse_fixed_8(black_box(s_amount)).unwrap())
    });
    group.bench_function("f64_int", |b| {
        b.iter(|| black_box(s_int).parse::<f64>().unwrap())
    });
    group.bench_function("fixed_int", |b| {
        b.iter(|| parse_fixed_8(black_box(s_int)).unwrap())
    });

    group.finish();
}

fn bench_grpc_encode_per_subscriber(c: &mut Criterion) {
    let summary = Summary {
        spread: Some(0.0001),
        bids: (0..10)
            .map(|i| Level::new(ExchangeId::Binance, 100.0 - i as f64, 1.0 + i as f64))
            .collect(),
        asks: (0..10)
            .map(|i| Level::new(ExchangeId::Bitstamp, 101.0 + i as f64, 1.0 + i as f64))
            .collect(),
    };

    let mut group = c.benchmark_group("grpc_encode_per_subscriber");
    for &n in &[1usize, 10, 50, 100] {
        group.bench_with_input(BenchmarkId::new("convert_per_sub", n), &n, |b, &n| {
            b.iter(|| {
                for _ in 0..n {
                    black_box(domain_to_proto(black_box(&summary)));
                }
            });
        });
        group.bench_with_input(BenchmarkId::new("convert_once_clone", n), &n, |b, &n| {
            b.iter(|| {
                let pb = Arc::new(domain_to_proto(black_box(&summary)));
                for _ in 0..n {
                    black_box((*pb).clone());
                }
            });
        });
    }
    group.finish();
}

fn bench_ingest(c: &mut Criterion) {
    let snap = synth_snapshot(ExchangeId::Binance, 20, 0.028710, 0.028720);
    let agg = Aggregator::new();
    c.bench_function("ingest_single", |b| {
        b.iter(|| {
            agg.ingest(ExchangeId::Binance, black_box(snap.clone()));
        });
    });
}

criterion_group!(
    benches,
    bench_parse,
    bench_merge,
    bench_fanout_arc,
    bench_fanout_value,
    bench_conduit_single_msg,
    bench_conduit_burst_to_latest,
    bench_number_parse,
    bench_grpc_encode_per_subscriber,
    bench_ingest,
);
criterion_main!(benches);
