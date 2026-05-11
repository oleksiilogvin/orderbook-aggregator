use std::array::from_fn;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use tokio::sync::{Notify, broadcast, watch};
use tracing::{debug, trace};

use crate::book::{ExchangeId, Level, NUM_EXCHANGES, Snapshot, Summary};

pub const TOP_N: usize = 10;
pub const STALE_AFTER: Duration = Duration::from_secs(5);

pub struct Aggregator {
    state: [ArcSwapOption<Snapshot>; NUM_EXCHANGES],
    notify: Notify,
    summaries_tx: broadcast::Sender<Arc<Summary>>,
}

impl Aggregator {
    pub fn new(broadcast_capacity: usize) -> Arc<Self> {
        let (summaries_tx, _rx) = broadcast::channel(broadcast_capacity);
        Arc::new(Self {
            state: from_fn(|_| ArcSwapOption::<Snapshot>::default()),
            notify: Notify::new(),
            summaries_tx,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Summary>> {
        self.summaries_tx.subscribe()
    }

    pub fn sender(&self) -> broadcast::Sender<Arc<Summary>> {
        self.summaries_tx.clone()
    }

    pub fn subscriber_count(&self) -> usize {
        self.summaries_tx.receiver_count()
    }

    pub fn ingest(&self, id: ExchangeId, snap: Arc<Snapshot>) {
        debug!(
            exchange = %id,
            bids_n = snap.bids.len(),
            asks_n = snap.asks.len(),
            "recv\n{}",
            format_snapshot_table(&snap, 5)
        );
        self.state[id.index()].store(Some(snap));
        self.notify.notify_one();
    }

    pub async fn drain(
        self: Arc<Self>,
        id: ExchangeId,
        mut rx: watch::Receiver<Option<Arc<Snapshot>>>,
    ) {
        while rx.changed().await.is_ok() {
            let latest = rx.borrow_and_update().clone();
            if let Some(snap) = latest {
                self.ingest(id, snap);
            }
        }
    }

    pub async fn run_emitter(self: Arc<Self>) {
        loop {
            self.notify.notified().await;
            let summary = self.merge();
            debug!(
                sources = %format_sources(&summary),
                spread = ?summary.spread,
                "emit\n{}",
                format_summary_table(&summary, 5)
            );
            let _ = self.summaries_tx.send(Arc::new(summary));
            trace!("emitted summary");
        }
    }

    pub fn merge(&self) -> Summary {
        self.merge_at(Instant::now())
    }

    fn merge_at(&self, now: Instant) -> Summary {
        let snaps: Vec<Arc<Snapshot>> = self
            .state
            .iter()
            .filter_map(|slot| slot.load_full())
            .filter(|snap| now.duration_since(snap.received_at) < STALE_AFTER)
            .collect();
        merge_snapshots(&snaps, TOP_N)
    }
}

fn format_snapshot_table(snap: &Snapshot, take: usize) -> String {
    let mut out = String::from("\n");
    out.push_str("           BIDS                       ASKS\n");
    out.push_str("    price        amount        price        amount\n");
    let rows = snap.bids.len().min(take).max(snap.asks.len().min(take));
    for i in 0..rows {
        let bid = match snap.bids.get(i) {
            Some(l) => format!("{:>10.8} {:>10.6}", l.price, l.amount),
            None => format!("{:>10} {:>10}", "", ""),
        };
        let ask = match snap.asks.get(i) {
            Some(l) => format!("{:>10.8} {:>10.6}", l.price, l.amount),
            None => format!("{:>10} {:>10}", "", ""),
        };
        out.push_str(&format!("    {}     {}\n", bid, ask));
    }
    out
}

fn format_summary_table(summary: &Summary, take: usize) -> String {
    let mut out = String::from("\n");
    out.push_str("         BIDS (merged)                          ASKS (merged)\n");
    out.push_str("   exch         price        amount      exch         price        amount\n");
    let rows = summary.bids.len().min(take).max(summary.asks.len().min(take));
    for i in 0..rows {
        let bid = match summary.bids.get(i) {
            Some(l) => format!(
                "{:<8} {:>10.8} {:>10.6}",
                l.exchange.as_str(),
                l.price,
                l.amount
            ),
            None => format!("{:<8} {:>10} {:>10}", "", "", ""),
        };
        let ask = match summary.asks.get(i) {
            Some(l) => format!(
                "{:<8} {:>10.8} {:>10.6}",
                l.exchange.as_str(),
                l.price,
                l.amount
            ),
            None => format!("{:<8} {:>10} {:>10}", "", "", ""),
        };
        out.push_str(&format!("   {}     {}\n", bid, ask));
    }
    out
}

fn format_sources(summary: &Summary) -> String {
    let mut seen = [false; NUM_EXCHANGES];
    for level in summary.bids.iter().chain(summary.asks.iter()) {
        seen[level.exchange.index()] = true;
    }
    let names: Vec<&str> = ExchangeId::ALL
        .iter()
        .filter(|id| seen[id.index()])
        .map(|id| id.as_str())
        .collect();
    if names.is_empty() {
        String::from("none")
    } else {
        names.join(",")
    }
}

pub fn merge_snapshots(snaps: &[Arc<Snapshot>], top_n: usize) -> Summary {
    let bids = take_top_n(snaps, |s| &s.bids, comes_first_bid, top_n);
    let asks = take_top_n(snaps, |s| &s.asks, comes_first_ask, top_n);
    let spread = match (asks.first(), bids.first()) {
        (Some(a), Some(b)) => Some(a.price - b.price),
        _ => None,
    };
    Summary { spread, bids, asks }
}

fn comes_first_bid(a: &Level, b: &Level) -> bool {
    if a.price == b.price { a.amount > b.amount } else { a.price > b.price }
}

fn comes_first_ask(a: &Level, b: &Level) -> bool {
    if a.price == b.price { a.amount > b.amount } else { a.price < b.price }
}

fn take_top_n<S>(
    snapshots: &[Arc<Snapshot>],
    levels_of: S,
    comes_first: impl Fn(&Level, &Level) -> bool,
    n: usize,
) -> Vec<Level>
where
    S: Fn(&Snapshot) -> &[Level],
{
    let mut cursors = vec![0usize; snapshots.len()];
    let mut result = Vec::with_capacity(n);

    while result.len() < n {
        let mut chosen: Option<(usize, Level)> = None;
        for (i, snap) in snapshots.iter().enumerate() {
            let levels = levels_of(snap);
            let Some(&level) = levels.get(cursors[i]) else { continue };
            let take = match chosen {
                None => true,
                Some((_, current)) => comes_first(&level, &current),
            };
            if take {
                chosen = Some((i, level));
            }
        }
        match chosen {
            Some((i, _)) => {
                let levels = levels_of(&snapshots[i]);
                result.push(levels[cursors[i]]);
                cursors[i] += 1;
            }
            None => break,
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(bids: &[(ExchangeId, f64, f64)], asks: &[(ExchangeId, f64, f64)]) -> Arc<Snapshot> {
        Arc::new(Snapshot {
            bids: bids.iter().map(|&(exchange, price, amount)| Level::new(exchange, price, amount)).collect(),
            asks: asks.iter().map(|&(exchange, price, amount)| Level::new(exchange, price, amount)).collect(),
            received_at: Instant::now(),
        })
    }

    #[test]
    fn merges_two_books_correctly() {
        let binance_snap = snap(
            &[(ExchangeId::Binance, 100.0, 1.0), (ExchangeId::Binance, 99.0, 2.0)],
            &[(ExchangeId::Binance, 101.0, 1.0), (ExchangeId::Binance, 102.0, 2.0)],
        );
        let bitstamp_snap = snap(
            &[(ExchangeId::Bitstamp, 99.5, 5.0), (ExchangeId::Bitstamp, 98.0, 6.0)],
            &[(ExchangeId::Bitstamp, 101.5, 4.0), (ExchangeId::Bitstamp, 103.0, 3.0)],
        );
        let summary = merge_snapshots(&[binance_snap, bitstamp_snap], 4);

        assert_eq!(summary.bids.len(), 4);
        assert_eq!(summary.bids[0].price, 100.0);
        assert_eq!(summary.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(summary.bids[1].price, 99.5);
        assert_eq!(summary.bids[1].exchange, ExchangeId::Bitstamp);
        assert_eq!(summary.bids[2].price, 99.0);
        assert_eq!(summary.bids[3].price, 98.0);

        assert_eq!(summary.asks.len(), 4);
        assert_eq!(summary.asks[0].price, 101.0);
        assert_eq!(summary.asks[1].price, 101.5);

        assert_eq!(summary.spread, Some(1.0));
    }

    #[test]
    fn truncates_to_take_top_n() {
        let binance_snap = snap(
            &[
                (ExchangeId::Binance, 100.0, 1.0),
                (ExchangeId::Binance, 99.0, 1.0),
                (ExchangeId::Binance, 98.0, 1.0),
            ],
            &[],
        );
        let summary = merge_snapshots(&[binance_snap], 2);
        assert_eq!(summary.bids.len(), 2);
        assert!(summary.asks.is_empty());
        assert!(summary.spread.is_none());
    }

    #[test]
    fn one_exchange_dominates() {
        let binance_snap = snap(
            &[(ExchangeId::Binance, 100.0, 1.0), (ExchangeId::Binance, 99.0, 1.0)],
            &[],
        );
        let bitstamp_snap = snap(
            &[(ExchangeId::Bitstamp, 50.0, 1.0)],
            &[],
        );
        let summary = merge_snapshots(&[binance_snap, bitstamp_snap], 10);
        assert_eq!(summary.bids.len(), 3);
        assert_eq!(summary.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(summary.bids[1].exchange, ExchangeId::Binance);
        assert_eq!(summary.bids[2].exchange, ExchangeId::Bitstamp);
    }

    #[test]
    fn negative_spread_when_books_cross() {
        let binance_snap = snap(
            &[(ExchangeId::Binance, 100.0, 1.0)],
            &[(ExchangeId::Binance, 99.5, 1.0)],
        );
        let summary = merge_snapshots(&[binance_snap], 10);
        assert_eq!(summary.spread, Some(-0.5));
    }

    #[test]
    fn no_snapshots_yields_empty_summary() {
        let summary = merge_snapshots(&[], 10);
        assert!(summary.bids.is_empty());
        assert!(summary.asks.is_empty());
        assert!(summary.spread.is_none());
    }

    #[test]
    fn merges_more_than_two_sources() {
        let snaps: Vec<Arc<Snapshot>> = (0..5)
            .map(|i| {
                let exchange = if i % 2 == 0 { ExchangeId::Binance } else { ExchangeId::Bitstamp };
                snap(
                    &[(exchange, 100.0 - i as f64, 1.0)],
                    &[(exchange, 200.0 + i as f64, 1.0)],
                )
            })
            .collect();
        let summary = merge_snapshots(&snaps, 10);
        assert_eq!(summary.bids.len(), 5);
        assert_eq!(summary.asks.len(), 5);
        assert_eq!(summary.bids[0].price, 100.0);
        assert_eq!(summary.bids[4].price, 96.0);
        assert_eq!(summary.asks[0].price, 200.0);
        assert_eq!(summary.asks[4].price, 204.0);
    }

    #[test]
    fn ties_broken_by_input_order_when_amount_equal() {
        let binance_snap = snap(&[(ExchangeId::Binance, 100.0, 1.0)], &[]);
        let bitstamp_snap = snap(&[(ExchangeId::Bitstamp, 100.0, 1.0)], &[]);
        let summary = merge_snapshots(&[binance_snap, bitstamp_snap], 10);
        assert_eq!(summary.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(summary.bids[1].exchange, ExchangeId::Bitstamp);
    }

    #[test]
    fn merge_filters_stale_snapshots() {
        let agg = Aggregator::new(8);
        let now = Instant::now();

        agg.state[ExchangeId::Binance.index()].store(Some(Arc::new(Snapshot {
            bids: vec![Level::new(ExchangeId::Binance, 100.0, 1.0)],
            asks: vec![Level::new(ExchangeId::Binance, 101.0, 1.0)],
            received_at: now - STALE_AFTER - Duration::from_millis(1),
        })));
        agg.state[ExchangeId::Bitstamp.index()].store(Some(Arc::new(Snapshot {
            bids: vec![Level::new(ExchangeId::Bitstamp, 99.0, 1.0)],
            asks: vec![Level::new(ExchangeId::Bitstamp, 102.0, 1.0)],
            received_at: now,
        })));

        let summary = agg.merge_at(now);
        assert_eq!(summary.bids.len(), 1);
        assert_eq!(summary.bids[0].exchange, ExchangeId::Bitstamp);
        assert_eq!(summary.asks.len(), 1);
        assert_eq!(summary.asks[0].exchange, ExchangeId::Bitstamp);
    }

    #[test]
    fn equal_price_breaks_by_larger_amount() {
        let binance_snap = snap(
            &[(ExchangeId::Binance, 100.0, 1.0)],
            &[(ExchangeId::Binance, 200.0, 3.0)],
        );
        let bitstamp_snap = snap(
            &[(ExchangeId::Bitstamp, 100.0, 5.0)],
            &[(ExchangeId::Bitstamp, 200.0, 7.0)],
        );
        let summary = merge_snapshots(&[binance_snap, bitstamp_snap], 10);

        assert_eq!(summary.bids[0].exchange, ExchangeId::Bitstamp);
        assert_eq!(summary.bids[0].amount, 5.0);
        assert_eq!(summary.bids[1].exchange, ExchangeId::Binance);

        assert_eq!(summary.asks[0].exchange, ExchangeId::Bitstamp);
        assert_eq!(summary.asks[0].amount, 7.0);
        assert_eq!(summary.asks[1].exchange, ExchangeId::Binance);
    }
}
