use std::array::from_fn;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use tokio::sync::{Notify, broadcast, mpsc};
use tracing::trace;

use crate::book::{ExchangeId, Level, NUM_EXCHANGES, Snapshot, Summary};

pub const TOP_N: usize = 10;
pub const STALE_AFTER: Duration = Duration::from_secs(5);

struct LiveSnapshot {
    snapshot: Arc<Snapshot>,
    received_at: Instant,
}

pub struct Aggregator {
    state: [ArcSwapOption<LiveSnapshot>; NUM_EXCHANGES],
    notify: Notify,
    summaries_tx: broadcast::Sender<Summary>,
}

impl Aggregator {
    pub fn new(broadcast_capacity: usize) -> Arc<Self> {
        let (summaries_tx, _rx) = broadcast::channel(broadcast_capacity);
        Arc::new(Self {
            state: from_fn(|_| ArcSwapOption::<LiveSnapshot>::default()),
            notify: Notify::new(),
            summaries_tx,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Summary> {
        self.summaries_tx.subscribe()
    }

    pub fn sender(&self) -> broadcast::Sender<Summary> {
        self.summaries_tx.clone()
    }

    pub fn subscriber_count(&self) -> usize {
        self.summaries_tx.receiver_count()
    }

    pub fn ingest(&self, id: ExchangeId, snap: Snapshot) {
        self.state[id.index()].store(Some(Arc::new(LiveSnapshot {
            snapshot: Arc::new(snap),
            received_at: Instant::now(),
        })));
        self.notify.notify_one();
    }

    pub async fn drain(self: Arc<Self>, id: ExchangeId, mut rx: mpsc::Receiver<Snapshot>) {
        while let Some(snap) = rx.recv().await {
            self.ingest(id, snap);
        }
    }

    pub async fn run_emitter(self: Arc<Self>) {
        loop {
            self.notify.notified().await;
            let summary = self.merge();
            let _ = self.summaries_tx.send(summary);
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
            .filter(|live| now.duration_since(live.received_at) < STALE_AFTER)
            .map(|live| live.snapshot.clone())
            .collect();
        merge_snapshots(&snaps, TOP_N)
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
    let mut cursors = [0usize; NUM_EXCHANGES];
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

        agg.state[ExchangeId::Binance.index()].store(Some(Arc::new(LiveSnapshot {
            snapshot: Arc::new(Snapshot {
                bids: vec![Level::new(ExchangeId::Binance, 100.0, 1.0)],
                asks: vec![Level::new(ExchangeId::Binance, 101.0, 1.0)],
            }),
            received_at: now - STALE_AFTER - Duration::from_millis(1),
        })));
        agg.state[ExchangeId::Bitstamp.index()].store(Some(Arc::new(LiveSnapshot {
            snapshot: Arc::new(Snapshot {
                bids: vec![Level::new(ExchangeId::Bitstamp, 99.0, 1.0)],
                asks: vec![Level::new(ExchangeId::Bitstamp, 102.0, 1.0)],
            }),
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
