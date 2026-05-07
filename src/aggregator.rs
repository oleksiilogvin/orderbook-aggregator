use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use tokio::sync::{Notify, broadcast, mpsc};
use tracing::trace;

use crate::book::{ExchangeId, Level, NUM_EXCHANGES, Snapshot, Summary};

pub const TOP_N: usize = 10;

pub struct Aggregator {
    state: [ArcSwapOption<Snapshot>; NUM_EXCHANGES],
    notify: Notify,
    summaries_tx: broadcast::Sender<Summary>,
    min_interval: Duration,
}

impl Aggregator {
    pub fn new(min_interval: Duration, broadcast_capacity: usize) -> Arc<Self> {
        let (summaries_tx, _rx) = broadcast::channel(broadcast_capacity);
        Arc::new(Self {
            state: std::array::from_fn(|_| ArcSwapOption::<Snapshot>::default()),
            notify: Notify::new(),
            summaries_tx,
            min_interval,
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
        self.state[id.index()].store(Some(Arc::new(snap)));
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
            tokio::time::sleep(self.min_interval).await;
        }
    }

    pub fn merge(&self) -> Summary {
        let snaps: Vec<_> = self.state.iter().filter_map(|s| s.load_full()).collect();
        merge_snapshots(&snaps, TOP_N)
    }
}

pub fn merge_snapshots(snaps: &[Arc<Snapshot>], top_n: usize) -> Summary {
    let bids = take_top_n(snaps, |s| &s.bids, |incoming, current| incoming > current, top_n);
    let asks = take_top_n(snaps, |s| &s.asks, |incoming, current| incoming < current, top_n);
    let spread = match (asks.first(), bids.first()) {
        (Some(a), Some(b)) => Some(a.price - b.price),
        _ => None,
    };
    Summary { spread, bids, asks }
}

fn take_top_n<S>(
    snapshots: &[Arc<Snapshot>],
    select: S,
    comes_first: impl Fn(f64, f64) -> bool,
    top_n: usize,
) -> Vec<Level>
where
    S: Fn(&Snapshot) -> &[Level],
{
    let mut cursors = [0usize; NUM_EXCHANGES];
    let mut out = Vec::with_capacity(top_n);

    while out.len() < top_n {
        let mut chosen: Option<usize> = None;
        let mut chosen_price: f64 = 0.0;
        for (i, snap) in snapshots.iter().enumerate() {
            let levels = select(snap);
            let Some(level) = levels.get(cursors[i]) else { continue };
            match chosen {
                None => {
                    chosen = Some(i);
                    chosen_price = level.price;
                }
                Some(_) if comes_first(level.price, chosen_price) => {
                    chosen = Some(i);
                    chosen_price = level.price;
                }
                _ => {}
            }
        }
        match chosen {
            Some(i) => {
                let levels = select(&snapshots[i]);
                out.push(levels[cursors[i]]);
                cursors[i] += 1;
            }
            None => break,
        }
    }
    out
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
    fn ties_broken_by_input_order() {
        let binance_snap = snap(&[(ExchangeId::Binance, 100.0, 1.0)], &[]);
        let bitstamp_snap = snap(&[(ExchangeId::Bitstamp, 100.0, 1.0)], &[]);
        let summary = merge_snapshots(&[binance_snap, bitstamp_snap], 10);
        assert_eq!(summary.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(summary.bids[1].exchange, ExchangeId::Bitstamp);
    }
}
