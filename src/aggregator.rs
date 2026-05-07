use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use tokio::sync::{Notify, broadcast, mpsc};
use tracing::trace;

use crate::book::{ExchangeId, Level, NUM_EXCHANGES, Snapshot, Summary};

pub const TOP_N: usize = 10;

/// Holds the latest snapshot per exchange and broadcasts merged [`Summary`]s.
///
/// Hot path:
/// - WS clients push into per-exchange `mpsc<Snapshot>` channels (see [`Aggregator::drain`]).
/// - [`Aggregator::ingest`] swaps the per-exchange `ArcSwapOption` and signals a `Notify`.
/// - The emitter task ([`Aggregator::run_emitter`]) wakes, merges, broadcasts, then
///   sleeps `min_interval` to coalesce bursts.
///
/// `min_interval` trades latency vs duplicate work. With both feeds at 100ms,
/// 15ms keeps emissions promptly fresh while collapsing same-tick bursts.
pub struct Aggregator {
    state: [ArcSwapOption<Snapshot>; NUM_EXCHANGES],
    notify: Notify,
    tx: broadcast::Sender<Summary>,
    min_interval: Duration,
}

impl Aggregator {
    pub fn new(min_interval: Duration, broadcast_capacity: usize) -> Arc<Self> {
        let (tx, _rx) = broadcast::channel(broadcast_capacity);
        Arc::new(Self {
            state: std::array::from_fn(|_| ArcSwapOption::<Snapshot>::default()),
            notify: Notify::new(),
            tx,
            min_interval,
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Summary> {
        self.tx.subscribe()
    }

    /// Number of currently active subscribers. Useful for tests and metrics.
    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Replace the snapshot for `id` and wake the emitter.
    pub fn ingest(&self, id: ExchangeId, snap: Snapshot) {
        self.state[id.index()].store(Some(Arc::new(snap)));
        self.notify.notify_one();
    }

    /// Drains an exchange's mpsc channel into [`Self::ingest`]. Returns when the
    /// sender drops.
    pub async fn drain(self: Arc<Self>, id: ExchangeId, mut rx: mpsc::Receiver<Snapshot>) {
        while let Some(snap) = rx.recv().await {
            self.ingest(id, snap);
        }
    }

    /// Emitter loop: wait for ingest signal, merge top-N, broadcast, rate-limit.
    /// Runs until the broadcast sender has no subscribers AND no senders remain
    /// (i.e. the aggregator's owning Arc is dropped).
    pub async fn run_emitter(self: Arc<Self>) {
        loop {
            self.notify.notified().await;
            let summary = self.merge();
            // Send returns Err when no subscribers; that's fine, drop the summary.
            let _ = self.tx.send(summary);
            trace!("emitted summary");
            tokio::time::sleep(self.min_interval).await;
        }
    }

    pub fn merge(&self) -> Summary {
        let snaps: Vec<_> = self.state.iter().filter_map(|s| s.load_full()).collect();
        merge_snapshots(&snaps, TOP_N)
    }
}

/// Pure top-K merge of N pre-sorted snapshots.
///
/// Bids are extracted in descending price order, asks in ascending. Output
/// length is at most `top_n` per side. Tie-break on equal prices uses the
/// snapshot's index in `snaps` (deterministic).
pub fn merge_snapshots(snaps: &[Arc<Snapshot>], top_n: usize) -> Summary {
    let bids = top_k(snaps, |s| &s.bids, |a, b| a > b, top_n);
    let asks = top_k(snaps, |s| &s.asks, |a, b| a < b, top_n);
    let spread = match (asks.first(), bids.first()) {
        (Some(a), Some(b)) => Some(a.price - b.price),
        _ => None,
    };
    Summary { spread, bids, asks }
}

/// k-way merge of pre-sorted `Level` lists.
///
/// `select` is the price extractor (`|s| &s.bids`); `better(a, b)` returns true
/// when price `a` should appear before price `b` in the output. For bids that's
/// `a > b` (descending), for asks `a < b` (ascending).
fn top_k<S>(
    snaps: &[Arc<Snapshot>],
    select: S,
    better: impl Fn(f64, f64) -> bool,
    k: usize,
) -> Vec<Level>
where
    S: Fn(&Snapshot) -> &[Level],
{
    let mut cursors = [0usize; NUM_EXCHANGES];
    let mut out = Vec::with_capacity(k);

    while out.len() < k {
        let mut chosen: Option<usize> = None;
        let mut chosen_price: f64 = 0.0;
        for (i, snap) in snaps.iter().enumerate() {
            let levels = select(snap);
            let Some(level) = levels.get(cursors[i]) else { continue };
            match chosen {
                None => {
                    chosen = Some(i);
                    chosen_price = level.price;
                }
                Some(_) if better(level.price, chosen_price) => {
                    chosen = Some(i);
                    chosen_price = level.price;
                }
                _ => {}
            }
        }
        match chosen {
            Some(i) => {
                let levels = select(&snaps[i]);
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
            bids: bids.iter().map(|&(e, p, a)| Level::new(e, p, a)).collect(),
            asks: asks.iter().map(|&(e, p, a)| Level::new(e, p, a)).collect(),
        })
    }

    #[test]
    fn merges_two_books_correctly() {
        let bin = snap(
            &[(ExchangeId::Binance, 100.0, 1.0), (ExchangeId::Binance, 99.0, 2.0)],
            &[(ExchangeId::Binance, 101.0, 1.0), (ExchangeId::Binance, 102.0, 2.0)],
        );
        let bts = snap(
            &[(ExchangeId::Bitstamp, 99.5, 5.0), (ExchangeId::Bitstamp, 98.0, 6.0)],
            &[(ExchangeId::Bitstamp, 101.5, 4.0), (ExchangeId::Bitstamp, 103.0, 3.0)],
        );
        let s = merge_snapshots(&[bin, bts], 4);

        // bids descending: 100 (bin), 99.5 (bts), 99 (bin), 98 (bts)
        assert_eq!(s.bids.len(), 4);
        assert_eq!(s.bids[0].price, 100.0);
        assert_eq!(s.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(s.bids[1].price, 99.5);
        assert_eq!(s.bids[1].exchange, ExchangeId::Bitstamp);
        assert_eq!(s.bids[2].price, 99.0);
        assert_eq!(s.bids[3].price, 98.0);

        // asks ascending: 101 (bin), 101.5 (bts), 102 (bin), 103 (bts)
        assert_eq!(s.asks.len(), 4);
        assert_eq!(s.asks[0].price, 101.0);
        assert_eq!(s.asks[1].price, 101.5);

        // spread = best_ask - best_bid = 101 - 100 = 1
        assert_eq!(s.spread, Some(1.0));
    }

    #[test]
    fn truncates_to_top_n() {
        let bin = snap(
            &[
                (ExchangeId::Binance, 100.0, 1.0),
                (ExchangeId::Binance, 99.0, 1.0),
                (ExchangeId::Binance, 98.0, 1.0),
            ],
            &[],
        );
        let s = merge_snapshots(&[bin], 2);
        assert_eq!(s.bids.len(), 2);
        assert!(s.asks.is_empty());
        assert!(s.spread.is_none());
    }

    #[test]
    fn one_exchange_dominates() {
        let bin = snap(
            &[(ExchangeId::Binance, 100.0, 1.0), (ExchangeId::Binance, 99.0, 1.0)],
            &[],
        );
        let bts = snap(
            &[(ExchangeId::Bitstamp, 50.0, 1.0)],
            &[],
        );
        let s = merge_snapshots(&[bin, bts], 10);
        // Binance bids both come first; Bitstamp's 50 last
        assert_eq!(s.bids.len(), 3);
        assert_eq!(s.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(s.bids[1].exchange, ExchangeId::Binance);
        assert_eq!(s.bids[2].exchange, ExchangeId::Bitstamp);
    }

    #[test]
    fn negative_spread_when_books_cross() {
        let bin = snap(
            &[(ExchangeId::Binance, 100.0, 1.0)],
            &[(ExchangeId::Binance, 99.5, 1.0)], // crosses bid
        );
        let s = merge_snapshots(&[bin], 10);
        assert_eq!(s.spread, Some(-0.5));
    }

    #[test]
    fn no_snapshots_yields_empty_summary() {
        let s = merge_snapshots(&[], 10);
        assert!(s.bids.is_empty());
        assert!(s.asks.is_empty());
        assert!(s.spread.is_none());
    }

    #[test]
    fn ties_broken_by_input_order() {
        let bin = snap(&[(ExchangeId::Binance, 100.0, 1.0)], &[]);
        let bts = snap(&[(ExchangeId::Bitstamp, 100.0, 1.0)], &[]);
        let s = merge_snapshots(&[bin, bts], 10);
        // Same price, both 100 — first input wins the tie.
        assert_eq!(s.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(s.bids[1].exchange, ExchangeId::Bitstamp);
    }
}
