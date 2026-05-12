use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::book::{ExchangeId, Snapshot};

pub mod binance;
pub mod bitstamp;

pub type SnapshotChannel = watch::Sender<Option<Arc<Snapshot>>>;

pub trait Exchange: Send + Sync + 'static {
    fn id(&self) -> ExchangeId;
    fn pair(&self) -> &str;

    fn run(
        &self,
        out: &SnapshotChannel,
    ) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    current: Duration,
    min: Duration,
    max: Duration,
}

impl Backoff {
    pub const fn new(min: Duration, max: Duration) -> Self {
        Self { current: min, min, max }
    }

    pub fn reset(&mut self) {
        self.current = self.min;
    }

    pub fn next_delay(&mut self) -> Duration {
        let d = self.current;
        self.current = (self.current * 2).min(self.max);
        d
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new(Duration::from_millis(250), Duration::from_secs(10))
    }
}

pub async fn run_with_reconnect<E: Exchange>(exchange: E, out: SnapshotChannel) {
    const STABLE_THRESHOLD: Duration = Duration::from_secs(30);

    let id = exchange.id();
    let mut backoff = Backoff::default();
    loop {
        let started = tokio::time::Instant::now();
        match exchange.run(&out).await {
            Ok(()) => {
                info!(exchange = %id, "feed closed cleanly, reconnecting");
                backoff.reset();
            }
            Err(err) => {
                if started.elapsed() >= STABLE_THRESHOLD {
                    backoff.reset();
                }
                warn!(exchange = %id, error = ?err, "feed errored, reconnecting");
            }
        }
        let delay = backoff.next_delay();
        tokio::time::sleep(delay).await;
    }
}
