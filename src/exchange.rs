use std::time::Duration;

use anyhow::Result;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::book::{ExchangeId, Snapshot};

/// Driver for a single exchange feed.
///
/// Implementations connect to a websocket, parse messages into [`Snapshot`]s,
/// and forward them through `out`. Each call to [`Exchange::run`] should run a
/// single connect-parse-forward attempt and return `Ok(())` on graceful close
/// or `Err` on failure. The outer `run_with_reconnect` wrapper handles backoff
/// and retries.
pub trait Exchange: Send + Sync + 'static {
    fn id(&self) -> ExchangeId;
    fn pair(&self) -> &str;

    fn run(
        &self,
        out: &mpsc::Sender<Snapshot>,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
}

/// Exponential backoff bounded between `min` and `max`.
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

/// Run an exchange driver with automatic reconnect and exponential backoff.
///
/// Resets backoff on a successful connection (signalled by `run` returning `Ok`
/// or running for at least [`STABLE_THRESHOLD`] before erroring).
pub async fn run_with_reconnect<E: Exchange>(exchange: E, out: mpsc::Sender<Snapshot>) {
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
                warn!(exchange = %id, error = %err, "feed errored, reconnecting");
            }
        }
        let delay = backoff.next_delay();
        tokio::time::sleep(delay).await;
    }
}
