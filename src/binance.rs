use anyhow::{Context, Result};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::debug;

use crate::book::{ExchangeId, Level, Snapshot};
use crate::exchange::Exchange;

pub struct Binance {
    pair: String,
}

impl Binance {
    pub fn new(pair: impl Into<String>) -> Self {
        Self { pair: pair.into() }
    }

    fn url(&self) -> String {
        format!(
            "wss://stream.binance.com:9443/ws/{}@depth20@100ms",
            self.pair
        )
    }
}

impl Exchange for Binance {
    fn id(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn pair(&self) -> &str {
        &self.pair
    }

    async fn run(&self, out: &mpsc::Sender<Snapshot>) -> Result<()> {
        let url = self.url();
        debug!(%url, "connecting binance");
        let (ws, _resp) = connect_async(&url)
            .await
            .with_context(|| format!("connect binance {url}"))?;
        let (_sink, mut stream) = ws.split();

        while let Some(msg) = stream.next().await {
            let msg = msg.context("binance ws read")?;
            let bytes: &[u8] = match &msg {
                Message::Text(t) => t.as_bytes(),
                Message::Binary(b) => b,
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                Message::Close(frame) => {
                    debug!(?frame, "binance close frame");
                    return Ok(());
                }
            };

            let snap = parse_depth(bytes).context("parse binance depth")?;
            if out.send(snap).await.is_err() {
                debug!("binance consumer dropped, exiting");
                return Ok(());
            }
        }
        Ok(())
    }
}

/// Parse a Binance `depth20` partial-book snapshot frame.
///
/// Wire shape (top 20):
/// ```json
/// { "lastUpdateId": 160, "bids": [["0.0024","10"], ...], "asks": [["0.0026","100"], ...] }
/// ```
/// Bids arrive descending, asks ascending — preserved as-is.
pub fn parse_depth(bytes: &[u8]) -> Result<Snapshot> {
    #[derive(Deserialize)]
    struct Wire<'a> {
        #[serde(borrow)]
        bids: Vec<[&'a str; 2]>,
        #[serde(borrow)]
        asks: Vec<[&'a str; 2]>,
    }

    let w: Wire = serde_json::from_slice(bytes)?;
    let to_levels = |rows: Vec<[&str; 2]>| -> Result<Vec<Level>> {
        rows.into_iter()
            .map(|[p, a]| {
                Ok(Level::new(
                    ExchangeId::Binance,
                    p.parse::<f64>().with_context(|| format!("price {p}"))?,
                    a.parse::<f64>().with_context(|| format!("amount {a}"))?,
                ))
            })
            .collect()
    };
    Ok(Snapshot {
        bids: to_levels(w.bids)?,
        asks: to_levels(w.asks)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_known_payload() {
        let raw = br#"{"lastUpdateId":160,"bids":[["0.0024","10"],["0.0023","5"]],"asks":[["0.0026","100"],["0.0027","50"]]}"#;
        let snap = parse_depth(raw).unwrap();
        assert_eq!(snap.bids.len(), 2);
        assert_eq!(snap.asks.len(), 2);
        assert_eq!(snap.bids[0].price, 0.0024);
        assert_eq!(snap.bids[0].amount, 10.0);
        assert_eq!(snap.bids[0].exchange, ExchangeId::Binance);
        assert_eq!(snap.asks[0].price, 0.0026);
        assert!(snap.bids[0].price > snap.bids[1].price, "bids descending");
        assert!(snap.asks[0].price < snap.asks[1].price, "asks ascending");
    }

    #[test]
    fn rejects_non_numeric_price() {
        let raw = br#"{"lastUpdateId":1,"bids":[["abc","1"]],"asks":[]}"#;
        assert!(parse_depth(raw).is_err());
    }
}
