use anyhow::{Context, Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info};

use crate::book::{ExchangeId, Level, Snapshot};
use crate::exchange::Exchange;

const WS_URL: &str = "wss://ws.bitstamp.net";
/// Match Binance's `depth20@100ms` width for symmetric per-exchange state.
/// Bitstamp delivers 100 per side; truncate at parse time.
const KEEP_LEVELS: usize = 20;

pub struct Bitstamp {
    pair: String,
}

impl Bitstamp {
    pub fn new(pair: impl Into<String>) -> Self {
        Self { pair: pair.into() }
    }

    fn channel(&self) -> String {
        format!("order_book_{}", self.pair)
    }

    fn subscribe_msg(&self) -> String {
        format!(
            r#"{{"event":"bts:subscribe","data":{{"channel":"{}"}}}}"#,
            self.channel()
        )
    }
}

impl Exchange for Bitstamp {
    fn id(&self) -> ExchangeId {
        ExchangeId::Bitstamp
    }

    fn pair(&self) -> &str {
        &self.pair
    }

    async fn run(&self, out: &mpsc::Sender<Snapshot>) -> Result<()> {
        debug!(url = WS_URL, "connecting bitstamp");
        let (ws, _resp) = connect_async(WS_URL)
            .await
            .with_context(|| format!("connect bitstamp {WS_URL}"))?;
        let (mut sink, mut stream) = ws.split();

        sink.send(Message::Text(self.subscribe_msg().into()))
            .await
            .context("bitstamp subscribe send")?;

        while let Some(msg) = stream.next().await {
            let msg = msg.context("bitstamp ws read")?;
            let bytes: &[u8] = match &msg {
                Message::Text(t) => t.as_bytes(),
                Message::Binary(b) => b,
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                Message::Close(frame) => {
                    debug!(?frame, "bitstamp close frame");
                    return Ok(());
                }
            };

            match parse_message(bytes).context("parse bitstamp message")? {
                BitstampMessage::OrderBook(snap) => {
                    if out.send(snap).await.is_err() {
                        debug!("bitstamp consumer dropped, exiting");
                        return Ok(());
                    }
                }
                BitstampMessage::Reconnect => {
                    info!("bitstamp requested reconnect");
                    return Ok(());
                }
                BitstampMessage::SubscriptionSucceeded => {
                    debug!(channel = %self.channel(), "subscribed");
                }
                BitstampMessage::Other => {}
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum BitstampMessage {
    OrderBook(Snapshot),
    SubscriptionSucceeded,
    Reconnect,
    Other,
}

/// Parse a Bitstamp websocket frame.
///
/// Wire shapes seen on the `order_book_<pair>` channel:
/// - `{"event":"data","channel":"...","data":{"timestamp":"...","bids":[[p,a],...],"asks":[...]}}`
/// - `{"event":"bts:subscription_succeeded","channel":"...","data":{}}`
/// - `{"event":"bts:request_reconnect","data":{...}}`
///
/// Bids descend, asks ascend per Bitstamp docs; preserved as-is. Truncated to
/// [`KEEP_LEVELS`] per side — top-10 merge needs at most that.
pub fn parse_message(bytes: &[u8]) -> Result<BitstampMessage> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        event: &'a str,
        #[serde(default, borrow)]
        data: Option<DataBody<'a>>,
    }

    #[derive(Deserialize)]
    struct DataBody<'a> {
        #[serde(default, borrow)]
        bids: Option<Vec<[&'a str; 2]>>,
        #[serde(default, borrow)]
        asks: Option<Vec<[&'a str; 2]>>,
    }

    let env: Envelope = serde_json::from_slice(bytes)?;
    match env.event {
        "data" => {
            let body = env.data.ok_or_else(|| anyhow!("data event missing data field"))?;
            let bids = body.bids.ok_or_else(|| anyhow!("data event missing bids"))?;
            let asks = body.asks.ok_or_else(|| anyhow!("data event missing asks"))?;
            Ok(BitstampMessage::OrderBook(Snapshot {
                bids: to_levels(bids)?,
                asks: to_levels(asks)?,
            }))
        }
        "bts:subscription_succeeded" => Ok(BitstampMessage::SubscriptionSucceeded),
        "bts:request_reconnect" => Ok(BitstampMessage::Reconnect),
        _ => Ok(BitstampMessage::Other),
    }
}

fn to_levels(rows: Vec<[&str; 2]>) -> Result<Vec<Level>> {
    rows.into_iter()
        .take(KEEP_LEVELS)
        .map(|[p, a]| {
            Ok(Level::new(
                ExchangeId::Bitstamp,
                p.parse::<f64>().with_context(|| format!("price {p}"))?,
                a.parse::<f64>().with_context(|| format!("amount {a}"))?,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_data_event() {
        let raw = br#"{"event":"data","channel":"order_book_ethbtc","data":{"timestamp":"1","microtimestamp":"1","bids":[["0.05","2"],["0.04","3"]],"asks":[["0.06","1"],["0.07","4"]]}}"#;
        match parse_message(raw).unwrap() {
            BitstampMessage::OrderBook(s) => {
                assert_eq!(s.bids.len(), 2);
                assert_eq!(s.asks.len(), 2);
                assert_eq!(s.bids[0].price, 0.05);
                assert_eq!(s.bids[0].exchange, ExchangeId::Bitstamp);
                assert_eq!(s.asks[0].price, 0.06);
            }
            other => panic!("expected OrderBook, got {other:?}"),
        }
    }

    #[test]
    fn truncates_to_keep_levels() {
        let mut bids = String::from("[");
        for i in 0..50 {
            if i > 0 { bids.push(','); }
            bids.push_str(&format!(r#"["{}","1"]"#, 1.0 - i as f64 * 0.001));
        }
        bids.push(']');
        let raw = format!(r#"{{"event":"data","data":{{"bids":{bids},"asks":[]}}}}"#);
        match parse_message(raw.as_bytes()).unwrap() {
            BitstampMessage::OrderBook(s) => assert_eq!(s.bids.len(), KEEP_LEVELS),
            _ => panic!(),
        }
    }

    #[test]
    fn detects_reconnect() {
        let raw = br#"{"event":"bts:request_reconnect","data":{}}"#;
        assert!(matches!(parse_message(raw).unwrap(), BitstampMessage::Reconnect));
    }

    #[test]
    fn detects_subscription_succeeded() {
        let raw = br#"{"event":"bts:subscription_succeeded","channel":"order_book_ethbtc","data":{}}"#;
        assert!(matches!(
            parse_message(raw).unwrap(),
            BitstampMessage::SubscriptionSucceeded
        ));
    }

    #[test]
    fn other_event_swallowed() {
        let raw = br#"{"event":"bts:heartbeat","data":{}}"#;
        assert!(matches!(parse_message(raw).unwrap(), BitstampMessage::Other));
    }
}
