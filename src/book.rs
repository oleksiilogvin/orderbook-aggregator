use std::fmt;

use anyhow::{Context, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExchangeId {
    Binance,
    Bitstamp,
}

impl ExchangeId {
    pub const ALL: [ExchangeId; 2] = [ExchangeId::Binance, ExchangeId::Bitstamp];

    pub const fn as_str(self) -> &'static str {
        match self {
            ExchangeId::Binance => "binance",
            ExchangeId::Bitstamp => "bitstamp",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            ExchangeId::Binance => 0,
            ExchangeId::Bitstamp => 1,
        }
    }
}

impl fmt::Display for ExchangeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub const NUM_EXCHANGES: usize = ExchangeId::ALL.len();

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Level {
    pub exchange: ExchangeId,
    pub price: f64,
    pub amount: f64,
}

impl Level {
    pub const fn new(exchange: ExchangeId, price: f64, amount: f64) -> Self {
        Self { exchange, price, amount }
    }

    /// Parse a `[price, amount]` row as delivered by both exchanges (numbers
    /// arrive as JSON strings). Tags the resulting `Level` with `exchange`.
    pub fn parse_pair(exchange: ExchangeId, price: &str, amount: &str) -> Result<Self> {
        Ok(Self::new(
            exchange,
            price.parse::<f64>().with_context(|| format!("price {price}"))?,
            amount.parse::<f64>().with_context(|| format!("amount {amount}"))?,
        ))
    }
}

/// A single exchange's view of the book.
///
/// Invariant: `bids` are in **descending** price order, `asks` in **ascending** price order,
/// matching the canonical "best first" convention. Producers are responsible for upholding
/// this; consumers (notably the merge step) rely on it.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

impl Snapshot {
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

/// The merged top-of-book view broadcast to gRPC subscribers.
///
/// `spread` is `None` when either side is empty (so a meaningful difference cannot be
/// computed). The gRPC layer maps `None` to `0.0` for the wire (the proto field is
/// non-optional `double`); see README for rationale.
#[derive(Clone, Debug, Default)]
pub struct Summary {
    pub spread: Option<f64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}
