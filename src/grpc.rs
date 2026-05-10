use std::pin::Pin;
use std::sync::Arc;

use futures_util::{Stream, StreamExt};
use tokio::sync::broadcast;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};
use tonic::{Request, Response, Status};
use tracing::debug;

use crate::book::{Level as DomainLevel, Summary as DomainSummary};
use crate::proto::{
    Empty, Level as PbLevel, Summary as PbSummary,
    orderbook_aggregator_server::OrderbookAggregator,
};

pub struct GrpcService {
    summaries_tx: broadcast::Sender<Arc<DomainSummary>>,
}

impl GrpcService {
    pub fn new(summaries_tx: broadcast::Sender<Arc<DomainSummary>>) -> Self {
        Self { summaries_tx }
    }
}

#[tonic::async_trait]
impl OrderbookAggregator for GrpcService {
    type BookSummaryStream = Pin<Box<dyn Stream<Item = Result<PbSummary, Status>> + Send>>;

    async fn book_summary(
        &self,
        _req: Request<Empty>,
    ) -> Result<Response<Self::BookSummaryStream>, Status> {
        let rx = self.summaries_tx.subscribe();
        debug!(active = self.summaries_tx.receiver_count(), "new gRPC subscriber");
        let stream = BroadcastStream::new(rx).filter_map(|r| async move {
            match r {
                Ok(s) => Some(Ok(domain_to_proto(&s))),
                Err(BroadcastStreamRecvError::Lagged(n)) => {
                    debug!(missed = n, "subscriber lagged, dropping summaries");
                    None
                }
            }
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

pub fn domain_to_proto(s: &DomainSummary) -> PbSummary {
    PbSummary {
        spread: s.spread.unwrap_or(0.0),
        bids: s.bids.iter().map(level_to_proto).collect(),
        asks: s.asks.iter().map(level_to_proto).collect(),
    }
}

fn level_to_proto(l: &DomainLevel) -> PbLevel {
    PbLevel {
        exchange: l.exchange.as_str().to_owned(),
        price: l.price,
        amount: l.amount,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book::ExchangeId;

    #[test]
    fn maps_full_summary() {
        let s = DomainSummary {
            spread: Some(1.5),
            bids: vec![DomainLevel::new(ExchangeId::Binance, 100.0, 1.0)],
            asks: vec![DomainLevel::new(ExchangeId::Bitstamp, 101.5, 2.0)],
        };
        let p = domain_to_proto(&s);
        assert_eq!(p.spread, 1.5);
        assert_eq!(p.bids.len(), 1);
        assert_eq!(p.bids[0].exchange, "binance");
        assert_eq!(p.bids[0].price, 100.0);
        assert_eq!(p.asks[0].exchange, "bitstamp");
    }

    #[test]
    fn empty_spread_becomes_zero() {
        let s = DomainSummary { spread: None, bids: vec![], asks: vec![] };
        let p = domain_to_proto(&s);
        assert_eq!(p.spread, 0.0);
        assert!(p.bids.is_empty());
        assert!(p.asks.is_empty());
    }
}
