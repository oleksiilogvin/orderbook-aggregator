pub mod aggregator;
pub mod binance;
pub mod bitstamp;
pub mod book;
pub mod exchange;

pub mod proto {
    tonic::include_proto!("orderbook");
}
