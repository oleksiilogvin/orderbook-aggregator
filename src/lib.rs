pub mod aggregator;
pub mod book;
pub mod config;
pub mod exchange;
pub mod grpc;
pub mod trace_format;
pub mod publisher;

pub mod proto {
    tonic::include_proto!("orderbook");
}
