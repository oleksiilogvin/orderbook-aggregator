use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use orderbook_aggregator::aggregator::Aggregator;
use orderbook_aggregator::book::ExchangeId;
use orderbook_aggregator::config::Config;
use orderbook_aggregator::exchange::binance::Binance;
use orderbook_aggregator::exchange::bitstamp::Bitstamp;
use orderbook_aggregator::exchange::{run_with_reconnect, Exchange};
use orderbook_aggregator::grpc::GrpcService;
use orderbook_aggregator::proto::orderbook_aggregator_server::OrderbookAggregatorServer;
use orderbook_aggregator::publisher::run_publisher;
use tokio::sync::{broadcast, watch};
use tonic::transport::Server;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("install rustls crypto provider");

    let config = Config::parse();
    init_tracing(&config.log_level);

    let pair = config.normalised_pair()?;
    let addr: SocketAddr = format!("0.0.0.0:{}", config.grpc_port)
        .parse()
        .context("parse listen address")?;

    info!(pair = %pair, %addr, "starting orderbook-aggregator");

    let aggregator = Aggregator::new();

    spawn_exchange(ExchangeId::Binance, Binance::new(pair.clone()), aggregator.clone());
    spawn_exchange(ExchangeId::Bitstamp, Bitstamp::new(pair.clone()), aggregator.clone());

    let (summaries_tx, _rx) = broadcast::channel(config.broadcast_capacity);

    tokio::spawn(run_publisher(aggregator, summaries_tx.clone()));

    let service = GrpcService::new(summaries_tx);

    Server::builder()
        .add_service(OrderbookAggregatorServer::new(service))
        .serve_with_shutdown(addr, async {
            tokio::signal::ctrl_c().await.ok();
            info!("ctrl-c received, shutting down");
        })
        .await
        .context("gRPC server")?;

    Ok(())
}

fn spawn_exchange<E: Exchange>(id: ExchangeId, exchange: E, aggregator: Arc<Aggregator>) {
    let (snap_tx, snap_rx) = watch::channel(None);
    tokio::spawn(aggregator.drain(id, snap_rx));
    tokio::spawn(run_with_reconnect(exchange, snap_tx));
}

fn init_tracing(level: &str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .compact()
        .init();
}
