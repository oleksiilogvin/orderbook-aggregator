use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use orderbook_aggregator::aggregator::Aggregator;
use orderbook_aggregator::binance::Binance;
use orderbook_aggregator::bitstamp::Bitstamp;
use orderbook_aggregator::book::ExchangeId;
use orderbook_aggregator::config::Config;
use orderbook_aggregator::exchange::{Exchange, run_with_reconnect};
use orderbook_aggregator::grpc::GrpcService;
use orderbook_aggregator::proto::orderbook_aggregator_server::OrderbookAggregatorServer;
use tokio::sync::mpsc;
use tonic::transport::Server;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::parse();
    init_tracing(&cfg.log_level);

    let pair = cfg.normalised_pair()?;
    let addr: SocketAddr = format!("0.0.0.0:{}", cfg.grpc_port)
        .parse()
        .context("parse listen address")?;

    info!(pair = %pair, %addr, min_interval_ms = cfg.min_interval_ms, "starting orderbook-aggregator");

    let agg = Aggregator::new(cfg.min_interval(), cfg.broadcast_capacity);

    spawn_exchange(ExchangeId::Binance, Binance::new(pair.clone()), agg.clone());
    spawn_exchange(ExchangeId::Bitstamp, Bitstamp::new(pair.clone()), agg.clone());

    tokio::spawn(agg.clone().run_emitter());

    let svc = GrpcService::new(agg.sender());

    Server::builder()
        .add_service(OrderbookAggregatorServer::new(svc))
        .serve_with_shutdown(addr, async {
            tokio::signal::ctrl_c().await.ok();
            info!("ctrl-c received, shutting down");
        })
        .await
        .context("gRPC server")?;

    Ok(())
}

fn spawn_exchange<E: Exchange>(id: ExchangeId, exchange: E, agg: Arc<Aggregator>) {
    let (snap_tx, snap_rx) = mpsc::channel(32);
    tokio::spawn(agg.drain(id, snap_rx));
    tokio::spawn(run_with_reconnect(exchange, snap_tx));
}

fn init_tracing(level: &str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .compact()
        .init();
}
