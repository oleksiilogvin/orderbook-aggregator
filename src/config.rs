use std::time::Duration;

use anyhow::{Result, bail};
use clap::Parser;

#[derive(Parser, Debug, Clone)]
#[command(version, about = "Orderbook aggregator: streams merged top-of-book over gRPC")]
pub struct Config {
    #[arg(long, default_value = "ethbtc")]
    pub pair: String,

    #[arg(long, default_value_t = 50051)]
    pub grpc_port: u16,

    #[arg(long, default_value_t = 15)]
    pub min_interval_ms: u64,

    #[arg(long, default_value_t = 64)]
    pub broadcast_capacity: usize,

    #[arg(long, default_value = "info")]
    pub log_level: String,
}

impl Config {
    pub fn min_interval(&self) -> Duration {
        Duration::from_millis(self.min_interval_ms)
    }

    pub fn normalised_pair(&self) -> Result<String> {
        let normalised: String = self
            .pair
            .chars()
            .filter(|c| !matches!(c, '/' | '-' | '_'))
            .flat_map(|c| c.to_lowercase())
            .collect();
        if normalised.is_empty() {
            bail!("pair {:?} is empty after normalisation", self.pair);
        }
        if !normalised.chars().all(|c| c.is_ascii_alphanumeric()) {
            bail!("pair {:?} contains non-alphanumeric characters", self.pair);
        }
        Ok(normalised)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(pair: &str) -> Config {
        Config {
            pair: pair.to_owned(),
            grpc_port: 50051,
            min_interval_ms: 15,
            broadcast_capacity: 64,
            log_level: "info".to_owned(),
        }
    }

    #[test]
    fn normalises_slash_separator() {
        assert_eq!(cfg("ETH/BTC").normalised_pair().unwrap(), "ethbtc");
    }

    #[test]
    fn normalises_dash_separator() {
        assert_eq!(cfg("eth-btc").normalised_pair().unwrap(), "ethbtc");
    }

    #[test]
    fn lowercases() {
        assert_eq!(cfg("ETHBTC").normalised_pair().unwrap(), "ethbtc");
    }

    #[test]
    fn rejects_non_alphanumeric() {
        assert!(cfg("eth$btc").normalised_pair().is_err());
    }

    #[test]
    fn rejects_empty_after_normalisation() {
        assert!(cfg("///").normalised_pair().is_err());
    }
}
