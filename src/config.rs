//! CLI configuration.

use std::net::SocketAddr;

use clap::Parser;

/// Streams a combined Binance + Bitstamp order book over gRPC.
#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Config {
    /// Traded pair symbol as used by both exchanges, e.g. ethbtc or btcusdt
    #[arg(long, default_value = "ethbtc", value_parser = parse_symbol)]
    pub symbol: String,

    /// Address the gRPC server listens on
    #[arg(long, default_value = "127.0.0.1:50051")]
    pub listen: SocketAddr,

    /// Withdraw an exchange's book from the merge if it sends no update for
    /// this many seconds (guards against silently hung connections)
    #[arg(long, default_value_t = 10)]
    pub staleness_secs: u64,

    /// Latest-value handoff between pipeline tasks: `watch`
    /// (tokio::sync::watch) or `arcswap` (ArcSwap + Notify, lock-free reads)
    #[arg(long, value_enum, default_value = "watch")]
    pub handoff: crate::handoff::Kind,
}

fn parse_symbol(s: &str) -> Result<String, String> {
    if s.is_empty() || !s.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(format!("invalid symbol {s:?}: expected e.g. \"ethbtc\""));
    }
    Ok(s.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalises_symbol_case() {
        let config = Config::parse_from(["server", "--symbol", "ETHBTC"]);
        assert_eq!(config.symbol, "ethbtc");
    }

    #[test]
    fn parses_handoff_kind() {
        use crate::handoff::Kind;
        assert_eq!(Config::parse_from(["server"]).handoff, Kind::Watch);
        let config = Config::parse_from(["server", "--handoff", "arcswap"]);
        assert_eq!(config.handoff, Kind::ArcSwap);
        assert!(Config::try_parse_from(["server", "--handoff", "bogus"]).is_err());
    }

    #[test]
    fn rejects_bad_symbol() {
        assert!(Config::try_parse_from(["server", "--symbol", "eth/btc"]).is_err());
        assert!(Config::try_parse_from(["server", "--symbol", ""]).is_err());
    }
}
