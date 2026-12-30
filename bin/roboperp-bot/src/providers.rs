//! Single CLI routing boundary. Select before opening sockets or loading credentials.
use crate::paper_cli::lighter_feed;
use domain::model::Timeframe;
use exchange_port::{Mode, PaperFeed};
use roboperp_bot::{
    paper_runtime::{PaperRuntime, PaperRuntimeConfig},
    paper_session::PaperEvent,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperSource {
    Lighter,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Route {
    Paper(Option<PaperSource>),
    Hyperliquid,
    #[cfg(feature = "lighter-testnet")]
    LighterTestnet,
    Local,
}

pub fn select(mode: &str, args: &[String]) -> Result<Route, &'static str> {
    if mode != "paper" && args.iter().any(|arg| arg.starts_with("--mcp-demo-")) {
        return Err("MCP demo is supported only in offline paper mode");
    }
    let count = |key: &str| args.iter().filter(|arg| arg.as_str() == key).count();
    if count("--provider") > 1 || args.iter().any(|arg| arg.starts_with("--provider=")) {
        return Err("use a single --provider NAME");
    }
    if count("--mode") > 1
        || args.iter().any(|arg| arg.starts_with("--mode="))
        || (count("--mode") == 1 && crate::flag_value(args, "--mode").is_none())
    {
        return Err("use a single --mode NAME");
    }
    let named = crate::flag_value(args, "--provider");
    if count("--provider") == 1 && named.is_none() {
        return Err("missing provider name");
    }
    let route = match (mode, named.as_deref()) {
        ("paper", None) => Route::Paper(None),
        ("paper", Some("lighter")) => Route::Paper(Some(PaperSource::Lighter)),
        #[cfg(feature = "lighter-testnet")]
        ("exchange", Some("lighter")) if count("--testnet") == 1 => Route::LighterTestnet,
        ("exchange", None | Some("hyperliquid")) => Route::Hyperliquid,
        (_, None) => Route::Local,
        _ => return Err("unsupported provider for this mode"),
    };
    if count("--auto") > 0 && !matches!(route, Route::Paper(Some(_))) {
        return Err("--auto requires a paper provider");
    }
    Ok(route)
}

type ResultBox<T> = Result<T, Box<dyn std::error::Error>>;

impl PaperSource {
    pub fn name(self) -> &'static str {
        match self {
            Self::Lighter => "lighter",
        }
    }
    pub fn interval_ms(self, frame: &Timeframe) -> Result<u64, exchange_port::ExchangeError> {
        match self {
            Self::Lighter => lighter::interval_ms(frame),
        }
    }
    pub async fn bind(
        self,
        config: &PaperRuntimeConfig,
        runtime: &mut PaperRuntime,
    ) -> ResultBox<Arc<dyn PaperFeed>> {
        let feed: Arc<dyn PaperFeed> = match self {
            Self::Lighter => Arc::new(lighter_feed::bind(config, runtime).await?),
        };
        let details = feed.details();
        if details.provider != self.name()
            || details.mode != Mode::Paper
            || details.account != config.account
            || details.symbol.network != config.network
            || details.symbol.market != config.market
            || details.symbol.product != "perp"
        {
            return Err("provider binding disagrees with paper session".into());
        }
        Ok(feed)
    }
    pub async fn event(self, feed: &dyn PaperFeed, line: &str) -> ResultBox<PaperEvent> {
        match self {
            Self::Lighter => lighter_feed::event(feed, line).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn provider_selection_never_falls_back_to_another_venue() {
        let choose = |mode: &str, args: &str| {
            select(
                mode,
                &args
                    .split_whitespace()
                    .map(str::to_owned)
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(choose("paper", ""), Ok(Route::Paper(None)));
        assert_eq!(choose("exchange", ""), Ok(Route::Hyperliquid));
        assert_eq!(
            choose("exchange", "--provider hyperliquid"),
            Ok(Route::Hyperliquid)
        );
        assert!(choose("paper", "--provider hyperliquid").is_err());
        assert_eq!(choose("replay", "--mode replay"), Ok(Route::Local));
        for args in ["--mode", "--mode=exchange", "--mode replay --mode exchange"] {
            assert!(choose("replay", args).is_err(), "{args}");
        }
        assert_eq!(
            choose("paper", "--provider lighter --auto"),
            Ok(Route::Paper(Some(PaperSource::Lighter)))
        );
        for args in [
            "--provider",
            "--provider=lighter",
            "--provider unknown",
            "--provider lighter --provider lighter",
            "--auto",
        ] {
            assert!(choose("paper", args).is_err());
        }
        #[cfg(feature = "lighter-testnet")]
        assert_eq!(
            choose("exchange", "--provider lighter --testnet"),
            Ok(Route::LighterTestnet)
        );
        #[cfg(not(feature = "lighter-testnet"))]
        assert!(choose("exchange", "--provider lighter --testnet").is_err());
        for mode in ["exchange", "replay", "lab"] {
            assert!(choose(mode, "--provider lighter").is_err());
        }
        for mode in [
            "exchange",
            "replay",
            "backtest",
            "lab",
            "risk-contract",
            "risk-review",
        ] {
            assert!(choose(
                mode,
                "--mcp-demo-socket /tmp/control --mcp-demo-instance demo"
            )
            .is_err());
        }
    }
}
