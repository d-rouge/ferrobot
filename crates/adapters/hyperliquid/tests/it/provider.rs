use super::*;
use domain::model::{Timeframe, Timestamp};
use exchange_port::contract_tests::{HISTORY_CLOSES, HISTORY_END, HISTORY_STEP};
use exchange_port::{run_provider_tests, Intent, Mode};
use paper_venue::{
    FillError, FundingEntry, LedgerPosition, PaperAccountBasis, PaperConfig, PaperLedger,
    PaperVenue,
};

async fn spot_delta(
    provider: &HyperliquidAdapter,
    symbol: &Symbol,
    before: Decimal,
    expected: Decimal,
    step: Decimal,
) -> Result<Decimal, Box<dyn std::error::Error>> {
    for _ in 0..20 {
        let delta = provider.position_size(symbol).await? - before;
        if delta >= Decimal::ZERO && delta <= expected && expected - delta < step {
            return Ok(delta);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err("spot inventory did not reconcile; inspect testnet before another run".into())
}

#[tokio::test]
#[ignore = "requires funded Hyperliquid testnet spot account"]
async fn hyperliquid_testnet_spot_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    let (account, secret) = live_credentials().ok_or("missing testnet credentials")?;
    let mut provider = HyperliquidAdapter::new(account, SecretString::new(secret), true, "BTC")?
        .with_slippage_bps(50.0)?;
    let symbol = Symbol::new("HYPE/USDC", "testnet", "spot");
    provider.select(&symbol).await?;
    assert_eq!(provider.carry().await?, exchange_port::Carry::None);
    let fees = provider.fees().await?;
    let step = provider.get_instrument_info(&symbol).await?.step_size;
    let before = provider.position_size(&symbol).await?;
    let cap = Decimal::from(15);
    ensure(
        provider.available_usd().await? >= cap,
        "insufficient available testnet spot USDC",
    )?;
    ensure(
        provider.open_orders(&symbol).await?.is_empty(),
        "existing HYPE/USDC orders",
    )?;
    let (quote, _) = provider.quote().await?;
    let size = ceil_to_step(Decimal::from(12) / quote.bid, step);
    ensure(
        size * quote.ask * Decimal::new(1005, 3) * (Decimal::ONE + fees.taker.max(Decimal::ZERO))
            <= cap,
        "spot round trip exceeds 15 USDC budget",
    )?;
    ensure(
        quote.ask_size >= size && quote.bid_size >= size,
        "insufficient two-sided liquidity",
    )?;
    let start = now_ms();
    let id = |leg| ClientOrderId::new(hyperliquid::client_order_id(&format!("spot:{start}:{leg}")));
    let buy = provider
        .execute_ioc(&symbol, Direction::Long, &quote, size, false, id("buy"))
        .await?;
    // Spot fees can be deducted from the purchased asset. Never sell existing inventory.
    let tolerance = step + buy.quantity * fees.taker.max(Decimal::ZERO);
    let acquired = spot_delta(&provider, &symbol, before, buy.quantity, tolerance).await?;
    let sell_size = (acquired / step).floor() * step;
    ensure(
        sell_size > Decimal::ZERO,
        "no tradable amount after spot fees",
    )?;
    let exit = provider
        .trade(Intent::Close(Direction::Long), sell_size, id("sell"))
        .await?;
    let dust = spot_delta(&provider, &symbol, before, acquired - sell_size, step).await?;
    ensure(
        dust < step && provider.open_orders(&symbol).await?.is_empty(),
        "residual spot exposure or orders",
    )?;
    for (leg, fill) in [("buy", buy), ("sell", exit.fill)] {
        let totals = provider
            .order_fills(
                fill.order_id,
                id(leg),
                Timestamp(start.saturating_sub(60_000)),
            )
            .await?;
        assert_eq!(totals.quantity, fill.quantity);
        println!(
            "{leg}: {} HYPE at {} USDC, fee {} USDC equivalent",
            totals.quantity, totals.price, totals.fee
        );
    }
    println!("HYPE/USDC: remaining dust {dust} HYPE, step {step}, no open orders");
    Ok(())
}

fn adapter(server: &MockServer) -> HyperliquidAdapter {
    HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .unwrap()
}

fn book(coin: &str) -> Value {
    json!({"coin":coin,"time":now_ms(),"levels":[
        [{"px":"100","sz":"3","n":1}],
        [{"px":"100.5","sz":"3","n":1}]
    ]})
}

fn bars() -> Vec<Value> {
    HISTORY_CLOSES
        .iter()
        .enumerate()
        .map(|(index, close)| {
            let mut bar =
                candle_bar(HISTORY_END.0 - (HISTORY_CLOSES.len() - index) as u64 * HISTORY_STEP);
            bar["c"] = json!(close.to_string());
            bar
        })
        .collect()
}

#[tokio::test]
async fn provider_v1_contract_and_incomplete_history() {
    let server = MockServer::start(false).await;
    let mut provider = adapter(&server);
    let [first, middle, last] = <[Value; 3]>::try_from(bars()).unwrap();
    let mut wrong = middle.clone();
    wrong["s"] = json!("ETH");
    server
        .set_snapshot_batches(vec![
            vec![
                last.clone(),
                first.clone(),
                middle.clone(),
                middle.clone(),
                candle_bar(HISTORY_END.0),
            ],
            vec![first.clone(), last.clone()],
            vec![first.clone(), wrong, last],
            vec![first, middle],
        ])
        .await;
    exchange_port::run_session_tests(
        &mut provider,
        Mode::Execution,
        "hyperliquid",
        exchange_port::Fees {
            maker: Decimal::new(-1, 5),
            taker: Decimal::new(45, 5),
        },
    )
    .await
    .unwrap();
    run_provider_tests(&mut provider).await.unwrap();
    for depth in [2, 3, 2, 5001] {
        assert!(provider
            .history(Timeframe("5m".into()), depth, HISTORY_END)
            .await
            .is_err());
    }
    assert_eq!(provider.details().link, domain::model::LinkState::Live);
    assert_eq!(server.http_requests(), 0);
}

#[tokio::test]
async fn history_accepts_small_future_skew_and_rejects_beyond_tolerance() {
    let server = MockServer::start(false).await;
    let provider = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .unwrap()
    .with_max_clock_skew_ms(100)
    .unwrap();
    let now = now_ms();
    let future = now.saturating_add(50);
    // The venue clock is measured 50 ms ahead, so the bar closing at
    // `future - 1` is already closed on the venue.
    server.set_l2_book(json!({
        "coin": "BTC",
        "time": future,
        "levels": [
            [{ "px": "100.0", "sz": "1.0", "n": 1 }],
            [{ "px": "100.5", "sz": "1.0", "n": 1 }]
        ]
    }));
    provider.top_of_book_quote(2.0).await.unwrap();
    server
        .set_snapshot_batches(vec![vec![
            candle_bar(future.saturating_sub(2 * HISTORY_STEP)),
            candle_bar(future.saturating_sub(HISTORY_STEP)),
        ]])
        .await;
    let result = provider
        .history(Timeframe("5m".into()), 2, Timestamp(future))
        .await;
    assert_eq!(result.unwrap().len(), 2);
    let error = provider
        .history(
            Timeframe("5m".into()),
            2,
            Timestamp(now.saturating_add(5_000)),
        )
        .await
        .expect_err("history beyond the clock-skew tolerance must fail");
    assert!(
        error.to_string().contains("clock-skew tolerance"),
        "{error}"
    );
}

#[tokio::test]
async fn full_history_window_preserves_both_boundaries() {
    let server = MockServer::start(false).await;
    let provider = adapter(&server);
    server
        .set_snapshot_batches(vec![(1..=5000)
            .map(|n| candle_bar(HISTORY_END.0 - n * HISTORY_STEP))
            .collect()])
        .await;
    let candles = provider
        .history(Timeframe("5m".into()), 5000, HISTORY_END)
        .await
        .unwrap();
    assert_eq!(candles.len(), 5000);
    assert_eq!(
        candles.first().unwrap().open_time.0,
        HISTORY_END.0 - 5000 * HISTORY_STEP
    );
    assert_eq!(candles.last().unwrap().close_time.0, HISTORY_END.0 - 1);
}

#[tokio::test]
async fn spot_reconciliation_values_base_fees_at_each_fill_price() {
    let server = MockServer::start(false).await;
    let mut provider = adapter(&server);
    provider
        .select(&Symbol::new("HYPE/USDC", "testnet", "spot"))
        .await
        .unwrap();
    let mut first = user_fill();
    first["coin"] = json!("@7");
    first["feeToken"] = json!("HYPE");
    let mut second = first.clone();
    second["px"] = json!("101");
    second["fee"] = json!("0.002");
    second["tid"] = json!(8);
    server.set_fills(json!([first, second]));
    let fill = provider
        .execution()
        .find_order_fills(
            ClientOrderId::from("0x0123456789abcdef0123456789abcdef"),
            Timestamp(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fill.fee, Decimal::new(3025, 4));
    assert_eq!(fill.quantity, Decimal::new(2, 2));
}

#[tokio::test]
async fn spot_orders_use_the_listing_index_and_respect_locked_inventory() {
    let server = MockServer::start(false).await;
    let mut provider = adapter(&server);
    let symbol = Symbol::new("HYPE/USDC", "testnet", "spot");
    provider.select(&symbol).await.unwrap();
    assert!(provider.set_leverage(2.into(), 3.into()).await.is_err());
    let client = provider.execution();
    server.set_l2_book(book("@7"));
    for (index, (intent, size, allowed)) in [
        (Intent::Open(Direction::Long), 1, true),
        (Intent::Open(Direction::Short), 1, false),
        (Intent::Close(Direction::Long), 2, false),
        (Intent::Close(Direction::Long), 1, true),
    ]
    .into_iter()
    .enumerate()
    {
        let result = provider
            .trade(
                intent,
                Decimal::from(size),
                ClientOrderId::new(hyperliquid::client_order_id(&index.to_string())),
            )
            .await;
        assert_eq!(result.is_ok(), allowed, "{result:?}");
    }
    assert!(client
        .place_protection(
            &symbol,
            Direction::Long,
            Decimal::ONE,
            95.into(),
            105.into(),
            2,
            "spot",
            None
        )
        .await
        .is_err());
    let posts = server.state.posts.lock().await;
    let actions: Vec<_> = posts
        .iter()
        .filter_map(|post| post.pointer("/request/payload/action"))
        .collect();
    assert_eq!(actions.len(), 2);
    for (action, buy) in actions.into_iter().zip([true, false]) {
        assert_eq!(action["orders"][0]["a"], 10007);
        assert_eq!(action["orders"][0]["b"], buy);
        assert_eq!(action["orders"][0]["r"], false);
    }
}

#[tokio::test]
async fn perpetual_leverage_and_close_are_bound_to_the_selected_asset() {
    let server = MockServer::start(false).await;
    let mut provider = adapter(&server);
    provider
        .select(&Symbol::new("ETH-PERP", "testnet", "perp"))
        .await
        .unwrap();
    server.set_l2_book(book("ETH"));
    for requested in [Decimal::new(15, 1), Decimal::from(26)] {
        assert!(provider.set_leverage(requested, 30.into()).await.is_err());
    }
    provider.set_leverage(3.into(), 3.into()).await.unwrap();
    for (index, intent) in [
        Intent::Open(Direction::Short),
        Intent::Close(Direction::Short),
    ]
    .into_iter()
    .enumerate()
    {
        let report = provider
            .trade(
                intent,
                Decimal::ONE,
                ClientOrderId::new(hyperliquid::client_order_id(&format!("eth-{index}"))),
            )
            .await
            .unwrap();
        assert!(report.slippage_bps >= Decimal::ZERO && report.slippage_bps <= Decimal::from(2));
    }
    let posts = server.state.posts.lock().await;
    let actions: Vec<_> = posts
        .iter()
        .filter_map(|post| post.pointer("/request/payload/action"))
        .collect();
    assert_eq!(actions.len(), 3);
    assert_eq!(actions[0]["leverage"], 3);
    assert_eq!(actions[0]["asset"], 1);
    for (action, closing) in actions.iter().skip(1).zip([false, true]) {
        assert_eq!(action["orders"][0]["a"], 1);
        assert_eq!(action["orders"][0]["b"], closing);
        assert_eq!(action["orders"][0]["r"], closing);
    }
}

#[tokio::test]
async fn reconnect_backfills_even_without_a_new_closed_bar() {
    let server = MockServer::start(false).await;
    let provider = adapter(&server);
    let last = (now_ms() / HISTORY_STEP - 1) * HISTORY_STEP;
    let previous = last - HISTORY_STEP;
    server
        .set_snapshot_batches(vec![vec![candle_bar(previous)], vec![candle_bar(last)]])
        .await;
    server.push_live_candle(live_candle(previous)).await;
    server.push_live_candle(live_candle(previous)).await;
    let mut candles = provider
        .subscribe_candles(&provider.details().symbol, Timeframe("5m".into()))
        .await
        .unwrap();
    for expected in [previous, last] {
        let bar = timeout(Duration::from_secs(5), candles.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bar.open_time, Timestamp(expected));
        if expected == previous {
            server.disconnect_all();
        }
    }
    assert!(provider.details().reconnects > 0);
}

struct EmptyLedger;

#[async_trait::async_trait]
impl PaperLedger for EmptyLedger {
    async fn position(&self) -> Option<LedgerPosition> {
        None
    }
    async fn closed_candles(
        &self,
        _: usize,
        _: i64,
    ) -> Result<Vec<paper_venue::Candle>, FillError> {
        Ok(Vec::new())
    }
    async fn funding_history(
        &self,
        _: &str,
        _: i64,
        _: i64,
    ) -> Result<Vec<FundingEntry>, FillError> {
        Ok(Vec::new())
    }
    async fn last_scanned(&self, _: &str) -> Option<i64> {
        None
    }
    async fn advance_cursor(&self, _: &str, _: i64) {}
    fn now(&self) -> i64 {
        HISTORY_END.0 as i64
    }
    async fn account_basis(&self) -> Result<PaperAccountBasis, FillError> {
        PaperAccountBasis::new(
            Timestamp(HISTORY_END.0 as i64 as u64),
            Decimal::from(1000),
            Decimal::ZERO,
            Decimal::from(1000),
            Decimal::from(1000),
        )
    }
}

#[tokio::test]
async fn keyless_paper_routes_orders_only_to_the_ledger() {
    let server = MockServer::start(false).await;
    let symbol = Symbol::new("BTC-PERP", "testnet", "perp");
    let venue = PaperVenue::new(
        PaperConfig {
            market: symbol.market.clone(),
            size_decimals: 5,
            capital_usd: 1000.0,
            leverage: 2.0,
            fee_bps: 4.5,
            slippage_bps: 2.0,
            exit_slippage_bps: 2.0,
            partial_exit_ratio: 1.0,
            tick_size: 0.1,
            min_order_value_usd: 10.0,
        },
        Arc::new(EmptyLedger),
    );
    let provider = HyperliquidAdapter::paper(
        TEST_ACCOUNT,
        Chain::Testnet,
        &symbol,
        Box::new(venue),
        server.endpoints(),
        test_config(),
    )
    .await
    .unwrap();
    assert_eq!(provider.details().mode, Mode::Paper);
    assert!(provider.set_leverage(2.into(), Decimal::ONE).await.is_err());
    server.set_l2_book(book("BTC"));
    let report = provider
        .trade(
            Intent::Open(Direction::Long),
            Decimal::ONE,
            ClientOrderId::from("paper"),
        )
        .await
        .unwrap();
    assert!(report.fill.fee.is_some());
    assert!(provider
        .execution()
        .find_order_fills(ClientOrderId::from("paper"), HISTORY_END)
        .await
        .unwrap()
        .is_some());
    assert!(!server
        .state
        .posts
        .lock()
        .await
        .iter()
        .any(|post| post.pointer("/request/payload/action").is_some()));
}

#[tokio::test]
async fn history_never_returns_a_candle_still_forming_on_an_in_sync_venue() {
    let server = MockServer::start(false).await;
    let provider = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        test_config(),
    )
    .unwrap()
    .with_max_clock_skew_ms(1_000)
    .unwrap();
    let now = now_ms();
    // No venue lead has been measured. `as_of` is inside the tolerance, but
    // the last bar only closes 800 ms from now on the local clock.
    let forming_open = now.saturating_add(800).saturating_sub(HISTORY_STEP - 1);
    server
        .set_snapshot_batches(vec![vec![
            candle_bar(forming_open.saturating_sub(2 * HISTORY_STEP)),
            candle_bar(forming_open.saturating_sub(HISTORY_STEP)),
            candle_bar(forming_open),
        ]])
        .await;
    let result = provider
        .history(
            Timeframe("5m".into()),
            2,
            Timestamp(now.saturating_add(900)),
        )
        .await;
    assert!(
        result.map_or(true, |bars| bars
            .iter()
            .all(|bar| bar.open_time.0 != forming_open)),
        "a still-forming candle was returned as closed"
    );
}

#[tokio::test]
async fn impossible_fill_quantities_require_reconciliation() {
    let server = MockServer::start(false).await;
    server.set_l2_book(json!({
        "coin": "BTC",
        "time": now_ms(),
        "levels": [
            [{ "px": "100.0", "sz": "5", "n": 1 }],
            [{ "px": "100.5", "sz": "5", "n": 1 }]
        ]
    }));
    let provider = btc_adapter(&server);
    for (filled, valid) in [("0", false), ("0.02", false), ("0.005", true)] {
        server
            .set_order_status_override(Some(json!({
                "type": "order",
                "data": { "statuses": [
                    { "filled": { "totalSz": filled, "avgPx": "100.5", "oid": 1 } }
                ] }
            })))
            .await;
        let result = provider
            .trade(
                Intent::Open(Direction::Long),
                Decimal::new(1, 2),
                ClientOrderId::new("0x0123456789abcdef0123456789abcdef"),
            )
            .await;
        if valid {
            assert_eq!(result.unwrap().fill.quantity, Decimal::new(5, 3));
        } else {
            assert!(
                matches!(result, Err(exchange_port::WriteError::Unknown(_))),
                "{filled}: {result:?}"
            );
        }
    }
}
