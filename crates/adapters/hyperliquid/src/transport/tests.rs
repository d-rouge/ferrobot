use super::*;

#[test]
fn backoff_grows_exponentially_and_caps() {
    let base = Duration::from_millis(100);
    let max = Duration::from_millis(1000);
    assert_eq!(backoff_delay(base, max, 1), Duration::from_millis(200));
    assert_eq!(backoff_delay(base, max, 2), Duration::from_millis(400));
    assert_eq!(backoff_delay(base, max, 3), Duration::from_millis(800));
    assert_eq!(backoff_delay(base, max, 4), Duration::from_millis(1000));
    assert_eq!(backoff_delay(base, max, 99), Duration::from_millis(1000));

    let jittered = jittered_delay(base, max, 2, 3);
    assert!(jittered >= Duration::from_millis(400));
    assert!(jittered <= max);
}

#[test]
fn info_envelope_is_unwrapped_and_preserved_when_missing() {
    let wrapped = json!({ "type": "clearinghouseState", "data": { "withdrawable": "10" } });
    assert_eq!(unwrap_info(wrapped)["withdrawable"], json!("10"));
    let bare = json!([1, 2, 3]);
    assert_eq!(unwrap_info(bare), json!([1, 2, 3]));
}

fn offline(base: &str) -> HyperliquidConnection {
    HyperliquidConnection::connect(
        Chain::Testnet,
        Address::default(),
        None,
        Endpoints::new(
            base.parse().unwrap(),
            "ws://127.0.0.1:1/ws".parse().unwrap(),
        ),
        ConnectionConfig {
            reconnect_base_delay: Duration::from_millis(100),
            ..ConnectionConfig::default()
        },
    )
    .unwrap()
}

#[tokio::test]
async fn a_reconnect_requested_during_a_rebuild_is_not_repeated() {
    let connection = offline("http://127.0.0.1:1");
    let inner = &connection.inner;
    let until = |ready: fn(&Inner) -> bool| async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready(inner) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    };
    until(|inner| lock(&inner.handle).is_some()).await;
    connection.force_reconnect();
    until(|inner| lock(&inner.handle).is_none()).await;
    connection.force_reconnect();
    until(|inner| lock(&inner.handle).is_some()).await;
    // Longer than another rebuild would need.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(inner.generation.load(Ordering::SeqCst), 2);
    assert!(lock(&inner.handle).is_some());
}

#[tokio::test]
async fn requests_are_not_forwarded_by_redirects() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = other.local_addr().unwrap();
    let connection = offline(&format!("http://{}", origin.local_addr().unwrap()));
    tokio::spawn(async move {
        let (mut socket, _) = origin.accept().await.unwrap();
        let mut request = [0_u8; 4096];
        let _ = socket.read(&mut request).await.unwrap();
        let reply = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{location}/info\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
    });
    let body = json!({"type": "allMids"});
    tokio::select! {
        result = connection.info_http(&body) => assert!(matches!(
            result,
            Err(TransportError::Http { status: 307, .. })
        )),
        _ = other.accept() => panic!("the request followed a redirect"),
    }
}

#[test]
fn http_status_is_extracted_from_library_messages() {
    assert_eq!(parse_http_status("500 Internal Server Error"), Some(500));
    assert_eq!(
        parse_http_status("422 Unprocessable Entity: bad order"),
        Some(422)
    );
    for text in ["500", "500 is not a valid size", "42900 Too Many Requests"] {
        assert_eq!(parse_http_status(text), None, "{text}");
    }
    assert_eq!(
        parse_http_status("[open_orders] HTTP 503 Service Unavailable body=x"),
        Some(503)
    );
    assert_eq!(parse_http_status("HTTP 429 Too Many Requests"), Some(429));
    assert_eq!(parse_http_status("no status here"), None);
    assert_eq!(parse_http_status("HTTP 99"), None);
}

#[test]
fn venue_errors_are_classified_by_shape() {
    assert!(matches!(
        classify_venue("Insufficient margin to place order"),
        ExchangeError::InsufficientMargin { .. }
    ));
    assert!(matches!(
        classify_venue("Rate limit exceeded"),
        ExchangeError::RateLimit { .. }
    ));
    assert!(matches!(
        classify_venue("Order has invalid price"),
        ExchangeError::InvalidOrder { .. }
    ));
    assert!(matches!(
        classify_http(503, "unavailable"),
        ExchangeError::VenueServer { .. }
    ));
    assert!(matches!(
        classify_http(400, "Insufficient margin"),
        ExchangeError::InsufficientMargin { .. }
    ));
}

#[test]
fn documented_rate_limit_messages_are_not_invalid_orders() {
    for message in [
        "Too many cumulative requests sent. Place taker orders to free up some of your rate limit.",
        "Too many requests",
        "Request weight exceeded",
        "Rate limit exceeded",
        "HTTP 429 Too Many Requests",
    ] {
        let error = classify_venue(message);
        assert!(
            matches!(error, ExchangeError::RateLimit { .. }),
            "{message}: {error:?}"
        );
        assert!(error.is_retryable());
    }
    // A price or size that merely contains the digits 429 is not a rate limit.
    assert!(matches!(
        classify_venue("Order has invalid price 64290.0"),
        ExchangeError::InvalidOrder { .. }
    ));
    let structured = json!({
        "error": "Too many cumulative requests sent. Place taker orders to free up some of your rate limit."
    })
    .to_string();
    let error = classify_http(400, &structured);
    assert!(
        matches!(error, ExchangeError::RateLimit { .. }),
        "{error:?}"
    );
    assert!(error.message().starts_with("Too many cumulative requests"));
}

#[test]
fn transport_errors_map_onto_the_exchange_taxonomy() {
    let timeout = TransportError::Timeout { operation: "info" };
    assert!(timeout.is_retryable());
    assert!(matches!(
        timeout.clone().into_exchange_error(),
        ExchangeError::Transport { .. }
    ));
    assert!(TransportError::Http {
        status: 503,
        body: String::new()
    }
    .is_retryable());
    assert!(!TransportError::Http {
        status: 400,
        body: "bad".to_string()
    }
    .is_retryable());
    assert!(!TransportError::Signing {
        message: "bad key".to_string()
    }
    .is_retryable());
}

#[test]
fn cloids_roundtrip_between_bot_and_venue_forms() {
    let text = "0x0123456789abcdef0123456789abcdef";
    let cloid = parse_cloid(text).unwrap();
    assert_eq!(format_cloid(&cloid), text);
    assert!(parse_cloid("not-a-cloid").is_err());
    assert!(parse_cloid("0x1234").is_err());
    // The generated client-order-id shape parses.
    let generated = crate::client_order_id("BTC:1:LONG:entry");
    assert!(parse_cloid(&generated).is_ok());
}

#[test]
fn subscription_routing_matches_only_the_requested_channel() {
    let candle = Subscription::Candle {
        coin: "BTC".to_string(),
        interval: "5m".to_string(),
    };
    let message = Incoming::Candle(Candle {
        open_time: 1,
        close_time: 2,
        coin: "BTC".to_string(),
        interval: "5m".to_string(),
        open: domain::Decimal::ONE,
        high: domain::Decimal::ONE,
        low: domain::Decimal::ONE,
        close: domain::Decimal::ONE,
        volume: domain::Decimal::ONE,
        num_trades: 1,
    });
    assert!(subscription_matches(&candle, &message));

    let other_interval = Subscription::Candle {
        coin: "BTC".to_string(),
        interval: "15m".to_string(),
    };
    assert!(!subscription_matches(&other_interval, &message));

    let bbo = Subscription::Bbo {
        coin: "BTC".to_string(),
    };
    assert!(!subscription_matches(&bbo, &message));
}

#[test]
fn token_bucket_enforces_weight_and_refills() {
    let mut bucket = TokenBucket::new(2.0, 1.0);
    assert!(bucket.try_take(2.0).is_none());
    let wait = bucket.try_take(1.0).expect("bucket must ask to wait");
    assert!(wait > Duration::ZERO);
    assert!(wait <= Duration::from_secs(2));
    let mut disabled = TokenBucket::new(0.0, 0.0);
    assert!(disabled.try_take(1_000.0).is_none());
    let mut debt = TokenBucket::new(2.0, 1.0);
    assert!(debt.try_take(2.0).is_none());
    debt.charge_response(3.0);
    assert!(debt.tokens < 0.0);
    assert!(debt.try_take(1.0).is_some());
    disabled.charge_response(100.0);
    assert!(disabled.try_take(1_000.0).is_none());
}

#[test]
fn processes_share_one_request_budget_and_can_set_part_of_it_aside() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("budget");
    let open = || TokenBucket::new(100.0, 0.001).share(&file).unwrap();
    let (mut first, mut second) = (open(), open());
    assert!(first.prepay(60.0));
    // What one set aside is gone for the other, and at hand for the first.
    assert!(!second.prepay(60.0));
    assert!(second.try_take(35.0).is_none());
    assert!(first.try_take(50.0).is_none());
    assert!(second.try_take(10.0).is_some());
    first.refund();
    assert!(second.try_take(10.0).is_none());
    // A damaged record does not lift the limit.
    std::fs::write(&file, "damaged").unwrap();
    assert!(first.try_take(100.0).is_some());
}

#[test]
fn token_bucket_extreme_wait_returns_a_bounded_duration() {
    let mut bucket = TokenBucket::new(1.0, f64::MIN_POSITIVE);
    assert_eq!(bucket.try_take(2.0), Some(Duration::MAX));
}

#[test]
fn hostile_input_sweep_rate_limit_refills_do_not_panic() {
    for refill in [
        f64::from_bits(1),
        f64::MIN_POSITIVE,
        0.0,
        f64::NAN,
        f64::INFINITY,
    ] {
        let mut bucket = TokenBucket::new(1.0, refill);
        let _ = bucket.try_take(2.0);
    }
}

#[test]
fn info_weights_are_conservative() {
    use serde_json::json;
    assert_eq!(info_weight(&json!({ "type": "webData3" })), 20.0);
    assert_eq!(info_weight(&json!({ "type": "clearinghouseState" })), 2.0);
    assert_eq!(
        info_weight(&json!({ "type": "spotClearinghouseState" })),
        2.0
    );
    assert_eq!(info_weight(&json!({ "type": "userFillsByTime" })), 20.0);
    assert_eq!(info_weight(&json!({ "type": "candleSnapshot" })), 20.0);
    assert_eq!(info_weight(&json!({ "type": "userRole" })), 60.0);
    assert_eq!(info_weight(&json!({ "type": "unknown" })), 20.0);
}

#[test]
fn action_weight_increases_at_documented_batch_boundaries() {
    use hypersdk::hypercore::types::{BatchCancel, Cancel};
    let batch = |count| {
        Action::Cancel(BatchCancel {
            cancels: vec![Cancel { asset: 0, oid: 1 }; count],
            fast: false,
        })
    };
    assert_eq!(action_weight(&Action::Noop), 1.0);
    assert_eq!(action_weight(&batch(1)), 1.0);
    assert_eq!(action_weight(&batch(39)), 1.0);
    assert_eq!(action_weight(&batch(40)), 2.0);
    assert_eq!(action_weight(&batch(79)), 2.0);
    assert_eq!(action_weight(&batch(80)), 3.0);
}

#[test]
fn response_weight_charges_history_and_candle_groups() {
    use serde_json::json;
    let response = |count| Value::Array(vec![Value::Null; count]);
    let fills = json!({"type": "userFillsByTime"});
    assert_eq!(info_response_weight(&fills, &response(0)), 0.0);
    assert_eq!(info_response_weight(&fills, &response(20)), 1.0);
    assert_eq!(info_response_weight(&fills, &response(21)), 2.0);
    let candles = json!({"type": "candleSnapshot"});
    assert_eq!(info_response_weight(&candles, &response(60)), 1.0);
    assert_eq!(info_response_weight(&candles, &response(61)), 2.0);
    assert_eq!(
        info_response_weight(&json!({"type": "meta"}), &response(100)),
        0.0
    );
}

#[test]
fn signer_lock_excludes_other_processes_until_last_holder_drops() {
    const PROBE: &str = "ROBOPER_TEST_LOCK_PROBE";
    let signer = Address::from([42; 20]);
    if let Some(path) = std::env::var_os(PROBE) {
        let path = std::path::PathBuf::from(path);
        let result = lock_signer(&path, Chain::Testnet, signer);
        assert_eq!(
            result.is_ok(),
            std::env::var("ROBOPER_TEST_AVAILABLE").unwrap() == "yes"
        );
        assert!(lock_signer(&path, Chain::Mainnet, signer).is_ok());
        assert!(lock_signer(&path, Chain::Testnet, Address::from([43; 20])).is_ok());
        return;
    }
    let path = std::env::temp_dir().join(format!("roboperp-probe-{}", std::process::id()));
    std::fs::create_dir(&path).unwrap();
    let probe = |available: &str| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "transport::tests::signer_lock_excludes_other_processes_until_last_holder_drops",
            ])
            .env(PROBE, &path)
            .env("ROBOPER_TEST_AVAILABLE", available)
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}"
        );
    };
    let first = lock_signer(&path, Chain::Testnet, signer).unwrap();
    let second = lock_signer(&path, Chain::Testnet, signer).unwrap();
    drop(first);
    probe("no");
    drop(second);
    probe("yes");
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn nonces_are_shared_per_network_and_signer() {
    let a: Address = "0x0000000000000000000000000000000000000001"
        .parse()
        .unwrap();
    let b: Address = "0x0000000000000000000000000000000000000002"
        .parse()
        .unwrap();
    let first = shared_nonces(Chain::Testnet, a);
    let second = shared_nonces(Chain::Testnet, a);
    assert!(Arc::ptr_eq(&first, &second));
    let mainnet = shared_nonces(Chain::Mainnet, a);
    assert!(!Arc::ptr_eq(&first, &mainnet));
    let other = shared_nonces(Chain::Testnet, b);
    assert!(!Arc::ptr_eq(&first, &other));

    let one = first.next();
    let two = second.next();
    assert!(two > one, "shared nonces must be unique and increasing");
}

#[test]
fn long_diagnostics_are_truncated_and_single_line() {
    let message = "line1\nline2\u{0}".repeat(200);
    let summary = summarize(&message);
    assert!(summary.len() <= 515);
    assert!(!summary.contains('\n'));
}

#[test]
fn config_defaults_are_bounded() {
    let config = ConnectionConfig::default();
    assert!(config.request_timeout <= Duration::from_secs(30));
    assert!(config.retry_attempts >= 1);
    assert!(
        backoff_delay(
            config.retry_base_delay,
            config.retry_max_delay,
            config.retry_attempts,
        ) <= config.retry_max_delay
    );
}
