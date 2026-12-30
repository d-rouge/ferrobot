use super::*;
use exchange_port::contract_tests::ExecutionContractConfig;
use exchange_port::{run_write_fault_tests, FaultVenue, WriteFault};

struct Venue {
    server: MockServer,
    adapter: HyperliquidAdapter,
}

#[async_trait::async_trait]
impl FaultVenue for Venue {
    fn client(&self) -> &dyn ExecutionClient {
        &self.adapter
    }

    fn symbol(&self) -> Symbol {
        Symbol::from("BTC")
    }

    fn client_order_id(&self, sequence: u32) -> ClientOrderId {
        ClientOrderId::new(hyperliquid::client_order_id(&sequence.to_string()))
    }

    async fn inject(&self, fault: Option<WriteFault>) {
        let refusal = json!({ "type": "order", "data": { "statuses": [
            { "error": "Reduce only order would increase position." }
        ] } });
        self.server
            .set_order_status_override((fault == Some(WriteFault::Refusal)).then_some(refusal))
            .await;
        self.server.set_post_error(match fault {
            Some(WriteFault::ServerError) => Some(("action", "500 Internal Server Error")),
            Some(WriteFault::RateLimit) => Some(("action", "429 Too Many Requests")),
            _ => None,
        });
        self.server
            .set_hang_action(fault == Some(WriteFault::LostReply));
        let offline = fault == Some(WriteFault::Outage);
        self.server.state.offline.store(offline, Ordering::SeqCst);
        if offline {
            self.server.disconnect_all();
        }
    }

    async fn received(&self) -> usize {
        let posts = self.server.state.posts.lock().await;
        let is_order = |post: &&Value| {
            post.pointer("/request/payload/action/type")
                .and_then(Value::as_str)
                == Some("order")
        };
        posts.iter().filter(is_order).count()
    }

    async fn reconcile(&self) -> Result<(), String> {
        let connection = self.adapter.connection();
        if !connection.wait_connected(Duration::from_secs(10)).await {
            return Err("the socket did not come back".into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn write_faults_are_never_reported_as_refusals_or_resent() {
    let server = MockServer::start(false).await;
    let config = ConnectionConfig {
        request_timeout: Duration::from_millis(400),
        connect_wait: Duration::from_millis(400),
        ..test_config()
    };
    let adapter = HyperliquidAdapter::with_endpoints(
        TEST_ACCOUNT,
        SecretString::new(TEST_KEY.to_string()),
        Chain::Testnet,
        "BTC",
        server.endpoints(),
        config,
    )
    .unwrap();
    run_write_fault_tests(
        &Venue { server, adapter },
        &ExecutionContractConfig::default(),
    )
    .await
    .unwrap();
}

/// Closing the client must not turn an order in flight into a refusal.
#[tokio::test]
async fn closing_with_an_order_in_flight_leaves_its_outcome_unknown() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);
    server.set_hang_action(true);
    let close =
        async {
            timeout(Duration::from_secs(5), async {
                while !server.state.posts.lock().await.iter().any(|post| {
                    post.pointer("/request/type").and_then(Value::as_str) == Some("action")
                }) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the order was sent");
            adapter.connection().close();
        };
    let (result, ()) = tokio::join!(try_ioc(&adapter), close);
    assert!(matches!(result, Err(WriteError::Unknown(_))), "{result:?}");
    // Later writes are never sent, which is a definitive refusal.
    let result = try_ioc(&adapter).await;
    assert!(matches!(result, Err(WriteError::Refused(_))), "{result:?}");
}

#[tokio::test]
async fn unknown_venue_wording_is_recorded_without_guessing_its_class() {
    let server = MockServer::start(false).await;
    let adapter = btc_adapter(&server);
    for message in [
        "Reduce only order would increase position.",
        "Brand new reason",
    ] {
        server
            .set_order_status_override(Some(
                json!({ "type": "order", "data": { "statuses": [{ "error": message }] } }),
            ))
            .await;
        for _ in 0..2 {
            let error = try_ioc(&adapter).await.expect_err("refused");
            assert!(
                matches!(
                    &error,
                    WriteError::Refused(ExchangeError::InvalidOrder { .. })
                ),
                "{error:?}"
            );
        }
    }
    let health = adapter.connection().health();
    assert_eq!(health.unrecognized_errors, ["Brand new reason"]);
    assert_eq!(health.snapshot(0).unrecognized_errors, 1);
}
