#![allow(clippy::unwrap_used)]
use super::*;
pub(super) fn market() -> Perpetual {
    Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":1,"symbol":"BTC","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
          "min_base_amount":"0.001","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap()
}
fn view() -> AccountView {
    AccountView {
        account_index: 7,
        market_id: 1,
        generation: 1,
        history: None,
        symbol: Symbol::new("BTC-PERP", "testnet", "perp"),
        stats: Stats {
            portfolio_value: Decimal::ZERO,
            available_balance: Decimal::ZERO,
            collateral: Decimal::ZERO,
        },
        assets: Default::default(),
        position: None,
        orders: Default::default(),
        fills: Default::default(),
    }
}

use crate::account::{self, Order, Stats, Trigger};

fn closed() -> (AccountView, ProtectionOrderIds) {
    let mut v = view();
    for (id, kind, closed) in [(1, "stop-loss", true), (2, "take-profit", false)] {
        v.orders.insert(
            id,
            Order {
                trigger: Some(Trigger {
                    kind: kind.into(),
                    price: Decimal::from(100),
                    limit: Decimal::from(99),
                    expiry: Timestamp(u64::MAX),
                    waiting_for_mark: !closed,
                }),
                id,
                client_index: Some(id + 10),
                side: OrderSide::Sell,
                reduce_only: true,
                status: if closed { Status::Filled } else { Status::Open },
                remaining: if closed {
                    Decimal::ZERO
                } else {
                    Decimal::from(3)
                },
                filled: if closed {
                    Decimal::from(3)
                } else {
                    Decimal::ZERO
                },
                updated_at: Timestamp(100),
            },
        );
    }
    for (trade_id, quantity, price) in [(5, 1, 100), (6, 2, 97)] {
        v.fills.insert(
            trade_id,
            account::Fill {
                fee: Some(Decimal::new(1, 2)),
                realized_pnl: Some(Decimal::from(-1)),
                trade_id,
                order_id: 1,
                side: OrderSide::Sell,
                quantity: Decimal::from(quantity),
                price: Decimal::from(price),
                at: Timestamp(trade_id),
            },
        );
    }
    (
        v,
        ProtectionOrderIds {
            stop: ClientOrderId::new("11"),
            target: Some(ClientOrderId::new("12")),
        },
    )
}

#[test]
fn accounting_requires_complete_correlated_trades() {
    let (mut v, pair) = closed();
    let totals = |v: &AccountView| evidence::aggregate(v, pair.stop.clone(), Timestamp(5));
    let full = totals(&v).unwrap().unwrap();
    assert_eq!(full.price, Decimal::from(98));
    assert_eq!(full.quantity, Decimal::from(3));
    assert_eq!(full.fill_ids, vec![5, 6]);
    assert_eq!(full.realized_pnl, Some(Decimal::from(-2)));
    assert_eq!(full.fee, Decimal::new(2, 2));
    assert_eq!(
        evidence::protective(&v, &[pair.stop.clone(), pair.stop.clone()], Timestamp(0))
            .unwrap()
            .len(),
        2
    );
    assert!(evidence::aggregate(&v, pair.stop.clone(), Timestamp(6)).is_err());
    v.fills.get_mut(&5).unwrap().fee = None;
    assert!(totals(&v).is_err());
    v.fills.get_mut(&5).unwrap().fee = Some(Decimal::ZERO);
    v.fills.get_mut(&5).unwrap().realized_pnl = None;
    assert!(totals(&v).is_err());
    v.fills.remove(&5);
    assert!(totals(&v).is_err());
}

#[test]
fn sibling_cleanup_requires_flat_position_and_complete_exit() {
    let (mut v, pair) = closed();
    assert_eq!(evidence::sibling(&v, &pair).unwrap(), Some(2));
    v.position = Some(account::Position {
        signed_size: Decimal::ONE,
        average_entry: Decimal::from(100),
        unrealized_pnl: Decimal::ZERO,
    });
    assert!(evidence::sibling(&v, &pair).is_err());
    v.position = None;
    v.fills.remove(&5);
    assert!(evidence::sibling(&v, &pair).is_err());
    v.orders.get_mut(&1).unwrap().status = Status::Open;
    assert_eq!(evidence::sibling(&v, &pair).unwrap(), None);
    v.orders.get_mut(&2).unwrap().client_index = Some(11);
    assert!(evidence::sibling(&v, &pair).is_err());
}

#[test]
fn price_rounds_inside_band_and_ids_cannot_alias() {
    let tick = Decimal::new(1, 1);
    let touch = Decimal::from(100);
    for (side, expected) in [(OrderSide::Buy, 1001), (OrderSide::Sell, 999)] {
        assert_eq!(
            price(touch, side, 19, tick).unwrap(),
            Decimal::new(expected, 1)
        );
    }
    for raw in ["0", "01", "+1", "281474976710656", "abc"] {
        assert!(evidence::index(&ClientOrderId::new(raw)).is_err());
    }
}

struct OfflineJournal(Option<SubmissionRecord>);

#[async_trait]
impl SubmissionJournal for OfflineJournal {
    fn pending(&self) -> Option<&SubmissionRecord> {
        self.0.as_ref()
    }
    async fn submit(&mut self, _: SignedTransaction) -> Result<Submission, Error> {
        Err(unknown())
    }
    fn reconcile(&mut self, v: &AccountView) -> Result<bool, Error> {
        if self.0.as_ref().unwrap().reconcile(v)?.is_some() {
            self.0 = None;
            return Ok(true);
        }
        Ok(false)
    }
}

fn offline(
    market: Perpetual,
    pending: Option<SubmissionRecord>,
) -> Result<TestnetExecution, Error> {
    let key = df_lighter_core::utils::sign::SecretKey::generate().unwrap();
    let signer = TestnetSigner::new(100001, 4, &key.public_key().to_hex())?;
    let token = ReadToken::new(
        SecretString::new("synthetic".into()),
        Timestamp(now()? + 120_000),
    )?;
    TestnetExecution::new(
        market,
        signer,
        SecretString::new(key.to_hex().as_str().to_owned()),
        token,
        Box::new(OfflineJournal(pending)),
        10,
        120_000,
    )
}

#[tokio::test]
async fn port_rejects_mainnet_wrong_scope_and_account_wide_cancellation() {
    let mut m = market();
    let symbol = m.pair.symbol.clone();
    let client = offline(market(), None).unwrap();
    let port: &dyn ExecutionClient = &client;
    assert_eq!(
        port.get_instrument_info(&symbol)
            .await
            .unwrap()
            .size_decimals,
        m.info.size_decimals
    );
    assert!(port
        .get_instrument_info(&Symbol::new("BTC-PERP", "mainnet", "perp"))
        .await
        .is_err());
    assert!(port.cancel_all_orders(None).await.is_err());
    assert!(!client.recover().await.unwrap());
    m.network = Network::Mainnet;
    assert!(offline(m, None).is_err());
}

#[tokio::test]
async fn ioc_remains_pending_until_costs_are_known() {
    let (mut v, _) = closed();
    v.account_index = 100001;
    v.orders.get_mut(&1).unwrap().trigger = None;
    let record = SubmissionRecord {
        operation: Operation::Ioc,
        is_sell: true,
        quantity: Decimal::from(3),
        reduce_only: true,
        account: v.account_index,
        api_key_index: 4,
        market_id: v.market_id,
        client_index: 11,
        expires_at_ms: 1000,
        nonce: 1,
        hash: "offline".into(),
    };
    let client = offline(market(), Some(record)).unwrap();
    let mut session = client.session.lock().await;
    v.fills.get_mut(&5).unwrap().fee = None;
    assert!(session.settle(&v).is_err());
    assert!(session.journal.pending().is_some());
    v.fills.get_mut(&5).unwrap().fee = Some(Decimal::ZERO);
    assert!(session.settle(&v).unwrap());
    assert!(session.journal.pending().is_none());
}
