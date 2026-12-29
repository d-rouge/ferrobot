//! IOC signing and explicit one-shot submission for Lighter testnet.
//! Use one owner per account/key slot. A signed nonce stays locked until
//! the venue reports a higher counter, regardless of transaction outcome.
use super::{invalid, protocol, stream::now, Error, Network, Perpetual};
use df_lighter_core::{
    trade::orders::{CreateOrder, Order},
    utils::{
        sign::{self, Envelope, PublicKey, SecretKey, Tx},
        AccountIndex, ApiKeyIndex, ClientOrderIndex, MarketId, OrderKind, Side, TimeInForce,
    },
};
use domain::{
    model::{OrderSide, Timestamp},
    Decimal,
};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

mod submission;
pub use submission::Submission;

const TESTNET_CHAIN: u32 = 300;
const MAX_NONCE: u64 = (1 << 48) - 1;

pub struct Ioc {
    pub client_index: u64,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub limit: Decimal,
    pub reduce_only: bool,
    pub expires_at: Timestamp,
}

/// The signed payload is replayable until consumed or expired. Never log it.
pub struct SignedIoc {
    record: SubmissionRecord,
    tx_info: SecretString,
}

/// Metadata for durable reservation and subsequent reconciliation on testnet.
#[derive(Clone, serde::Serialize, Deserialize)]
pub struct SubmissionRecord {
    pub is_sell: bool,
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub account: u64,
    pub api_key_index: u8,
    pub market_id: u32,
    pub client_index: u64,
    pub expires_at_ms: u64,
    pub nonce: u64,
    pub hash: String,
}

impl SubmissionRecord {
    /// Translate a single testnet account generation into the common IOC contract.
    pub fn reconcile(
        &self,
        view: &crate::account::AccountView,
    ) -> Result<Option<exchange_port::reconciliation::Settlement>, Error> {
        use crate::account::Status;
        use exchange_port::reconciliation as port;
        let intent = port::Intent {
            scope: ("testnet", "perp", self.account, self.market_id),
            client: self.client_index,
            side: if self.is_sell {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            },
            quantity: self.quantity,
            reduce_only: self.reduce_only,
        };
        let scope = (
            view.symbol.network.as_str(),
            view.symbol.product.as_str(),
            view.account_index,
            view.market_id,
        );
        let orders = view.orders.values().map(|o| port::Order {
            id: o.id,
            client: o.client_index,
            side: o.side,
            reduce_only: o.reduce_only,
            filled: o.filled,
            status: match o.status {
                Status::Open | Status::Pending => port::Status::Active,
                Status::Filled => port::Status::Filled,
                Status::Canceled => port::Status::Canceled,
            },
        });
        let trades = view.fills.values().map(|t| port::Trade {
            order_id: t.order_id,
            id: t.trade_id,
            side: t.side,
            quantity: t.quantity,
        });
        port::reconcile(intent, scope, orders, trades)
    }
}

#[derive(Default)]
struct Counter {
    next: Option<u64>,
    floor: u64,
}

impl Counter {
    fn sync(&mut self, body: &[u8]) -> Result<u64, Error> {
        #[derive(Deserialize)]
        struct Reply {
            code: u32,
            nonce: u64,
        }
        self.next = None;
        let reply: Reply =
            serde_json::from_slice(body).map_err(|_| protocol("invalid nextNonce response"))?;
        if reply.code != 200 || reply.nonce > MAX_NONCE {
            return Err(protocol("invalid Lighter nonce"));
        }
        if reply.nonce < self.floor {
            return Err(Error::Ambiguous {
                message: "nonce not advanced or stale; reconcile before signing".into(),
            });
        }
        self.floor = reply.nonce;
        self.next = Some(reply.nonce);
        Ok(reply.nonce)
    }

    fn reserve(&mut self) -> Result<u64, Error> {
        let nonce = self
            .next
            .take()
            .ok_or_else(|| invalid("synchronize nextNonce before signing"))?;
        // A failed or interrupted signing operation cannot release this nonce.
        self.floor = nonce + 1;
        Ok(nonce)
    }
}

/// Single in-process owner. The caller must reconcile outstanding intents
/// across restarts. A higher nextNonce is not evidence that an order filled.
pub struct TestnetSigner {
    account: AccountIndex,
    api_key: ApiKeyIndex,
    public: PublicKey,
    counter: Counter,
}

impl TestnetSigner {
    pub fn new(account: u64, api_key: u8, expected_public_key: &str) -> Result<Self, Error> {
        let public = PublicKey::from_hex(expected_public_key)
            .map_err(|_| invalid("invalid Lighter public key"))?;
        let account = AccountIndex::new(account).map_err(|_| invalid("invalid account index"))?;
        let api_key = ApiKeyIndex::new(api_key).map_err(|_| invalid("invalid API key index"))?;
        Ok(Self {
            account,
            api_key,
            public,
            counter: Counter::default(),
        })
    }

    /// The only network operation on this type is a testnet GET.
    pub async fn sync_nonce(&mut self) -> Result<u64, Error> {
        self.counter.next = None;
        let path = format!(
            "nextNonce?account_index={}&api_key_index={}",
            self.account, self.api_key
        );
        let body = Network::Testnet.get(&path).await?;
        self.counter.sync(&body)
    }

    pub fn sign_ioc(
        &mut self,
        market: &Perpetual,
        intent: &Ioc,
        private_key: &SecretString,
    ) -> Result<SignedIoc, Error> {
        let tx = prepare(market, intent, now()?)?;
        let key = SecretKey::from_hex(private_key.expose_secret())
            .map_err(|_| invalid("invalid Lighter API key"))?;
        if key.to_le_bytes().iter().all(|b| *b == 0) || key.public_key() != self.public {
            return Err(invalid("Lighter API key mismatch"));
        }
        let nonce = self.counter.reserve()?;
        let envelope = Envelope {
            account: self.account,
            api_key: self.api_key,
            nonce,
            expired_at: intent.expires_at.0,
        };
        let signed = sign::sign(&tx, TESTNET_CHAIN, &envelope, &key)
            .map_err(|_| protocol("Lighter signing failed"))?;
        let signature = signed
            .signature()
            .ok_or_else(|| protocol("missing Lighter signature"))?;
        if !self.public.verifies(signed.hash().element(), &signature) {
            return Err(protocol("Lighter signature verification failed"));
        }
        if now()? >= intent.expires_at.0 {
            return Err(invalid("transaction expired while signing"));
        }
        Ok(SignedIoc {
            record: SubmissionRecord {
                is_sell: intent.side == OrderSide::Sell,
                quantity: intent.quantity,
                reduce_only: intent.reduce_only,
                account: self.account.get(),
                api_key_index: self.api_key.get(),
                market_id: market.market_id,
                client_index: intent.client_index,
                expires_at_ms: intent.expires_at.0,
                nonce,
                hash: signed.hash().to_hex(),
            },
            tx_info: SecretString::new(signed.tx_info()),
        })
    }
}

fn units(value: Decimal, step: Decimal) -> Result<u64, Error> {
    if value <= Decimal::ZERO
        || step <= Decimal::ZERO
        || value.checked_rem(step) != Some(Decimal::ZERO)
    {
        return Err(invalid("price or size outside Lighter grid"));
    }
    value
        .checked_div(step)
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(|| invalid("Lighter grid overflow"))
}

fn prepare(market: &Perpetual, intent: &Ioc, clock: u64) -> Result<CreateOrder, Error> {
    if !matches!(market.network, Network::Testnet)
        || market.pair.symbol.network != "testnet"
        || market.pair.symbol.product != "perp"
    {
        return Err(invalid("only Lighter testnet perpetuals can be signed"));
    }
    if !(1..=600_000).contains(&intent.expires_at.0.saturating_sub(clock)) {
        return Err(invalid("transaction expiry must be within ten minutes"));
    }
    let info = &market.info;
    let base_amount = units(intent.quantity, info.step_size)?;
    let price = u32::try_from(units(intent.limit, info.tick_size)?)
        .map_err(|_| invalid("Lighter price overflow"))?;
    if !intent.reduce_only
        && (intent.quantity < info.min_order_size
            || intent
                .quantity
                .checked_mul(intent.limit)
                .is_none_or(|v| v < info.min_order_value_usd))
    {
        return Err(invalid("order below Lighter minimum"));
    }
    let order = Order {
        market: MarketId::new(market.market_id.into())
            .map_err(|_| invalid("invalid Lighter market"))?,
        client_index: Some(
            ClientOrderIndex::new(intent.client_index)
                .map_err(|_| invalid("invalid client order index"))?,
        ),
        base_amount,
        price,
        side: match intent.side {
            OrderSide::Buy => Side::Bid,
            OrderSide::Sell => Side::Ask,
        },
        kind: OrderKind::Limit,
        time_in_force: TimeInForce::ImmediateOrCancel,
        reduce_only: intent.reduce_only,
        trigger_price: 0,
        expiry: 0,
    };
    let tx = CreateOrder::new(order);
    tx.check().map_err(|_| invalid("invalid Lighter IOC"))?;
    Ok(tx)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use df_lighter_core::utils::{hex, sign::Signature};

    fn market() -> Perpetual {
        Network::Testnet.decode_catalog(br#"{"code":200,"order_book_details":[
          {"market_id":0,"symbol":"ETH","market_type":"perp","status":"active","is_frozen":false,
          "maker_fee":"0","taker_fee":"0","is_maker_fee_enabled":true,"is_taker_fee_enabled":true,
          "min_initial_margin_fraction":500,"supported_size_decimals":3,"supported_price_decimals":2,
          "min_base_amount":"0.001","min_quote_amount":"10"}]}"#).unwrap().pop().unwrap()
    }
    fn intent() -> Ioc {
        Ioc {
            client_index: 8,
            side: OrderSide::Buy,
            quantity: Decimal::new(5, 1),
            limit: Decimal::from(3100),
            reduce_only: false,
            expires_at: Timestamp(1790000599000),
        }
    }

    #[test]
    fn ephemeral_ioc_verifies_from_wire_payload_and_locks_nonce() {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Wire {
            nonce: u64,
            expired_at: u64,
            sig: String,
        }

        let key = SecretKey::generate().unwrap();
        let public = key.public_key();
        let secret = SecretString::new(key.to_hex().as_str().to_owned());
        drop(key);
        let mut signer = TestnetSigner::new(100001, 4, &public.to_hex()).unwrap();
        let reply = br#"{"code":200,"nonce":7}"#;
        let nonce = signer.counter.sync(reply).unwrap();
        let market = market();
        let clock = now().unwrap();
        let request = Ioc {
            expires_at: Timestamp(clock + 60_000),
            ..intent()
        };
        let signed = signer.sign_ioc(&market, &request, &secret).unwrap();
        let wire: Wire = serde_json::from_str(signed.tx_info.expose_secret()).unwrap();
        assert_eq!(wire.nonce, nonce);
        assert_eq!(signed.record().nonce, nonce);
        assert_eq!(wire.expired_at, request.expires_at.0);
        let bytes = df_lighter_core::utils::base64::decode(&wire.sig).unwrap();
        let signature = Signature::from_bytes(bytes.try_into().ok().unwrap());
        let envelope = Envelope {
            account: signer.account,
            api_key: signer.api_key,
            nonce,
            expired_at: wire.expired_at,
        };
        let tx = prepare(&market, &request, clock).unwrap();
        let expected = sign::tx_hash(&tx, TESTNET_CHAIN, &envelope);
        assert_eq!(signed.record().hash, expected.to_hex());
        assert!(public.verifies(expected.element(), &signature));
        assert!(signer.sign_ioc(&market, &request, &secret).is_err());
        assert!(matches!(
            signer.counter.sync(reply),
            Err(Error::Ambiguous { .. })
        ));
    }

    #[test]
    fn public_go_vector_matches_ioc_encoding_and_is_chain_bound() {
        // Public outputs only, df-lighter-core 1.0.1 vectors/lighter_go.json,
        // case limit-ioc, generated with lighter-go 01933021.
        let tx = prepare(&market(), &intent(), 1790000000000).unwrap();
        let envelope = Envelope {
            account: AccountIndex::new(100001).unwrap(),
            api_key: ApiKeyIndex::new(4).unwrap(),
            nonce: 2,
            expired_at: intent().expires_at.0,
        };
        let public = PublicKey::from_hex(
            "0x7ce9271649b52e31bc17ceab41cb9a0c46d099a70be498ce9b645aae2f23b14c01cc34021f48d889",
        )
        .unwrap();
        let signature=Signature::from_bytes(hex::decode_array("8f1be3ecbae85580a4488e71c710df82d50da790377288a07271149507a23e1b913abd4f6186cd7dec9a4164bea2f39b1d5d813c7e7688c10643997682f36e3d55fbdfd08cd145d241b3909273855d49").unwrap());
        let hash = sign::tx_hash(&tx, 304, &envelope);
        assert_eq!(
            hash.to_hex(),
            "58010acc633e098ac3ace33b8e8c0e5c2d7bc743ad2335aaad78322887bfc665db3ccaa2df5a1687"
        );
        assert!(public.verifies(hash.element(), &signature));
        assert!(!public.verifies(
            sign::tx_hash(&tx, TESTNET_CHAIN, &envelope).element(),
            &signature
        ));
    }

    #[test]
    fn nonce_cannot_be_reused_after_reservation_or_failed_refresh() {
        let mut counter = Counter::default();
        assert!(counter.reserve().is_err());
        let reply = br#"{"code":200,"nonce":7}"#;
        let n = counter.sync(reply).unwrap();
        assert_eq!(counter.reserve().unwrap(), n);
        assert!(counter.reserve().is_err());
        assert!(matches!(counter.sync(reply), Err(Error::Ambiguous { .. })));
        for bad in [
            br#"{"code":200,"nonce":6}"#.as_slice(),
            b"{}",
            br#"{"code":200,"nonce":281474976710656}"#,
            br#"{"code":400,"nonce":8}"#,
        ] {
            assert!(counter.sync(bad).is_err());
            assert!(counter.reserve().is_err());
        }
        assert!(counter.sync(br#"{"code":200,"nonce":8}"#).unwrap() > n);
        assert!(counter.sync(b"null").is_err());
        assert!(counter.reserve().is_err());
    }

    #[test]
    fn rejects_wrong_network_expiry_precision_minimum_and_overflow() {
        let mut m = market();
        let clock = intent().expires_at.0 - 1;
        assert!(prepare(&m, &intent(), clock + 1).is_err());
        assert!(prepare(&m, &intent(), clock - 600000).is_err());
        for quantity in [
            Decimal::ZERO,
            Decimal::new(1, 3),
            Decimal::new(5001, 4),
            Decimal::MAX,
        ] {
            assert!(prepare(
                &m,
                &Ioc {
                    quantity,
                    ..intent()
                },
                clock
            )
            .is_err())
        }
        for limit in [Decimal::ZERO, Decimal::new(3100001, 3), Decimal::MAX] {
            assert!(prepare(&m, &Ioc { limit, ..intent() }, clock).is_err())
        }
        let exit = Ioc {
            quantity: Decimal::new(1, 3),
            reduce_only: true,
            side: OrderSide::Sell,
            ..intent()
        };
        let tx = prepare(&m, &exit, clock).unwrap();
        assert!(tx.order.reduce_only && tx.order.side == Side::Ask);
        m.network = Network::Mainnet;
        assert!(prepare(&m, &intent(), clock).is_err());
    }
}
