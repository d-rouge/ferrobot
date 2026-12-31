//! Exchange bots, their accounts and their keys, on a simulated testnet.
use crate::supervision::{count, database, relaunched, roles, FIRST, OTHER, OWNER, SECOND};
use crate::venue::Venue;
use crate::{config, settings, TOKEN};
use axum::body::Body;
use axum::http::Request;
use axum::Router;
use domain::Decimal;
use roboperp_controller::api::router;
use roboperp_controller::backtests::Backtests;
use roboperp_controller::exchange::Exchange;
use roboperp_controller::launch::{Catalog, Source};
use roboperp_controller::store::Store;
use roboperp_controller::supervisor::Supervisor;
use secrecy::SecretString;
use serde_json::{json, Value};
use sqlx::{Connection, Executor, PgConnection, Row};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Public test wallets of Hardhat, never funded by us.
const ACCOUNT: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";
const ACCOUNT_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const FIRST_AGENT: &str = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
const FIRST_KEY: &str = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";
const SECOND_AGENT: &str = "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC";
const SECOND_KEY: &str = "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a";
const MASTER: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

struct System {
    venue: Venue,
    bots: Arc<Supervisor>,
    app: Router,
    uri: String,
}

async fn venue() -> (Venue, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let venue = Venue::new();
    venue.approve(ACCOUNT, FIRST_AGENT);
    venue.approve(ACCOUNT, SECOND_AGENT);
    tokio::spawn(venue.clone().serve(listener));
    (venue, url)
}

/// A login that has only the rights of this role.
fn login(uri: &str, role: &str) -> String {
    format!("{uri}?options=-c%20role%3D{role}")
}

async fn system(program: &str, state_dir: &Path) -> System {
    let uri = database().await;
    roles(&uri).await;
    let (venue, url) = venue().await;
    let store = Store::new(&login(&uri, "roboperp_controller")).unwrap();
    let bots_uri = login(&uri, "roboperp_bot");
    let (bots, app) = controller(program, state_dir, &store, &bots_uri, &url).await;
    System {
        venue,
        bots,
        app,
        uri,
    }
}

async fn controller(
    program: &str,
    state_dir: &Path,
    store: &Store,
    uri: &str,
    url: &str,
) -> (Arc<Supervisor>, Router) {
    let secret = |text: &str| SecretString::new(text.into());
    let exchange =
        Exchange::new(&secret(MASTER), secret(uri), Some(url.into()), 2, state_dir).unwrap();
    exchange.check(store).await.unwrap();
    let mut config = config(program.into(), state_dir, 1);
    config.exchange = Some(exchange);
    let bots = Supervisor::new(config, store.clone());
    let backtests = Backtests::new(store.clone(), Catalog::new(Source::Fixed(Vec::new())));
    let app = router(bots.clone(), backtests, TOKEN);
    (bots, app)
}

impl System {
    /// Status, or code of the error, and body.
    async fn call(&self, method: &str, path: &str, body: Value) -> (String, Value) {
        let request = Request::builder()
            .method(method)
            .uri(format!("/v1/{path}"))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = tower::ServiceExt::oneshot(self.app.clone(), request)
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        for key in [ACCOUNT_KEY, FIRST_KEY, SECOND_KEY] {
            assert!(!text.contains(&key[2..]), "an answer reveals a key");
        }
        let body: Value = serde_json::from_str(&text).unwrap();
        let code = match status.is_success() {
            true => "ok".into(),
            false => body["code"].as_str().unwrap().to_owned(),
        };
        (code, body)
    }

    async fn account(&self, owner: &str) -> String {
        let body = json!({"name": "Prova", "venue": "hyperliquid", "network": "testnet",
            "address": ACCOUNT});
        let path = format!("owners/{owner}/accounts");
        let (code, body) = self.call("POST", &path, body).await;
        assert_eq!(code, "ok", "{body}");
        body["accountId"].as_str().unwrap().into()
    }

    async fn key(&self, owner: &str, account: &str, secret: &str) -> (String, Value) {
        let path = format!("owners/{owner}/accounts/{account}/keys");
        let body = json!({"label": "Chiave", "secret": secret});
        self.call("POST", &path, body).await
    }

    async fn start(&self, owner: &str, bot: &str, settings: &Value) -> (String, Value) {
        let path = format!("owners/{owner}/bots/{bot}/start");
        let body = json!({"revision": 1, "settings": settings});
        self.call("POST", &path, body).await
    }

    async fn bot(&self, bot: &str, path: &str) -> Value {
        let path = format!("owners/{OWNER}/bots/{bot}{path}");
        self.call("GET", &path, Value::Null).await.1
    }

    async fn command(&self, bot: &str, command: &str) {
        let path = format!("owners/{OWNER}/bots/{bot}/{command}");
        let (code, body) = self.call("POST", &path, Value::Null).await;
        assert_eq!(code, "ok", "{body}");
    }

    async fn until(&self, bot: &str, path: &str, seconds: u64, done: impl Fn(&Value) -> bool) {
        for _ in 0..seconds * 10 {
            if done(&self.bot(bot, path).await) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (view, last) = (self.bot(bot, "").await, self.bot(bot, path).await);
        panic!("{bot} did not get there: {last}\n{view}");
    }

    async fn until_state(&self, bot: &str, state: &str) {
        self.until(bot, "", 40, |view| view["state"] == state).await;
    }
}

fn testnet(market: &str, account: &str, key: &str) -> Value {
    let mut settings = settings();
    settings["mode"] = json!("testnet");
    settings["market"] = json!(market);
    settings["exchange"] = json!({"accountId": account, "keyId": key});
    settings
}

/// Every row of every table, as text.
async fn dump(uri: &str) -> String {
    let mut connection = PgConnection::connect(uri).await.unwrap();
    let tables = connection
        .fetch_all(
            "SELECT format('%I.%I', schemaname, tablename) AS name FROM pg_tables
             WHERE schemaname IN ('controller', 'bot')",
        )
        .await
        .unwrap();
    let mut out = String::new();
    for table in tables {
        let name: String = table.get("name");
        let sql = format!("SELECT coalesce(string_agg(t::text, ' '), '') FROM {name} t");
        let rows = connection.fetch_one(sqlx::AssertSqlSafe(sql)).await;
        out += &rows.unwrap().get::<String, _>(0);
    }
    assert!(out.contains(&FIRST_AGENT.to_ascii_lowercase()));
    out
}

fn files(dir: &Path, out: &mut Vec<u8>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, out);
        } else {
            out.extend(std::fs::read(path).unwrap());
        }
    }
}

/// Neither as text nor as bytes, in PostgreSQL's notation too.
async fn assert_no_key(system: &System, state_dir: &Path) {
    let mut everything = dump(&system.uri).await.into_bytes();
    files(state_dir, &mut everything);
    let everything = String::from_utf8_lossy(&everything).to_ascii_lowercase();
    for key in [FIRST_KEY, SECOND_KEY, MASTER] {
        let key = key.trim_start_matches("0x");
        let as_text: String = key.bytes().map(|byte| format!("{byte:02x}")).collect();
        assert!(!everything.contains(key) && !everything.contains(&as_text));
    }
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn keys_are_checked_kept_secret_and_never_shared() {
    let dir = tempfile::tempdir().unwrap();
    let system = system(env!("CARGO_BIN_EXE_stub-bot"), dir.path()).await;
    let accounts = format!("owners/{OWNER}/accounts");
    let mut new = json!({"name": "Prova", "venue": "hyperliquid", "network": "mainnet",
        "address": ACCOUNT});
    let refused = system.call("POST", &accounts, new.clone()).await.0;
    assert_eq!(refused, "mainnet_disabled");
    new["network"] = json!("testnet");
    new["address"] = json!("0x12");
    let refused = system.call("POST", &accounts, new.clone()).await.0;
    assert_eq!(refused, "invalid_address");

    let account = system.account(OWNER).await;
    new["address"] = json!(ACCOUNT.to_ascii_lowercase());
    assert_eq!(
        system.call("POST", &accounts, new).await.0,
        "account_exists"
    );

    // The account's own key could withdraw. A wallet must be approved by it.
    let unknown = "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6";
    for (secret, code) in [
        ("not-a-key", "invalid_key"),
        (ACCOUNT_KEY, "account_key_refused"),
        (unknown, "key_not_authorized"),
    ] {
        assert_eq!(system.key(OWNER, &account, secret).await.0, code);
    }
    let malformed = json!({"label": "Chiave", "secret": [FIRST_KEY]});
    let path = format!("{accounts}/{account}/keys");
    assert_eq!(
        system.call("POST", &path, malformed).await.0,
        "invalid_request"
    );
    system.venue.set_offline(true);
    let offline = system.key(OWNER, &account, FIRST_KEY).await.0;
    assert_eq!(offline, "venue_unavailable");
    system.venue.set_offline(false);
    let (code, first) = system.key(OWNER, &account, FIRST_KEY).await;
    assert_eq!(code, "ok");
    assert_eq!(
        first["agentAddress"],
        json!(FIRST_AGENT.to_ascii_lowercase())
    );
    let first = first["keyId"].as_str().unwrap();
    assert_eq!(system.key(OWNER, &account, FIRST_KEY).await.0, "key_exists");

    // Another user sees nothing and can use nothing.
    let others = system
        .call("GET", &format!("owners/{OTHER}/accounts"), Value::Null)
        .await
        .1;
    assert_eq!(others, json!({"enabled": true, "items": []}));
    let mine = system.account(OTHER).await;
    let stolen = [
        system.key(OTHER, &account, SECOND_KEY).await.0,
        system
            .start(OTHER, SECOND, &testnet("BTC", &account, first))
            .await
            .0,
        system
            .call(
                "DELETE",
                &format!("owners/{OTHER}/accounts/{account}"),
                Value::Null,
            )
            .await
            .0,
    ];
    assert_eq!(stolen, ["account_not_found"; 3]);
    let stolen = [
        system
            .start(OTHER, SECOND, &testnet("BTC", &mine, first))
            .await
            .0,
        system
            .call(
                "DELETE",
                &format!("owners/{OTHER}/accounts/{mine}/keys/{first}"),
                Value::Null,
            )
            .await
            .0,
    ];
    assert_eq!(stolen, ["key_not_found"; 2]);

    let mut mainnet = testnet("BTC", &account, first);
    mainnet["mode"] = json!("mainnet");
    let refused = system.start(OWNER, FIRST, &mainnet).await.0;
    assert_eq!(refused, "mainnet_disabled");
    let mut paper = testnet("BTC", &account, first);
    paper["mode"] = json!("paper");
    let refused = system.start(OWNER, FIRST, &paper).await.0;
    assert_eq!(refused, "invalid_settings");

    assert_eq!(
        system.key(OWNER, &account, SECOND_KEY).await.0,
        "ok",
        "one account has many keys"
    );
    assert_no_key(&system, dir.path()).await;

    // A controller with another master key could not open the saved keys.
    let secret = |text: &str| SecretString::new(text.into());
    let other = Exchange::new(
        &secret(&"ab".repeat(32)),
        secret("unused"),
        None,
        1,
        dir.path(),
    )
    .unwrap();
    let store = Store::new(&system.uri).unwrap();
    assert!(other.check(&store).await.unwrap_err().contains("another"));
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn an_exchange_bot_starts_paused_owns_its_market_and_is_never_abandoned() {
    let dir = tempfile::tempdir().unwrap();
    let system = system(env!("CARGO_BIN_EXE_stub-bot"), dir.path()).await;
    let account = system.account(OWNER).await;
    let mut keys = Vec::new();
    for secret in [FIRST_KEY, SECOND_KEY] {
        let (_, key) = system.key(OWNER, &account, secret).await;
        keys.push(key["keyId"].as_str().unwrap().to_owned());
    }
    let btc = testnet("BTC", &account, &keys[0]);
    let mut leverage = btc.clone();
    leverage["risk"]["leverage"] = json!(41);
    let (code, body) = system.start(OWNER, FIRST, &leverage).await;
    assert_eq!(
        (code.as_str(), &body["maxLeverage"]),
        ("leverage_above_venue_max", &json!(40))
    );

    assert_eq!(system.start(OWNER, FIRST, &btc).await.0, "ok");
    system.until_state(FIRST, "paused").await;
    system.command(FIRST, "resume").await;
    system.until_state(FIRST, "running").await;
    // The key arrives on standard input only.
    assert_eq!(count(dir.path(), FIRST, "secret of 66 characters"), 1);
    assert_no_key(&system, dir.path()).await;

    let other = |market, key: &str| testnet(market, &account, key);
    for (settings, code) in [
        (other("ETH", &keys[0]), "key_in_use"),
        (other("BTC", &keys[1]), "market_in_use"),
    ] {
        assert_eq!(system.start(OWNER, SECOND, &settings).await.0, code);
    }
    let key = format!("owners/{OWNER}/accounts/{account}/keys/{}", keys[0]);
    let in_use = system.call("DELETE", &key, Value::Null).await.0;
    assert_eq!(in_use, "key_in_use");
    assert_eq!(
        system.start(OWNER, SECOND, &other("ETH", &keys[1])).await.0,
        "ok"
    );
    system.until_state(SECOND, "paused").await;

    // Three failures end a paper bot. This one may hold a position.
    let crash = dir.path().join(FIRST).join("crash");
    std::fs::write(&crash, "").unwrap();
    std::fs::write(dir.path().join(FIRST).join("die"), "").unwrap();
    relaunched(dir.path(), FIRST, 6).await;
    assert_eq!(system.bot(FIRST, "").await["desired"], "running");
    std::fs::remove_file(crash).unwrap();
    system.until_state(FIRST, "running").await;

    system.command(FIRST, "stop").await;
    system.until_state(FIRST, "stopped").await;
    // A later start resumes at once, and the user may change the key.
    let mut paper = settings();
    paper["market"] = json!("BTC");
    let changed = system.start(OWNER, FIRST, &paper).await.0;
    assert_eq!(changed, "ledger_conflict");
    assert_eq!(system.start(OWNER, FIRST, &btc).await.0, "ok");
    system.until_state(FIRST, "running").await;

    // Each bot is audited once, and a failure is not repeated forever.
    let day = "2027-01-01".parse().unwrap();
    let mut connection = PgConnection::connect(&system.uri).await.unwrap();
    connection
        .execute("UPDATE controller.bots SET created_at = '2026-12-30'")
        .await
        .unwrap();
    std::fs::write(dir.path().join(SECOND).join("bad-audit"), "").unwrap();
    for _ in 0..5 {
        system.bots.audit_day(day).await.unwrap();
    }
    assert_eq!(count(dir.path(), FIRST, "audit "), 1);
    assert_eq!(count(dir.path(), SECOND, "audit "), 3);
    let audit = system.bot(FIRST, "/audit").await;
    assert_eq!(audit["last"]["verdict"], "conforme");
    assert_eq!(system.bot(SECOND, "/audit").await["last"], Value::Null);

    for bot in [FIRST, SECOND] {
        system.command(bot, "stop").await;
        system.until_state(bot, "stopped").await;
    }
    assert_eq!(system.call("DELETE", &key, Value::Null).await.0, "ok");
    system.bots.shutdown().await;
}

/// The goal of plan step 5, with the real bot program.
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database via ROBOPER_TEST_DATABASE_URL"]
async fn two_bots_of_one_account_trade_different_markets() {
    let program = Path::new(env!("CARGO_BIN_EXE_stub-bot")).with_file_name("roboperp-bot");
    assert!(program.is_file(), "run `cargo build -p roboperp-bot` first");
    let dir = tempfile::tempdir().unwrap();
    let system = system(program.to_str().unwrap(), dir.path()).await;
    let account = system.account(OWNER).await;
    // People do not make accounts, keys and starts in the minute of a signal.
    // The count of the requests starts again, as if the last were long ago.
    let budget = dir.path().join("hyperliquid-request-budget");
    let a_minute_later = || std::fs::write(&budget, [0; 16]).unwrap();
    let bots = [
        (FIRST, "BTC", FIRST_KEY, "long"),
        (SECOND, "ETH", SECOND_KEY, "short"),
    ];
    for (bot, market, secret, _) in bots {
        a_minute_later();
        let (_, key) = system.key(OWNER, &account, secret).await;
        let settings = testnet(market, &account, key["keyId"].as_str().unwrap());
        assert_eq!(system.start(OWNER, bot, &settings).await.0, "ok");
        system.until_state(bot, "paused").await;
        assert_eq!(system.venue.position(ACCOUNT, market), Decimal::ZERO);
    }
    a_minute_later();
    system.venue.forget_requests();
    for (bot, _, _, _) in bots {
        system.command(bot, "resume").await;
    }
    for (bot, market, _, direction) in bots {
        // At most a minute for the signal, plus the time to act on it. A stop
        // and a target follow the entry.
        system
            .until(bot, "/results", 100, |results| {
                results["position"]["direction"] == direction
                    && system.venue.protection(ACCOUNT, market) == 2
            })
            .await;
        assert_ne!(system.venue.position(ACCOUNT, market), Decimal::ZERO);
    }
    assert_eq!(system.venue.sockets(), 2);
    // The limit of the venue is for the address, which the bots share.
    assert!(system.venue.busiest_minute() <= 1_200);

    // The target of the first bot is reached. The second one is not touched.
    let position = system.bot(FIRST, "/results").await["position"].clone();
    let target: Decimal = position["targetPrice"].as_str().unwrap().parse().unwrap();
    // The venue rounds the price of the order.
    system.venue.set_price("BTC", target + Decimal::TEN);
    system
        .until(FIRST, "/results", 40, |results| {
            results["closedTrades"] == 1 && results["position"].is_null()
        })
        .await;
    let trades = system.bot(FIRST, "/trades").await;
    assert_eq!(trades["items"][0]["exitReason"], "TARGET");
    assert_eq!(system.bot(SECOND, "/results").await["closedTrades"], 0);
    assert_no_key(&system, dir.path()).await;
    for (bot, _, _, _) in bots {
        system.command(bot, "stop").await;
    }
    for (bot, _, _, _) in bots {
        system.until_state(bot, "stopped").await;
    }
    // The position of a stopped bot stays on the venue with its protection.
    assert_eq!(system.venue.protection(ACCOUNT, "ETH"), 2);
    let settings = system.bot(FIRST, "").await["settings"].clone();
    let key = settings["exchange"]["keyId"].as_str().unwrap();
    let third = "3".repeat(32);
    let intruder = system
        .start(OWNER, &third, &testnet("ETH", &account, key))
        .await;
    assert_eq!(intruder.0, "market_in_use");
    system.bots.shutdown().await;
}
