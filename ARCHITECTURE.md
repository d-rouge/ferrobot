# Architecture and Implementation Guide: `roboperp-engine`

This document defines the structure of the repository dedicated to trading-bot execution in Rust (`Execution Plane`), separate from the control/dashboard repository (`Control Plane`).

The goal of the architecture is twofold:

1. Keep strategy logic, risk management, execution safety, and telemetry to MongoDB/Controller **completely broker-independent**, so a new exchange (DEX or CEX) is added by implementing one isolated adapter and validating it through a standardized contract-test suite.
2. **Reach functional parity with the existing NestJS `sampleBot`** before any cutover. The current system's value is concentrated in its execution-safety invariants, funding accounting, paper-fill model, journal/event-sourcing, and the controller contract — not in the broker trait itself. This document therefore treats those as first-class requirements, not implementation details, and specifies them explicitly so the Rust port does not silently regress them.

> **Language note:** this repository is maintained in English. This document replaces the earlier Italian draft and is the source of truth.

---

## 0. Relationship to the current system

The table below maps the existing `sampleBot` modules to the crates proposed here. A port is "complete" only when every row on the left is accounted for on the right, with the corresponding behavior covered by tests.

| Existing `sampleBot` module | Rust crate | Responsibilities carried over |
|---|---|---|
| `execution/` (`ExecutionVenue`, adapters) | `exchange-port` + `adapters/*` | Broker boundary, IOC, fill lookup, native protection, funding, account snapshot |
| `safety/` (intent, ownership, reconciliation, scope-guard, quantity, runtime-state, evaluation-cursor) | `safety` | Durable intent, fencing epoch, `SUBMISSION_UNKNOWN`, exchange-first reconciliation, mode isolation |
| `risk/` + `safety/account-risk` | `risk-engine` | Pre-trade checks + account-wide portfolio guard |
| `journal/` | `journal` | Event-sourced execution ledger (`OPEN`/`CLOSE`/`REDUCE`), replay |
| `capital/` | `capital` | Append-only capital allocations, replay rules |
| `paper-execution/` | `paper-venue` | Paper fill model, hourly funding, exit cursor, `exitPriceSource` |
| `market-data/` | `market-data` | Shared candle cache, leases, retention, observation timestamps |
| `strategy/` | `strategies` | Pure strategy logic + catalog/descriptor |
| `observability/` + controller-facing endpoints | `telemetry` | Mongo `bots`/`bot_events`, HTTP `/health` `/start` `/stop` `/settings` `/live` `/status.*` |
| `research/` | `research` (separate) | Immutable dataset, deterministic backtest, pre-registration gate |

---

## 1. Repository Structure (Cargo Workspace)

The repository is a **Cargo Workspace** monorepo producing one parameterized binary (`roboperp-bot`) and one Docker image, selecting the broker at runtime via environment variables.

```text
roboperp-engine/
├── Cargo.toml                    # Workspace definition and shared dependencies
├── Dockerfile                    # Single multi-stage build for roboperp-bot
├── .env.example                  # Environment configuration template
├── crates/
│   ├── domain/                   # Normalized domain types (Order, Position, Balance, Candle,
│   │                             #   Symbol, Fill, FundingCharge, AccountSnapshot, TradeEvent)
│   ├── exchange-port/            # Async traits (ExecutionClient, MarketDataStream)
│   │                             #   + Contract Test Suite + shared error taxonomy
│   ├── safety/                   # Execution safety state machine (intent, ownership, reconciliation,
│   │                             #   scope guard, quantity, runtime state)
│   ├── risk-engine/              # Pre-trade checks + account-wide portfolio guard
│   ├── journal/                  # Event-sourced execution ledger + replay
│   ├── capital/                  # Append-only capital allocation history
│   ├── market-data/              # Shared candle-history cache + renewable leases
│   ├── paper-venue/              # Paper execution (fills from real data, hourly funding, exit cursor)
│   ├── strategies/               # Pure strategy logic + JSON Schema validation + catalog
│   ├── telemetry/                # MongoDB client (bots, bot_events, heartbeat) + internal HTTP API
│   └── adapters/                 # Broker-specific implementations
│       ├── hyperliquid/          # Hyperliquid (REST + WebSocket + EIP-712 signing)
│       └── mock-exchange/        # In-memory adapter for contract tests and E2E
└── bin/
    └── roboperp-bot/             # Entrypoint: reads .env, instantiates adapter + engine
```

### Role of each crate

* **`crates/domain`** — Universal data structures. Uses `rust_decimal::Decimal` for prices and quantities to avoid floating-point rounding errors. Normalizes broker differences (ticker format `BTC-PERP`, `tick_size`/`step_size` rounding). Also owns the sign/rounding rules that keep eight-decimal markets correct and the half-quantum comparison used for quantity equality.
* **`crates/exchange-port`** — The heart of the abstraction. Defines the interface every broker must implement, the shared `ExchangeError` taxonomy (retryable vs fatal), and the reusable **Contract Test Suite**.
* **`crates/safety`** — The execution safety state machine. Owns the durable-intent-then-IOC flow, the ownership lease and its fencing epoch, `SUBMISSION_UNKNOWN` handling, exchange-first reconciliation, scope guarding, and quantity normalization. This is the crate that encodes the system's hard-won invariants (Section 4).
* **`crates/risk-engine`** — Middleware between strategy and `ExecutionClient`. Enforces pre-trade limits (max drawdown, leverage, global exposure) **and** the account-wide portfolio guard (Section 5).
* **`crates/journal`** — Event-sourced execution ledger. Persists `OPEN`/`CLOSE`/`REDUCE` events, keyed by `mode`, with the trade-review snapshot fields; supports deterministic replay.
* **`crates/capital`** — The append-only capital history (`capital_allocations`): seed, deposit/withdrawal epochs, and replay rules that never reinterpret old trades with current settings.
* **`crates/market-data`** — The shared rolling candle cache (`market_candles`) with renewable retention leases, source observation timestamps, and paging contract.
* **`crates/paper-venue`** — Paper execution that simulates fills from real market data, accrues real hourly funding, and drives the incremental exit cursor. Distinct from `mock-exchange` (Section 7).
* **`crates/strategies`** — Consumes normalized market events (`Candle`, quote) and emits `Signal`. No network or exchange-specific dependencies. Publishes the strategy catalog/descriptor used by the controller.
* **`crates/telemetry`** — Maintains the data contract with the `controller` repository: writes to the `bots` and `bot_events` MongoDB collections, exposes the HTTP endpoints (`/health`, `/live`, `/start`, `/stop`, `/settings`, `/status.*`), and applies whole-settings guards.
* **`crates/adapters/*`** — Each broker lives in an autonomous crate depending **only** on `domain` and `exchange-port`.

---

## 2. Domain Model (`crates/domain`)

The domain types must cover the full execution surface, not just order/position/balance. Minimum set:

| Type | Key fields / notes |
|---|---|
| `Symbol` | Canonical instrument + network + product; normalized ticker |
| `Candle` | OHLCV, timeframe, price source, **source observation timestamp** (preserved on cache reads) |
| `InstrumentInfo` | `tick_size`, `step_size`/`size_decimals`, `min_order_size`, max leverage, `min_order_value_usd` |
| `AccountState` | Equity, available margin, used margin, withdrawable, unrealized P&L, open positions |
| `Position` | Symbol, direction, quantity, average entry, mark price, liquidation price |
| `NewOrder` / `OrderAck` | Order parameters, assigned exchange id, `client_order_id` |
| `Fill` | Order id, price, quantity, fee, `realized_pnl`, `client_order_id` |
| `ClientOrderFill` | Fill totals resolved by `client_order_id`, plus venue order ids |
| `ProtectiveFill` | Venue trade id (`tid`), `cloid`, `oid`, price, size, fee, `closed_pnl`, time, `price_source` (`venue_fill`/`trade_ohlc`) |
| `OpenOrderSnapshot` | `client_order_id`, order id, coin, side, size, `reduce_only`, `is_trigger`, trigger price, `is_position_tpsl` |
| `FundingCharge` | Exchange charge time (hourly boundary), **signed** amount |
| `AccountSnapshot` | Account value, margin used, notional, unrealized P&L, open positions, `as_of`, **`source`** (`venue`/`journal`) |
| `MarketQuote` | Bid/ask price and **executable depth inside the slippage band** (`bid_size`/`ask_size` summed across levels, not the touch) |
| `TradeEvent` | `OPEN`/`CLOSE`/`REDUCE`, `mode`, signal snapshot, entry/exit candles, `exit_price_source` |

### Precision and rounding rules (mandatory)

1. All prices and quantities are `Decimal`. No `f64` in any domain, risk, or journal path.
2. Prices round to `tick_size`; quantities round down to `step_size` (never up, to avoid oversizing).
3. Quantity comparisons use **half a quantum** tolerance to support eight-decimal markets.
4. Sizing uses only the side of the book the entry consumes and rejects notional below `min_order_value_usd` **before** sending, rather than letting the exchange reject it.
5. The order-book quote exposes `bid_size`/`ask_size` as depth inside the `SLIPPAGE_BPS` protection band, summed across levels — never the top-of-book touch.

---

## 3. Broker Contract (`crates/exchange-port`)

Every adapter implements two traits. The trait below is a superset of the current `ExecutionVenue` interface; the original generic `place_order`/`get_account_state` surface is preserved but expanded so the safety layer can rely on the same guarantees it has today.

```rust
#[async_trait]
pub trait ExecutionClient: Send + Sync {
    /// Unique broker identifier (e.g. "hyperliquid", "bybit").
    fn broker_name(&self) -> &'static str;

    /// Apply leverage where supported; return the instrument size precision.
    async fn prepare_market(&self, symbol: &Symbol, leverage: Decimal) -> Result<u8, ExchangeError>;

    /// Available (usable) balance in the quote currency.
    async fn available_usd(&self) -> Result<Decimal, ExchangeError>;

    /// Current position size for the market (0 when flat).
    async fn position_size(&self, symbol: &Symbol) -> Result<Decimal, ExchangeError>;

    /// Account-level state (equity, margin, withdrawable, unrealized P&L).
    async fn get_account_state(&self) -> Result<AccountState, ExchangeError>;

    /// All currently open positions.
    async fn get_positions(&self) -> Result<Vec<Position>, ExchangeError>;

    /// Instrument metadata (tick size, step size, max leverage, min order value).
    async fn get_instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo, ExchangeError>;

    /// Submit a protected IOC order with a client-generated id; returns the fill.
    async fn execute_ioc(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quote: &MarketQuote,
        quantity: Decimal,
        reduce_only: bool,
        client_order_id: ClientOrderId,
    ) -> Result<Fill, ExchangeError>;

    /// Resolve fills for a known venue order id + client order id.
    async fn order_fills(
        &self,
        order_id: u64,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<FillTotals, ExchangeError>;

    /// Venue-neutral fill lookup by client order id. Returns `None` only when
    /// the venue evidence is strong enough to conclude no fill exists;
    /// ambiguous or truncated evidence must return an error instead.
    async fn find_order_fills(
        &self,
        client_order_id: ClientOrderId,
        start_time: Timestamp,
    ) -> Result<Option<ClientOrderFill>, ExchangeError>;

    /// Resting orders for the account, filtered to the traded market.
    async fn open_orders(&self, symbol: &Symbol) -> Result<Vec<OpenOrderSnapshot>, ExchangeError>;

    /// Place native stop/target protective orders tied to a trade.
    async fn place_protection(
        &self,
        symbol: &Symbol,
        direction: Direction,
        quantity: Decimal,
        stop: Decimal,
        target: Decimal,
        size_decimals: u8,
        trade_id: &str,
        client_order_ids: Option<[ClientOrderId; 2]>,
    ) -> Result<Protection, ExchangeError>;

    /// Protective fills for the given client order ids.
    async fn protective_fills(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        client_order_ids: &[ClientOrderId],
    ) -> Result<Vec<ProtectiveFill>, ExchangeError>;

    /// Real funding debits for the interval, each with its exchange hour.
    async fn funding_charges(
        &self,
        symbol: &Symbol,
        start_time: Timestamp,
        end_time: Timestamp,
    ) -> Result<Vec<FundingCharge>, ExchangeError>;

    /// Cancel a specific order by client order id.
    async fn cancel_order(&self, symbol: &Symbol, order_id: &OrderId) -> Result<(), ExchangeError>;

    /// Cancel all orders with the given client order ids (emergency stop).
    async fn cancel_by_client_order_ids(
        &self,
        symbol: &Symbol,
        client_order_ids: &[ClientOrderId],
    ) -> Result<(), ExchangeError>;

    /// Cancel every open order (used for emergency stop).
    async fn cancel_all_orders(&self, symbol: Option<&Symbol>) -> Result<(), ExchangeError>;

    /// Account-wide value, margin, notional, unrealized P&L and open positions
    /// for the portfolio guard. `source` distinguishes venue-reported values
    /// from journal-derived values (paper).
    async fn account_snapshot(&self) -> Result<AccountSnapshot, ExchangeError>;
}

#[async_trait]
pub trait MarketDataStream: Send + Sync {
    async fn subscribe_candles(
        &self,
        symbol: &Symbol,
        timeframe: Timeframe,
    ) -> Result<mpsc::Receiver<Candle>, ExchangeError>;
}
```

### Error taxonomy (`ExchangeError`)

Every adapter maps broker errors into a shared enum that distinguishes:

* **Retryable** — rate limit (`429`, exhausted), transport error without a response, venue `5xx`, transient network failure.
* **Fatal** — insufficient margin, invalid order/parameter, malformed strategy input, other `4xx`.

This taxonomy is what lets the evaluation/execution layer classify a failure by **shape, not message text**. In the current system the market-data adapter rewrites every failure as `Hyperliquid request failed (<label>)`; the port must persist the **cause chain and the classification** in `bot_events`, otherwise an order-book outage and a bad request look identical. Fatal errors consume the candle; retryable errors are retried inside the validity window only.

---

## 4. Execution Safety (`crates/safety`)

This is the critical section. These invariants exist today in `sampleBot/src/safety/` and must be preserved **verbatim** in the port. Each is numbered so it can be turned into a test.

**S1 — Durable intent before IOC.** A durable intent is written before any IOC order is submitted. An intent's `_id` is deterministic (derived from bot/network/market/mode/signal), so a retry after a crash reads the durable record instead of submitting a second order.

**S2 — Lost acknowledgement blocks entries, never retries.** A lost acknowledgement becomes `SUBMISSION_UNKNOWN` and blocks new entries. It is **never** blindly retried; the state is resolved through reconciliation, not re-submission.

**S3 — Fencing epoch on every exchange-critical action.** Every exchange-critical action requires the ownership lease's fencing epoch. The lease is necessary but **not sufficient**: the venue does not enforce MongoDB fencing, so deployments must run one executor per allocation.

**S4 — Majority-acknowledged writes.** `execution_intents` and `execution_leases` use majority-acknowledged writes. A durable record must survive a failover before the corresponding order is trusted.

**S5 — Exchange-first reconciliation.** Reconciliation is exchange-first: it derives state from `position_size` plus open protective orders, runs on its own cadence regardless of Play or candle data, and **never** derives exchange state from the journal alone.

**S6 — Unverified position is never flat.** An unverified position is never treated as flat. `/health` reports readiness plus verified exposure; `/live` reports liveness. When the journal position outlives the candle window the system reports an accounting-pending or unverified state instead of flat.

**S7 — Mode isolation.** Paper and exchange ledgers never mix: journal events carry `mode`, and unique indexes include it. Paper execution keeps the same safety flow, so mode isolation does not weaken any guard.

**S8 — Intent semantics.** A retry reads the durable intent; a false conflict must never be worked around by removing the concurrency guard or overwriting current settings.

### Reconciliation cadence and boundaries

* Reconciliation runs on its own schedule, independent of strategy evaluation and candle data.
* It verifies protective coverage: the open venue position must be matched by open protective orders; a missing or stale protection is a safety event.
* A venue read failure during reconciliation does **not** derive state from the journal; it reports the unverified condition and alerts.

### Scope guard

Controller scope changes require: flat journals in every market/mode, no unresolved intent, a fresh flat safety snapshot, and exchange-verified zero position and open orders. The bot applies the same cross-scope guard to entries. Quantity comparisons use half a quantum.

---

## 5. Risk Engine (`crates/risk-engine`)

Two layers, mirroring the current system.

### 5.1 Pre-trade checks

Before any order reaches the venue, enforce: max drawdown, leverage cap, global exposure, spread limit, and ATR/price limits. Any violation pauses entries **before sizing**. Optional notional, margin, drawdown, spread, and ATR/price limits pause entries before sizing.

### 5.2 Account-wide portfolio guard (exchange-only)

This guard is **exchange-only** and must be reproduced exactly:

1. Read `clearinghouse_state` (account value, margin, notional, positions, unrealized P&L).
2. Take a short MongoDB mutex.
3. Sum unexpired in-flight reservations (TTL).
4. Enforce `MAX_ACCOUNT_NOTIONAL_USD`, `MAX_MARGIN_UTILIZATION`, `MAX_ACCOUNT_OPEN_POSITIONS`, `MAX_ACCOUNT_DAILY_LOSS`.
5. Insert a TTL reservation on success.
6. A venue read failure **blocks entries**.

`/status.portfolio` reports the last decision. A passing check is a gate, not a loss cap; a paper snapshot is never treated as exchange evidence. Query `user_abstraction` before interpreting balances: the unified account shares collateral between spot and perpetuals, and a zero perpetual `withdrawable` can coexist with usable unified USDC. Respect both holds and maintenance availability without double subtraction or counting shared funds twice.

---

## 6. Journal and Capital (`crates/journal`, `crates/capital`)

### 6.1 Execution ledger (event-sourced)

* Events: `OPEN`, `CLOSE`, `REDUCE` (residual). Each carries `mode` (`paper`/`exchange`), and unique indexes include `mode`.
* `OPEN` events store the last 15-minute and 5-minute candles that produced the signal.
* `CLOSE` events store the triggering candle and the `exit_price_source` (`trade_ohlc`/`venue_fill`/`unknown`).
* `REDUCE` records a residual position after a partial exit.
* Trade review depends on these snapshots, **not** on the rolling candle cache.
* The journal supports deterministic replay, which must never reinterpret old trades with current settings.

### 6.2 Operational logs (`bot_events`)

* Stores operational logs for analysis; defaults to no expiry (`BOT_LOG_RETENTION_DAYS=0`).
* Positive retention values install a TTL index re-installed at startup.
* Every new error path writes here, and error classification (Section 3) must be persisted with the cause chain.

### 6.3 Capital allocations (append-only)

* `capital_allocations` is the append-only capital history.
* `PAPER_CAPITAL_USD` seeds only version 1; later changes are explicit deposit/withdrawal epochs anchored to the last audited balance.
* Replay never reinterprets old trades with current settings.

---

## 7. Paper Venue (`crates/paper-venue`)

The paper venue is **not** the same as `mock-exchange`. `mock-exchange` is an in-memory adapter for contract tests; the paper venue is a faithful fill simulator consuming real market data, and it must reproduce the current paper model exactly.

### 7.1 Fill model

* Simulates fills from real market data; no signing, no orders.
* Size-weighted across book levels inside the slippage band, with partial fills on thin depth.
* Gap-aware stop/target fills at the candle open.
* Accrues **real hourly funding** on the notional at the settlement price.
* `PAPER_EXIT_SLIPPAGE_BPS` models trigger-to-execution gap.
* `PAPER_PARTIAL_EXIT_RATIO < 1` models a first partial fill followed by a residual `REDUCE`.
* Exits are trade-OHLC and stop-first; `exit_price_source` records `trade_ohlc`/`venue_fill`/`unknown`, so paper and testnet reports are never silently compared as equivalent.

### 7.2 Exit cursor (incremental per trade)

* `paper_exit_cursors` stores the newest candle scanned without a trigger.
* Advance the cursor only after a trigger-free scan, never past the two newest candles, and never over a candle that produced a fill until the journal records the close.
* A trigger behind the cursor would be lost; a cursor stopped early only costs a re-read.
* Scans and funding settlement prices are paged in chunks of at most 500 bars (the cache's per-request and retention contract).

### 7.3 Position source and failure modes

* The paper broker derives its position from the execution journal and checks the simulated position **before** the `OPEN` event exists; it keeps a pending entry for that window.
* Unreadable exit history raises `ExitHistoryUnavailableError`, sets `exit_history_unavailable`, blocks entries, and alerts until a successful scan.
* If the journal position outlives the candle window, the venue refuses to guess and reports an accounting-pending or unverified state instead of flat.

### 7.4 Paper parity gate

Because paper fills must stay close to the real matching model, the port must reproduce the paper model and pass a **parity gate**: a deterministic replay of a common historical window must match the existing `sampleBot` paper output within the documented tolerances before the Rust engine is considered valid for dry-run.

---

## 8. Market Data (`crates/market-data`)

* Closed candles use a shared regular MongoDB `market_candles` cache, isolated by canonical instrument/network/product, timeframe, and price source.
* Missing ranges and the latest two candles are fetched from the venue; monitor resyncs refresh the full window.
* Preserve source observation timestamps on cache reads.
* Renewable `market_data_consumers` leases select the largest history-based retention; expiration is a BSON `Date`, and reads must exclude logically expired data independently of asynchronous TTL cleanup.
* Cache failures block history-dependent evaluations, **not** existing position reconciliation.
* The rolling cache is not an audit/backtesting archive.

---

## 9. Telemetry and Controller Contract (`crates/telemetry`)

The port must remain compatible with the existing `controller`, not just "replicate the schema".

### 9.1 `bots` collection

* On startup the bot registers: name, code-defined description, settings snapshot, strategy catalog, and heartbeat.
* The bot owns its description in its own source (code-defined); restart after a description change to refresh the MongoDB snapshot.
* The published strategy catalog is code-owned; the selected `settings.strategy_id` is persisted. A strategy change requires a stopped strategy, no open exchange position, and a bot restart before Play.
* Strategy parameter inputs are generated from the installed catalog descriptor and validated through a browser-safe parameter module. Keep canonical desired parameters and their descriptor hash separate from the bot's active startup configuration; legacy fields are only an adapter mirror.

### 9.2 HTTP API

Expose the same endpoints and JSON shapes as the current bot: `/health` (readiness + verified exposure), `/live` (liveness), `/start`, `/stop`, `/settings`, `/status.portfolio`, `/status.marketMonitor`.

### 9.3 Settings guards

* Settings are edited per-row with Save/Cancel; exchange-provided balances, prices, fees, funding, and positions are read-only.
* Whole-settings guards use the typed raw collection with the **original snapshot** because MongoDB embedded-document equality is BSON key-order-sensitive. Validate the guard against real MongoDB, not only unit mocks.
* A false conflict must never be worked around by removing the concurrency guard or overwriting current user settings.

### 9.4 Account presentation

* Query `user_abstraction` before presenting balances; a zero perpetual `withdrawable` can coexist with usable unified USDC and must not be presented as the unified available balance.
* In paper mode the venue account stays flat, so the dashboard position comes from the journal (`GET /bots/:name/trades` returns the newest `execution_events` document when it is an `OPEN` or residual `REDUCE`). The venue `clearinghouse_state` snapshot is only the exchange position and must not be presented as the bot's open trade.

---

## 10. Strategy Evaluation and Error Classification (`crates/strategies`)

* Strategy evaluation is keyed by the **closed 5-minute candle ID**, not elapsed time.
* The persisted cursor advances only after success; missing or stale candles are retried with bounded backoff inside `SIGNAL_VALIDITY_MS`, then abandoned — never executed late.
* Exits do not require a fresh order book: protective fills and the venue position are authoritative; a fill-derived quote is recorded with `quote_source: "fill_derived"` when the book is unavailable.
* Candle-evaluation failures are classified by error shape (Section 3): transport error without a response, venue `5xx`, and exhausted `429` are retryable inside the validity window; another `4xx` or a malformed strategy input is permanent and consumes the candle.

---

## 11. Testing Strategy

Four independent layers, in increasing fidelity.

### 11.1 Contract tests (per broker)

The shared suite in `crates/exchange-port/src/contract_tests.rs` validates adapter mechanics against testnet (or a mock server in CI):

1. **Auth and account state** — credentials valid, `get_account_state()` coherent (`equity >= 0`), network actually Testnet/Mainnet (guards against accidental real-account sends).
2. **Instrument normalization and precision** — valid `tick_size`/`step_size`, correct price/quantity rounding without venue precision errors.
3. **Limit order lifecycle** — place a far-from-market limit, verify active, cancel, verify gone.
4. **Idempotency and `client_order_id`** — the adapter associates the bot's `client_order_id` with the venue order, allowing tracking across disconnects.
5. **Market order and position sync** — place a minimum-size market order, verify `get_positions()` reflects it, close with `reduce_only = true`, verify flat.
6. **Emergency stop** — `cancel_all_orders()` removes all open orders with one call.
7. **Market data stream continuity** — subscribe, verify `domain::Candle` delivery, exercise reconnection.

Example adapter test entry point (`crates/adapters/hyperliquid/tests/contract.rs`):

```rust
#[tokio::test]
#[ignore = "Requires testnet credentials in .env"]
async fn verify_hyperliquid_contract() {
    let client = HyperliquidAdapter::from_env().expect("missing testnet config");
    exchange_port::contract_tests::run_all_execution_tests(&client, Symbol::from("BTC-PERP")).await;
}
```

### 11.2 Safety invariant tests

Tests for every invariant S1–S8: intent-before-IOC ordering, `SUBMISSION_UNKNOWN` blocks entries, fencing-epoch enforcement, majority-acknowledged intent writes, exchange-first reconciliation (never journal-derived), unverified-position-never-flat, mode isolation of ledgers, and scope-guard conditions. These tests run against `mock-exchange` and the real MongoDB driver (not only mocks) because the current system found that whole-settings guards and BSON key-order sensitivity only surface against real MongoDB.

### 11.3 Paper-model parity tests

Deterministic replay of a common historical window must reproduce the existing paper model's fills, funding, partial exits, and exit-cursor behavior within documented tolerances.

### 11.4 Shadow / dry-run gate

Before any mainnet cutover, run the Rust engine in **shadow mode**: same market, same inputs, same settings as the running `sampleBot`, with the journal and funding reconciled side-by-side. Cutover is allowed only when the shadow run is flat and matching across a full qualification window, signed off by an operator. A successful testnet action does not imply mainnet authorization.

### 11.5 Research gate (separate)

`research/` is separate from the operational candle cache: immutable dataset, deterministic event-by-event backtest, pre-registration gate, and paper-versus-testnet comparison. Passing the gate is an engineering result, never a profitability claim; a real qualification needs independently sourced holdout data and operator sign-off.

---

## 12. Port Strategy (de-risked, incremental)

Do not rewrite the execution plane in one shot. The safety layer is the hard part and already works; port in this order, keeping the NestJS bot authoritative until the last step:

1. **Domain + exchange-port + mock-exchange** — encode the full trait (Section 3) and the error taxonomy; pass contract tests in-memory.
2. **Safety + risk-engine + journal + capital** — port invariants S1–S8 and the portfolio guard; pass invariant tests against mock + real MongoDB.
3. **Paper-venue + market-data** — reproduce the paper model and exit cursor; pass the paper-model parity gate against the existing `sampleBot` output.
4. **Telemetry + controller contract** — reproduce `bots`/`bot_events` and the HTTP API; pass the smoke tests against a local controller.
5. **Hyperliquid adapter** — pass all contract tests on testnet.
6. **Shadow run + cutover** — run side-by-side, then cut over with operator sign-off.

Each phase has a defined exit criterion (a passing test suite), so progress is measurable and the existing system remains the fallback until phase 6.

---

## 13. Implementation Roadmap

### Phase 1 — Foundations and contracts (Week 1)
1. Initialize the Cargo workspace and CI (GitHub Actions for `cargo check`, `cargo clippy`, `cargo test`).
2. Implement `crates/domain` with the full type set and safe `Decimal` rounding (Section 2).
3. Define the traits and `ExchangeError` in `crates/exchange-port` and write `contract_tests` (Section 3, 11.1).
4. Implement `crates/adapters/mock-exchange` and pass all contract tests in-memory.

### Phase 2 — Safety and risk (Week 2–3)
1. Implement `crates/safety` (invariants S1–S8) and `crates/risk-engine` (pre-trade + portfolio guard).
2. Implement `crates/journal` and `crates/capital` with deterministic replay.
3. Write and pass the safety invariant tests against mock + real MongoDB.

### Phase 3 — Paper and market data (Week 3–4)
1. Implement `crates/paper-venue` and `crates/market-data`.
2. Pass the paper-model parity gate against the existing `sampleBot`.

### Phase 4 — Telemetry and controller compatibility (Week 4)
1. Implement `crates/telemetry` (bots/bot_events + HTTP API) matching the current controller contract.
2. Smoke-test against a local controller.

### Phase 5 — Hyperliquid adapter and strategy (Week 5)
1. Implement `crates/adapters/hyperliquid` (local key handling with `secrecy`, EIP-712 signing, REST + WebSocket).
2. Pass all contract tests on Hyperliquid testnet.
3. Port the EMA/ATR pullback strategy into `crates/strategies` and wire `crates/risk-engine`.

### Phase 6 — Containerization and shadow cutover (Week 6)
1. Multi-stage `Dockerfile` building `roboperp-bot` in release mode.
2. `compose.yaml` with per-instance env (`BOT_ID`, `BROKER=hyperliquid`, `HYPERLIQUID_NETWORK=testnet`, local private keys).
3. Shadow run against the running NestJS bot, then operator-signed cutover.

---

## 14. Checklist for Adding a New Broker

Add a new exchange (e.g. `bybit` or `binance`) without touching the rest of the system:

1. **Create the crate** — add `crates/adapters/<broker>` to the workspace `Cargo.toml`.
2. **Implement the traits** — implement `ExecutionClient` and `MarketDataStream`, mapping broker errors into `ExchangeError` with the retryable/fatal distinction.
3. **Register the factory** — add the `"<broker>"` branch in `bin/roboperp-bot/src/main.rs`.
4. **Validate the contract** — run `exchange_port::contract_tests` on the broker's testnet and pass all tests.
5. **Verify funding and account semantics** — implement `funding_charges`, `account_snapshot`, and `user_abstraction` handling (unified account) per Sections 3 and 5.
6. **Deploy** — add a `compose.yaml` service pointing at the same image with `BROKER=<broker>`.

---

## 15. Reproducible Gap Measurement

The port is not judged by feeling. The gap is measured as the difference between two deterministic event traces produced from one immutable fixture, and each crate's completion is a number in `gap-report.json`, not a claim. This section defines the harness that makes the shadow gate (§11.4) and the port strategy (§12) mechanically verifiable.

### 15.1 Principle

Differential (golden-master) testing. A reference oracle — the existing NestJS `sampleBot` run in paper mode over a deterministic replay — and the engine under test — `roboperp-bot` in `replay` mode — consume the same immutable input corpus and each emit a trace in a shared, versioned schema. A comparator aligns the two traces and reports, per category, how many events are matched, mismatched, missing, or extra.

### 15.2 Input fixture (immutable corpus)

A versioned, checksummed dataset describing one qualification window, stored under `fixtures/<version>/`:

* closed 5m and 15m candles with source observation timestamps;
* order-book levels (bid/ask with sizes, enough depth for the slippage band);
* hourly funding history;
* account/clearinghouse state snapshots (for the portfolio guard);
* the settings snapshot + strategy descriptor (including canonical desired parameters and descriptor hash);
* the capital allocation seed epoch;
* the deterministic candle-close schedule (event order).

The fixture is the single source of truth for both sides. A `sha256` manifest pins it; both the oracle and the engine refuse to run against a fixture whose manifest does not match.

### 15.3 Trace schema (the contract)

A versioned, language-neutral JSON schema (`trace/v1`) for one canonical event record. Every record carries a monotonic `event_id`, a derived `category` (routing hint, validated against `kind`), and a `cursor` (the input candle id that produced it). The payload fields are flattened into the record and discriminated by `kind`:

```json
{
  "schema": "trace/v1",
  "engine": "samplebot | roboperp",
  "event_id": 123,
  "category": "fill | funding | journal | risk | safety | eval",
  "kind": "FILL | OPEN | CLOSE | REDUCE | FUNDING | CAPITAL_EPOCH | PORTFOLIO_DECISION | RECON_STATE | ERROR_CLASSIFICATION | SIGNAL",
  "cursor": "candle_id",
  "...flattened payload fields..."
}
```

`telemetry` is deliberately **not** a trace category: heartbeats and controller state are wall-clock and are validated by the controller contract (§11.4), not by the deterministic comparator. `Decimal` values serialize as **strings**, timestamps as integer milliseconds.

The schema lives in `crates/domain` as `serde` types (`crates/domain/src/trace.rs`) plus a committed JSON Schema (`crates/domain/schema/trace-v1.schema.json`); a test validates every kind against the committed schema so the two cannot drift. It is versioned, and the golden trace is regenerated only on a schema-version bump or a reviewed oracle bug fix — never silently.

### 15.4 Reference oracle (golden trace)

The existing NestJS `sampleBot`, extended with a deterministic replay exporter (the `research/` backtest already does event-by-event deterministic replay). It consumes the fixture in paper mode and emits `traces/<fixture-version>/samplebot.ndjson`, committed as the golden master with its `sha256`. This is the one place TypeScript remains in the execution plane, and it is intentional: the oracle must be independent of the code under test.

### 15.5 Engine under test (replay mode)

`roboperp-bot --mode replay --fixture <version>` consumes the same fixture and emits a trace with `engine: "roboperp"`.

### 15.6 Comparator and gap metric

`cargo xtask gap --fixture <version>` aligns both traces by `event_id` and reports, per category `c`:

* `matched_c`, `mismatched_c` (field-level diff), `missing_c` (in oracle, not engine), `extra_c` (in engine, not oracle);

and a headline metric:

```text
gap_c = (mismatched_c + missing_c + extra_c) / total_oracle_c
gap   = Σ_c (mismatched_c + missing_c + extra_c) / Σ_c total_oracle_c
```

Output is a machine-readable `gap-report.json` plus a human summary. **Default tolerance is zero**: any non-zero gap fails (`exit 1`). A per-field tolerance may be declared only via a merged PR against the schema, never silently.

### 15.7 Determinism guarantees

To be reproducible across machines and runs:

* no wall-clock in decision logic — all ordering and time come from candle timestamps and event order;
* no unseeded randomness in the paper model (size-weighted fills are deterministic);
* stable total order by `event_id`, ties broken by a canonical key;
* pinned dependencies (lockfiles on both sides) and pinned fixture/schema versions;
* behavior-affecting environment is part of the fixture (settings snapshot), never ambient;
* funding and settlement pages are chunked identically (≤ 500 bars, same boundaries).

### 15.8 CI wiring and "what's missing"

A CI job runs `cargo xtask gap --fixture <version>` on every PR and fails on any regression against the golden trace. Before a crate is ported, its category is 100% "missing" in `gap-report.json` — that is the literal, reproducible measure of what remains. Each phase of §12 flips its category from "missing" to "matched". The roadmap (§13) is complete when the report is all-zero.

---

## 16. Pure Rust and Confirmed Exceptions

The execution plane is pure Rust. No JavaScript or TypeScript is written in `domain`, `exchange-port`, `safety`, `risk-engine`, `journal`, `capital`, `market-data`, `paper-venue`, `strategies`, `telemetry`, `adapters/*`, or `bin/roboperp-bot`. The following are the **confirmed exceptions**, each with its reason:

1. **Reference oracle** — the golden-trace generator is the existing NestJS `sampleBot` in paper replay mode. Reason: parity is *defined against* the current system; generating the golden trace from the Rust engine would be circular. It is retained read-only until sign-off, then archived.
2. **Control Plane** — `controller/api` (NestJS) and `controller/web` (React/Vite) remain TypeScript. Reason: out of scope; only the Execution Plane moves to Rust.
3. **`research/` backtest harness** — may remain TypeScript initially. The trace schema is language-neutral JSON and the comparator is Rust; reimplementing `research/` in Rust is optional.
4. **CI/workflows** — YAML, not code.

---

## 17. Engineering Rules

Two headline rules govern the port; the full set lives in `AGENTS.md` (this repository's rule file).

**Never crash.** Non-test code returns errors instead of panicking: no `unwrap()`, `expect()`, `panic!` (or `unreachable!`/`todo!`/`unimplemented!`) outside `#[cfg(test)]` and `tests/`; no `unsafe` anywhere (no allowlist crate is currently planned — if an FFI/binding crate is ever needed, it is added by PR with a `// SAFETY:` comment per block); checked indexing on anything derived from input; and a regression test plus hostile-input sweep entry with every crash fix. Enforced by crate-root `#![forbid(unsafe_code)]` and `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented, clippy::indexing_slicing)]`, verified by `cargo xtask roots`. Confirmed exceptions: test code may panic/unwrap/expect; `bin/roboperp-bot/src/main.rs` returns `Result`/`ExitCode` and never panics; a future `build.rs` may `expect` on build-time errors.

**Borrowed standards.** The rules in `AGENTS.md` are adapted from `storytold/craft-contrib` (<https://github.com/storytold/lightcraft/blob/main/AGENTS.md>), which this project uses as inspiration for: RFC 2119 keyword discipline; "ask the operator before irreversible actions" (here: any mainnet order); pure Rust with named exceptions; `chrono` for all calendar/UTC math; no secrets in code/logs/fixtures; "don't present partial behavior as success" (a parity pass is an engineering result, never a profitability claim); tests that assert behavior rather than exact chosen values (with the parity trace as the one deliberate exact-equality comparison); and "never weaken or skip a test to make a check pass."

---

## 18. Definition of "gap zeroed"

The port is complete when the comparator in §15 reports an **all-zero `gap-report.json`** across every category, and in addition:

* All safety invariants S1–S8 are implemented and pass their invariant tests.
* The broker trait is a superset of `ExecutionVenue` (IOC, fill lookup with strong-null semantics, native protection, funding, account snapshot with source).
* The paper venue reproduces the existing fill model and passes the paper parity trace.
* The journal, capital allocations, and replay rules are event-sourced and mode-isolated.
* The portfolio guard and unified-account handling match the current `risk` + `account-risk` behavior.
* The controller contract (`bots`, `bot_events`, HTTP API, whole-settings guards) is reproduced against real MongoDB.
* A shadow run against the running NestJS bot matches across a full qualification window, and the cutover carries operator sign-off.
