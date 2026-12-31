# Architecture and Implementation Guide: `roboperp-engine`

This document defines the structure of the repository dedicated to trading-bot execution in Rust (`Execution Plane`), separate from the control/dashboard repository (`Control Plane`).

The goal of the architecture is twofold:

1. Keep strategy logic, risk management, execution safety, and telemetry to the database/Controller **completely broker-independent**, so a new exchange (DEX or CEX) is added by implementing one isolated adapter and validating it through a standardized contract-test suite.
2. Verify execution safety, funding accounting, fills, event sourcing and the controller contract before cutover. Keep deterministic replay against the original NestJS SampleBot to detect regressions in historical execution behavior. Qualify changes to risk decisions against the [Rust risk policy](RISK-POLICY.md).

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
| `observability/` + controller-facing endpoints | `telemetry` | PostgreSQL `bot.bots`/`bot.bot_events`, HTTP `/health` `/start` `/stop` `/settings` `/live` `/status.*` |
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
│   ├── exchange-port/            # Provider, ExecutionClient, MarketDataStream and contract tests
│   │                             #   + Contract Test Suite + shared error taxonomy
│   ├── safety/                   # Execution safety state machine (intent, ownership, reconciliation,
│   │                             #   scope guard, quantity, runtime state)
│   ├── risk-engine/              # Pre-trade checks + account-wide portfolio guard
│   ├── journal/                  # Event-sourced execution ledger + replay
│   ├── capital/                  # Append-only capital allocation history
│   ├── market-data/              # Shared candle-history cache + renewable leases
│   ├── paper-venue/              # Paper execution (fills from real data, hourly funding, exit cursor)
│   ├── strategies/               # Pure strategy logic + JSON Schema validation + catalog
│   ├── telemetry/                # PostgreSQL store (bots, bot_events, heartbeat) + internal HTTP API
│   └── adapters/                 # Broker-specific implementations
│       ├── hyperliquid/          # Hyperliquid (hypersdk WebSocket-first transport + EIP-712 signing)
│       ├── lighter/              # Perpetual data, paper sessions and optional testnet IOC
│       └── mock-exchange/        # In-memory adapter for contract tests and E2E
└── bin/
    ├── roboperp-bot/             # Entrypoint: reads .env, instantiates adapter + engine
    └── roboperp-controller/      # Starts and watches one roboperp-bot process per bot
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
* **`crates/strategies`** — Evaluates closed candles and emits `Signal` through the current EMA/ATR strategy. Exposes versioned Tier 1 indicators and primitives, alongside the strategy catalog and descriptor used by the controller.
* **`crates/telemetry`** — Maintains the data contract with the `controller` repository: writes to the `bot.bots` and `bot.bot_events` PostgreSQL tables, exposes the HTTP endpoints (`/health`, `/live`, `/start`, `/stop`, `/settings`, `/status.*`), and applies whole-settings guards.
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

1. Operational domain and journal prices and quantities use `Decimal`. Strategy inputs use `f64` for indicator math and proposed prices, including in `domain::strategy`. Risk review converts proposed prices to `Decimal` with instrument rounding.
2. Prices round to `tick_size`; quantities round down to `step_size` (never up, to avoid oversizing).
3. Quantity comparisons use **half a quantum** tolerance to support eight-decimal markets.
4. Sizing uses only the side of the book the entry consumes and rejects notional below `min_order_value_usd` **before** sending, rather than letting the exchange reject it.
5. The order-book quote exposes `bid_size`/`ask_size` as depth inside the `SLIPPAGE_BPS` protection band, summed across levels — never the top-of-book touch.

---

## 3. Broker Contract (`crates/exchange-port`)

The public session implements [`Provider`](crates/exchange-port/src/provider.rs),
which extends `MarketDataStream` and returns an `ExecutionClient` through
`execution()`. The two lower-level interfaces below can also be used independently
by mocks and simulators. Use the [Rust declarations](crates/exchange-port/src/traits.rs)
for exact signatures and the [implementation checklist](#14-checklist-for-adding-a-new-broker)
for the complete session contract.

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

* **Retryable** — rate limit (`429`, exhausted), transport, protocol or venue `5xx` errors for safe reads or provably undelivered requests.
* **Ambiguous** — a write may have arrived. Enter `SUBMISSION_UNKNOWN`, reconcile by the original client ID and do not submit a replacement intent.
* **Fatal** — insufficient margin, invalid order/parameter, malformed strategy input, other `4xx`.

This taxonomy is what lets the evaluation/execution layer classify a failure by **shape, not message text**. In the current system the market-data adapter rewrites every failure as `Hyperliquid request failed (<label>)`; the port must persist the **cause chain and the classification** in `bot_events`, otherwise an order-book outage and a bad request look identical. Fatal errors consume the candle; retryable errors are retried inside the validity window only.

---

## 4. Execution Safety (`crates/safety`)

This is the critical section. These invariants exist today in `sampleBot/src/safety/` and must be preserved **verbatim** in the port. Each is numbered so it can be turned into a test.

**S1 — Durable intent before IOC.** A durable intent is written before any IOC order is submitted. An intent's `_id` is deterministic (derived from bot/network/market/mode/signal), so a retry after a crash reads the durable record instead of submitting a second order.

**S2 — Lost acknowledgement blocks entries, never retries.** A lost acknowledgement becomes `SUBMISSION_UNKNOWN` and blocks new entries. It is **never** blindly retried; the state is resolved through reconciliation, not re-submission.

**S3 — Fencing epoch on every exchange-critical action.** Every exchange-critical action requires the ownership lease's fencing epoch. The lease is necessary but **not sufficient**: the venue does not enforce database fencing, so deployments must run one executor per allocation.

**S4 — Durable writes.** Every store connection sets `synchronous_commit = on`, so intents and leases are on disk before the write is acknowledged and survive a database crash. On a single PostgreSQL server they do not survive the loss of its disk. If replicas are added for failover, configure `synchronous_standby_names`: a durable record must survive a failover before the corresponding order is trusted.

**S5 — Exchange-first reconciliation.** Reconciliation is exchange-first: it derives state from `position_size` plus open protective orders, runs on its own cadence regardless of Play or candle data, and **never** derives exchange state from the journal alone.

**S6 — Unverified position is never flat.** An unverified position is never treated as flat. `/health` reports readiness plus verified exposure; `/live` reports liveness. When the journal position outlives the candle window the system reports an accounting-pending or unverified state instead of flat.

**S7 — Mode isolation.** Paper and exchange ledgers never mix: journal events carry `mode`, and unique indexes include it. Paper execution keeps the same safety flow, so mode isolation does not weaken any guard.

**S8 — Intent semantics.** A retry reads the durable intent; a false conflict must never be worked around by removing the concurrency guard or overwriting current settings.

### Reconciliation cadence and boundaries

* Reconciliation runs on its own schedule, independent of strategy evaluation and candle data.
* It verifies protective coverage: the open venue position must be matched by open protective orders; a missing or stale protection is a safety event.
* A venue read failure during reconciliation does **not** derive state from the journal; it reports the unverified condition and alerts.

### Exit protection and connection loss

Every open position requires a protective stop. An entry can also request a resting take-profit order. Strategies can emit a separate `StrategyExit` for an existing trade when a configured condition occurs on a closed candle, such as an adverse moving-average crossover. The signal identifies the trade, position side, and candle close. The executor uses a reduce-only IOC against the closing side of the book. A `CLOSE` or `REDUCE` journal event records the resulting fill with reason `STRATEGY`. The protective stop stays in place through a strategy exit, including for any residual position after a partial fill.

In live mode the venue evaluates native protective triggers. A live strategy exit requires the durable intent, fencing and reconciliation invariants above. The Rust paper venue simulates strategy exits using the book after checking the closed candle history for any earlier or simultaneous protective trigger. After the journal records a partial fill, the caller can continue the same exit against the residual using the preceding order ID. Retrying an attempt returns its recorded fill.

**Invariant: no unverified naked exposure.** Every confirmed entry fill MUST be followed by either confirmed protection or a reduce-only close. The engine MUST verify coverage of the required stop and any configured resting target before continuing normal operation. Opening an entry and placing its protection are two venue operations, so the interval between the fill and the protection confirmation is itself a safety-critical state.

The required sequence is:

1. Persist the durable intent before the entry IOC (S1).
2. Submit the IOC. A possibly delivered request with no definitive reply becomes `SUBMISSION_UNKNOWN` and is reconciled by `client_order_id`; it is never resubmitted (S2).
3. After a confirmed fill, place stop and target and confirm that **both legs are visible among the venue's open orders**. A batch acknowledgement alone is not proof of coverage.
4. If coverage cannot be confirmed, treat the position as `Unprotected` or `DegradedProtected`: block new entries, alert, retry protection inside the validity window, and otherwise submit a reduce-only close. A confirmed fill without confirmed protection is an emergency, not a warning.
5. After a partial protective fill (`REDUCE`), place protection for the residual with a new generation of client order IDs. Keep the previous IDs for reconciliation until the residual is confirmed protected.
6. Run reconciliation independently of candles and Play. Derive exposure from the venue position plus open protective orders, never from the journal alone (S5).

The reconciliation states map to operator-visible conditions as follows:

| Condition | State | Required behaviour |
|---|---|---|
| Venue position and both protective legs verified | `PROTECTED` | Normal operation. |
| Stop present, target missing | `DEGRADED_PROTECTED` | Block entries, alert, restore the missing leg; flatten if it cannot be restored. |
| Position open with no registered protection | `UNPROTECTED` | Block entries, alert, place protection immediately; if that fails, reduce-only close. |
| Venue or protective-order read failed | `UNVERIFIED` | Block entries, alert, retry the read; never derive flat from the journal. |
| Venue flat while the journal position is still open | `FLAT` with accounting pending | Do not treat the trade as closed until the journal is reconciled. |
| Venue and journal size or sign differ beyond tolerance | `DIVERGED` | Block entries, alert, reconcile before any new action. |

**Connection and API failure.** The retry decision is made by error shape, not message text:

* A request that was definitely not delivered MAY be retried inside the validity window.
* A request that may have reached the venue without a definitive reply is `Ambiguous`. It is not retryable; it becomes `SUBMISSION_UNKNOWN`, blocks new entries for that intent, and is resolved by reconciling fills and order status by `client_order_id`.
* Retryable reads (`Transport`, `RateLimit`, venue `5xx`, `Protocol`) use bounded backoff. Fatal errors (`Http4xx`, `InsufficientMargin`, `InvalidOrder`, `MalformedInput`) consume the candle and do not retry.
* If the venue is unreachable and protection was already confirmed, the native stop/target remain the position's defence and the venue can close it without the bot. If protection was not confirmed, the engine MUST keep the exposure `UNVERIFIED` or `UNPROTECTED`; it MUST NOT assume the position is flat.
* `/health` reports readiness plus verified exposure and stays not-ready while exposure or coverage is unverified; `/live` continues to report process liveness.
* An emergency cancel removes protective orders. It MUST NOT be used while a position is open unless it is paired with a reduce-only close, because it creates naked exposure.

**Paper venue.** Paper exits follow the same rule with simulated triggers: closed-candle OHLC is checked against the stop/target, a partial exit records `REDUCE` and requires a new protection generation for the residual, unreadable exit history blocks entries, and a journal position that outlives the candle window is reported as accounting pending or unverified rather than flat.

The operational exchange binary and qualifier share durable intents and exchange-first reconciliation. The binary reviews book updates and runs a watchdog independently of strategy candles and Play/Pause. Checkpoints bind risk and safety state to the current database lease and revision. The [pre-mainnet qualification record](RISK-QUALIFICATION.md) holds the evidence for the shared path.

### Scope guard

Controller scope changes require: flat journals in every market/mode, no unresolved intent, a fresh flat safety snapshot, and exchange-verified zero position and open orders. The bot applies the same cross-scope guard to entries. Quantity comparisons use half a quantum.

---

## 5. Risk Engine (`crates/risk-engine`)

Two layers, mirroring the current system.

### 5.1 Pre-trade checks

Before any order reaches the venue, enforce: max drawdown, leverage cap, global exposure, spread limit, and ATR/price limits. Any violation pauses entries **before sizing**. Optional notional, margin, drawdown, spread, and ATR/price limits pause entries before sizing.

The [per-bot perpetual risk contract](RISK-POLICY.md) defines UTC opening equity, settled funding, entry sizing and event-driven review while exposed. The entry budget is the smallest of the configured fraction of the bot's current operating balance, the daily loss limit and the remaining daily loss budget. Leverage determines the margin requirement. Sizing includes estimated fees, slippage and the funding reserve. The entry signal supplies an absolute stop price or a distance from the entry price. A take profit is optional and may be specified as an absolute price or a multiple of the stop distance. A strategy may use ATR to calculate the stop distance.

Cooldown counts complete closed bars of the strategy's entry timeframe after the last position close. The entry signal supplies this timeframe and its candle boundaries. The v1 parity scenario uses the reference pre-trade policy and the EMA/ATR strategy's five-minute entry timeframe with a fixed target.

### 5.2 Account-wide portfolio guard (exchange-only)

This guard is **exchange-only** and must be reproduced exactly:

1. Take a short database mutex scoped to venue, network and account.
2. Read and verify fresh `clearinghouse_state` (account value, margin, notional, positions, unrealized P&L) and the account's first verified equity for the UTC day, stored with the venue time it was observed at.
3. Sum unexpired in-flight reservations under the mutex.
4. Enforce `MAX_ACCOUNT_NOTIONAL_USD`, `MAX_MARGIN_UTILIZATION`, `MAX_ACCOUNT_OPEN_POSITIONS`, `MAX_ACCOUNT_DAILY_LOSS`. The daily loss subtracts the net deposits, withdrawals and transfers recorded by `userNonFundingLedgerUpdates` after the stored baseline observation; a ledger read failure or an unclassified USDC movement blocks entries.
5. Insert an expiring reservation in a transaction that locks the mutex row. Release it after verified reconciliation or expiry.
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
* An optional paper EMA-crossover exit uses a subsequent book after protection and risk review. It journals the strategy candle close separately from the venue fill, preserves a protected residual on partial execution and validates pending recovery against the journal and candle history. Audit records retain the exact inputs and decision for replay; legacy pending exits without those inputs and evaluations too large for one audit record produce an explicit gap.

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

* The reference SampleBot keeps closed candles in a shared MongoDB `market_candles` cache, isolated by canonical instrument/network/product, timeframe, and price source.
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
* The bot owns its description in its own source (code-defined); restart after a description change to refresh the stored snapshot.
* The published strategy catalog is code-owned; the selected `settings.strategy_id` is persisted. A strategy change requires a stopped strategy, no open exchange position, and a bot restart before Play.
* Strategy parameter inputs are generated from the installed catalog descriptor and validated through a browser-safe parameter module. Keep canonical desired parameters and their descriptor hash separate from the bot's active startup configuration; legacy fields are only an adapter mirror.

### 9.2 HTTP API

Expose the same endpoints and JSON shapes as the current bot: `/health` (readiness + verified exposure), `/live` (liveness), `/start`, `/stop`, `/settings`, `/status.portfolio`, `/status.marketMonitor`.

### 9.3 Settings guards

* Settings are edited per-row with Save/Cancel; exchange-provided balances, prices, fees, funding, and positions are read-only.
* Whole-settings guards compare the stored settings with the **original snapshot** as `jsonb`, so key order and number formatting cannot cause a false conflict. The column itself is `json`, because the configuration hash covers the original key order. Validate the guard against real PostgreSQL, not only unit mocks.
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

Production readiness is per provider, network and advertised market. All
applicable gates below are mandatory. A missing testnet run is **unverified**,
not a pass. Never use real funds for qualification.

1. Implement `exchange_port::Provider` and run `run_session_tests` for each
   session mode. For dual-product execution run `run_provider_tests` against a
   local translation of **provider-v1**. The shared data in `contract_tests.rs`
   specifies HYPE/USDC cash, BTC perpetual, maker rebate, different taker
   rates, negative hourly funding and three 5-minute closes. Verify identity,
   failed selection atomicity, market-specific costs, exact depth and ordering.
   The Hyperliquid harness adds sparse spot indices, a non-first funding
   context, out-of-order and duplicate bars, an open bar, wrong-symbol data,
   gaps, stale tails and excessive depth.
2. Prove execution semantics below with the shared suite or a venue-specific
   harness. Include long/short side inversion, adverse and favorable slippage,
   partial fills, missing protection legs, rejected leverage, spot inventory
   holds and simulation without signed requests. An unsupported capability
   must be advertised as such and rejected before submission.
3. Inject socket loss with a pending read and a pending write, HTTP 429,
   slow consumers, reconnect without fresh closed bars and an unrecoverable
   gap. Require bounded work, no duplicate writes or bars, contiguous recovery
   or explicit degradation. Require fmt, clippy, tests, roots and layers.
4. On an explicitly authorized isolated testnet account verify account/agent
   binding and repeat the supported trading lifecycle for every enabled
   product. Verify fills, fees, open protections and cancellations from venue
   evidence and prove cleanup against the starting inventory. Local fixtures
   alone cannot certify a venue.

The separate `run_all_execution_tests` suite in `crates/exchange-port/src/contract_tests.rs` **submits and cancels orders**. Run it against a compatible isolated mock, never a production account. Its scenarios are:

1. **Account state** — a successful `get_account_state()` returns nonnegative equity. The harness must enforce network and credential isolation before calling the suite.
2. **Instrument normalization and precision** — valid `tick_size`/`step_size`, correct price/quantity rounding without venue precision errors.
3. **Resting order lifecycle** — place a protective pair, verify visibility, cancel by venue and client ID, verify removal.
4. **Idempotency and `client_order_id`** — the adapter associates the bot's `client_order_id` with the venue order, allowing tracking across disconnects.
5. **Market order and position sync** — place an IOC of the configured size, verify `get_positions()` reflects it, close with `reduce_only = true`, verify flat.
6. **Emergency stop** — `cancel_all_orders()` removes all open orders with one call.
7. **Subscription** — verify subscription creation. The adapter must separately test actual delivery, continuity and reconnection.

The suite is exercised against `mock-exchange` in CI. `ExecutionContractConfig` accepts an explicit quote, quantity, trigger prices and the venue's expected `is_position_tpsl` value. Before writing, it checks instrument precision and notional and requires a flat market without open orders. Its quote is still a fixed snapshot, its protection scenarios assume the venue permits resting protection without an open position, and failure after an order can leave exposure or orders behind. It therefore is not a live qualification or a safe unattended testnet runner. Hyperliquid continues to use the dedicated live test (§11.1.1).

Example adapter test entry point (`crates/adapters/hyperliquid/tests/it/main.rs`):

```rust
#[tokio::test]
#[ignore = "requires testnet credentials"]
async fn hyperliquid_testnet_roundtrip_places_protects_and_closes() {
    let adapter = HyperliquidAdapter::new(account, secret, true, "BTC").expect("testnet config");
    // one protected IOC, fills by cloid, position TP/SL, cancel, reduce-only close, flat.
    live_roundtrip(&adapter, &Symbol::from("BTC")).await.expect("roundtrip");
}
```

### 11.1.1 Hyperliquid transport policy

The Hyperliquid adapter uses the [`hypersdk`](https://github.com/infinitefield/hypersdk) crate for the wire protocol (EIP-712 signing, typed responses, HTTP and WebSocket clients). Transport is **WebSocket-first**:

- account state, orders, fills, funding, order-book reads, signed actions and market-data subscriptions go over the socket (`post` requests and channel subscriptions);
- provider metadata (`meta`/`spotMeta`), fees and funding use WebSocket-first info requests; low-level SDK metadata helpers remain HTTP;
- reads retry on a bounded exponential backoff and fall back to HTTP `/info`; signed actions fall back to `/exchange` by resending the *same* signed body, so a retry cannot double-execute (the venue rejects a replayed nonce);
- `hypersdk` owns the inner reconnect loop (capped backoff plus ping/pong); the adapter supervisor rebuilds the socket when the event stream ends or live requests keep timing out, fails in-flight requests explicitly on disconnect instead of hanging, and replays subscriptions across reconnects. `hypersdk` already replays subscriptions on its internal reconnect; the supervisor re-registers them only because a full rebuild creates a fresh socket with an empty subscription set.
- A signed action that may have been delivered but whose reply was lost becomes `ExchangeError::Ambiguous`: it is never resent with a fresh nonce; the queued socket command is dropped by rebuilding the connection and the caller reconciles by `cloid`. A read that loses its reply is retried safely.
- In-flight work is bounded by read/action semaphores (actions keep a reserve), a pending-request cap, a route cap and bounded per-route buffers; every logical operation has one deadline and retry backoff carries bounded jitter. A weighted token bucket charges base info weights (2 for the listed low-weight endpoints, 60 for `userRole`, 20 for other info), known order/cancel/modify batch weights, and response-size surcharges for returned history arrays. Response surcharges are rounded up and charged after receipt, so outstanding or lost responses remain unaccounted until known.
- The candle stream seeds from `candleSnapshot`, fills gaps and reconnects to a contiguous series, deduplicates by open time, and exposes `MarketDataState` (`Connecting`/`Live`/`GapFilling`/`Degraded`/`Closed`). An unresolved gap closes the stream instead of delivering a silent hole.
- Quotes validate coin, freshness, ordering, positive prices and crossed books; prices are rounded with the venue `PriceTick` (5 significant figures plus the size-decimal cap) in `Decimal`, and trigger stop/target are validated and rounded separately from the IOC band.
- Account reads verify the abstraction mode (a failed lookup is an error, not "standard"), reject `PortfolioMargin`, and detect HIP-3 exposure through `webData3` and reject it instead of silently returning a main-DEX-only snapshot. Unified equity is `spot USDC + perp unrealized P&L`, with `hold` subtracted exactly once.
- Nonces are allocated per (network, signer) for the whole process; a file lock excludes other adapter processes using the same lock directory, network and signer. Separate filesystems still require distinct signers.
- `ConnectionHealth` exposes connects/disconnects/reconnects/HTTP fallbacks/pending requests/last error for telemetry.
- fill windows are paginated with deduplication; a full page is no longer "no fills", and fill totals are checked against the order size and fee token.

Tuning is exposed through `ConnectionConfig` (request timeout, connect wait, retry count and backoff bounds, HTTP fallback, reconnect delays, forced-rebuild threshold, TCP connect timeout, operation deadline, in-flight/pending/route limits) and `Endpoints` (custom node/proxy/test server, `ws://` included).

Dependency: `hypersdk = "0.4"` (workspace), which requires Rust 1.94.1+; the workspace `rust-version` tracks that.

This behaviour is covered by `crates/adapters/hyperliquid/tests/it/main.rs`, which runs a local WebSocket and HTTP server and exercises connect, post/reply correlation, subscription replay, forced reconnect, disconnect failure, HTTP fallback, subscription errors, signed actions and IOC placement.

Account semantics follow §5: a unified account keeps its collateral on the spot ledger, so `equity = spot USDC total + perp unrealized P&L`, `withdrawable = spot total - spot hold`, and the perp `accountValue`/`hold` is never counted twice. A failed `userAbstraction` lookup is an error, not evidence of a standard account. The agent key signs; every account query uses the owning account address, and `testnet_check` verifies that the key derives the configured agent address.

### 11.1.2 Hyperliquid status and known limitations

**Hyperliquid testnet, 2026-12-14.** Both explicitly requested runs passed.
These are observations, not prices, fees or timings to assert in future tests.

| Product and test | Observed result | Final venue evidence |
| --- | --- | --- |
| BTC perpetual, [protected round trip](crates/adapters/hyperliquid/tests/it/main.rs) | Started flat with no BTC orders. Set 1x, opened a long IOC, reconciled the client ID, checked margin and positions, verified both reduce-only triggers, cancelled them and closed reduce-only. | Zero BTC position and no open BTC orders. The triggers were cancelled, not fired. |
| HYPE/USDC cash, [spot round trip](crates/adapters/hyperliquid/tests/it/provider.rs) | Bought 0.13 HYPE at 100.99 and sold 0.12 at 99.98 USDC. Reconciled both fills; fees were 0.00919009 and 0.00839832 USDC equivalent. | No open orders for the pair. Inventory increased by 0.009909 HYPE, below the 0.01 HYPE lot. This is not a zero balance. |

The spot test caps the buy at 15 testnet USDC including the price band and
estimated taker fee. It sells only the newly available quantity rounded down
to a whole lot. Cash spot has no funding, leveraged shorts or native reduce-only
position TP/SL. On any failed run, inspect orders, fills and inventory before
retrying; do not assume cleanup succeeded. The [run commands](README.md#hyperliquid-adapter-quick-start)
select one product at a time.

Disconnects, ambiguous writes, gap recovery, the 5,000-bar history limit and
keyless paper routing were exercised locally, not by these live runs. Passing
both round trips does not qualify every pair or authorize mainnet.

Exchange reviews publish sanitized connection snapshots to `bots` and `/health`.
The audit transaction projects `connection_observed` samples to `bot_events`.
A local HTTP fixture measures peak concurrent fallback reads under load.
The WebSocket fixture covers partial execution followed by cancellation.
If the canceled order shows a smaller remaining size, both venue ID and
client ID lookups wait for the corresponding fills to be indexed before
reporting a final quantity. The same check applies to historical orders.

Remaining items:

2. **Account scope.** `UnifiedAccount` (verified live) and `Standard` are handled; `PortfolioMargin` and any HIP-3 DEX exposure are rejected explicitly rather than aggregated. Multi-DEX aggregation needs a venue-supported bulk endpoint (querying hundreds of DEXes per snapshot is not viable).
3. **Shared contract suite.** The inputs and expected `isPositionTpsl` flag are configurable (§11.1), but a live runner still needs refreshed quotes, venue-compatible protection lifecycles, bounded reconciliation and verified cleanup. The dedicated Hyperliquid test remains the live coverage.
4. **Rate limiting.** The token bucket uses [Hyperliquid's published rate limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits) for base info weights and known batch actions; returned history arrays are charged a conservative response surcharge. It cannot know the surcharge for a lost reply. Per-IP coordination across processes, any other nested action batching, and the separate WebSocket message limits remain open. Reads/actions also have separate semaphores, pending/route caps, an operation deadline and jittered backoff.
5. **Live coverage gaps.** The live test does not yet exercise `cancel_order` by `oid` or a trigger that actually fires (`protective_fills`); cancel-by-cloid, cancel-all, entry/exit fills and protection placement are covered. Integration tests cover cancel-by-oid.
6. **Mainnet.** Not tested, and no mainnet order has been placed. Any mainnet action requires explicit operator authorization (AGENTS rule 4) and the shadow gate in §11.4.
7. **Distributed nonce exclusivity.** Independent hosts without shared file locks still require operational coordination.
8. **Remaining adapter fixtures.** A partially rejected cancel still needs live coverage. Two-account routing, stalled consumer, 429 fallback, duplicate fill page and reconnect-during-write fixtures are covered.

### 11.2 Safety invariant tests

Tests for every invariant S1–S8: intent-before-IOC ordering, `SUBMISSION_UNKNOWN` blocks entries, fencing-epoch enforcement, durably committed intent writes, exchange-first reconciliation (never journal-derived), unverified-position-never-flat, mode isolation of ledgers, and scope-guard conditions. Protection-lifecycle tests must cover a confirmed fill whose stop/target confirmation fails (entries blocked, reduce-only close required), a partial protective fill that leaves the residual without a new protection generation, and an ambiguous entry that is never resubmitted. These tests run against `mock-exchange` and a real PostgreSQL (not only mocks) because lock waits, takeovers and settings guards only show their behaviour there.

### 11.3 Paper-model parity tests

Deterministic replay of a common historical window must reproduce the existing paper model's fills, funding, partial exits, and exit-cursor behavior within documented tolerances.

### 11.4 Shadow / dry-run gate

Before any mainnet cutover, run the Rust engine in paper shadow mode over a complete qualification window with one captured market-input stream and one fixed settings snapshot. Reconcile the Rust journal, fills, exposures and funding against the [per-bot risk policy](RISK-POLICY.md). Compare common execution and accounting outcomes with SampleBot as a historical baseline. A difference is acceptable when the qualification demonstrates the intended Rust policy decision and accounts for its fills, residual and settled funding. In particular, a budget-triggered reduction after funding is expected when the Rust policy requires it. Record and investigate every unexplained difference.

The engineering qualification requires verified flat ending state and scenario evidence for the applicable venue and product. The mainnet cutover requires separate operator sign-off. [Risk qualification record](RISK-QUALIFICATION.md)

### 11.5 Research gate (separate)

`research/` is separate from the operational candle cache: immutable dataset, deterministic event-by-event backtest, pre-registration gate, and paper-versus-testnet comparison. Passing the gate is an engineering result, never a profitability claim; a real qualification needs independently sourced holdout data and operator sign-off.

---

## 12. Port Strategy (de-risked, incremental)

Do not rewrite the execution plane in one shot. The safety layer is the hard part and already works; port in this order, keeping the NestJS bot authoritative until the last step:

1. **Domain + exchange-port + mock-exchange** — encode the full trait (Section 3) and the error taxonomy; pass contract tests in-memory.
2. **Safety + risk-engine + journal + capital** — port invariants S1–S8 and the portfolio guard; pass invariant tests against mock + real PostgreSQL.
3. **Paper-venue + market-data** — reproduce the paper model and exit cursor; pass the paper-model parity gate against the existing `sampleBot` output.
4. **Telemetry + controller contract** — reproduce `bots`/`bot_events` and the HTTP API; pass the smoke tests against a local controller.
5. **Hyperliquid adapter** — pass all contract tests on testnet.
6. **Shadow run + cutover** — run side-by-side, then cut over with operator sign-off.

Each phase has a defined exit criterion (a passing test suite), so progress is measurable and the existing system remains the fallback until phase 6.

---

## 13. Implementation Roadmap

**Status (2026-12-15).**
- **Phases 1–5 are complete.** The remaining items are listed in §11.1.2, and [PR-D7](AUDIT-PLAN.md) projects operational audit records into `bot_events`.
- **Phase 6 is open.** The [release image definition](Dockerfile) and [Compose profiles](compose.yaml) are in place. Deployment verification and signed cutover remain open. The testnet shadow and controlled paper windows are recorded in [RISK-QUALIFICATION.md](RISK-QUALIFICATION.md). Mainnet cutover still needs the real-transfer check and operator sign-off.
- The strategy foundations through P1-6 and the lab MVP through P2-9 are implemented. EMA/ATR runs on the common step runtime in paper, exchange and replay. The Phase 3 Regime Router retrospective is recorded and execution extensions are deferred. [Strategy roadmap](STRATEGY-PROPOSAL.md#phase-2--lab-mvp-compiled-strategies-only) · [Overall status and next steps](README.md#status-and-next-steps)

### Phase 1 — Foundations and contracts (Week 1)
1. Initialize the Cargo workspace and CI (GitHub Actions for `cargo check`, `cargo clippy`, `cargo test`).
2. Implement `crates/domain` with the full type set and safe `Decimal` rounding (Section 2).
3. Define the traits and `ExchangeError` in `crates/exchange-port` and write `contract_tests` (Section 3, 11.1).
4. Implement `crates/adapters/mock-exchange` and pass all contract tests in-memory.

### Phase 2 — Safety and risk (Week 2–3)
1. Implement `crates/safety` (invariants S1–S8) and `crates/risk-engine` (pre-trade + portfolio guard).
2. Implement `crates/journal` and `crates/capital` with deterministic replay.
3. Write and pass the safety invariant tests against mock + real PostgreSQL.

### Phase 3 — Paper and market data (Week 3–4)
1. Implement `crates/paper-venue` and `crates/market-data`.
2. Pass the paper-model parity gate against the existing `sampleBot`.

### Phase 4 — Telemetry and controller compatibility (Week 4)
1. Implement `crates/telemetry` (bots/bot_events + HTTP API) matching the current controller contract.
2. Smoke-test against a local controller.

### Phase 5 — Hyperliquid adapter and strategy (Week 5)
1. Implement `crates/adapters/hyperliquid` (local key handling with `secrecy`, EIP-712 signing and the WebSocket-first transport via `hypersdk`).
2. Pass all contract tests on Hyperliquid testnet.
3. Port the EMA/ATR pullback strategy into `crates/strategies` and wire `crates/risk-engine`.

### Phase 6 — Containerization and shadow cutover (Week 6)
1. [Multi-stage release build](Dockerfile) of `roboperp-bot` with an offline replay by default.
2. [Compose](compose.yaml) with per-instance `BOT_ID`, `BROKER=hyperliquid`, `HYPERLIQUID_NETWORK=testnet` and local credential mounts. See the [deployment instructions](README.md#container-deployment).
3. Shadow run against the running NestJS bot, then operator-signed cutover.

---

## 14. Checklist for Adding a New Broker

Start with the intended mode and product. For a paper-only milestone,
implement the provider session and candle stream, inject a simulator and
document the unavailable execution capabilities. For venue execution add
the native execution client and qualify every supported operation.

| Owner | Responsibility |
| --- | --- |
| `domain` and `exchange-port` | Normalized values, units, traits, error classes and reusable tests. Keep native JSON, signatures and endpoints in the adapter. |
| `adapters/<broker>` | Decode wire data, bind account and market, manage connections, sign requests, track venue nonces, translate client IDs and report venue evidence. Return `WriteError::Unknown` after an uncertain order write. Never resubmit it blindly. |
| `paper-venue` | Simulate fills, inventory and exits. Supply `PaperExecution` through the bot. |
| `safety`, `risk-engine`, `strategies` | Decide whether to trade, sizing, protection requirements and safe recovery policy. |
| `journal`, `capital` | Persist evidence, replay state and account for economic effects. An acknowledgement alone cannot create a fill. |
| `roboperp-bot` | Construct the provider, inject dependencies, orchestrate persistence and reconcile venue evidence with pending intents. Keep CLI flags and process configuration here. |

The [Lighter checklist](docs/LIGHTER-PLAN.md) tracks a partial implementation.
Its account feed and signed IOC API are adapter-specific. The adapter maps a
snapshot into [shared IOC reconciliation](crates/exchange-port/src/reconciliation.rs).
Use one venue, network, account and instrument scope, match a unique client
ID and supply deduplicated fills. Missing or active orders and incomplete
coverage stay pending. Conflicts return `Ambiguous`. A terminal cancellation
can settle with partial fills. The [testnet journal](bin/roboperp-bot/src/lighter_testnet.rs)
owns the Lighter reservation format and persists the resulting evidence.

### 14.1 Create the adapter

1. Add `crates/adapters/<broker>` to the [workspace](Cargo.toml) and register
   its name and allowed dependencies in [xtask](xtask/src/checks.rs). The only
   runtime workspace dependencies are `domain` and `exchange-port`. Apply the
   crate-root lint policy in [AGENTS.md](AGENTS.md).
2. Keep transport, native message decoding, market selection and execution
   separate. Use WebSocket where supported, bounded queues, deadlines, backoff
   with jitter and rate limits. Never fall back to another network. Map failures
   to [`ExchangeError`](crates/exchange-port/src/error.rs), not string matches
   in strategy code.
3. Provide separate execution and keyless paper construction. Bind network,
   account and mode at construction. Keep private keys out of metadata, errors,
   logs and fixtures. Return the simulator through `execution()` in paper mode;
   reuse `PaperVenue` via `PaperExecution::market()` rather than importing the
   simulator into the adapter's runtime dependencies.

4. For CLI integration register the mode in
   [providers.rs](bin/roboperp-bot/src/providers.rs). Paper without a provider
   uses input events. Exchange without a provider, or with
   `--provider hyperliquid`, uses Hyperliquid.
   Unknown explicit selections fail before authentication. Implement the
   provider factory, interval validation and input decoding for each paper
   source. Preserve its account namespace across restarts. A matrix entry
   alone never enables a CLI route.

### 14.2 Required functions

Implement every row. The session and execution client may be separate types.
Use `Decimal` for prices, quantities and rates, and Unix milliseconds for
timestamps. A venue limitation is not a successful no-op: advertise it where
the model permits, document it and reject incompatible requests before writing.

| Interface | Required methods | Acceptance criteria |
| --- | --- | --- |
| `Provider` | `details`, `execution` | Report provider, account, symbol including network/product, mode, link state with the latest failure cause, reconnects and HTTP fallbacks. `Live` means that current data is available, not merely that a socket is open. Route writes only to the selected client. |
| `Provider` | `pairs`, `select` | List active base/quote pairs, leverage cap and native protection support. Validate the complete symbol. Failed selection leaves the session unchanged; existing streams retain their symbol. |
| `Provider` | `fees`, `carry` | Return account maker/taker fractions including rebates. Distinguish no carry, signed funding with interval, and overnight rate. Missing data is not zero. |
| `Provider` | `quote`, `history` | Return a fresh, ordered two-sided book with executable depth and observation time. Return exactly the requested number of contiguous closed bars, oldest first, or an error. |
| `PaperFeed` (automatic perpetual paper) | `latest_quote`, `settlement`, `settlement_at` | Return a fresh cached book without blocking the watchdog, the latest settled hourly rate and the rate at a specified boundary. The scheduler requests up to 500 closed candles per page. |
| `MarketDataStream` | `subscribe_candles` | Deliver the requested symbol and timeframe only. Resubscribe and backfill missing closed bars without duplicates; stop the stream on an unresolved gap. |
| `ExecutionClient` | `broker_name`, `get_instrument_info`, `prepare_market` | Identify the broker; expose tick, step, precision, minimums and leverage cap. Apply allowed leverage and return size precision. |
| `ExecutionClient` | `available_usd`, `position_size`, `get_account_state`, `get_positions`, `account_snapshot` | Reconcile available funds, holds, positions, equity, margin and notional without double counting. Distinguish venue and journal evidence. |
| `ExecutionClient` | `execute_ioc`, `order_fills`, `find_order_fills` | Respect price band, quantity precision, side and reduce-only. Preserve client IDs, aggregate partial fills and fees, and distinguish absent fills from incomplete evidence. |
| `ExecutionClient` | `open_orders`, `place_protection_orders`, `protective_fills` | Return resting orders, place stop then target, verify both legs and track their fills. A partial acknowledgement is not successful protection. |
| `ExecutionClient` | `funding_charges` | Return actual signed charges by settlement time, separate from the current indicative rate. Positive means paid. |
| `ExecutionClient` | `cancel_order`, `cancel_by_client_order_ids`, `cancel_all_orders` | Respect venue ID, client IDs and symbol/account scope respectively. Verify residual orders and surface partial failures. |

Order writes (`execute_ioc`, `place_protection_orders`, `Provider::trade`)
return [`WriteError`](crates/exchange-port/src/write.rs). `Refused` states that
nothing from the request can execute or rest. `Unknown` covers every failure
after the request may have left the process, including a 5xx reply, and a
partially placed protection. There is no conversion from `ExchangeError`, so
each failure point must choose explicitly. Cancellations keep `ExchangeError`
because repeating them is safe.

`ExecutionClient::place_protection` provides the two-leg convenience wrapper
over `place_protection_orders`. Implement the latter for a stop with an
optional target. Test both a stop alone and a complete pair.

**Reuse, do not reimplement by default:** [`Provider`](crates/exchange-port/src/provider.rs)
supplies `trade` (position direction, IOC, signed slippage), `set_leverage`
(strategy and venue caps) and `protections` (stop and target by client ID,
with missing legs represented individually). `slippage_bps` is a shared free
function. Test these paths through the provider, not just the underlying SDK.
Cash spot uses product `"spot"`; the default close sells available inventory
instead of submitting a perpetual reduce-only order.

### 14.3 Tests to add in `tests/it/main.rs`

Use one integration binary with scenario modules. The [shared suites](crates/exchange-port/src/contract_tests.rs)
are functions, **not automatically run for a new crate**. Call them from
`#[tokio::test]` and propagate contract failures.

| Scope | Shared check | Additional evidence |
| --- | --- | --- |
| Each paper or execution session | `run_session_tests(&mut provider, mode, broker, fees)` | Use the expected backend name and fee fractions from the fixture. Verify keyless paper routing with zero signed writes. |
| Spot and perpetual execution | `run_provider_tests(&mut provider)` | Metadata, fees, carry and history using the fixture below. |
| Single product | Session checks plus equivalent native tests for the supported fixture rows | Reject unsupported products explicitly. Do not invent listings. |
| Order execution | `run_execution_contract(provider.execution(), &provider, symbol)` or `run_all_execution_tests(&client, symbol)` | Both write orders. Use a compatible isolated mock or map each scenario to a native test. |
| Every adapter that submits orders | `run_write_fault_tests(&venue, &config)` | Mandatory `faults` entry in `contracts.toml`. Implement `FaultVenue` on the local venue: refusal, 5xx after the order was applied, lost reply, rate limit and outage. |
| Each transport and live product | Adapter-specific tests in steps 3 and 4 | Record local fault tests separately from authorized testnet results. |

The session check runs before subscriptions. It verifies account, symbol,
network, mode and execution backend stability, rejects foreign selection and
subscription, checks fees and rejects zero history depth. See the [Lighter
paper call](bin/roboperp-bot/src/paper_cli/lighter_feed.rs) and the
[Hyperliquid execution fixture](crates/adapters/hyperliquid/tests/it/provider.rs).
It does not prove that a stream delivers candles or an order executes.

1. **Read-only provider contract.** Call `run_provider_tests(&mut provider)`
   in `Mode::Execution` against a local server, without live credentials.
   Translate the following `provider-v1` rows to native responses; never
   hard-code these values in production. The suite selects spot, then perp,
   rejects a different network and requests BTC history.

   | Product | Base / quote | Maker | Taker | Carry |
   | --- | --- | ---: | ---: | --- |
   | Spot, max 1x | HYPE / USDC | 0.0004 | 0.0007 | `None` |
   | Perpetual | BTC / USDC | -0.00001 | 0.00045 | -0.00002 every 3,600 seconds |

   Serve three `5m` closes `[101, 99, 100]` at open times `HISTORY_END - 3 * HISTORY_STEP`
   through `HISTORY_END - HISTORY_STEP` (`HISTORY_END = 1710000000000`,
   `HISTORY_STEP = 300000` ms). Reject zero depth. Add negative tests for
   gaps, stale tails, wrong symbols, conflicting duplicates and over-limit
   depth, plus a successful maximum-depth request. See the [fixture translation](crates/adapters/hyperliquid/tests/it/provider.rs).
   The current helper assumes both products. A single-product adapter needs
   equivalent supported-product tests and explicit rejection of the other
   product; record the coverage difference rather than faking a listing.
2. **Execution contract.** Call `run_all_execution_tests(&client, symbol)`
   on a compatible local mock implementing both lower-level traits, or map
   each [§11.1 scenario](#111-contract-tests-per-broker) to a venue-specific
   test when wire IDs, order minimums or trigger flags differ. Verify both
   close directions, partial fills, fee currency, signed slippage, leverage
   limits, missing protection legs, cancellation residuals and spot holds.
3. **Transport and paper.** Inject disconnects during reads and writes, lost
   acknowledgements, 429s, slow consumers and missing bars. Assert bounded
   retries, no duplicate writes and ordered recovery even without a new closed
   bar. Exercise a paper trade with real adapter data from the mock server;
   assert a ledger fill and **zero signed requests**.
4. **Live testnet.** Add a separate `#[ignore]` test for each advertised
   product, pinned to testnet. Require operator authorization, an isolated
   account, sufficient funds and a bounded notional. Record starting inventory
   and orders; reconcile fills, fees and final state independently. Fail on
   residual orders or unexplained exposure. Document any sub-lot remainder.

### 14.4 Capability matrix and qualification record

Every crate directly under `crates/adapters` needs a `contracts.toml` file.
Copy the [Lighter](crates/adapters/lighter/contracts.toml) or
[Hyperliquid](crates/adapters/hyperliquid/contracts.toml) example. Declare
each of `session`, `paper`, `spot`, `perpetual`, `stream`, `fills`, `submission`,
`protection`, `cancel`, `execution` and `recovery`. Use `false` for unavailable
capabilities or `"target:fully::qualified::test_name"` for local evidence.
Use only deterministic local tests. Never name a live test here.

| Target | Test binary |
| --- | --- |
| `lib` | Adapter unit tests |
| `it` | Adapter integration tests in `tests/it/main.rs` |
| `bot` | Bot CLI tests |
| `bot-lib` | Bot library tests |

Optional `feature` and `bot_feature` select the Cargo feature for the
adapter and bot targets respectively. Use `cargo xtask adapters` to validate
all matrices and run their exact tests. `cargo xtask ci` invokes this check.
Missing files, unknown or omitted capabilities, inconsistent declarations,
ignored tests and zero matches fail the check. Each provider needs a session,
stream and at least one product. Submission needs recovery evidence and
execution needs submission, fills and cancellation. The in-memory mock has
no provider session or remote write recovery requirement.

These declarations identify representative tests. Review their assertions
and the rest of the scenarios above before claiming coverage. A successful
matrix does not qualify live trading or enable features at runtime.

Run the local checks below with the actual package name. `cargo xtask ci`
is the workspace gate, not a substitute for the ignored live tests.

```bash
broker=hyperliquid  # replace with the new crate name
cargo fmt --check -p "$broker"
cargo clippy -p "$broker" --all-targets -- -D warnings
cargo test -p "$broker"
cargo xtask roots
cargo xtask layers
```

Record the revision, network, product, pair, mode, tests run, failures,
unsupported capabilities and final inventory/order checks. Mark unrun gates
**unverified**. Keep adapter qualification separate from bot factory wiring,
deployment and the shadow run (§11.4); no test grants mainnet approval.

---

## 15. Reproducible Gap Measurement

The replay gap measures differences between two deterministic traces produced from the same immutable fixture. The comparator records the results in `gap-report.json`. This gate verifies historical execution behavior and supplies evidence for the policy-based shadow qualification in §11.4.

### 15.1 Principle

The historical SampleBot oracle in paper replay and `roboperp-bot` in `replay` mode consume the same immutable fixture and emit a trace in a shared, versioned schema. The comparator aligns the traces and reports matched, mismatched, missing and extra events by category.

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
* The controller contract (`bots`, `bot_events`, HTTP API, whole-settings guards) is reproduced against real PostgreSQL.
* The paper shadow reconciles execution and funding with the Rust policy across a full qualification window. The cutover carries operator sign-off.
