# roboperp-engine

The Rust **Execution Plane** for a trading bot. The [per-bot risk policy](RISK-POLICY.md)
defines current risk behavior. The reproducible replay in `ARCHITECTURE.md` §15
checks historical execution behavior against the NestJS SampleBot baseline.

This Cargo workspace has three main project documents.

- `ARCHITECTURE.md` — architecture, safety invariants, paper model, and the
  reproducible gap-measurement harness.
- `AGENTS.md` — engineering rules (Never crash, pure Rust with confirmed
  exceptions, testing discipline) and the `This repository` layout/checks.
- `STRATEGY-PROPOSAL.md` — the strategy lab, indicator library, strategy
  packages and their phased plan. It drives the next stage of work.

The Hyperliquid execution adapter is implemented on `hypersdk` with a
WebSocket-first transport. See `ARCHITECTURE.md` §11.1.1–§11.1.2 for the
transport policy, the implemented behaviour, and the current open items.

The [pre-mainnet qualification record](RISK-QUALIFICATION.md) holds the testnet
evidence, the known limits of the provider and risk engine, and the cutover
checks. The [daily audit plan](AUDIT-PLAN.md) describes how an agent will review
each trading day from the recorded decisions. The
[PaperBot audit follow-up](PAPERBOT-AUDIT-FOLLOWUP.md) tracks the open findings
from the paper database audit.

## Status and next steps

**Done.** The execution plane runs paper and Hyperliquid testnet with the
shared risk policy, S1–S8 safety, the event-sourced journal and the controller
API. BTC perpetual engineering qualification on testnet is complete
([evidence](RISK-QUALIFICATION.md)). Replay parity with SampleBot is at zero gap.
Phase 0 of the [strategy proposal](STRATEGY-PROPOSAL.md#20-phased-implementation-plan)
is closed, the review inputs are serializable for the audit (PR-D4), and the
Rust side of PB-01 and PB-02 is closed.

**P1-1 through P1-4** are complete. The repository includes the
`domain::strategy` contract, the versioned indicator API, volume propagation,
all 12 Tier 1 indicators and all 17 versioned primitives. The latest run of
`cargo xtask ci` passed, with all 20 SampleBot replay events matched.
[Strategy implementation status](STRATEGY-PROPOSAL.md#phase-1--foundations-in-progress)

**Next, in order.** Each item is one or more single-concern PRs (AGENTS rule 8).

1. **Strategy, Phase 1 (main track).** P1-5 adds the `Strategy` trait,
   activation anchoring, state hashing and checkpoint persistence. P1-6 moves
   EMA/ATR onto that runtime. `cargo xtask gap` must stay at zero throughout.
   [STRATEGY-PROPOSAL §20](STRATEGY-PROPOSAL.md#phase-1--foundations-in-progress)
2. **Audit tracking, alongside Phase 1.** [AUDIT-PLAN](AUDIT-PLAN.md#6-piano-di-implementazione)
   PR-D2 (`audit` crate), PR-D3 (persistence) and PR-D5 (recorder) can start now.
   P1-1 supplies `StepInput` and `Decision` for PR-D6's planned
   `StrategyEvaluated` records. Audit recording is still open. `audit_candles`
   uses the dataset record shape fixed in [STRATEGY-PROPOSAL §24.1](STRATEGY-PROPOSAL.md#241-locked-in-phase-0).
3. **Strategy, Phase 2: lab MVP.** Make the paper runtime feed- and
   clock-injectable, then add `--mode backtest` on content-addressed datasets.
4. **Mainnet readiness, independent of the strategy track.**
   - A real testnet transfer exercising the account guard's daily-loss
     adjustment, then operator sign-off ([cutover review](RISK-QUALIFICATION.md#cutover-review)).
   - PB-04: runtime readiness and freshness publication.
   - PB-03: bot description from the effective mode.
   - PB-05: intent fee and exit provenance on the Rust intent path.
   - [ARCHITECTURE §13](ARCHITECTURE.md#13-implementation-roadmap) Phase 6:
     container image and compose file.
   - [ARCHITECTURE §11.1.2](ARCHITECTURE.md#1112-hyperliquid-status-and-known-limitations):
     the open adapter items.
5. **Node.js follow-ups** in the SampleBot repository: the unchecked Node.js
   items in [PAPERBOT-AUDIT-FOLLOWUP](PAPERBOT-AUDIT-FOLLOWUP.md).

No mainnet order is authorized by any of these steps (AGENTS rule 4).

### Common provider

**Adding a provider?** Start with the [implementation and test checklist](ARCHITECTURE.md#14-checklist-for-adding-a-new-broker).
It lists required methods, shared defaults, fixture values and the evidence
needed for each market. See also the [Hyperliquid testnet results and gaps](ARCHITECTURE.md#1112-hyperliquid-status-and-known-limitations).

Use the [Provider port](crates/exchange-port/src/provider.rs) for market
discovery, data and trading. [Hyperliquid](crates/adapters/hyperliquid/src/adapter/provider.rs)
implements it on the existing WebSocket supervisor. The port is an API, not
a bot startup flag. For example, given `provider: &mut dyn Provider`:

```rust
let markets = provider.pairs(Market::Spot).await?;
let pair = markets.iter().find(|p| p.base == "HYPE" && p.quote == "USDC")
    .ok_or("pair unavailable on this network")?;
provider.select(&pair.symbol).await?;
let connection = provider.details();
let fees = provider.fees().await?;
let carry = provider.carry().await?;
let bars = provider.history(Timeframe("5m".into()), 200, as_of).await?;
```

- Construct execution with `HyperliquidAdapter::new` (initial native perp
  coin, e.g. `BTC`). Use `HyperliquidAdapter::paper` with the public account
  address, chain, canonical symbol, boxed `PaperVenue`, endpoints and connection
  policy for a **keyless** session. Configure the simulator for that exact
  market, size precision, fees and leverage. Its ledger remains the source
  of positions and protective levels. Venue fees are account rates, not
  overrides of the simulator's configured costs.
- Select symbols returned by the catalog (`BTC-PERP`, `HYPE/USDC`). Keep the
  session bound through reconciliation; existing subscriptions keep their
  original symbol. Fees and carry are fractions, not percentages; positive
  hourly funding means longs pay. Cash spot has no funding. History returns
  exactly the requested closed bars before the cutoff or an error, within
  Hyperliquid's latest 5,000 candles. Calendar months are not fixed intervals.
- After risk checks, `set_leverage(requested, strategy_cap)` enforces both
  limits. `trade(Intent::Open(direction), ...)` and `trade(Intent::Close(direction), ...)`
  take the **position** direction, get the book and return a fill and signed
  slippage in bps (positive = adverse). Reconcile partial or ambiguous fills by
  client ID via `execution().find_order_fills`; never blindly repeat a write.
  Use `execution().place_protection` and `protections` for stop/target legs.
- Cash spot closes by selling unlocked inventory, without leverage, shorts
  or native reduce-only position TP/SL. Reject strategies requiring native
  protection when `pair.native_protection` is false. Spot fees in base units
  are converted at each fill price. The margin portfolio view is not a
  valuation of spot holdings. HIP-3 markets are outside the native catalog.

See the [provider qualification gates](ARCHITECTURE.md#111-contract-tests-per-broker)
and [offline dataset](crates/exchange-port/src/contract_tests.rs).

### Hyperliquid adapter quick start

The crate depends on `hypersdk = "0.4"` (workspace; requires Rust 1.94.1+).

```bash
cargo test -p hyperliquid                    # unit + local WebSocket/HTTP integration tests

cargo run -p hyperliquid --example testnet_check      # credentials, agent match, signed noop
cargo run -p hyperliquid --example testnet_ws         # live WebSocket state + BBO
cargo run -p hyperliquid --example testnet_roundtrip  # protected IOC, TP/SL, reduce-only close
cargo run -p hyperliquid --example testnet_cleanup    # cancel all orders + flatten testnet

# Run only the authorized product on an isolated testnet account.
cargo test -p hyperliquid --test it -- --ignored --exact hyperliquid_testnet_roundtrip_places_protects_and_closes
# Requires 15 available spot USDC. A fee remainder below one lot may remain.
cargo test -p hyperliquid --test it -- --ignored --exact provider::hyperliquid_testnet_spot_roundtrip
```

The example programs read `secrets/testnet.key` (`TESTNET_ACCOUNT_ADDRESS`,
optional `TESTNET_AGENT_ADDRESS`, `TESTNET_SECRET`); both ignored tests also
accept the `HYPERLIQUID_TESTNET_ACCOUNT` / `HYPERLIQUID_TESTNET_SECRET`
environment variables. They are testnet-only and never print the key.
Mainnet actions require explicit operator authorization
(`AGENTS.md` rule 4).

## Perpetual bot risk policy

The [shared risk contract](RISK-POLICY.md) defines per-bot sizing, the UTC loss limit, funding accounting and event-driven position review. Use `cargo run -p roboperp-bot -- --mode risk-contract` to inspect it or `--mode risk-review` to evaluate normalized events offline. `cargo run -p roboperp-bot -- --mode paper [--state <path>] [--listen <addr>]` runs the durable event-driven paper risk loop over NDJSON events on stdin (closed candles, signals, book quotes, funding, protection, pause and wakeup timers), persisting state for restart tests. It starts the controller HTTP server by default on `127.0.0.1:8080` (override with `--listen`, `--listen 127.0.0.1:0` for an ephemeral port, or `ROBOPER_CONTROLLER_LISTEN`) exposing `/health`, `/live`, `/start`, `/stop`, `/settings` and `/status.portfolio`.

Run the operational Hyperliquid loop with `cargo run -p roboperp-bot -- --mode exchange --config <path> --start-paused`. Supply `MONGODB_URI` for a replica set, `ROBOPER_HYPERLIQUID_ACCOUNT` and `ROBOPER_HYPERLIQUID_SECRET` through the process environment. The JSON config includes `bot_name`, `network`, `market`, `capital`, `risk`, `portfolio_limits` and the EMA/ATR `strategy`. `--listen` binds the same controller API as paper mode. Pause leaves reconciliation and protection running. [Exchange settings](bin/roboperp-bot/src/exchange_cli.rs)

The [pre-mainnet qualification record](RISK-QUALIFICATION.md) records the testnet evidence; the [checks](#checks) cover the automated tests.

## Checks

```bash
cargo xtask ci          # fmt, clippy, test, roots, layers, gap
cargo xtask gap         # run the parity comparator (writes gap-report.json)
cargo xtask roots       # verify crate-root forbid/deny attributes
cargo xtask layers      # verify dependency layering
cargo xtask corpus      # run the hostile-input sweep
cargo xtask regen       # regenerate both traces (needs ../algo-trading/sampleBot built)
```

The reservation, fencing and takeover tests need an isolated local MongoDB
replica set and run separately:

```bash
MONGODB_URI='mongodb://127.0.0.1:27017/roboperp_risk_test?replicaSet=rs' \
  cargo test --locked --offline -p roboperp-bot --test it -- --ignored
```

The trace schema (`trace/v1`) is defined as `serde` types in
`crates/domain/src/trace.rs` and as a committed JSON Schema in
`crates/domain/schema/trace-v1.schema.json`; a test keeps them in lockstep.

Sample golden traces live under `traces/v1/` and are regenerated with:

```bash
cargo run -p domain --example gen_fixture -- --engine samplebot > traces/v1/samplebot.ndjson
cargo run -p domain --example gen_fixture -- --engine roboperp  > traces/v1/roboperp.ndjson
```
