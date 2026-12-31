# roboperp-engine

The Rust **Execution Plane** for a trading bot. The [per-bot risk policy](RISK-POLICY.md)
defines current risk behavior. The reproducible replay in `ARCHITECTURE.md` §15
checks historical execution behavior against the NestJS SampleBot baseline.

See the [Lighter guide](crates/adapters/lighter/README.md) for paper trading
and the experimental guarded testnet CLI. Live testnet qualification is pending.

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

At startup the paper and exchange adapters derive `/health.description`
from the running mode, Hyperliquid network and market. With PostgreSQL configured,
they publish the same object to `bot.bots.description` alongside `network` and
`execution_mode`. This write leaves editable settings and safety
state intact. If the two-second write is unconfirmed, check the startup log
and compare the stored fields with the live endpoint. Offline paper replays
with custom network labels omit the description.

In exchange mode, `/live` distinguishes a running process from an online
owner. Online requires a heartbeat at most 15 seconds old and an unexpired
lease. `/health` and entry admission also require a venue snapshot at most
30 seconds old. Missing or future timestamps fail these checks. During
startup or when these checks fail, `POST /start` returns HTTP 409 with
`started: false` and leaves the operator pause unchanged. A successful
start still respects the other entry guards. Treat a stored runtime
snapshot as historical and check the live endpoints for current readiness.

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

**P1-1 through P1-6** are complete. The repository includes the
`domain::strategy` contract, the versioned indicator API, volume propagation,
all 12 Tier 1 indicators, all 17 versioned primitives and EMA/ATR running on
the common step runtime in paper, exchange and replay.
[Strategy implementation status](STRATEGY-PROPOSAL.md#phase-1--foundations-done)

**Phase 2 (P2-1 through P2-9)** is complete. The repository includes the
[candle dataset validator](crates/market-data/src/dataset.rs) shared with
audit D6, [historical event ordering](bin/roboperp-bot/src/paper_session/historical.rs)
and the [synthetic quote feed](bin/roboperp-bot/src/paper_session/dataset.rs),
the [offline backtest CLI](#offline-backtest), the
[Hyperliquid simulation profile](#hyperliquid-simulation),
[reports and experiment identity](#backtest-reports),
[paper and backtest parity](#paper-and-backtest-parity),
[locked experiments](#locked-experiments) and the
[Lab job contract](#lab-job-contract) with the read-only `list`, `show` and
`compare` views. The separate Lab project owns the UI.
[Phase 2 deliverables and acceptance tests](STRATEGY-PROPOSAL.md#phase-2--lab-mvp-compiled-strategies-only)

The SampleBot replay is a regression baseline. Confirm suspected reference
errors with independent tests and compare strategy improvements out of sample
under the same costs and execution assumptions. The Phase 3 retrospective of
the compiled Regime Router 15m is recorded in
[research/regime-router-15m-evidence.md](research/regime-router-15m-evidence.md);
both validation windows underperformed flat cash and execution extensions
are deferred.

**PR-D0 through PR-D12** of the [daily audit plan](AUDIT-PLAN.md) are complete:
`roboperp-bot audit day --bot <bot> --day <YYYY-MM-DD>` reads the existing
journal, intents, risk/safety state, allocations, candles and audit records in
read-only mode and writes `bundle.json` (`daily-audit/v1`) plus `summary.md`
under `reports/audit/<bot>/<day>/`. It builds trade timelines, reports
operational incidents and evaluates C01–C15 where the recorded
evidence permits. See [daily audit thresholds](#daily-audit-thresholds). A missing `exit_price_source` produces
`warn` in C08, and a verified failure determines `non_conforme`. The
[audit agent procedure](docs/audit/DAILY-AUDIT-AGENT.md) and the
[example bundles and verified reports](fixtures/audit/README.md) are committed.
The [audit crate](crates/audit/src/lib.rs) provides the record envelope and
types, `AuditSink`, `MemorySink` and the bounded NDJSON spool with persistent
saturation recovery via `AuditGap`.
[AuditStore](crates/telemetry/src/store/audit_store.rs) persists immutable
records and closed candles under an active lease in PostgreSQL.
The last committed sequence per scope is the durable cursor. The current
owner can recover older unconfirmed records as `late` rows without
advancing that cursor. The [recorder](bin/roboperp-bot/src/recorder.rs)
tracks startup, controller commands, accepted configuration changes, closed
candles, strategy decisions, risk reviews, execution and operational changes.
The daily bundle includes gaps that overlap the window.

The [decision replay](bin/roboperp-bot/src/audit/bundle/replay.rs) compares
operational evaluations with observed entry candles (C01), reruns EMA/ATR
and regime router steps from archived state (C02), and reruns the recorded
entry and open-position risk reviews (C03). It uses the committed log in
sequence order. Warmup and recovery steps rebuild state without adding
operational evaluations. A missing input or an unsupported version interrupts
strategy replay until a verified state is available. The `conformance` section
identifies discrepancies by record and lists unavailable and omitted reviews.
The recorder retains full reviews. Imported `hold_summary` records with
omitted inputs make risk coverage partial.

For C09 the perpetual exchange runtime samples venue positions every 15
minutes, pages through fills and refreshes the previous 24 hours of funding.
It stores immutable, account-scoped intervals in `audit_venue_history`.
The report reads this collection offline. It needs an anchor before the
window, continuous fill and funding coverage through the cutoff and a
current journal funding watermark. Run the report after the first sample
covering the cutoff. Gaps over 24 hours require a fresh anchor. Missing
coverage yields `not_evaluable`. Paper runs exclude C09.

For each blocked entry or portfolio review, `missed` contains a labeled
estimate. The [estimator](bin/roboperp-bot/src/audit/bundle/missed.rs)
uses the approved plan when present, otherwise the recorded ask for longs
or bid for shorts. It follows the shortest observed candle interval, starting
with the first whole candle after the decision. It prefers audit observations
and falls back to cached candles. The first touch wins, with stop priority
when both levels occur in one candle. Missing or conflicting data can make
the estimate unavailable. Gross R excludes fees, funding and exit slippage.
Estimates never change realized results or the compliance verdict.

The [history reader](bin/roboperp-bot/src/audit/history.rs) looks for
`YYYY-MM-DD/bundle.json` in sibling directories under the parent of the
output directory, including when using `--out`. It compares prior full UTC
days for the same bot, network, mode and market. Metrics include daily P&L,
mean entry slippage in basis points for trades opened that day, blocks by
reason and incidents by class. Numeric differences are current minus prior
and are omitted for partial windows. Missing metrics remain unknown.

**Next, in order.** Each item is one or more single-concern PRs (AGENTS rule 8).

1. **Mainnet readiness, independent of the strategy track.**
   - A real testnet transfer exercising the account guard's daily-loss
     adjustment, then operator sign-off ([cutover review](RISK-QUALIFICATION.md#cutover-review)).
   - [Phase 6](ARCHITECTURE.md#13-implementation-roadmap) deployment verification and operator-signed cutover.
   - [ARCHITECTURE §11.1.2](ARCHITECTURE.md#1112-hyperliquid-status-and-known-limitations):
     the open adapter items.
2. **Optional lab experiments with existing indicators.** Compare separately
   identified EmaAtrPullback filter variants against the baseline under the
   same costs and execution assumptions
   ([Phase 3](STRATEGY-PROPOSAL.md#phase-3--regime-router-15m-compiled-and-evaluated)).
3. **Node.js follow-ups** in the SampleBot repository: the unchecked Node.js
   items in [PAPERBOT-AUDIT-FOLLOWUP](PAPERBOT-AUDIT-FOLLOWUP.md).

No mainnet order is authorized by any of these steps (AGENTS rule 4).

### Offline backtest

Historical source files can be kept under `datasets/`, which is ignored by
Git. The local `datasets/binance-btcusdt-1m/` directory holds Binance USD-M
BTCUSDT perpetual one-minute ZIP archives and their provider SHA-256 checksum
files. Monthly archives cover October 2022 through November 2026; daily
archives cover December 1–21, 2026. Data is from [Binance Public Data](https://github.com/binance/binance-public-data/).
Review the provider's usage terms before redistributing it. These are Binance
prices, not Hyperliquid prices, and contain no funding history. The raw ZIPs
are not in the backtest dataset format; conversion and validation are needed
before use. The versioned synthetic example below remains available for tests
without downloading market data.

Run the [synthetic example](bin/roboperp-bot/tests/fixtures/common/job.json) from the repository root with dependencies cached.

```sh
example=bin/roboperp-bot/tests/fixtures/common
cargo run --offline -q -p roboperp-bot -- --mode backtest \
  --config "$example/job.json" --dataset "$example/dataset"
```

The [common profile](bin/roboperp-bot/src/backtest.rs) runs the compiled
`ema-atr-pullback` strategy with the paper risk engine, synthetic books,
protected IOC entries and static protection. It uses no credentials, exchange
connection, controller server or database. The network label selects dataset
rows. Use the same costs, risk limits and quote settings across comparisons.
An optional `strategy_exit` object configures the paper EMA-crossover exit;
its timeframe must be present in the dataset and its parameters are bound to
the experiment identity and fill-model label.

The panel runs its backtests through the [controller](docs/CONTROLLER.md#backtests),
which writes such a job and its dataset with the `lighter` profile. That profile
applies the hourly funding rates named by `funding` in the manifest and refuses
a dataset that lacks one.

- Pin `dataset_sha256` independently of the dataset directory. The [dataset
  contract](STRATEGY-PROPOSAL.md#132-data) requires continuous primary, trend
  and 5m coverage. All timestamps are Unix milliseconds.
- Include warmup in `range`. Set `activation_open_ms` to the opening time of
  the first primary candle to evaluate. The history counts include bars closed
  at that candle's close. Supply `anchor` to check the exact primary and
  secondary cursors, or omit it and record the resolved anchor from the result.
- Each stdout line is JSON. Accept the run only on exit code zero with a final
  `backtest_result`. Earlier `backtest_event` lines can survive a failed run.
  The example produces three decisions and one simulated entry. The final
  record includes the strategy identity, checkpoint hash, journal, outstanding
  signal and open exposure. The cutoff never forces liquidation.
- The common profile has Basic evidence. Historical funding is unavailable,
  so net results are marked incomplete. Outstanding funding can block entries
  under the shared paper accounting rules.

### Regime Router 15m

The [compiled router](crates/strategies/src/regime_router.rs) is available in
offline backtests and locked experiments. Use `strategy_id` set to
`regime-router-15m`, `strategy` set to `{"stop_scale":1}` and
`entry_interval_ms` set to 900000. Supply continuous 5m and 15m OHLCV,
including 191 closed 15m bars before activation. Decisions report the regime,
module, indicators and reasons. Closed trades are grouped by entry regime.

The [Phase 3 plan](research/regime-router-15m-plan.json) uses the explicit
`common-zero-funding` profile for a retrospective test. Synthetic hourly
settlements keep paper accounting running. Results carry
`funding=assumed_zero` and `net_results_complete=false`, which blocks
qualification. See the [experiment report](research/regime-router-15m-evidence.md)
for execution assumptions, limitations and reproduction steps.

### Backtest reports

The final record binds the [report](bin/roboperp-bot/src/backtest/report.rs)
to the canonical `experiment_spec` and scoring window. The spec includes the
resolved activation, strategy hashes, engine version, dataset digest, risk
policy, instrument, quote, fill and cost models. This deterministic CLI
uses no seeds or qualification gates. Bump the backtest version when
simulation semantics change.

- `experiment_hash` is SHA-256 of RFC 8785 canonical JSON. `window_hash`
  hashes the object containing `experiment_hash` and `scoring`.
- `trace_sha256` covers the preceding NDJSON bytes including newlines.
  Recompute `result_hash` from the canonical final record after removing
  `result_hash` and the optional `engine_version_mismatch`. Pass
  `--compare-engine '<baseline version>'` with the baseline's
  `experiment_spec.engine_version` to flag drift.
- Scoring starts flat at activation. The equity curve samples each observed
  5m close, opening book, execution, settlement and cutoff. The newest market
  timestamp wins, with the opening midpoint preferred on ties. Late payments
  update the report at settlement time without changing earlier decisions.
  Exposure is the fraction of scored time in position. Drawdown is a fraction
  of peak marked equity.
- Each trade's net includes marked residual exposure and deducts fees and
  paid funding. Slippage is already in fill prices. R divides net by initial
  stop distance times filled size. MAE and MFE are nonnegative price distances
  from entry using fills, fully held observed 5m bars and any residual mark.
  Trigger-bar extrema are excluded because intrabar ordering is unknown.
- Only closed trades contribute to win rate, mean R and profit factor
  (net gains divided by absolute net losses). Undefined ratios are null.
  The built-in strategy has one module and supplies no regime label.
  Treat all net metrics as provisional unless `net_results_complete` is true.

Add `--resources` to emit a separate stderr record with elapsed microseconds,
Linux peak RSS in KiB (null when unavailable), job plus manifest and declared
file sizes, and stdout bytes. A failed write or failed allocation can leave
partial output. Require a successful exit and the final record even if the
process was killed before it could report resource use. Daily input batches
and streamed events avoid retaining the trace. Memory still grows with the
journal and sampled equity curve.

Run the fixed synthetic three-day benchmark with 864 primary and 288 trend bars.

```sh
cargo test -p roboperp-bot --test it backtest::benchmark_three_days -- --nocapture
```

One Linux debug run took 2.23 s with 28,532 KiB peak RSS, 286,264 input
bytes and 590,492 output bytes. The dataset digest was
`c1f434c07d0d1fb0e2f3155f4531e5b9c575e1a8dfe5ebb06c5db2acbfb24094`.
This measurement covers the backtest process on synthetic data. Job limits
remain unset pending measurements on larger, trade-heavy datasets.

### Paper and backtest parity

Run the [end-to-end comparison](bin/roboperp-bot/tests/it/backtest/parity.rs)
on the synthetic Hyperliquid fixture.

```sh
cargo test -p roboperp-bot --test it backtest::parity
```

The test drives `PaperSession::dispatch` one observation at a time with fixed
books, fixture candles, a late funding rate and explicit clock deadlines.
It compares the backtest CLI and captured replay against that trace. The
first mismatch identifies the row and field, including nested fills.
Checks include the generated EMA/ATR decisions, actions, timers, payments,
journal, remaining position and final strategy checkpoint hash.

Use `PaperSession::with_activation` for this ordering in the Rust API.
Feed secondary candles before primary closes and supply books separately.
Advance the event clock to publication time before dispatching a settled rate.
Activated sessions reject injected signals. The regular paper CLI retains its
quote-driven behavior. This synthetic test covers the shared session and
simulator. Live venue parity requires recorded market inputs.

The test restores paper state between signal and book, after entry, and
after the stop before funding arrives. Resume with the same activation and
strategy settings. New snapshots include pending decisions and the synthetic
order counter. Older snapshots can recover the largest recorded fill ID,
but cannot reconstruct IDs consumed by scans without fills.

### Hyperliquid simulation

Run the [offline Hyperliquid example](bin/roboperp-bot/tests/fixtures/hyperliquid/job.json)
with synthetic data. It simulates a stop at settlement and a funding rate
delivered one minute later.

```sh
example=bin/roboperp-bot/tests/fixtures/hyperliquid
cargo run --offline -q -p roboperp-bot -- --mode backtest \
  --config "$example/job.json" --dataset "$example/dataset"
```

Set `profile` to `hyperliquid` and pin a [manifest](bin/roboperp-bot/tests/fixtures/hyperliquid/dataset/manifest.json)
with a `hyperliquid` section. The fee tier, taker fee in basis points, size
precision, leverage limit, minimum order value and maximum order size belong
to that dataset. The job must match these rules. Supply the minimum tick
as `tick_size`. The simulator also applies the price-dependent
[perpetual tick rules](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/tick-and-lot-size).
Each synthetic book side is capped at the maximum order size. Protection
triggers round by closing side and simulated protective fills round adversely
after slippage. Fees use the executed notional.

Store [hourly observations](bin/roboperp-bot/tests/fixtures/hyperliquid/dataset/testnet.perp.BTC.sample.funding.2027-01-15.ndjson)
in UTC settlement-day files with raw SHA-256 digests in the manifest.
Use Unix milliseconds, a signed fractional hourly rate and an oracle price,
each with its own observation time. The shared paper engine applies
[funding](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding)
when both observations are available, to the position held immediately
before the hour. A positive payment is a debit. Forecasts and trade closes
cannot replace missing inputs.

Missing evidence during exposure fails the run by default. For exploration,
set `exploratory` to `true` to receive `funding_gaps` and incomplete net
results. A missing input can be represented by `null` or an absent hourly row.
Invalid digests and conflicting rules always fail. The profile retains
Basic evidence quality because the books are simulated. Funding completeness
alone does not qualify a strategy for trading.

### Locked experiments

The offline lab runs a fixed EMA/ATR or Regime Router candidate through training, one or more
walk-forward windows and one final holdout. To run the synthetic example with
temporary datasets and independent CLI processes, use

```sh
cargo test -p roboperp-bot --test it backtest::lab
```

For a project, use a dedicated writable dataset directory. Once a plan is
locked there, ordinary `--mode backtest` runs on that directory are blocked.
Keep the manifest, data and `.roboperp-lab.ndjson` together. The append-only
history records locked plans, attempt starts, scores, failures, denied
transitions and disclosures. Rejected plan files are identified by their
SHA-256 digest to avoid logging arbitrary input. The checksum chain detects
accidental edits. Someone with local filesystem access can copy raw data,
replace the history or remove it. The lab cannot attest to earlier work
outside that history.

Create `plan.json` with these five required fields. The
[test fixture builder](bin/roboperp-bot/tests/it/backtest/lab.rs) shows
the complete synthetic data preparation and plan.

| Field | Contents |
| --- | --- |
| `training` | A complete strict [backtest job](#offline-backtest) pinned to the full project manifest. Its range and activation describe training only. |
| `validation` | A nonempty array of windows, each with integer `warmup_start`, `start` and `end` in UTC Unix milliseconds. |
| `holdout` | One later window with the same three fields. |
| `gates` | Positive integer `min_duration_ms` and `min_closed_trades`, plus decimal fractions `max_drawdown`, `min_excess_return` and `min_stress_return`. |
| `stress` | Absolute values for higher `fee_bps`, `spread_bps` and `exit_slippage_bps`, smaller per-side `depth` in base units, and `lower_stop_atr` and `upper_stop_atr` bracketing the configured stop multiple. |

Scoring windows must be ordered and disjoint. Earlier warmup is excluded
from scoring. Each replay starts flat with the same capital and resolves its
own candle anchor. A reserved holdout cannot become development data or
supply warmup for another disjoint holdout. The manifest is verified before
simulation. Verification checks file integrity across the entire dataset
without publishing holdout scores.

```sh
cargo build --offline -p roboperp-bot
bot=target/debug/roboperp-bot
project=datasets/my-study
"$bot" --mode lab --dataset "$project" --action lock --config plan.json
# Use the id returned by lock for subsequent actions.
id='<experiment SHA-256>'
"$bot" --mode lab --dataset "$project" --action validate --id "$id"
"$bot" --mode lab --dataset "$project" --action status --id "$id"
# Select the finalist after reviewing validation evidence.
"$bot" --mode lab --dataset "$project" --action freeze --id "$id"
"$bot" --mode lab --dataset "$project" --action holdout --id "$id"
```

Only `lock` accepts a plan. The ID covers the plan, strategy and engine
versions, data identity, costs, gates and scoring convention. A changed
configuration needs its own lock. Every window compares marked net return
with cash held flat at zero return under the same starting conditions.
The lab reruns each cost, depth and neighboring stop scenario separately.
It checks duration, closed sample size, funding coverage and peak drawdown
in every case. The candidate must meet the excess-return threshold and the
six variants must meet the stress threshold. Reports show results per
window and module. EMA/ATR supplies no regime label.

Read the returned `phase` and case-level `failures`. A completed evaluation
can exit successfully with a failed gate. Only `validated` can advance
to `frozen`. Freezing reserves the holdout across competing revisions.
The lab records `disclosed` before evaluation, so a failed run or crash
still consumes the holdout. A passing finalist earns only lab qualification.
The current simulated books provide Basic evidence. Paper qualification
remains false, and the common profile lacks complete funding evidence.

### Lab job contract

Ferrobot owns the simulation, canonical IDs, locks and project history. The
separate **Lab** application invokes the Rust executable locally. It needs
the executable and dataset paths, with no bot connection or exchange credentials.
Use the same dataset directory from both clients.

```sh
"$bot" --mode lab --dataset "$project" --action lock --config - < plan.json
"$bot" --mode lab --dataset "$project" --action list
"$bot" --mode lab --dataset "$project" --action show --id "$id"
"$bot" --mode lab --dataset "$project" --action compare --id "$id" --against "$other"
```

Pass a UTF-8 plan verbatim on stdin for `--config -`. Send an argument
vector directly to the executable. Only the server selects the executable
and project paths. Use the existing `validate`, `freeze` and `holdout`
actions above with the returned ID. Each successful command emits one JSON
object. A nonzero exit means the client should refresh state before deciding
what to do. Never retry a disclosure automatically.

The three read-only actions return `schema: "lab-view/v1"` and read the
verified history without running a job.

| Action | Response |
| --- | --- |
| `list` | `experiments` ordered by latest recorded transition, newest first. An unused project returns an empty list. |
| `show` | `experiment`, original locked `spec`, `validation` and `holdout`. Absent results are null. Each case retains the CLI result and window hashes. |
| `compare` | `left` and `right` each contain an experiment summary and only its validation windows. `compatible` is false when validation is missing or evaluation conditions differ. `differences` lists the affected paths. |

Strategy choices may differ. The engine compares all other locked fields,
including engine version, periods, dataset identity, capital, risk, costs,
gates and stress settings. Summaries expose `phase`, `locked`, `attempts`,
`holdout_disclosed`, `blocked_reason` and `next_action`. Only offer the
action returned by Rust. Rust checks it again under the project lock.
A comparison never requests or returns holdout scores.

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

## Container deployment

The [Dockerfile](Dockerfile) builds the locked release binary. The
[Compose services](compose.yaml) share one non-root image. The default
service runs the deterministic replay offline and exits. Neither offline
service receives credentials or exposes a port.

```sh
docker compose build replay
docker compose run --rm -T replay > /tmp/roboperp-replay.ndjson
cmp traces/v1/roboperp.ndjson /tmp/roboperp-replay.ndjson
docker compose -p roboperp-example run --rm -T paper < deploy/paper.example.ndjson
```

The [paper example](deploy/paper.example.ndjson) opens a simulated position
and triggers its stop. Use a fresh project name for each independent run.
Reusing a project resumes its `paper-state` volume. Use `run -T` for the
NDJSON stream and close stdin to finish the session.

### Optional testnet instance

Only start this service during an authorized testnet session. The exchange
loop starts with new entries paused. Reconciliation, protection and
risk-reducing orders can still run. The profile pins Hyperliquid testnet.
The runtime rejects a mismatch between the deployment and the configuration
before reading credentials.

1. Choose a unique project, bot ID, controller port and instance directory
   in a local environment file using [.env.example](.env.example). Keep
   one executor per allocation. Never put keys or URIs in this file.
2. Place an operator-reviewed `exchange.json` in the instance directory.
   [The example](deploy/exchange.example.json) illustrates the schema.
   Match `bot_name` to `BOT_ID` and review all limits, costs and strategy
   parameters before startup.
3. Provision local single-line files named `account`, `agent-key` and
   `database-url` there. Use the testnet account and its agent key, and a
   PostgreSQL URI with a database name reachable from the container. Prepare
   that [database](#execution-database) first.
   Protect the directory and make all four files readable by container UID
   10001. Compose mounts the files under `/run/secrets`. The exchange CLI
   accepts either each credential variable or its `_FILE` form and rejects
   ambiguous sources.
4. Validate with `docker compose --env-file .env --profile testnet config --quiet`.
   After authorization and the local build, use
   `docker compose --env-file .env up -d testnet`. Check `/live` and
   `/health` on the configured loopback port before any operator action.
   Keep the controller network private. The separate `exchange-state`
   volume retains the audit spool. Use `docker compose --env-file .env stop testnet`
   for SIGINT shutdown and preserve the volume across restarts.

Signed Hyperliquid connections share a nonce allocator within a process.
A second process using the same network and signer fails at startup while
the first holds the file lock. Compose shares the named volume
`roboperp-signer-locks` across projects on one Docker engine. Native runs
use `roboperp-signer-locks` under the system temporary directory by default.
Set `ROBOPER_SIGNER_LOCK_DIR` to a common writable directory with file locking
and exclude it from automatic cleanup. Keep lock files in place. The OS
releases each lock when its last handle closes. Use distinct signers for
hosts or containers without shared locks, including mixed native and Docker
deployments with separate directories.

## Execution database

Exchange mode, the audit recorder and `roboperp-bot audit` share one PostgreSQL
database (16 or newer). It holds execution state only; the LabController panel keeps
its own database. All tables live in the `bot` schema and `bot_id` is the
`BOT_ID` of the instance, so give every bot a distinct one.

1. Create the schema with a role that may create objects. Repeat after each
   upgrade, before starting the bots. Migrations already applied are skipped.
   `ROBOPER_DATABASE_MIGRATION_URL_FILE` is accepted too.

   ```bash
   ROBOPER_DATABASE_MIGRATION_URL='postgres://owner@127.0.0.1:5432/ferrobot' roboperp-bot migrate
   ```

2. Apply [the roles](deploy/postgres-roles.sql) with the same role. A login in
   `roboperp_bot` can run a bot but cannot change recorded audit evidence. A
   login in `roboperp_auditor` can only read, which is enough for the audit.
3. Pass that login to the bot as `ROBOPER_DATABASE_URL`. Outside the local host
   add `sslmode=verify-full`, because the default accepts an unencrypted
   connection.

Bots check the schema and never change it. Exchange mode refuses to start on
an outdated schema. Paper mode keeps running, reports `audit_unavailable` and
blocks new entries. The account risk guard works only between bots that use
the same database. Data from the earlier MongoDB store is not imported.

## Perpetual bot risk policy

The [shared risk contract](RISK-POLICY.md) defines per-bot sizing, the UTC loss limit, funding accounting and event-driven position review. Use `cargo run -p roboperp-bot -- --mode risk-contract` to inspect it or `--mode risk-review` to evaluate normalized events offline. `cargo run -p roboperp-bot -- --mode paper [--state <path>] [--listen <addr>]` runs the durable event-driven paper risk loop over NDJSON events on stdin (closed candles, signals, book quotes, funding, protection, pause and wakeup timers), persisting state for restart tests. It starts the controller HTTP server by default on `127.0.0.1:8080` (override with `--listen`, `--listen 127.0.0.1:0` for an ephemeral port, or `ROBOPER_CONTROLLER_LISTEN`) exposing `/health`, `/live`, `/start`, `/stop`, `/settings` and `/status.portfolio`.

Paper `start` events may optionally include `"strategy_exit":{"fast_period":1,"slow_period":2,"interval_ms":300000}` for adverse EMA-crossover exits. The interval must be a positive multiple of five minutes, the slow period must exceed the fast period and be below 500, and continuous closed candles for that interval must be supplied. Entries are blocked with `strategy_exit_warmup` until the required history is current. The first subsequent book at the current observation time executes the exit after risk and protection checks; partial fills preserve the residual and can resume from a validated state snapshot. Strategy exits remain available while entries are paused. The daily audit replays the recorded crossover inputs and decision. Legacy pending exits without recorded inputs, or evaluations exceeding the audit record size limit, retain an explicit `strategy_exit_replay_unavailable` gap.

Run the operational Hyperliquid loop with `cargo run -p roboperp-bot -- --mode exchange --config <path> --start-paused`. Prepare the [database](#execution-database), then supply `ROBOPER_DATABASE_URL`, `ROBOPER_HYPERLIQUID_ACCOUNT` and `ROBOPER_HYPERLIQUID_SECRET` through the process environment. The JSON config includes `bot_name`, `network`, `market`, `capital`, `risk`, `portfolio_limits` and the EMA/ATR `strategy`. `--listen` binds the same controller API as paper mode. Pause leaves reconciliation and protection running. [Exchange settings](bin/roboperp-bot/src/exchange_cli.rs)

In exchange mode, `/live` distinguishes a running process from an online
owner. Online requires a heartbeat at most 15 seconds old and an unexpired
lease. `/health` and entry admission also require a venue snapshot at most
30 seconds old. Missing or future timestamps fail these checks. During
startup or when these checks fail, `POST /start` returns HTTP 409 with
`started: false` and leaves the operator pause unchanged. A successful
start still respects the other entry guards. Treat a stored runtime
snapshot as historical and check the live endpoints for current readiness.

The [pre-mainnet qualification record](RISK-QUALIFICATION.md) records the testnet evidence; the [checks](#checks) cover the automated tests.

## Entry intents and exit evidence

Paper snapshots saved with `--state` include `entry_intents` keyed by trade ID.
Each simulated open and its intent share the order ID through the fill record,
the journal event ID, executed quantity, price and fee. A full close marks the
intent closed. A reduction keeps it active. Restore checks recorded fills
against their journal opens and leaves missing historical intents absent.
Exchange mode stores its entry intents in the fenced safety checkpoint.

New reductions and closes carry `exit_evidence` in the journal and the daily
audit trade timeline. It records the quote source, client and order IDs,
available trade IDs, trigger candle availability and the funding coverage
cutoff at execution. Exchange protection fills use a fill-derived quote.
Paper IOC executions have an order ID and no separate trade ID. A missing
trigger candle is a gap for OHLC exits only. Funding coverage that ends before
the journal timestamp is flagged even if a later settlement closes the gap.
Paper strategy exits record `strategy_candle_close` separately from the IOC
fill; that timestamp identifies the decision boundary and is not an OHLC fill
price or a complete copy of the decision candle.

## Optional daily audit automation

`roboperp-bot audit daily --bot <bot>` selects the previous calendar day at
invocation in UTC. It uses the same read-only sources, history and output
paths as `audit day`. It accepts `--network`, `--mode` and the
[thresholds](#daily-audit-thresholds). Date, range and output overrides
are rejected. No order, bot change or automatic remediation is performed.

The [user crontab template](docs/audit/daily.crontab) is disabled by default.
It runs at 00:15 on a host whose **cron daemon runs in UTC**. Setting the
job's environment timezone alone may leave the schedule on local time.

1. Use a dedicated account with a private persistent working directory
   `/var/lib/roboperp-audit` (0700) and the binary at
   `/usr/local/bin/roboperp-bot`. Install `flock` and GNU `timeout`.
   Provision `/etc/roboperp/audit-uri` as a protected file readable by that
   account, with a single newline-terminated PostgreSQL URI including the
   database and read-only access. Keep credentials out of the crontab.
2. Configure cron mail delivery and route the local `audit-operator` alias
   to the operator. Replace the example bot, network and mode and add the
   approved thresholds. Use a separate working directory per concurrent job.
   Validate the edited template with `crontab -n <file>` on Debian and
   merge it into the dedicated account's crontab when ready.
3. Check delivery after the first run. Cron mails the JSON result with
   bot, UTC date, verdict and relative file paths, including adverse verdicts.
   A failed run, lock conflict or 30-minute timeout produces an error notice.
   Discard stale or partial files on failure. Monitor missing mail separately
   because cron cannot report its own downtime or a broken mail route.

For a missed day, run `audit day --bot <bot> --day <YYYY-MM-DD>` in the
same working directory with the same scope and limits outside the scheduled
run. Cron does not backfill. Follow the [agent procedure](docs/audit/DAILY-AUDIT-AGENT.md)
for the separate interpretive `report.md` and refresh it after any rerun.

## Daily audit thresholds

Use the approved limits for the audit window with `roboperp-bot audit day`.
Each flag is optional. Missing thresholds or observations leave the affected
check `not_evaluable` unless the evidence already demonstrates a violation.

| Flag | Check | Unit |
| --- | --- | --- |
| `--protection-window-ms` | C06, fill to verified protection | Positive milliseconds |
| `--max-reconnects` | C11, adapter reconnects | Count per window |
| `--max-http-fallbacks` | C11, HTTP fallbacks | Count per window |

The [operational report](bin/roboperp-bot/src/audit/bundle/tracking.rs)
orders records by sequence. It uses recorder time for membership in
`[from, to)` and nearest-rank p50 and p95 latencies. Trade timelines retain
both recording and observation times. The recorded time of a reconciled fill
includes any delay in discovering it. A record at the end boundary only
serves as evidence of log continuity. Late records remain separate.

Each exchange review publishes the same `connectionHealth` snapshot to
`/health` and `bots.connectionHealth`, including during reconciliation failures.
It includes the sample time, WebSocket status, cumulative session counters,
pending requests and a typed `lastError` without raw response text.
The recorder emits `connection_observed` on connection transitions, error
category changes, HTTP fallback or clock alarm increments and on the first
review after a minute without a sample. Its `snapshot` holds session totals.
The outer reconnect, fallback and alarm fields remain deltas for reports.
Counts are attributed to the sample time. Older logs and offline paper runs
can lack these samples. A null count means that evidence is unavailable.

## Audit recorder

Exchange mode starts the recorder automatically. Paper mode enables it when
`ROBOPER_DATABASE_URL` or `ROBOPER_AUDIT_DIR` is set. Leave both unset for deterministic
offline paper runs. Use a migrated [database](#execution-database) and place
`ROBOPER_AUDIT_DIR` on persistent storage (default `./audit-spool`). Keep the
same directory across restarts. A directory alone exercises offline spooling
and keeps new entries blocked until a lease can be verified.

The [decision recorder](bin/roboperp-bot/src/recorder/decisions.rs) captures
strategy inputs, parameters, decisions (including no signal) and state hashes
during warmup, recovery and live evaluation. It saves the canonical starting
state at activation, on a new UTC candle day and after a discontinuity.
Risk records include entry and exit reviews and, in exchange mode, portfolio
guard decisions. The store commits closed candles to `audit_candles` in the
same transaction as the observation. Paper candles without measured volume
use the strategy's zero fallback in a separate `paper_no_volume` stream.

The [operational recorder](bin/roboperp-bot/src/recorder/operations.rs)
links IOC submissions and outcomes by client order ID and trade. A lost
acknowledgement can produce an ambiguous outcome followed by a confirmed
fill for the same order. Count submissions separately from outcomes.
Protection changes include the generation, trigger prices, quantity and
verification flag. The recorder tracks committed intent transitions,
exchange reconciliation, entry readiness and classified venue failures.
It stores typed cause codes to keep raw venue responses out of the log.

The store projects these seven types and `connection_observed` into `bot_events` in the same
transaction as the audit record. Use `payload.record_id` for the audit
link and `payload.trade_id` for trade-specific events. Replaying a committed
record after a lost database response leaves a single projection.

The worker accepts up to 2,048 pending messages. It bounds database operations
at two seconds and writes unconfirmed records to a per-scope NDJSON spool
(up to 10,000 records or 64 MiB). A lease lasts 30 seconds. The worker retries
the oldest pending record first. During startup, lease expiry or a loss of
audit coverage, `/health` reports `audit_unavailable` and new entries stay
blocked. Operator play cannot override this condition. Position protection
continues independently. A missing clean shutdown produces an `AuditGap`
on recovery even if sequence numbers are contiguous.

Monitor `health.audit` for availability, the last write latency, spool count,
age, bytes, remaining spool budget and bytes recorded this session on the
current UTC day. The budget measures capacity under the configured spool cap.
Provision disk and alert on backlog growth before enabling a workload.

The recorder stores the account as a digest. Command reasons use the codes
`maintenance`, `operator`, `manual`, `emergency`, `risk_limit`, `controller_stop`
or `test`. Other text becomes `redacted`. Client actor claims are omitted.
Settings changes retain hashes and numeric differences from an explicit
allowlist. Protect the spool as operational data.

## Bot controller

`roboperp-controller` starts, pauses, stops and watches one bot process per bot,
on paper or on Hyperliquid testnet with the encrypted API keys of its users, and returns their trades and results. The LabController panel is its
only client. See [the controller guide](docs/CONTROLLER.md) for setup, limits
and the HTTP API.

## Checks

```bash
cargo xtask ci          # fmt, clippy, test, roots, layers, gap (off Linux: without roboperp-mcp, reported as PARTIAL)
cargo xtask gap         # run the parity comparator (writes gap-report.json)
cargo xtask roots       # verify crate-root forbid/deny attributes
cargo xtask layers      # verify dependency layering
cargo xtask corpus      # run the hostile-input sweep
cargo xtask regen       # regenerate both traces (needs ../algo-trading/sampleBot built)
```

The audit persistence, reservation, fencing and takeover tests need a disposable
PostgreSQL 16 or newer database and run separately. They create the schema and the
roles from `deploy/postgres-roles.sql`, and never read `ROBOPER_DATABASE_URL`:

```bash
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_test' \
  cargo test --locked --offline -p roboperp-bot --test it -- --ignored --test-threads=1
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_test' \
  cargo test --locked --offline -p telemetry --test it -- --ignored
cargo build --locked --offline -p roboperp-bot   # launched by the next one
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_test' \
  cargo test --locked --offline -p roboperp-controller --test it -- --ignored
```

The trace schema (`trace/v1`) is defined as `serde` types in
`crates/domain/src/trace.rs` and as a committed JSON Schema in
`crates/domain/schema/trace-v1.schema.json`; a test keeps them in lockstep.

Sample golden traces live under `traces/v1/` and are regenerated with:

```bash
cargo run -p domain --example gen_fixture -- --engine samplebot > traces/v1/samplebot.ndjson
cargo run -p domain --example gen_fixture -- --engine roboperp  > traces/v1/roboperp.ndjson
```
