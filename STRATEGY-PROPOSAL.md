# Proposal: Strategy Lab, Indicator Library, Strategy Packages and Rule DSL

**Status.** Revision 3 refines the Phase 2 plan under the accepted Revision 2 architecture. Phase 0, P1-1 through P1-6 and P2-1 through P2-9 are complete. The Phase 3 Regime Router retrospective is recorded; execution extensions are deferred. [Implementation status](#phase-2--lab-mvp-compiled-strategies-only)

**Revision 2 changes:** the target is now a *strategy lab* (backtest and experiment environment) that runs the same Rust engine as the bot, with three strategy levels (parameters/composition packages, rule DSL, compiled Rust). Strategies use an explicit deterministic `step` state model instead of stateless window recomputation. Numeric and temporal semantics, action semantics, package compatibility, trust and qualification are now specified. The full starting indicator catalogue is in §9. The phases are reordered: lab and evidence come first, the DSL comes last.

## 1. Purpose

The end state is:

1. A **strategy lab**, driven from the separate Lab application, where strategies are authored, backtested, compared and qualified.
2. Strategies validated in the lab are **exported as immutable packages** and **imported into a bot without rebuilding it**, provided they only use building blocks the bot binary already contains.
3. Strategies or building blocks that need new logic are **implemented in Rust** and shipped with a new bot release. Once released, they become available to the lab for packaging.
4. Lab and bot run **the same Rust engine**, so tested behaviour and live behaviour cannot diverge.

A strategy, of any origin, is a **deterministic step function** over closed candles, explicit strategy state, trade context and validated parameters:

```text
step(state, closed candle, evaluation context, parameters) -> (state', decision)
```

The strategy never places orders, sizes positions, changes risk limits or bypasses safety. It proposes neutral actions; `risk-engine`, `safety` and the execution adapter decide and execute.

## 2. Executive summary

- **Lab first.** The first user-visible deliverable is a backtest/lab that runs the bot's Rust engine (strategy runtime + `paper-venue` fill model) through a `backtest` mode, invoked by Lab. The GUI is TypeScript; evaluation is never reimplemented in TypeScript.
- **Three strategy levels, one runtime:**
  - **L1, parameters and composition packages.** Choose and combine compiled blocks (regime classifiers, entry modules, exit/protection policies) and set their parameters. No rebuild needed.
  - **L2, rule DSL packages.** Declarative typed rules over library indicators and primitives. No rebuild needed. Built last, after real strategies have shown which primitives are needed.
  - **L3, compiled Rust.** New blocks, indicators and primitives. Needs a bot release; afterwards they are usable from L1/L2.
- **Explicit state, deterministic replay.** Strategy state is typed, serializable and hashed. It is rebuilt by a deterministic fold from a pinned anchor and checkpointed in the journal. Window recomputation, as used by the current EMA/ATR parity strategy, is one special case: the state is a bounded ring buffer.
- **A versioned, first-class indicator library** with exact formulas, seeds, warmup, data requirements and both batch and incremental forms proven bit-identical. §9 lists the starting catalogue in tiers.
- **Numeric and temporal semantics are part of the contract.** It covers the `f64` rules, pure-Rust `libm`, a fixed reduction order, canonical float formatting in traces, an as-of multi-timeframe join and UTC sessions via `chrono`.
- **One contract for all strategies.** `EvaluationContext`, `Decision`/`Action`, `TradeContext`, capabilities, descriptor and identity live in `domain` (L0), so risk, paper venue, journal and trace can use them without breaking layering.
- **Explicit capabilities, fail closed.** A strategy that requires trailing, partial exits or post-only entries is rejected where those are not available.
- **Evidence before platform.** The `Regime Router 15m` (v3) is first built as compiled Rust and evaluated in the lab. Execution capabilities and packaging are prioritized by strategies that have passed the lab.
- **Qualification is a workflow bound to hashes:** backtest (in-sample / out-of-sample) → paper → testnet → mainnet activation approved by the operator. Evidence is never a profitability claim.

## 3. Goals and non-goals

### Goals

- A lab where a strategy can be backtested and qualified with the exact engine the bot runs.
- Export/import of qualified strategies into a bot without rebuilding, for L1 and L2 strategies.
- Compiled Rust strategies remain first-class for core, performance-sensitive or parity-reference logic.
- Use the frozen `trace/v1` SampleBot fixture to detect regressions and preserve safety and journal guarantees. Verify suspected reference errors independently and evaluate deliberate improvements with separate fixtures or datasets.
- Make the `Regime Router 15m` expressible without special-case code outside the strategy contract.
- Keep all execution-plane crates pure Rust and compliant with `AGENTS.md` (no panics in runtime code, no `unsafe`, no unchecked indexing).

### Non-goals (for the first iterations)

- Executing arbitrary native code, dynamic libraries or a general-purpose scripting language.
- A WebAssembly sandbox for user code. It may be evaluated later as a separate project, only if L1+L2 prove insufficient. This is distinct from compiling the engine to WASM, which is also not planned (see §13).
- Letting a strategy define risk limits, leverage, capital allocation or exchange order payloads.
- Automatic parameter optimization (grid search or genetic search). The lab may run parameter sweeps, but treats them as overfitting risk (§13.5).
- Promising profitability or bypassing paper/testnet qualification.

## 4. Current state and constraints

Useful existing foundations:

- `crates/strategies` is pure and broker-independent. It exposes `EmaAtrPullback`, `Signal`, `Analysis` and `StrategyExitRule`. The library also exposes versioned batch and incremental APIs for all Tier 1 indicators and §9.5 primitives.
- `domain::strategy` holds the shared strategy contract. Strategy candles carry volume in base units when the feed provides it. Paper inputs and saved candles can omit volume.
- `ema`/`atr` reproduce the `@algo-trading/strategies` indicators **bit-for-bit** in `f64`: EMA uses an SMA seed with the first value at index `period - 1`, ATR uses a Wilder seed with the first value at index `period`. Both recompute over the supplied candle window.
- A parameter descriptor and canonical `descriptor_hash` already exist for the installed EMA/ATR strategy.
- `risk_engine::RiskSignal` is the boundary between strategy and risk: direction, candle times, stop and target. It carries no quantity, leverage or exchange order payload.
- `StrategyExitRule` separates exit evaluation from entry logic. A cooldown counted in entry candles already exists, which shows that strategies need trade history.
- The controller contract persists `strategy_id`, `strategy_parameters` and `strategy_descriptor_hash`. Strategy changes require a stopped strategy, no open position and a restart.
- The replay/gap harness pins settings and the strategy descriptor in the fixture and records strategy identity in `trace/v1`.
- `paper-venue` already models protective fills, exit slippage and partial-exit quantization.

Current rigid points:

- `EmaAtrPullback` is a concrete type in `exchange_cli`, `paper_cli`, `paper_runtime` and `replay`.
- The runtime catalog contains a single compiled strategy. The bot and replay share its `STRATEGY_ID` from `strategies`.
- Timeframes are fixed constants (15m trend, 5m entry) with an override constructor.
- The execution path is built around protected IOC entries and static stop/target protection. Resting post-only limit orders are not part of the execution contract.
- `protection_policy` implements a specific fraction-based trailing/break-even policy with verified stop replacement, but not a generic strategy-driven protection action.
- `StrategyExit` closes a trade at a closed candle. Multi-leg partial exit plans and strategy-driven trailing are not first-class actions.
- There is no backtest mode separate from the parity replay, and no historical data store beyond fixtures.
- The event-driven runtime (`paper_runtime`, `risk_runtime`, `protection_policy`, about 4,500 lines in `bin/roboperp-bot`) is wired to live and paper feeds. The lab needs it to accept dataset feeds and a simulated clock; writing a second backtest loop is not acceptable.
- The parity oracle covers only the original EMA/ATR strategy. Other strategies need their own deterministic regression and qualification traces.

## 5. Architectural principles

1. **One behaviour, one implementation.** Indicators, primitives and evaluation semantics live in one Rust library used by lab, replay and bot.
2. **Strategy proposes, runtime disposes.** Strategies emit neutral actions; risk, safety and execution keep authority.
3. **Closed candles only.** Evaluation is keyed by closed candle ID, never by elapsed wall-clock time.
4. **Determinism is part of the contract.** Same anchor, same candle sequence, same parameters, same context and same semantic versions produce the same states, decisions and trace, bit for bit.
5. **Everything that affects behaviour is versioned and hashed.** Indicator versions, engine semantics, package content and parameter values.
6. **Explicit state only.** Strategy state is typed, serializable, hashed and reconstructible by replay. Trade/order state comes from the journal and venue.
7. **No lookahead by construction.** Higher timeframes are joined as-of. Primitives that confirm later (pivots) publish only at confirmation.
8. **Imported packages are untrusted data.** Strict schema, bounded resources, no I/O, no code execution, fail closed.
9. **Explicit capabilities, no silent degradation.**
10. **Layering is respected.** Shared contract types are in `domain` (L0). Indicators and strategies are in `strategies` (L3). The runtime that maps actions to risk/execution is in `bin/roboperp-bot` (L5).
11. **Evidence before platform.** Platform features are prioritized by strategies that have proven worth in the lab.

## 6. Target architecture

```text
 ┌──────────────────────────── Controller GUI (TypeScript) ───────────────────────────┐
 │ strategy lab: authoring (L1/L2) · backtest runs · comparison · qualification     │
 └───────────────┬─────────────────────────────────────────────────┬─────────────────┘
                 │ submits run (package + params + dataset)        │ distributes package
                 ▼                                                 ▼
   roboperp-bot --mode backtest (Rust)                    roboperp-bot (live / paper)
   ┌──────────────────────────────────────┐              ┌───────────────────────────┐
   │ catalog: compiled blocks + packages  │   same code  │ catalog + package store   │
   │ strategy runtime (step model)        │◀────────────▶│ strategy runtime          │
   │ indicator library (versioned)        │              │ risk-engine → safety      │
   │ paper-venue fill model               │              │ adapter (Hyperliquid)     │
   └───────────────┬──────────────────────┘              └─────────────┬─────────────┘
                   │ run report + trace + hashes                       │ journal, telemetry, trace
                   ▼                                                   ▼
             qualification evidence ──────── bound to the experiment specification (§14)
```

### 6.1 Strategy levels

| Level | What a lab user can change | Artifact | Rebuild bot? |
|---|---|---|---|
| **L1** parameters and composition | Parameters; choice and combination of compiled blocks (regime classifier → modules, exit/protection policies, regime-change policy) | `strategy-package/v1` with `kind: composition` | No |
| **L2** rule DSL | New entry/exit/protection conditions over library indicators and primitives | `strategy-package/v1` with `kind: rules` | No |
| **L3** compiled Rust | New blocks, indicators, primitives or whole strategies | Code in `crates/strategies`, new bot release | Yes |

L3 feeds L1/L2: a released compiled block, indicator or primitive becomes available to packages that declare an engine version that includes it.

## 7. Execution model

### 7.1 The step function

```text
trait Strategy {
    fn descriptor(&self) -> &StrategyDescriptor;           // params, capabilities, timeframes, history
    fn init(&self, params: &Params) -> Result<State, StrategyError>;
    fn step(&self, state: &State, input: &StepInput, params: &Params)
        -> Result<(State, Decision), StrategyError>;
}
```

The signature is illustrative, not final Rust.

- `State` is an owned, typed value with canonical serialization and a hash. It holds indicator state, setup state (armed setups, timers), and any bounded buffers.
- `step` is pure. It has no I/O, clock or randomness, and the same inputs give the same outputs bit for bit.
- Errors are values. A strategy never panics (`AGENTS.md` rule 10).

### 7.2 Anchoring and restarts

- On activation the runtime fixes an **anchor**: the first candle of the declared history (`activation_candle - history_bars` on the primary timeframe, with an equivalent as-of position on the others). The anchor is recorded in settings, journal and trace.
- State is built by folding `step` from the anchor. Every recursive indicator (EMA, RMA, ADX, …) depends on its starting point. Pinning the anchor is what makes live, replay and backtest produce the same values.
- The runtime journals **state checkpoints** (candle ID, state hash, serialized state) at a bounded cadence. On restart it restores the latest checkpoint, verifies its hash and continues. If the checkpoint is missing or does not match, it replays from the anchor. If the needed candles are not available, the strategy goes `not_ready` and fails closed. It never silently re-anchors.
- Re-anchoring is a new activation and requires the normal activation guards.
- `history_bars` must be at least the declared warmup. For recursive indicators the descriptor should use a convergence margin (recommended ≥ 4× the longest recursive period) so anchor effects are negligible. Bit equality still relies on the pinned anchor, not on convergence.

### 7.3 Window strategies as a special case

The existing EMA/ATR strategy recomputes indicators over the history window supplied by the oracle. In the step model this becomes a compiled block whose state is a **bounded ring buffer** of exactly the window the oracle uses, recomputed with `ema/v1` and `atr/v1` on each step. This keeps `trace/v1` parity bit-for-bit while running on the common runtime.

### 7.4 Multi-timeframe semantics

- A strategy declares a **primary** timeframe (its step clock) and zero or more **secondary** timeframes.
- At a primary candle closing at `t`, a secondary series contains only candles with `close_time <= t` (as-of join). A secondary candle still in progress is never visible.
- Secondary indicators advance only when a new secondary candle closes. This is exposed to rules as `tf("1h").ema(50)`, which equals its last closed value.
- Lab and replay include a mandatory **anti-lookahead test**: shifting or truncating future candles must not change any past decision.

### 7.5 Readiness and data quality

- Insufficient history, warmup not reached or missing required data gives a deterministic `not_ready` decision with a reason code, never a partial evaluation.
- Gaps, discontinuities and stale candles follow the existing strategy validation and error classification. A gap inside the active series is an error, not an interpolation.
- Decisions are applied idempotently per candle ID. The runtime persists the evaluation cursor.

## 8. Numeric and temporal semantics

1. **Indicator and strategy math uses `f64`** (IEEE-754 binary64), matching the oracle. The operational domain model and journal use `Decimal` for prices and quantities. The strategy contract carries proposed prices in `f64` and the risk boundary converts them with explicit instrument rounding.
2. **Transcendental functions** (`ln`, `log10`, `exp`, `sqrt` beyond the IEEE-exact basic operations) come from one pinned pure-Rust implementation (the `libm` crate), not from the platform libm, so results do not depend on OS or CPU. `sqrt` is IEEE-exact and may use `f64::sqrt`.
3. **No fused multiply-add** and no reassociation. Formulas are written in the documented operation order, and the code must keep that order.
4. **Fixed reduction order.** Windowed sums are computed oldest → newest over the window at each step. Running add/subtract accumulators are **not** used, because they drift and are not associative. The cost is O(n) per step with n ≤ max lookback, which is acceptable.
5. **Non-finite values.** An indicator that would produce NaN/±Inf yields a documented *missing* value or an error. It never yields a non-finite output. Division by a zero range follows each indicator's documented rule (§9.6).
6. **Canonical float formatting** in traces and hashes: shortest round-trip representation (Rust `{}` formatting / ryu). `-0.0` is normalized to `0.0`.
7. **Time.** All timestamps are UTC epoch milliseconds. Session anchors (UTC day/week) and hourly funding boundaries use `chrono` (`AGENTS.md` rule 11), never hand-rolled calendar math.

## 9. Indicator library

### 9.1 Contract

```text
Indicator<P>:
  meta: id, semantic version, parameter schema, outputs, warmup(params), data requirements
  batch(series, params)           -> aligned outputs (reference semantics)
  init(params) -> IndicatorState
  update(state, candle) -> (state', outputs)   // incremental, used by the step model
```

- **Reference semantics is defined once** in this document and in `batch`. `update` must be **bit-identical** to `batch` for every prefix, which is checked by property tests on random and hostile series.
- Outputs before warmup are *missing*, a first-class value, not NaN.
- Multiple named outputs are supported, e.g. `adx.main`, `adx.plus_di`, `adx.minus_di`.
- Every indicator takes a **source** where meaningful: `open | high | low | close | volume | hl2 | hlc3 | ohlc4`, or the output of another indicator, for example RSI of an EMA. Chaining is typed and the warmups add up.
- Parameters are bounded: periods 1–1000, multipliers in (0, 100]. Invalid parameters are an error at validation time, not at runtime.

### 9.2 Versioning and placement

- The identity is `(id, semantic_version)`, e.g. `ema/v1`. Changing a formula, seed, rounding rule or edge case creates a new version. Old versions stay available as long as any supported engine version references them (§12.4).
- The library lives in `crates/strategies` as `strategies::indicators`, with an internal registry. Primitives (§9.5) live alongside it as `strategies::primitives`. It can be extracted into its own crate later, with `cargo xtask layers` updated.

### 9.3 Starting catalogue — Tier 1 (required to start)

These are needed for EMA/ATR parity, the `Regime Router 15m` and the first lab strategies. Seeds are listed explicitly; "first" is the 0-based index of the first non-missing value.

| id/version | Params (default) | Outputs | Seed / formula | First value | Data |
|---|---|---|---|---|---|
| `sma/v1` | `n` | `value` | Arithmetic mean of the last `n` source values, summed oldest→newest | `n-1` | source |
| `ema/v1` | `n` | `value` | Seed = SMA of the first `n`; then `x += (v - x) * (2/(n+1))`. **Existing; bit-for-bit with oracle** | `n-1` | source |
| `rma/v1` | `n` | `value` | Wilder: seed = SMA of the first `n`; then `x = (x*(n-1) + v)/n` | `n-1` | source |
| `tr/v1` | — | `value` | `max(h-l, |h-pc|, |l-pc|)` with `pc` = previous close; missing on the first candle | `1` | OHLC |
| `atr/v1` | `n` (14) | `value` | Wilder: seed = mean of the first `n` TRs (indices 1..n); then RMA. **Existing; bit-for-bit with oracle** | `n` | OHLC |
| `stdev/v1` | `n` | `value` | **Population** standard deviation, two-pass per window: mean, then mean of squared deviations, then `sqrt` | `n-1` | source |
| `bollinger/v1` | `n` (20), `k` (2.0) | `middle`, `upper`, `lower`, `percent_b`, `bandwidth` | `middle = sma(n)`, `upper/lower = middle ± k·stdev(n)`; `percent_b = (src-lower)/(upper-lower)`, `bandwidth = (upper-lower)/middle`; zero width → `percent_b` missing | `n-1` | source |
| `rsi/v1` | `n` (14) | `value` | Wilder: changes from index 1; avg gain/loss seeded with the mean of the first `n` changes, then RMA; `100 - 100/(1+RS)`; `avg_loss = 0` → 100; both zero → 50 | `n` | source |
| `adx/v1` | `n` (14) | `main`, `plus_di`, `minus_di` | Wilder DMI: `+DM/-DM` (the larger move wins, the other 0, ties 0), Wilder-smoothed TR/+DM/-DM (seed = sum of the first `n`, then `s - s/n + x`); `DI = 100·sDM/sTR`; `DX = 100·|+DI - -DI|/(+DI + -DI)` (zero sum → 0); ADX = mean of the first `n` DX, then RMA | DI at `n`, ADX at `2n-1` | OHLC |
| `chop/v1` | `n` (14) | `value` | `100 · log10( Σ TR(n) / (HH(n) - LL(n)) ) / log10(n)`; zero range → missing | `n` | OHLC |
| `vwap/v1` | `anchor` (`utc_day` \| `utc_week` \| `activation`), `source` (`hlc3`) | `value` | `Σ(source·volume)/Σ(volume)` since the anchor boundary (computed with `chrono`); zero cumulative volume → missing; a gap inside the session → error | first candle with volume > 0 after reset | OHLCV |
| `volume_sma/v1` | `n` (20) | `value`, `relative` | `sma(volume, n)`; `relative = volume / value` (zero → missing) | `n-1` | volume |

Tier 1 also requires the primitives in §9.5 and the **volume propagation** into strategy candles.

### 9.4 Starting catalogue — Tier 2 (common lab vocabulary)

These are added incrementally once Tier 1 and the lab are in place. Each one still needs a locked specification (seed, warmup, edge cases) before implementation.

| Family | id/version | Params (default) | Outputs | Notes |
|---|---|---|---|---|
| Moving averages | `wma/v1` | `n` | `value` | Linear weights 1..n |
| | `hma/v1` | `n` | `value` | `wma(2·wma(n/2) - wma(n), floor(sqrt(n)))`, integer floor for `n/2` |
| | `vwma/v1` | `n` | `value` | `Σ(src·vol)/Σ(vol)`; zero volume → missing |
| | `kama/v1` | `n` (10), `fast` (2), `slow` (30) | `value` | Kaufman adaptive; seed = source at index `n-1` |
| Trend / momentum | `macd/v1` | `fast` (12), `slow` (26), `signal` (9) | `macd`, `signal`, `hist` | `ema/v1`-based; first `signal` at `slow+signal-2` |
| | `roc/v1` | `n` (10) | `value` | `100·(src - src[n])/src[n]`; zero base → missing |
| | `cci/v1` | `n` (20) | `value` | `(tp - sma(tp))/(0.015·mean_dev)`; zero mean_dev → 0 |
| | `stoch/v1` | `k` (14), `smooth_k` (3), `d` (3) | `k`, `d` | Raw `%K = 100·(c-LL)/(HH-LL)`; zero range → 50 (to confirm) |
| | `stoch_rsi/v1` | `rsi` (14), `stoch` (14), `k` (3), `d` (3) | `k`, `d` | Stochastic applied to `rsi/v1` |
| | `williams_r/v1` | `n` (14) | `value` | `-100·(HH-c)/(HH-LL)`; zero range → -50 (to confirm) |
| | `aroon/v1` | `n` (25) | `up`, `down`, `osc` | Window of `n+1` candles; the most recent extreme wins ties |
| | `efficiency_ratio/v1` | `n` (10) | `value` | `|src - src[n]| / Σ|Δsrc|`; zero path → 0 |
| | `linreg/v1` | `n` (20) | `value`, `slope`, `r2` | Ordinary least squares on x = 0..n-1, fixed summation order |
| Volatility / bands | `natr/v1` | `n` (14) | `value` | `100·atr/close` |
| | `keltner/v1` | `n` (20), `atr_n` (10), `k` (2.0) | `middle`, `upper`, `lower` | `ema(n) ± k·atr(atr_n)` |
| | `donchian/v1` | `n` (20) | `upper`, `lower`, `middle` | Includes the current candle; use `offset(…,1)` to test breakouts against the prior channel |
| | `hist_vol/v1` | `n` (20), `bars_per_year` (optional) | `value` | Population stdev of `ln(c/pc)`; annualized only if `bars_per_year` is set |
| | `zscore/v1` | `n` (20) | `value` | `(src - sma(n))/stdev(n)`; zero stdev → missing |
| Trend-following state | `supertrend/v1` | `atr_n` (10), `k` (3.0) | `line`, `direction` | Stateful band carry on `hl2 ± k·atr`; initial direction rule to be locked |
| | `psar/v1` | `start` (0.02), `step` (0.02), `max` (0.2) | `value`, `direction` | Stateful; initial trend and first extreme point rules to be locked |
| Volume | `obv/v1` | — | `value` | Cumulative from the **anchor**: its absolute level depends on the anchor, so only relative uses (slope, cross with its MA) are meaningful |
| | `mfi/v1` | `n` (14) | `value` | Money Flow Index on `hlc3·volume`; zero negative flow → 100 |
| | `cmf/v1` | `n` (20) | `value` | Chaikin Money Flow; zero range candle contributes 0; zero volume sum → missing |
| | `vwap_bands/v1` | `anchor`, `k` (1.0, 2.0) | `upper_k`, `lower_k` | Volume-weighted stdev around `vwap/v1` |

### 9.5 Primitives (versioned like indicators)

Primitives are the building blocks used by L1 blocks and the L2 DSL. They carry state when needed, and that state lives inside the strategy state.

| Primitive | Semantics |
|---|---|
| `offset(x, k)` | Value `k` closed candles ago (`k` ≤ max lookback); missing if not available |
| `highest(x, n)`, `lowest(x, n)` | Window extremes including the current candle |
| `highest_bars(x, n)`, `lowest_bars(x, n)` | Bars since the extreme within the window; ties go to the most recent |
| `sum(x, n)`, `change(x, n)` | Windowed sum (oldest→newest); `x - offset(x, n)` |
| `crosses_over(a, b)`, `crosses_under(a, b)` | `a > b` now and `a <= b` on the previous candle; missing if any operand is missing |
| `rising(x, n)`, `falling(x, n)` | Strictly monotonic over `n` candles |
| `bars_since(cond, cap)` | Candles since `cond` was last true, saturating at `cap`; missing until it has been true once |
| `setup(arm, invalidate, timeout)` | Typed setup state machine: armed when `arm` is true, cleared on `invalidate` or after `timeout` candles; exposes `armed`, `age` and the value captured at arming (e.g. the setup low) |
| `pivot_high(l, r)`, `pivot_low(l, r)` | Confirmed pivots: the value is **published at candle `t + r`**, never at `t`, so there is no lookahead |
| `percent_rank(x, n)` | Share of the previous `n` values ≤ the current value, as 0–100 |
| `session(anchor)` | UTC session boundaries via `chrono` (`is_first_candle`, `candles_into_session`) |

### 9.6 Edge cases common to all indicators

- Division by a zero range, zero volume or zero variance follows the rule documented in the table. When the table gives no rule, the result is *missing*, never non-finite.
- Inputs with non-finite OHLCV, `high < low`, `close` outside `[low, high]`, or non-monotonic timestamps are rejected as a data error.
- Each indicator documents its warmup as a function of its parameters. Chained indicators expose their total warmup, so the descriptor can compute `history_bars`.
- CHOP also returns a missing value at period 1 because `log10(1)` is zero. ADX returns missing values at zero smoothed true range and leaves the DX average at its previous observation.
- VWAP and the session primitive assign each candle to the session containing its open time. UTC weeks start on Monday. An activation session starts with the first candle supplied to its state. An intra-session gap is a data error.
- Volume indicators distinguish a recorded zero volume from a missing volume. A zero cumulative VWAP volume produces a missing value, and a zero volume SMA produces a missing relative volume. Missing, negative or non-finite volume is a data error.
- Pivot highs and lows use strict comparisons with the surrounding candles. Setup invalidation and timeout take precedence over a simultaneous arm signal. An armed setup keeps its original captured value.

### 9.7 Tier 3 — perpetual-market data (later)

These need new `market-data` series and data capabilities (`data.funding`, `data.open_interest`). They are not available until those exist:

- Funding rate: realized hourly on Hyperliquid, plus predicted funding. Boundaries handled with `chrono`.
- Open interest and its change.
- Mark/oracle premium (basis).

### 9.8 Deliberately excluded at the start

- **Ichimoku:** spans are displaced forward, and the indicator is easy to misuse with lookahead in backtests.
- **Heikin-Ashi, Renko, ZigZag:** synthetic candles or repainting, which are a frequent source of misleading backtests. They may come later as explicitly marked derived series.

## 10. Common strategy contract

All types in this section are defined in `domain` (L0) so that `risk-engine`, `paper-venue`, `journal`, `telemetry` and the trace schema can use them without depending upward. `strategies` (L3) implements them.

### 10.1 Input

```text
StepInput
  candle: the closed primary candle
  secondary: as-of closed candles per declared secondary timeframe
  trade: Option<TradeContext>
    - trade_id, direction, origin module (for entry-bound policies)
    - actual entry price, initial and remaining quantity
    - current stop, current target, initial risk R (price distance)
    - favorable and adverse extremes since entry (closed candles)
    - executed partial exits
  pending_entry: Option<PendingEntryContext> (price, age in candles, remaining quantity)
  recent: RecentTradeSummary
    - last exit candle ID, direction and outcome class (stop / target / strategy / risk)
    - trades opened in the current UTC day (via chrono)
    - consecutive losses
  rejections: feedback for actions rejected on the previous candle (reason codes)
```

`RecentTradeSummary` lets the existing cooldown and rules such as "max N trades per day" work without hidden state.

### 10.2 Output

```text
Decision
  actions: [Action]        // at most one action of each kind
  diagnostics: { regime, module, reason codes, selected indicator values }  // bounded size
  readiness: ready | not_ready(reason)

Action
  Enter { direction, signal_id, stop, target_policy, execution: protected_ioc | post_only_limit{price, ttl}, reason }
  UpdateProtection { stop?, target?, trailing_policy? }   // monotonic: can never loosen or remove protection
  Reduce { fraction | quantity, reason }
  Exit { reason }
  CancelEntry { reason }
```

`Noop` is an empty `actions` list.

### 10.3 Action semantics

- **Precedence:** `Exit` > `Reduce` > `UpdateProtection` > `CancelEntry` > `Enter`. Incompatible combinations, such as `Enter` with an open trade or `Exit` with `Reduce`, are validation errors detected by the runtime and recorded. They are never resolved by guessing.
- **Independence:** each action is validated and executed independently through risk/safety. If one action fails, the others still apply, and every outcome is journaled.
- **Feedback:** rejected actions are reported in the next `StepInput.rejections`, so a strategy can react deterministically. The replay harness reproduces the same rejections.
- **Idempotency:** actions are keyed by `(strategy activation, candle ID, action kind)`.
- **Protection is monotonic and mandatory.** `UpdateProtection` may only tighten the stop. No action can remove the stop.

### 10.4 Capabilities and descriptor

A strategy declares:

- primary and secondary timeframes; `history_bars` (warmup + margin) and max lookback;
- indicators/primitives with semantic versions;
- data requirements (`data.volume`, later `data.funding`, …);
- execution capabilities (`exec.protection_update`, `exec.trailing`, `exec.partial_exit`, `exec.post_only_limit`);
- a parameter descriptor (schema, constraints, defaults, units) used for the GUI forms;
- a regime-change policy if it has more than one module (§15.1).

If the bot or venue lacks a required capability, the strategy cannot be activated or qualified there.

### 10.5 Identity and hashing

- **Canonicalization:** JSON Canonicalization Scheme (RFC 8785). Decimal parameters are encoded as strings; `f64` parameters use canonical float formatting (§8.6).
- **Descriptor hash:** canonical parameter descriptor. Already exists for EMA/ATR and must stay unchanged for it.
- **Content hash:** the complete canonical package (blocks/rules, capabilities, versions, descriptor).
- **Parameter hash:** canonical selected parameter values.
- **Engine version:** semantic version of runtime, primitives and indicator semantics.
- **State hash:** per checkpoint, used in trace for divergence diagnosis.

Reproducing a lab run requires the complete experiment specification and window in §14. A cross-language test vector suite makes sure the TypeScript Lab application and the Rust engine produce identical canonical bytes and hashes.

## 11. Strategy levels in detail

### 11.1 L3 — compiled Rust

- Implements the `Strategy` contract, or a **block** contract: regime classifier, entry module, exit/protection policy.
- Uses only the shared indicator library and primitives.
- Is registered in the catalog at compile time with `origin: builtin`, an ID, a version and a descriptor.
- Is used for core/audited logic, parity references, performance-sensitive logic and anything the DSL cannot yet express.

### 11.2 L1 — composition package

A package that references compiled blocks by `(id, version)` and sets their parameters:

```json
{
  "schema": "strategy-package/v1",
  "kind": "composition",
  "id": "regime-router-15m",
  "version": "3.0.0",
  "engine": ">=1.2.0 <2.0.0",
  "primary_timeframe": "15m",
  "router": {
    "classifier": { "block": "regime/chop-adx@1", "params": { "chop_n": 14, "adx_n": 14, "chop_lateral": "61.8", "adx_trend": "25" } },
    "routes": {
      "LATERAL": { "block": "module/bb-rsi-mean-reversion@1", "params": { "bb_n": 20, "bb_k": "2.2", "stop_atr": "1.5" } },
      "BEAR":    { "block": "module/bear-flag-retest@1",     "params": { "stop_atr": "1.5", "trail_atr": "1.0" } },
      "BULL":    { "block": "module/bull-vwap-pullback@1",   "params": { "stop_atr": "1.8", "reduce_at_r": "2", "reduce_fraction": "0.5" } }
    },
    "default": "NO_NEW_ENTRY",
    "regime_change_policy": "entry_bound"
  }
}
```

This is illustrative; the exact schema is locked in Phase 5. L1 covers most lab iteration (tuning, recombining, switching policies) without a rebuild.

### 11.3 L2 — rule DSL (minimal specification)

The canonical artifact is a **typed AST in JSON**. A human-friendly text syntax or a GUI editor may compile to it, but only the AST is persisted, hashed and executed.

- **Types:** `Price`, `Ratio`, `Number`, `Bool`, `Count`, `Direction`, `Regime`, plus series of these. Arithmetic is type-checked: `Price - Price → Price`, `Price / Price → Ratio`, `Price + ATR·Number → Price`. Comparing a `Price` with a `Ratio` is a type error.
- **Missing values:** three-valued logic. Any comparison or arithmetic with *missing* gives *missing*. `and`/`or` follow Kleene logic. A rule whose condition is *missing* does not fire, and the reason code records `missing_input`.
- **Expressions:** literals, parameter references, indicator outputs, primitives (§9.5), `tf(…)` secondary access, arithmetic, comparison, `and/or/not`, `min/max/abs`, `if-then-else` on values.
- **State:** only through primitives with typed state (`setup`, `bars_since`, …) and through `TradeContext`/`RecentTradeSummary`. There are no user variables, loops or recursion.
- **Rules:** `regime` declarations (ordered, first match wins, explicit default), modules with guards, `entry`, `exit`, `protection` and `reduce` rules that produce §10.2 actions.
- **Resource limits** (initial values, tuned through the lab): package ≤ 256 KiB; ≤ 2,000 AST nodes; expression depth ≤ 32; ≤ 64 indicator instances; ≤ 3 timeframes; ≤ 8 modules; max lookback ≤ 5,000 candles per timeframe; ≤ 20,000 node evaluations per step. A violation rejects the package at validation time.

### 11.4 Governance

- A compiled strategy is exportable as L1 only if it is decomposed into catalog blocks, and as L2 only if its logic can be expressed in the DSL.
- Any formula needed by packages must be promoted into the shared library as a versioned indicator or primitive (L3 work). Packages cannot define unversioned formulas.
- DSL primitives are added from **observed need**: a primitive enters the DSL after at least one compiled strategy has used it.

### 11.5 Equivalence

1. EMA/ATR as a compiled block on the common runtime: `trace/v1` parity unchanged.
2. Regime Router compiled (L3), then as L1 composition: identical decisions and state hashes on the same datasets.
3. Later, EMA/ATR and Regime Router modules as L2 rules: differential tests against the compiled versions.

## 12. Packages: validation, compatibility and lifecycle

### 12.1 Validation pipeline

```text
package JSON
  -> size limit, strict parsing (unknown fields rejected)
  -> schema version and engine compatibility
  -> resolve blocks / indicators / primitives by (id, version)
  -> type-check expressions and actions (L2), parameter schema and defaults
  -> resource limits and warmup/history computation
  -> capability check against this bot/venue
  -> RFC 8785 canonicalization and content hash
  -> immutable compiled plan (IR)
```

Every failure produces an error and leaves the state unchanged. No step panics. The same validator runs in the lab and in the bot.

### 12.2 Storage and pinning

- Packages are stored immutably by content hash, both in the controller and in the bot's local package store.
- Bot settings pin the content hash, parameter hash, descriptor hash, engine version and anchor. Startup fails closed on a missing or mismatched package.

### 12.3 Authenticity

- The hash guarantees integrity, not origin. Packages are **signed** by a lab/operator key. The bot accepts only packages signed by keys in a local allowlist, configured on the bot and not pushed by the controller.
- Activating a package on **mainnet** requires explicit operator approval (`AGENTS.md` rule 4). A qualified testnet result does not imply mainnet authorization.

### 12.4 Engine compatibility and deprecation

- A package declares a semver range for the engine. The bot rejects incompatible packages **at import**, never at runtime.
- The engine keeps the semantics of every indicator/primitive version referenced by a supported package. A version is removed only by a PR that deprecates it, with at least one release of notice.
- Changing the semantics of any existing version is forbidden. A new version is created instead.

### 12.5 Lifecycle with open positions

- Activation guards remain: strategy stopped, no open exchange position, explicit activation and restart.
- A package referenced by an open trade or an active activation cannot be deleted or replaced. A new version is a new activation.
- If the active package becomes invalid at startup (missing, hash mismatch, incompatible), the bot keeps the existing protection, opens no new entries and raises an alert.

## 13. Strategy lab

### 13.1 Engine and invocation

- The simulation engine stays in Ferrobot. Lab is a separate sibling project. For the MVP, a dedicated module in `bin/roboperp-bot` exposes `--mode backtest` for local runs and `--mode lab` for locked Lab jobs. Extract the lab into a Rust workspace crate when a second caller needs the same orchestration, such as a batch comparison runner.
- The strategy logic and its tests live in `crates/strategies`. Those tests cover indicators, warmup, signals and absence of lookahead. Both backtest profiles run the same strategy code through [`PaperSession`](bin/roboperp-bot/src/paper_session.rs) with the historical feed, event clock, and shared risk and execution paths.
- Phase 2 accepts built-in IDs. Phase 5 adds package inputs. Other backtest inputs include parameters, dataset hash, anchor and simulation profile. Outputs include the report, decision and action trace, equity and trade lists, and identity hashes.
- Compiling the engine to WASM for the browser is not planned. Server-side jobs keep one build target and full dataset access.

### 13.2 Data

- Historical candles are stored as immutable, content-addressed datasets (market, timeframe, range, source, hash). The `fixtures/<version>/` sha256 manifest convention is extended to them.
- Gaps and anomalies are reported by the dataset validator. A backtest over a range with gaps fails, unless the gap policy explicitly splits the run into segments.

Each stream declares its schema, time unit, source and availability rule. Keep market time and observation time separate. Record whether observation time is measured or simulated. The manifest covers every input used, including warmup, instrument rules, rates, settlement prices, quotes and depth where applicable. Hashes cover the files and these declarations. Validate required streams before starting a run, including the 5m settlement candles used by the current paper runtime.

For a split run, reset positions, capital and strategy state per segment, warm up from contiguous history and report segments separately. Never invent a fill across a gap. Mark the interrupted position at the last valid observation and exclude interrupted runs from qualification.

### 13.3 Fill model conventions (deterministic and explicit)

**Profiles.** The common profile holds execution and cost assumptions fixed across strategies. The Hyperliquid profile pins the instrument rules, fee tier, historical funding and settlement inputs, spread, slippage and size limits. Use net results for comparison and show gross results for attribution. Phase 2 supports protected IOC and static protection. Reject unsupported actions before the run. Keep strategy-directed reductions, trailing and resting post-only orders in Phase 4 (§15).

**Evidence quality.** Record the quality per stream and disclose the weakest input used for each result.

| Level | Available evidence | Use |
| --- | --- | --- |
| Basic | OHLCV with explicit synthetic bid, ask, available size and costs | Screening |
| Intermediate | Historical funding and settlement prices with calibrated spread and depth assumptions | Robustness tests and candidates for paper under §14 |
| Advanced | Recorded trades, quotes, depth and timestamps alongside settlement data | Execution comparison within the recorded coverage |

OHLCV alone cannot establish spread, depth or intrabar order. Version the quote generator and record its parameters, calibration period and seed if applicable. Calibrate only on training data. Use the first eligible subsequent price, such as the next bar open, without exposing that bar's high, low, close or volume. Apply spread, book impact and configured slippage once each. Route generated and recorded quotes through the same paper book walk, limits, rounding and partial-fill handling. Report unfilled quantities. Reject missing required inputs instead of silently lowering the quality level.

**Basic feed (P2-3).** [PaperSession::replay_dataset](bin/roboperp-bot/src/paper_session/dataset.rs) verifies the pinned manifest for the configured market, network, perpetual product and selected source. It requires the primary, configured trend and 5m streams. Daily files are checked against the verified hashes again before use. Candle observations are merged by `observed_at` across UTC file boundaries. At a tie, closed candles precede the synthetic book. Opens in `[start, end)` supply books and observations through the inclusive cutoff can drive decisions. The last close cannot use the open at the excluded end.

The deterministic `open-5m/fixed-spread/v1` model uses only each 5m open, an explicit full spread in basis points and fixed bid and ask quantities in base units. It rounds the bid down and ask up to venue ticks and rejects off-grid sizes. Each side has one executable level. The model uses no calibration window or random seed. The replay returns the model parameters and ordering version. The trace includes books and reports the unfilled part of each submitted entry IOC after risk sizing. A risk block submits no IOC. Paper slippage sets the IOC protection band. The generator does not shift execution prices a second time. This Basic feed supplies no historical funding rates or measured depth.

**Execution rules.** Apply taker fees per IOC fill. Use the shared gap-aware paper protection model. When both stop and target are reachable in the same bar, the stop wins unless ordered intrabar evidence resolves the sequence. A newly opened position cannot be stopped by an earlier price. Phase 4 applies trailing changes from the next candle and models post-only fills on trade-through with explicit queue assumptions and maker fees.

**Funding.** Use the shared hourly paper path for the position held immediately before settlement. A late rate is applied once to that historical exposure, including after a close. Keep forecast inputs separate from settled rates. Exploratory runs with missing funding disclose affected intervals and mark net results incomplete. Missing rates or settlement prices during exposure block Hyperliquid qualification. Phase 8 concerns strategy inputs.

#### Event ordering for historical feeds

Replay captured events in recorded observation order, preserving source sequence. For generated streams use the following convention. Include the ordering policy version in the run identity. Both paths use the shared session and injected clock.

| Boundary | Required behavior |
| --- | --- |
| Before the next observation at t | Drive each earlier scheduled wakeup at its own deadline, recomputing after each transition. Fail on a stalled clock. |
| Several candles become available at t | Stage all eligible closed secondary candles before the primary evaluation. Apply §7.4 and evaluate each primary close once. A late secondary cannot rewrite a past decision. |
| Settlement, exit and entry coincide | Preserve pre-boundary exposure for funding. Resolve existing protection before new exposure. A missing rate must never delay protection. |
| Observation and timer share t | Preserve the session's event-before-timer rule. Dispatch the event, service due timers before the next event and deduplicate wakeups. Use stable source sequence for ties. |
| Signal and execution | Separate decision from fill. Require a later eligible quote in event order, even when timestamps have the same resolution. Without one, report no fill. |
| End of range | Drain due timers through the declared cutoff, mark open exposure separately and never consume a later quote to close it. |

[PaperSession::replay](bin/roboperp-bot/src/paper_session/historical.rs) consumes one batch per observation timestamp, in increasing order. The vector order is the source sequence. `paper/captured/v1` preserves it. `paper/generated/v1` moves secondary candles ahead of primary evaluation, preserving relative order within each group. Pass the entire window as one iterator, or resume an activated session from a saved runtime between complete batches. Each callback receives the simulated timestamp and the event or timer response. The result reports the policy version, outstanding signal and open position at the inclusive cutoff.

Use separate candle and book events. The historical path evaluates a primary once at observation, even if it is still warming up. An injected signal's embedded quote cannot fill it. Only a subsequent book is eligible, before the next primary interval expires. A superseded or expired signal is reported in the trace. For a position opened inside a 5m bar, only the close is known to follow the entry. The shared paper protection model uses that price for this bar and retains the original OHLC evidence. It resumes full OHLC checks on subsequent bars.

The historical adapter must respect [PaperSession](bin/roboperp-bot/src/paper_session.rs) dispatch semantics. If staging or deferred execution requires a runtime change, implement it once in the shared path. Test simultaneous 5m/15m closes, a late secondary, a timer between bars, a timer tie, funding at entry and exit, a late rate after restart and the last signal without a quote. Perturb future data and require identical earlier decisions and fills.

### 13.4 Reports

- Trade list with reasons, R multiples, MAE/MFE, fees and slippage paid.
- Equity curve, drawdown, exposure, number of trades, win rate, expectancy in R, profit factor, and per-regime/module breakdown.
- Every report carries the identity hashes, simulation profile and fill and cost assumptions. Reports from different engine versions are flagged when compared. Compare strategies out of sample on the same periods, starting capital, risk limits and simulation profile. Review net return, drawdown and sensitivity to higher costs.

Record elapsed time, peak memory, input and output sizes separately from deterministic results. Benchmark a fixed multi-day dataset before choosing job limits. Stream bounded batches, retain manifests and evidence for promoted runs, and surface resource exhaustion as an incomplete run.

### 13.5 Overfitting controls

- Declare disjoint UTC intervals for training, walk-forward validation and a final holdout. Fix windows, baseline, scoring rules, minimum trade count and stress scenarios before validation. Warmup can use earlier observations only. Exclude warmup from scoring and start each scored window flat with the declared capital.
- Keep an append-only experiment history including rejected configurations, unsuccessful runs, number of attempts and every holdout disclosure. Lock the specification before exposing validation results. A change creates a new experiment. Once inspected, a holdout cannot serve as fresh evidence for a revised candidate.
- Compare against a simple baseline under identical conditions. Report neighboring parameter results, higher fees, wider spreads, increased slippage, lower liquidity and results by regime and window. Show sample sizes and flag inadequate evidence.
- Freeze a finalist before releasing its holdout. Enforce the lock across CLI, Lab and exports within the project. Local access to raw data limits what the lab can guarantee about independent experiments.

## 14. Promotion and qualification workflow

```text
draft → locked → walk-forward validation → final holdout → lab-qualified
      → paper-qualified → testnet-qualified → operator approval → mainnet-active
```

- Hash a canonical experiment specification containing strategy content, parameters, descriptor, engine version, dataset manifests and periods, anchor, initial capital, risk policy and limits, instrument rules, simulation profile, data quality, event ordering, fill and cost models, seeds and gate configuration. Bind each result to that hash and its specific window. Changes reset the candidate to draft and preserve earlier evidence.
- Record each subsequent paper or testnet window as separate evidence linked to the frozen candidate. Configure required duration, minimum trades, maximum drawdown and stress criteria before evaluation. Block promotion on incomplete coverage, insufficient trades or failed gates. Require at least intermediate quality for Hyperliquid paper candidates.
- Replay the exact captured paper inputs, settings and clock sequence through the lab. Any decision divergence blocks promotion. Compare synthetic execution against observed execution separately and report differences in fills and costs. Synthetic data cannot prove exact paper parity.
- Phase 2 produces evidence and applies the lab gates. Phase 5 adds package lifecycle enforcement. Testnet and mainnet remain subject to the existing operational approvals. Passing a gate provides engineering evidence only.

## 15. Trade lifecycle, protection and execution capabilities

Execution-plane capabilities, added incrementally and each verified on testnet before qualification:

1. **Entry with initial protection:** the existing protected IOC path and static stop/target.
2. **Trade context:** fill price, initial `R`, remaining quantity, extremes, current protection, partial exits, pending entry, recent trade summary.
3. **Protection updates and trailing:** strategy-proposed stop/target updates applied through verified, monotonic, exchange-confirmed replacement. This generalizes `protection_policy`.
4. **Partial exits:** reduce by fraction/quantity, update protection on the remainder, handle step size, minimum quantity/notional and partial fills.
5. **Resting post-only limit entries:** durable lifecycle, TTL, cancel/replace, re-arm policy, idempotent reconciliation, maker/taker paper fill model.
6. **Data requirements:** volume propagation (Tier 1); funding/open-interest series (Tier 3).

A strategy requiring a capability that is not available is rejected or not qualified there.

### 15.1 Regime changes with an open trade

A multi-module strategy must declare one of:

- **`entry_bound`:** the open position keeps the exit/protection policy of the module that opened it; the current regime only gates new entries. Recommended default.
- **`current_regime`:** the current regime's module manages the open position.

In all cases protective stops stay active. A transition or no-regime state never leaves a position without protection or exit management.

## 16. Bot, controller and telemetry integration

- The catalog contains `builtin` (compiled) and `imported` (L1/L2) entries with identity, origin, version, hashes and engine version.
- The runtime builds a strategy plan once per activation, derives feed and timeframe planning from the descriptor, and owns the anchor and checkpoints.
- Entry actions map to `RiskSignal`; exit/protection/reduce actions map to durable execution and safety paths.
- Journal, telemetry and trace record identity, versions, hashes, anchor, state hash at checkpoints, regime/module, reason codes and actions. Diagnostics are size-bounded.
- The Lab GUI generates parameter forms from descriptors and runs jobs through the Rust engine.
- Trace schema changes are versioned deliberately. `trace/v1` and the `sampleBot` parity for the original built-in strategy stay stable; richer strategies use a new trace version.

## 17. Acceptance case: `Regime Router 15m` (v3)

The case is first implemented as **compiled Rust (L3)** and evaluated in the lab. It is later decomposed into blocks for L1, and eventually into L2 rules.

- 15m indicators: `chop/v1`(14), `adx/v1`(14), `ema/v1`(21), `ema/v1`(55), `atr/v1`(14), `bollinger/v1`(20, 2.2), `rsi/v1`(14), `ema/v1`(9), `vwap/v1`(anchor `utc_day`).
- Regime classifier: `LATERAL`, `BEAR`, `BULL`, default `NO_NEW_ENTRY`.
- Modules:
  - **Lateral mean reversion:** Bollinger + RSI entries, stop 1.5 ATR, target middle band, post-only limit execution preference.
  - **Bear flag retest (short only):** setup from a bounded window (`setup` primitive), trigger on rebound-low break or bearish close below EMA21, stop above EMA55 or 1.5 ATR, ATR trailing activation and distance.
  - **Bull pullback (long only):** UTC VWAP filter, EMA9/EMA21 pullback, RSI filter, bullish-close trigger, stop 1.8 ATR below the pullback low, 50% reduce at 2R, remainder trailing below EMA21.

The extensions this case requires are visible directly: volume and VWAP, regime composition, trade context (`R`, partial reduction, trailing), protection updates, partial exits and post-only limits. In the lab, the modules that need missing capabilities can first be evaluated with a documented substitute (e.g. IOC instead of post-only, flagged in the report), before those capabilities are built.

### 17.1 Ambiguities to resolve before encoding

Each one becomes an explicit parameter or a documented decision of the block:

- "Near EMA21": distance definition (ticks, percent, ATR fraction).
- Rebound candle definition; setup validity and timeout.
- "Without closing above EMA55": which window.
- RSI "rises into 45–55": whether a prior oversold state is required.
- Stop "above EMA55 or 1.5 ATR": priority or the more conservative of the two.
- Mean-reversion target: fixed at entry or following the middle band.
- Limit price, TTL, cancel/reprice and re-arm behaviour.
- Trailing evaluation timing: candle close (default) vs intrabar.
- 50% reduction rounding against step size, minimum size and minimum notional.
- Stop and target in the same candle (default: stop first, §13.3).
- Regime-change policy (default `entry_bound`, §15.1).
- VWAP source, volume source, session reset and incomplete-day handling.
- Maker/taker fees, slippage and book-depth assumptions.

## 18. Testing

- **Indicators:** reference vectors per indicator (hand-computed or from a documented external reference, recorded with provenance); warmup positions; boundary parameters; zero-range/zero-volume rules; non-finite and malformed inputs; **batch vs incremental bit-identity** property tests on random series.
- **Anti-lookahead:** perturbing or removing future candles never changes past decisions; the multi-timeframe as-of join is covered explicitly.
- **Determinism:** the same §14 specification and input window give identical traces and state hashes. Restart from a checkpoint equals an uninterrupted run.
- **Parity:** `cargo xtask gap` for EMA/ATR stays at zero gap throughout.
- **Differential:** compiled vs L1 vs L2 equivalence (§11.5).
- **Hashing:** a cross-language RFC 8785 test-vector suite (TypeScript Lab ↔ Rust).
- **Hostile-input sweeps:** malformed or oversized packages, deep ASTs, extreme lookbacks, unknown versions, NaN/Inf, malformed candle series, corrupted checkpoints.

## 19. Security and trust model

- Imported packages are untrusted data: strict schema, resource bounds, no I/O, no code execution, fail closed.
- Packages are signed; the bot's allowlist of signing keys is local configuration. The controller distributes packages but is not the execution authority.
- Packages cannot change risk settings, leverage, capital limits or venue orders.
- Protection stays mandatory and outside strategy control; updates are monotonic.
- No `unsafe`, no panics, no unchecked indexing in runtime paths (`AGENTS.md` rule 10).
- No secrets or account details in packages, datasets, reports, logs or fixtures.

## 20. Phased implementation plan

Each phase is delivered as small PRs with one concern each (`AGENTS.md` rule 8). Moving code and changing behaviour are separate PRs.

Update the status here and the affected project documentation when each implementation step is completed.

### Phase 0 — Lock decisions and housekeeping (done)

- [x] Lock §24 decisions 1–6 (§24.1).
- [x] Remove the duplicated `STRATEGY_ID` constant in `replay.rs` by using the one in `strategies::descriptor`.
- [x] Prerequisites on the paper path: reconciled capital basis (PB-01) and exit trigger-candle provenance (PB-02) in Rust; serializable risk review inputs (AUDIT-PLAN PR-D4).

### Phase 1 — Foundations (done)

PR sequence. Every PR keeps `cargo xtask ci` green and `cargo xtask gap` at zero.

- [x] **P1-1 · Contract types.** Added the [`domain::strategy` contract](crates/domain/src/strategy.rs) from §24.1 decision 3, with serde and canonical-serialization tests.
- [x] **P1-2 · Indicator API.** Added the [indicator registry](crates/strategies/src/indicators.rs) and batch and incremental APIs for `ema/v1` and `atr/v1`. The descriptor hash and replay match the reference.
- [x] **P1-3 · Volume in strategy candles.** Propagated volume from `domain::Candle` to `strategies::Candle` in the exchange feed and through optional volume in the paper feed and saved state.
- [x] **P1-4 · Tier 1 indicators and primitives.** Completed all seven families.
  - [x] `sma/v1`, `rma/v1` and `stdev/v1`.
  - [x] `tr/v1` and `bollinger/v1`.
  - [x] `rsi/v1`.
  - [x] `adx/v1`.
  - [x] `chop/v1` with `libm` 0.2.16.
  - [x] `vwap/v1` and `volume_sma/v1`.
  - [x] All 17 versioned [primitives](crates/strategies/src/primitives.rs) from §9.5.
- [x] **P1-5 · Step runtime.** Added the [`Strategy` trait and common runtime](crates/strategies/src/runtime.rs), pinned anchors, canonical state hashing and [`strategy_checkpoints` persistence under the active lease](bin/roboperp-bot/src/strategy_runtime.rs). The MongoDB store uses replica-set transactions to fence writes and prune checkpoints atomically. Recovery takes the caller's last processed candle and original step inputs, and returns `not_ready` when the required history is missing.
- [x] **P1-6 · EMA/ATR on the step runtime.** The [compiled EMA/ATR block](crates/strategies/src/ema_atr.rs) evaluates bounded rolling windows in exchange, paper and replay. Paper saves checkpoint state with its existing state file and exchange uses MongoDB. Tests cover bit-identical continuation after restart and the exclusion of future candles.

Verification includes [strategy tests](crates/strategies/tests/it/main.rs) for reference vectors, warmup and batch and incremental bit identity, [runtime tests](bin/roboperp-bot/tests/it/strategy_runtime.rs) for candle boundaries and checkpoint recovery, and the [hostile-input corpus](xtask/src/corpus.rs).

P1-1 supplies the types required by [AUDIT-PLAN PR-D6](AUDIT-PLAN.md#6-piano-di-implementazione). Audit recording of strategy decisions is still open.

### Phase 2 — Lab MVP (compiled strategies only)

- [x] **Shared event loop.** [`PaperSession`](bin/roboperp-bot/src/paper_session.rs) applies typed events and schedules timers for both stdin and historical feeds with an injected clock. The integration test compares actions, watchdog output and journal events from the two entry points.
The existing [session test](bin/roboperp-bot/tests/it/main.rs#L4329) injects a signal. The [P2-7 comparison](bin/roboperp-bot/tests/it/backtest/parity.rs) covers signal generation. Keep the frozen SampleBot gap at zero throughout.

| Item | Deliverable | Acceptance test |
| --- | --- | --- |
| P2-1 (done) | [Candle schema, canonical manifest and validator](crates/market-data/src/dataset.rs) shared with audit D6 | Reject tampering, duplicate bars, invalid OHLCV and missing streams. Detect gaps across UTC files. Round-trip a shared candle fixture. |
| P2-2 (done) | [Historical scheduling](bin/roboperp-bot/src/paper_session/historical.rs) in the shared session | Pass all §13.3 collision, cutoff and future-data tests with an injected clock. |
| P2-3 (done) | [Historical feed and quote generation](bin/roboperp-bot/src/paper_session/dataset.rs) | Identical inputs reproduce quotes. Thin books constrain fills. A later bar's range cannot affect an earlier entry. |
| P2-4 (done) | [Local backtest CLI and common profile](README.md#offline-backtest) | Run EMA/ATR from an immutable dataset offline. Reject unsupported capabilities. Repeated runs match. |
| P2-5 (done) | [Hyperliquid simulation profile](README.md#hyperliquid-simulation) | Verify fees, rounding, minimums and funding at settlement, including late delivery and missing evidence. |
| P2-6 (done) | [Reports and experiment identity](README.md#backtest-reports) | Reconcile net results to journal and marked exposure, detect a changed assumption and benchmark resource use. |
| P2-7 (done) | [End-to-end parity](README.md#paper-and-backtest-parity) | Feed identical candles, quotes, rates and clock events through paper and backtest without injected signals. Compare EMA/ATR decisions, actions, fills, funding, journal and final state hashes, including restart. Report the first mismatch. |
| P2-8 (done) | [Locked experiments and robustness checks](README.md#locked-experiments) | Prevent premature holdout access, retain failed attempts and block qualification for insufficient evidence or reused holdouts. |
| P2-9 (done) | [Lab job contract](README.md#lab-job-contract) and run/list/compare view | Match the CLI result by identity, flag incompatible comparisons and preserve lock visibility. The separate Lab project owns the UI. |

P2-1 → P2-2 → P2-3 → P2-4 → P2-5 → P2-6 → P2-7 → P2-8 → P2-9. Audit D2 and D6 use the candle key in §24.1 decision 6. The CLI works independently of the controller.

### Phase 3 — `Regime Router 15m` compiled and evaluated

The compiled [Regime Router 15m](crates/strategies/src/regime_router.rs) is available in offline backtests and locked experiments. The [Phase 3 retrospective](research/regime-router-15m-evidence.md) evaluated it with static exits and protected IOC. Both validation windows underperformed flat cash. The sample and funding gates failed. The holdout remains reserved and execution extensions are deferred.

Tier 1 already covers every indicator in §17. The router can proceed without Tier 2.

- [x] Resolve §17.1 ambiguities as parameters or decisions.
- [x] Implement as L3, using documented substitutes where capabilities are missing.
- [x] Evaluate in-sample/out-of-sample and walk-forward. **Decision gate:** continue investing in its execution capabilities only if the evidence justifies it.

#### Optional lab experiments with existing indicators

Keep the built-in `EmaAtrPullback` and its frozen SampleBot trace unchanged. Once P2-8 is available, compare separately identified lab variants against that baseline. Change one entry filter per variant and keep exits, sizing, data, scored windows and execution assumptions fixed.

| Suggested order | Filter | Question to test |
|---|---|---|
| First | ADX | Does requiring a minimum trend strength improve results after costs? |
| First | CHOP | Does excluding sideways conditions reduce drawdown? |
| First | Volume SMA (`relative`) | Does requiring above-average volume improve breakout results? |
| Next | UTC-day VWAP | Does requiring long entries above VWAP and short entries below it improve results? |
| Next | RSI | Does excluding extreme readings in the entry direction improve results? |

Under §13.5, lock the timeframe, periods, thresholds and missing-value policy before validation. Use only closed candles. Report how many baseline signals each filter rejects, distinguish unavailable inputs from failed conditions, and compare trade count, net P&L and maximum drawdown by window and regime. Treat combinations as separate experiments.

### Phase 4 — Execution capabilities (ordered by lab evidence)

- Trade context from journal/venue → protection updates and trailing → partial exits → post-only limit lifecycle.
- Each with a `paper-venue` model, testnet verification and paper/backtest divergence checks.
- Explicit regime-change policy.

### Phase 5 — L1 packages and promotion

- Block contract; Regime Router decomposed into blocks.
- `strategy-package/v1` (`kind: composition`), validator, RFC 8785 hashing, signing and allowlist, package store and pinning.
- Export/import between lab and bot; activation guards; operator approval for mainnet.
- The §14 qualification workflow.

### Phase 6 — Tier 2 indicators

- Added on demand from Phase 2 onwards, each with a locked specification and tests.
- Suggested candidates by experiment are NATR for cross-market volatility comparisons, Donchian channels for multi-bar breakouts, efficiency ratio for directional persistence, Supertrend for trailing stops and Z-score for mean reversion. Use §9.4 for formulas and §18 for test coverage. For Donchian breakouts, compare the close with the previous channel to exclude the signal candle from its own threshold.

### Phase 7 — L2 rule DSL

- Typed AST, type checker, three-valued logic, resource limits and interpreter on the step model.
- Primitives limited to those already used by compiled strategies.
- Differential tests against the compiled EMA/ATR and Regime Router modules.
- GUI rule editor that compiles to the canonical AST.

### Phase 8 — Tier 3 perpetual data (optional)

- Funding, open interest and basis series as strategy inputs through `data.*` capabilities. Phase 2 covers funding accounting.

## 21. Definition of done

### MVP (Phases 1–3)

- Tier 1 indicators and the §9.5 primitives, with reference, warmup, edge-case, bit-identity and hostile-input tests.
- EMA/ATR runs through the common step runtime with unchanged descriptor hash and zero parity gap.
- P2-1 through P2-9 meet their acceptance tests, including full paper replay and holdout isolation. The lab runs deterministic backtests of compiled strategies on content-addressed datasets, with in-sample/out-of-sample, reports and identity hashes, invoked from Lab.
- The `Regime Router 15m` runs as compiled Rust in the lab, with documented substitutes and an evidence report.
- Restart from a checkpoint is proven equal to an uninterrupted run.

### End state (Phases 4–7)

- A strategy authored as an L1 or L2 package in the lab, qualified through §14, is exported, verified, imported and activated on a bot **without rebuilding**, producing the same decisions as in the lab.
- New logic ships as L3 and becomes available to packages in the next release.

## 22. Decisions already taken by this revision

- Lab-first ordering; the DSL comes last and is driven by observed need.
- Step model with explicit state, a pinned anchor and checkpoints.
- Contract types in `domain`.
- Pure-Rust `libm`, no FMA, fixed reduction order, canonical floats.
- RFC 8785 canonicalization.
- Pessimistic same-candle stop/target convention.
- `entry_bound` as the default regime-change policy.

## 23. Alternatives considered

| Alternative | Decision | Reason |
|---|---|---|
| Stateless full-window recomputation as the only semantics | Rejected as general model; kept as special case (§7.3) | Recursive indicators depend on the window start; setup/timer state is awkward to re-derive; O(window) cost per indicator per step |
| Expression DSL first (revision 1) | Deferred to Phase 7 | Highest cost and risk; designing primitives before real strategies exist leads to a language that grows ad hoc |
| Dynamic native plugins (`.so`/`.dylib`) | Rejected | Unstable Rust ABI, `unsafe` dynamic loading, portability, supply-chain and crash risk |
| Embedded scripting language | Rejected | Runtime dependency, sandboxing, non-determinism, conflicts with the pure-Rust rule |
| WebAssembly sandbox for user code | Deferred | Arbitrary portable code, but large runtime, security and determinism scope; only if L1+L2 are insufficient |
| Engine compiled to WASM for the GUI | Not planned | Server-side jobs give one build target and full dataset access |
| Separate TS/JS evaluator for the GUI | Rejected | Two implementations diverge |
| Compiled only | Rejected | Every lab iteration would need a release; it cannot meet the import-without-rebuild goal |

## 24. Decisions

### 24.1 Locked in Phase 0

These decisions are binding for Phases 1–2. Changing one needs a PR that updates this section.

1. **Anchor and checkpoints.**
   - The anchor is `activation_candle - history_bars` on the primary timeframe. For each secondary timeframe it is the last candle that closed at or before that point. The anchor is recorded in settings, journal and trace.
   - **Checkpoint cadence:** a checkpoint is written after every step that emits an action, every 12 primary candles, and on graceful shutdown.
   - **Storage:** PostgreSQL table `bot.strategy_checkpoints`, written under the active lease and keyed by `(activation_id, candle_id)`. Each record holds the state hash, the canonical serialized state and the engine version. The latest 3 are kept per activation.
   - **Restart:** restore the latest checkpoint whose hash verifies and whose engine version matches, then fold forward over the missing candles. Otherwise replay from the anchor. If the candles needed are unavailable, the strategy is `not_ready`: entries are blocked while protection and risk reviews continue. The runtime never re-anchors silently.
   - The candle cache keeps only the required bars plus one hour, so checkpoints are the normal restart path. Replay from the anchor relies on the persisted candles (decision 6).
2. **Tier 1 indicator specifications** are those in §9.3 and §9.6, including these edge cases:
   - **RSI:** `avg_loss = 0` gives 100; both averages zero gives 50.
   - **DMI:** equal up and down moves give 0 for both `+DM` and `-DM`. For DX, `+DI + -DI = 0` gives 0.
   - **CHOP:** a zero range gives *missing*.
   - **Standard deviation:** population, computed in two passes.
   - **VWAP:** `hlc3` source; volume is the venue candle volume in base units; reset at 00:00 UTC computed with `chrono`. An incomplete session starts from its first candle, and zero cumulative volume gives *missing*. A gap inside the session is a data error.
   - The existing `ema/v1` and `atr/v1` keep their current semantics bit-for-bit.
3. **Contract types** live in a new `domain::strategy` module: `StepInput`, `Decision`, `Action`, `TradeContext`, `PendingEntryContext`, `RecentTradeSummary`, `StrategyCapabilities`, `StrategyDescriptor` and `StrategyIdentity`.
   - Prices and indicator values in these types are `f64`, as in the strategy math. The runtime converts them to `Decimal` with instrument tick rounding at the risk boundary, as it does today.
   - Stop and target specifications are domain types (`StopSpec::{Price, Distance}`, `TargetSpec::{Price, RiskMultiple}`). The runtime maps them to `risk_engine::StopLoss`/`TakeProfit`, because `domain` (L0) cannot depend on `risk-engine` (L2).
4. **Action semantics** are as in §10.3:
   - Precedence: `Exit` > `Reduce` > `UpdateProtection` > `CancelEntry` > `Enter`.
   - At most one action of each kind per decision. Incompatible combinations are validation errors, recorded and not executed.
   - Each action is validated and executed independently through risk/safety.
   - Rejections reach the strategy in the next `StepInput.rejections`.
   - Actions are idempotent per `(activation_id, candle_id, action kind)`.
   - Protection updates are monotonic.
5. **Trace schema.**
   - `trace/v1` is frozen for the EMA/ATR parity strategy.
   - Every other strategy writes `trace/v2`, a superset of v1 that adds:
     - a strategy identity block: content hash, parameter hash, descriptor hash, engine version, anchor;
     - per-step decisions with bounded diagnostics;
     - state hashes at checkpoints.
   - The comparator supports both versions. A v2 trace never claims parity with the `sampleBot` oracle.
6. **Datasets.**
   - **MVP format:** NDJSON, one file per `(market, timeframe, source, UTC day)`, plus a `manifest.json`. Additional timestamped streams use one file per market, stream, source and UTC day. The manifest holds the sha256 of each file, the covered range, the source, the validator version and the detected gaps.
   - **Dataset identity:** the sha256 of the canonical manifest.
   - **Storage location:** `datasets/`, gitignored, for local runs.
   - **Validator rules:** the same OHLC validation as `market-data`; finite values; `volume >= 0`; strictly increasing, contiguous `open_time` on the timeframe grid; gaps reported, never filled.
   - The audit plan's `audit_candles` (AUDIT-PLAN §4.1) uses the same record shape, so audited days can be exported as lab datasets.
   - **Candle v1 contract:** [shared D6 fixture](crates/market-data/tests/fixtures/audit_candles.ndjson). The key is `(stream, open_time)`. The stream identifies network, product, market, source and timeframe. Timestamps are Unix milliseconds. The candle covers `[open_time, close_time)` and becomes available at `observed_at >= close_time`. OHLCV fields are exact decimal strings. The manifest labels observation times as measured or simulated.
   - **Local workflow:** write one file per UTC opening date using `StreamId::filename`. Supply the intended range including warmup and the ordered dates present to `Manifest::build`. Save `canonical_bytes()` as `manifest.json` and pin `identity()` independently in the experiment. The dataset hash covers RFC 8785 JSON, including raw file hashes and gaps. `Manifest::verify` checks integrity even for incomplete datasets. `verify_paper` additionally requires continuous requested ranges and matching 5m settlement coverage. The optional [Hyperliquid manifest](crates/market-data/src/dataset/hyperliquid.rs) binds the fee tier, instrument rules and hourly settlement file digests to the same dataset identity. Omitting it preserves earlier candle-only identities.
   - Parquet can replace NDJSON later without changing the dataset identity rules.

### 24.2 Still open

7. Lab fill-model defaults (slippage, post-only queue assumption, fees).
8. Package schema for L1, signing scheme and key-management model.
9. Qualification gate thresholds.
10. L2 type system and limits (Phase 7).

## 25. Design references and third-party crates

Assessed in December 2026. Licences and status should be checked again when each phase starts.

### 25.1 Design references to study (not dependencies)

These projects are studied for ideas only. Code from LGPL projects MUST NOT be copied. Code from MIT projects may be adapted only with attribution, through a PR that says so.

| Project | Licence | What to study | For | Why not a dependency |
|---|---|---|---|---|
| [nautechsystems/nautilus_trader](https://github.com/nautechsystems/nautilus_trader) | LGPL-3.0 | Deterministic event-driven engine shared by backtest and live; `crates/indicators` (indicator API, warmup handling); `crates/backtest` (data replay, simulated venue); `crates/adapters/hyperliquid`; `crates/risk`; `crates/persistence` (catalog of historical data) | §7, §9, §13, Phase 2 | Full framework that would replace our engine and `sampleBot` parity; LGPL obligations for a statically linked proprietary binary |
| [nkaz001/hftbacktest](https://github.com/nkaz001/hftbacktest) | MIT | Queue-position models (`backtest/models/queue.rs`), latency and fee models for resting orders | §13.3, §15 item 5, Phase 4 | Needs tick/L2 data we do not record yet; we need one own-order queue model, not the whole backtester |
| [barter-rs/barter-rs](https://github.com/barter-rs/barter-rs) | MIT | Event-driven live/backtest engine structure, audit stream, strategy/risk separation | §6, §16 | Full framework that would replace our engine |
| [joaquinbejar/OrderBook-rs](https://github.com/joaquinbejar/OrderBook-rs) | MIT | Stop handling, repricing, reject reasons, market-impact simulation | §13.3, Phase 4 | Exchange-side matching engine; integer tick types; MSRV 1.95 > ours; `paper-venue` already walks book levels |
| [hyperliquid-dex/hyperliquid-rust-sdk](https://github.com/hyperliquid-dex/hyperliquid-rust-sdk) | MIT | Official types and signing, for cross-checking our adapter | adapters | We already use `hypersdk` |

Assessed and **not** relevant: [avhz/RustQuant](https://github.com/avhz/RustQuant). It focuses on option pricing, stochastic processes and financial calendars, has no technical indicators, its last release was November 2024, and it has heavy dependencies. If statistics are needed in the lab, use `statrs` directly.

### 25.2 Crates to adopt in the corresponding phase

| Crate | Section / phase | Use |
|---|---|---|
| `libm` | §8, Phase 1 | Deterministic pure-Rust transcendental functions |
| `proptest` (dev) | §18, Phase 1 | Batch vs incremental bit-identity; hostile-input sweeps |
| `kand`, `rust_ti` (dev only) | §18, Phase 1/6 | Independent reference vectors for indicators. They are never used at runtime: seed conventions differ, so differences are documented or compared after warmup |
| `arrow` + `parquet` | §13.2, Phase 2 | Content-addressed historical datasets. NDJSON + sha256 is acceptable for the MVP |
| `serde_json_canonicalizer` | §10.5, P1-1 tests and Phase 5 | P1-1 uses it as a development dependency for RFC 8785 test vectors. Phase 5 uses canonical JSON for packages and cross-language verification. |
| `ed25519-dalek` | §12.3, Phase 5 | Package signatures and the bot's signing-key allowlist |
| `statrs` | §13.5, later | Statistics for qualification, if needed |

New dependencies are added by PR in the phase that uses them, not ahead of time.

## 26. Summary

The execution plane keeps its strengths (pure strategy logic, strict risk and safety boundaries, deterministic replay, observability) and grows into a strategy platform in an evidence-driven order:

1. a versioned indicator library and an explicit, deterministic step model;
2. a lab that backtests with the bot's own Rust engine;
3. a first real strategy (`Regime Router 15m`) proven in the lab;
4. execution capabilities prioritized by that evidence;
5. signed, hashed packages (L1 composition, later L2 rules) that move from lab to bot without a rebuild, while new logic keeps shipping as compiled Rust (L3).
