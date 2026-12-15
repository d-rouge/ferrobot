# Per-bot perpetual risk policy

`perpetual-bot-risk/v1` is the shared execution contract for bots on comparable perpetual markets. Each bot has its own capital allocation, journal and limits. The operator sets percentages and execution constraints. The strategy selects its candle timeframe and proposes the initial stop, optional target and strategy exits. The risk policy owns admission, sizing and mandatory risk reductions. An external guard can suspend new entries across bots independently of this per-bot policy.

## Controller and execution interfaces

The read-only contract is available through `OperationContext::risk_contract()` in telemetry and through `roboperp-bot --mode risk-contract`. The latter returns the version, instrument, trading-day convention, sizing rule and intervention policy as JSON. Use the same version across perpetual bots. Scope positions, fills, funding and capital by bot, account/network, instrument and execution mode.

The Rust entry points are `PerpetualRisk::review_entry`, `PerpetualRisk::review_open`, `RiskDay::open` and `RiskSchedule::next_wakeup`. For the offline NDJSON interface, run `roboperp-bot --mode risk-review`. The first line is an object containing `contract`, `config` (the `RiskConfig` document) and `max_data_age_ms`. Subsequent lines accept these events and emit one JSON response per event.

| Event | Input | Response |
|---|---|---|
| `open_day` | `at_ms`, `settled_balance`, `unrealized_price_pnl`, `allocation_ceiling` | Opening snapshot to persist and reuse for that bot and UTC day |
| `entry` | `review` with `EntryReview` fields | Block reason or sized entry and the approved trade budget |
| `open_position` | `review` with `ExitReview` fields | `hold`, `reconcile`, `reduce` or `close`. An exit request identifies the trade, event and quantity. |
| `next_wakeup` | `schedule` with `watchdog_interval_ms` and `funding_lead_ms`, plus `now_ms`, `last_review_ms`, `next_settlement_ms` and `reviewed_settlement_ms` | Next due watchdog, funding preview or funding reconciliation |

Timestamps are Unix milliseconds. Decimal amounts accept decimal strings. The NDJSON interface consumes normalized observations and returns decisions without venue credentials. The legacy `--mode replay` continues to run the v1 SampleBot parity scenario.

## Capital, UTC day and entry budget

At 00:00 UTC, persist the opening equity using reconciled cash and the price P&L of any carried position. Read the opening state with `RiskJournal::before` so fills and funding timestamped exactly at midnight belong to the new day. For a first start during the day, use the initial allocation and effective start snapshot. A restart reloads the same opening snapshot and trade history. The opening operating capital is the smaller of the settled balance, the opening equity (settled balance plus unrealized price P&L) and the authorized ceiling, floored at zero. Positive surplus is reserved for release and excluded from sizing until the controller records its reassignment. The opening balance after losses can be smaller than the ceiling. Existing exposure keeps its approved trade budget across midnight. The cooldown is measured from the final close in full entry-timeframe candles.

The daily limit in USD is opening operating capital times the daily loss fraction. Daily P&L is current equity minus opening equity, adjusted for transfers effective since the opening snapshot. Equity is settled cash plus unrealized **price** P&L. Cash includes settled fees and funding. A new trade's budget is the minimum of the risk fraction applied to the current settled operating balance, the daily limit, and the remaining daily budget. The remaining budget is the daily limit plus daily P&L. When reconciled equity exhausts the daily budget, the runtime latches the entry pause for that UTC day, including during an operator pause. The entry input also accepts an operator or portfolio pause through `entries_paused`. Position-risk reviews continue during the pause. Venue margin, liquidity, leverage, quantity precision and minimum order value can reduce the order further.

Persist the approved USD trade budget and the strategy's protection basis with the entry intent. Calculate a relative stop or target from the confirmed entry fill and keep absolute triggers at the approved prices. Carry the confirmed entry price, residual quantity, trade-level cash P&L and budget forward after each fill. Keep the day snapshot immutable. Book capital releases or additions as explicit capital adjustments, with fresh available-margin evidence before releasing funds.

## Funding and open-position risk

The journal's `RiskJournal::mark_to_market` requires reconciled funding history through the requested timestamp and a verified mark for any open position. It applies actual funding at its settlement timestamp, deduplicates payments by durable ID, and removes legacy funding already assigned to an exit before applying the payments. A paid amount is a debit and a received amount is a credit. The open trade's cash P&L includes prior reductions, paid fees and settled funding. Use this projection for risk equity and the current settled balance. Use its journal view for opening counts, processed signals and the last final close.

The executor supplies the executable closing price estimated for the observed size and the verified stop trigger and covered quantity. It includes a conservative forecast of the next relevant funding debit per unit. A forecast affects the stop scenario and entry sizing. Settled funding is already present in the cash P&L of the trade. Estimated exit fees and the separate adverse stop-gap slippage (`stop_gap_bps`) are included in the decision and in entry sizing; entry slippage retains its own configured band.

| Condition | Default decision |
|---|---|
| An action is pending, observations are stale, or stop coverage is unverified | Reconcile before another action |
| Closing on the estimated executable price would meet or exceed the trade loss budget | Request a full reduce-only close |
| The stop scenario exceeds the budget and an immediate close is still within it | Request a reduce-only quantity that brings the estimated risk on the residual within the budget |
| A reduction would leave an impractically small residual | Request a full reduce-only close |
| Both price scenarios meet policy | Hold with the verified protection |

Record confirmed risk fills with journal reason `RISK`. After a partial fill, verify the remaining protective coverage, update the journal and evaluate again under a fresh event ID. Keep the stop at its strategy level for this default intervention. A future break-even or trailing policy must explicitly authorize tightening and verify the resulting protective order.

## Cadence and execution boundary

Evaluate strategy signals on closed candles of the strategy timeframe. Evaluate open risk on relevant book updates, fills, protection changes and funding events. The watchdog is independent of candles and provides a fallback check when event traffic is quiet. `next_wakeup` schedules a funding preview using the venue settlement time and configured lead, then a settlement check. The executor feeds back which preview it evaluated. It reconciles missing confirmations before issuing another order. These settings specify observation timing and do not require periodic REST queries.

Paper execution can apply a `RiskExit` with `PaperVenue::execute_risk_exit`. It checks simulated protective fills first, bounds the request by the observed residual and available depth, and replays the same fill on retries of a decision ID. The paper protective feed uses closed five-minute bars. Replay decisions within a strategy candle use the finer execution feed and its observable cutoff. For a timing comparison against bar-close-only risk, keep strategy signals fixed and measure budget overshoot, reductions, slippage and costs using sufficiently fine observations to resolve event order.

Exchange execution applies S1–S8 through the shared runtime used by `--mode exchange` and the testnet qualifier. It stores intents under the active lease, reconciles by client ID, reserves account-wide capacity and publishes verified state to the controller. During operator pause, the runtime continues managing existing positions and their protection.

The [pre-mainnet qualification record](RISK-QUALIFICATION.md) holds the testnet evidence, known limits and cutover checks.
