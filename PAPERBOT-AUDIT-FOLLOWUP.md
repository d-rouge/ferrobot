# PaperBot database audit follow-up

Source [PaperBot database audit of 2026-12-14](../algo-trading/sampleBot/docs/paperbot-db-audit-2026-12-14.md). This review checks the Node.js bot at `6710997`, the current Rust worktree, and a read-only snapshot of the local paper database taken at **2026-12-14 16:20:47 UTC**. The database had no new journal events or signal decisions after the audit cutoff of 14:29 UTC. The snapshot can establish which historical records remain incomplete. Closure of a code defect also requires a regression test that exercises the affected boundary.

## PB-01 · Paper balance and margin

**Node.js — open, reproduced.** The risk service sizes from the replayed balance. The execution preflight compares the resulting margin with the venue's available USD, which is the fixed paper seed. The venue account snapshot uses the same fixed value. The database still contains the 28 `insufficient_exchange_balance` rejections. An isolated run sized a plan requiring **1,034.8963 USD** from a replayed balance of **1,034.897 USD**, while the paper venue reported **1,000 USD** available. [Sizing](../algo-trading/sampleBot/src/risk/risk.service.ts#L91) · [Execution preflight](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L95) · [Paper balance and snapshot](../algo-trading/sampleBot/src/execution/paper-venue.ts#L98)

**Rust — mitigated at sizing, still open end to end.** The shared policy caps sizing by verified available margin, operating balance and allocation ceiling. The isolated `risk-review` scenario stayed within both a 1,000 USD margin input and a 900 USD input. `PaperVenue::available_usd` and `account_snapshot` still use configured capital. The integrated paper runtime must supply the reconciled basis consistently to both sizing and execution. [Shared sizing](crates/risk-engine/src/perpetual.rs#L297) · [Paper available USD](crates/paper-venue/src/venue.rs#L665) · [Paper account snapshot](crates/paper-venue/src/venue.rs#L1038)

- [ ] Derive paper equity and available margin from the reconciled journal and allocation. Use the same snapshot in the sizing and execution checks, including active reservations and fees.
- [ ] Test a gain above the starting allocation, a drawdown below it, and an explicit capital change. A plan that passes the sizing check should also pass a preflight using the same snapshot and inputs.

## PB-02 · Missing exit candle

**Node.js — open, reproduced.** `exitCandleAt` adds five minutes to the trigger close timestamp. At the close boundary that makes the history service request an unpublished candle. An isolated run through the real `CandleHistoryService`, with in-memory market data and cache, reproduced the null result. A window ending at the trigger timestamp returned the expected candle. The paper test passes with the next candle preloaded. All 14 database closes still lack an exit candle. Seven have `candleUnavailable` set and seven lack that field. Both latest closes have an exact matching 5-minute candle in the cache. [Exit lookup](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L875) · [History window](../algo-trading/sampleBot/src/market-data/candle-history.service.ts#L81) · [Existing paper test](../algo-trading/sampleBot/test/paper-venue.test.mjs#L386)

**Rust — present in replay, open in the runtime journal.** The v1 close trace contains a trigger candle and replay builds it from the triggering input. The paper protective fill carries a timestamp and price source. The runtime journal event has no exit-candle field, so the trace alone does not close the trade-review gap. [Trace contract](crates/domain/src/trace.rs#L185) · [Replay close](bin/roboperp-bot/src/replay.rs#L593) · [Paper protective fill](crates/paper-venue/src/fill.rs#L95) · [Runtime journal model](crates/journal/src/lib.rs#L86)

- [ ] In Node.js, resolve the exact trigger candle at its close boundary. Test the real history window at settlement with all prior candles published and the next candle absent. Cover both `CLOSE` and `REDUCE`.
- [ ] In Rust, carry verified trigger-candle provenance from paper matching into the durable `CLOSE` and `REDUCE` journal paths. Distinguish an exchange fill with no known trigger candle from a verified paper OHLC trigger.
- [ ] Assess historical recovery separately. Use the original market, timeframe, source and exact trigger boundary. Retain an explicit missing-evidence marker where the original snapshot cannot be verified.

## PB-03 · Execution mode in the description

**Open in both implementations.** The Node.js database reports paper mode in settings and capabilities, while the description says `Hyperliquid orders`. Its source description builder does not take the execution mode. The Rust builder has the same gap for perpetuals. [Node.js registration](../algo-trading/sampleBot/src/bots/bots.service.ts#L179) · [Node.js description](../algo-trading/sampleBot/src/bots/bot-description.ts#L4) · [Rust description](crates/telemetry/src/lib.rs#L184)

- [ ] Build and publish the description from the effective mode, venue, network and market. Cover paper, exchange and spot observation in tests.
- [ ] Verify on the next authorized startup that the persisted description and controller view agree with the effective mode.

## PB-04 · Offline heartbeat and stale safety state

**Node.js — existing safeguards cover part of the finding.** The heartbeat is still timestamped 14:23:53 UTC and the last stored safety record is still `READY_FOR_ENTRIES` / `FLAT` from 14:23:48 UTC. Both lease counts are zero for active records. The controller derives offline status from heartbeat age, blocks Play for offline bots and applies a freshness check on scope changes. The live health view also degrades when reconciliation is stale. The stored record is historical evidence. The checks do not establish that the dashboard displayed the stale ready state as current. [Online status](../algo-trading/controller/api/src/bots/bot-views.ts#L50) · [Play guard](../algo-trading/controller/api/src/bots/bots.service.ts#L338) · [Scope guard](../algo-trading/controller/api/src/bots/bots.service.ts#L605) · [Live health](../algo-trading/sampleBot/src/safety/runtime-state.service.ts#L249)

**Rust — open at runtime.** The classifier handles unavailable exposure and the risk policy can request reconciliation. The bot still needs runtime ownership, freshness and readiness publication, tracked in the [execution-plane review](REVIEW-EXECUTION-PLANE.md) and [risk backlog](RISK-BACKLOG.md).

- [ ] Regression-test a stale safety record with an expired lease. The controller must show the bot offline and reject Play, and a restart must publish fresh verified exposure before admitting entries.
- [ ] Test a fresh heartbeat with stale venue reconciliation. A heartbeat alone must not qualify the bot as ready to trade.

## PB-05 · Intents, provenance and warmup evidence

| Finding | Status and remaining work |
|---|---|
| Seven early trades lack intents | **Historical gap.** A scoped join confirmed that all seven missing intents belong to the Dec 10–11 opens. All seven later opens have intents. Preserve the historical gap and verify durable intent linkage for every new Rust entry. [Rust safety requirements](ARCHITECTURE.md#4-execution-safety-cratessafety) |
| Normal fill fee stays empty on the intent | **Open.** All seven existing intent fees are empty. The normal Node.js path records size and price, then reads the actual fee for the journal. Only ambiguous-fill recovery populates the intent fee. Persist the fee after authoritative fill lookup on the normal path and test that intent and journal agree. Include it when implementing Rust intent persistence. [Normal transition](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L190) · [Authoritative fill](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L278) · [Recovery](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L834) |
| Early exits lack provenance | **Historical gap in Node.js, incomplete runtime linkage in Rust.** Seven closes lack quote and exit price sources, candle and funding availability flags, and fill IDs. The current Node.js path writes these fields on new exits. Verify equivalent provenance for new Rust events and only enrich historical records with independently verified evidence. [Node.js exit provenance](../algo-trading/sampleBot/src/paper-execution/paper-execution.service.ts#L429) · [Rust journal model](crates/journal/src/lib.rs#L86) |
| Early error lacks classification | **Covered for new Node.js retry events.** The Dec 10 record still lacks classification. The three later error records checked carry cause and retry classification, and the runner tests verify retryable and permanent errors. Rust has typed error classes and trace examples. Live persistence and recovery tests remain part of the runtime work. [Node.js failure logging](../algo-trading/sampleBot/src/paper-execution/strategy-runner.service.ts#L265) · [Rust trace](crates/domain/src/trace.rs#L361) |
| Initialization report missing | **Operational verification still open.** The Node.js report is produced by a separate initialization simulation, and no report is stored for this bot. Absence alone does not establish a warmup defect. Run the existing simulation during a planned paused session if a stored report is required for qualification. Define the equivalent persisted report for the Rust runtime. [Node.js initialization endpoint](../algo-trading/sampleBot/src/strategy/strategy-initialization.controller.ts#L13) · [Report persistence](../algo-trading/sampleBot/src/strategy/strategy-initialization.service.ts#L213) |

## Verification completed

- Read-only MongoDB queries checked counts, timestamps, candle availability and scoped intent coverage. There were 28 execution events, 14 opens, 14 closes and seven closed intents.
- Two isolated Node.js checks reproduced PB-01 and PB-02 without modifying the database. The selected `paper-venue`, `strategy-runner`, `strategy-initialization` and `bots` tests passed all **45** cases against the local compiled artifacts.
- `cargo test --offline -p paper-venue -p market-data -p roboperp-bot -p telemetry` passed **28** tests. The isolated Rust risk review kept the margin requirement within the supplied funds. Verification scope was local code, tests and paper data.
