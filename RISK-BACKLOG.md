# Per-bot risk backlog

Risk policy is defined in [perpetual-bot-risk/v1](RISK-POLICY.md). The execution and controller contracts are in [ARCHITECTURE.md](ARCHITECTURE.md).

## 1. Testnet example and scoped cleanup

- [x] **Scope cleanup to this run.** Cleanup operates on verified exposure and known client order IDs. Tests cover existing positions and orders, failed reads, a lost acknowledgement and opposite exposure of the same size.
- [x] **Separate simulated evidence from example testnet evidence.** The qualifier labels its evidence source and uses the same durable entry, reconciliation and reduction routines as the exchange binary. [Qualification](bin/roboperp-bot/src/qualification.rs)

## 2. Connect the paper runtime

- [x] **Apply and journal paper risk decisions.** Intrabar reviews and simulated protective fills carry price provenance and preserve any pending funding. Operator Play respects the daily loss latch.
- [x] **Run the strategy through the binary.** The configured EMA/ATR consumes closed entry and trend candles. Strategy and supplied signals share admission and sizing.
- [x] **Execute watchdog and funding wakeups autonomously.** The CLI supports an autonomous monotonic clock and deterministic event time. The watchdog, funding preview and settlement retries run during operator pause.
- [x] **Exercise a full 15-minute CLI scenario.** The binary opens from closed strategy candles, reviews a between-boundary quote, journals a funding-triggered reduction, and processes a protective stop during pause. Restart and redelivery preserve one fill and journal mutation per action. [Paper CLI](bin/roboperp-bot/src/paper_cli.rs) · [Integration tests](bin/roboperp-bot/tests/it/main.rs)

## 3. Persist and restore risk state

- [x] **Verify local accounting and restart.** UTC rollover uses one cutoff for opening equity and allocation. Restart around settlement converges with continuous accounting. Capital transfers and funding at midnight are attributed separately.
- [x] **Exercise storage components with isolated MongoDB.** The replica-set tests cover guarded settings, TTL reservations, concurrent admission, stale evidence, and revision and epoch checks.
- [x] **Use the live lease when saving exchange state.** Majority checkpoint writes update risk and safety atomically under the current owner, epoch and revision. The checkpoint preserves the opening basis, approval and unresolved intents.
- [x] **Test takeover and recovery on the shared exchange path.** A new owner recovers a partial reduction with a lost acknowledgement and a concurrent native stop. The stale owner cannot act. Reconciliation permits a scope change only after verified flat state. A separate scenario backfills delayed midnight funding and restores protection on a partial fill. [Shared execution](bin/roboperp-bot/src/qualification/execution.rs) · [MongoDB storage](crates/telemetry/src/mongo.rs) · [Integration tests](bin/roboperp-bot/tests/it/main.rs)

## 4. Connect exchange execution and the account-wide guard

- [x] **Connect the operational exchange entrypoint.** The binary subscribes to closed strategy candles and book updates and reconciles on a watchdog during Play or Pause. It majority-persists an approved deterministic intent before each entry or risk IOC. Recovery uses client IDs and authoritative venue fills.
- [x] **Run the account guard before every exchange entry IOC.** A fenced account lock covers the fresh venue snapshot and majority reservation transaction. The guard checks all four account limits against verified equity, unified collateral and outstanding reservations. Reservations survive uncertain submission until verified resolution or expiry.
- [x] **Test portfolio rejection and concurrent reservations.** The shared entry path produces zero venue mutations on rejection. MongoDB scenarios cover competing bots, staleness and reservation retry, expiry and release.
- [x] **Reconcile actual fills and protection on the shared path.** The journal records confirmed price, quantity, fee and timestamp. Partial risk and protective fills preserve the actual residual, and replacement protection is verified against the signed exposure and normalized trigger. Unknown evidence blocks entry and scope changes.
- [x] **Keep stop coverage during replacement failures.** Replacement verifies the new stop before retiring the old stop and preserves the target. Tests inject rejected placement, uncertain placement or cancellation, and missing or wrong coverage.
- [x] **Publish live exchange state to the controller.** Readiness, lease and heartbeat, verified exposure, UTC opening basis, remaining budget, pause reason and the last portfolio decision are available through the controller. [Exchange CLI](bin/roboperp-bot/src/exchange_cli.rs) · [Account guard](bin/roboperp-bot/src/account_guard.rs) · [Protection policy](bin/roboperp-bot/src/protection_policy.rs)

## 5. Qualify cadence, limits and parity

- [x] **Complete the candle-close and event-driven comparison.** Both schedules consume the same signal and observations through the same end time. The comparison measures overshoot, reductions, closes, realized slippage weighted by size, fees and settled funding.
- [x] **Exercise operational boundaries.** The CLI, reconciliation and adapter tests cover delayed settlement across midnight, stale or missing evidence, gaps, thin depth, duplicate events, partial fills and verified residual protection.
- [x] **Require the v1 fixture and validate regenerated parity.** The gate verifies the fixture manifest, trace producers and event IDs. Regenerated Rust and SampleBot traces matched all 20 events.
- [x] **Qualify the shared exchange runtime on testnet.** The qualification record identifies the venue and origin of each scenario.

| Scenario | Evidence |
| --- | --- |
| Protected entry, risk Reduce, scoped cleanup | Hyperliquid testnet, BTC perpetual. Filled 0.00350 BTC, reduced 0.00023, verified the stop covering 0.00327 and closed the residual. Final position and owned open orders were zero. |
| Protected entry and risk Close | Hyperliquid testnet, BTC perpetual. A conservative 500 bps review assumption exercised the Close branch through the shared runtime. Verified reduce-only fill of the entire 0.00351 BTC and zero position and owned open orders. |
| Controller and strategy feeds | Hyperliquid testnet and local MongoDB. The operational exchange binary verified flat state and responded through `/live`, `/health`, `/settings`, `/status.portfolio`, `/start` and `/stop`. |
| Restart, concurrent reservation and stale owner | Simulated venue and real local MongoDB replica set. Includes a partial IOC with a lost acknowledgement, concurrent stop, and scope switch after flat verification. |
| Native stop and target, hourly funding backfill, replacement failure, emergency reduce-only | Deterministic shared-path tests and protection policy tests. Earlier standalone adapter qualifications have separate evidence. |

The [pre-mainnet qualification record](RISK-QUALIFICATION.md) tracks the additional live testnet scenarios and the paper shadow window.

### Verification commands

The workspace run passed 241 tests. Both separately run MongoDB tests passed. Formatting, Clippy, crate roots, dependency layers and all nine hostile-input cases passed. Regenerated v1 traces matched 20 of 20 events. The workspace run left the two standalone adapter testnet tests ignored. The table above records the testnet runs of the shared risk path.

```bash
cargo test --locked --offline -p risk-engine -p journal -p paper-venue -p roboperp-bot
cargo test --workspace --locked --offline
cargo fmt --all --check
cargo clippy --locked --offline --workspace --all-targets
cargo xtask roots
cargo xtask layers
cargo xtask corpus
```

Hyperliquid mock integration tests bind to loopback. Run the reservation, fencing and takeover tests from the repository root against an isolated local MongoDB replica set. [Integration tests](bin/roboperp-bot/tests/it/main.rs)

```bash
MONGODB_URI='mongodb://127.0.0.1:27017/roboperp_risk_test?replicaSet=rs' \
  cargo test --locked --offline -p roboperp-bot --test it -- --ignored
```

To regenerate and compare both traces without replacing the repository copies, run these commands from the repository root with the built SampleBot in the sibling `algo-trading` checkout. `gap` requires the copied fixture and writes its report in the temporary directory. [Trace regeneration](xtask/src/main.rs#L126)

```bash
risk_repo="$PWD"
risk_gap_dir="$(mktemp -d)"
mkdir -p "$risk_gap_dir/traces/v1" "$risk_gap_dir/fixtures"
cp -R fixtures/v1 "$risk_gap_dir/fixtures/"
cargo run --locked --offline -q -p roboperp-bot -- --mode replay \
  > "$risk_gap_dir/traces/v1/roboperp.ndjson"
(cd ../algo-trading/sampleBot && node emit-replay-trace.mjs) \
  > "$risk_gap_dir/traces/v1/samplebot.ndjson"
cargo build --locked --offline -p xtask
(cd "$risk_gap_dir" && "$risk_repo/target/debug/xtask" gap --fixture v1)
```

## Deferred extensions

An external pause spanning multiple accounts or fleets remains optional. Venue-wide deployment and shadow certification follow the separate gates in [ARCHITECTURE.md](ARCHITECTURE.md#114-shadow--dry-run-gate).
