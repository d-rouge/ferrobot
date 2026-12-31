# Lighter provider checklist

Paper mode uses public Lighter market data and simulated execution.
The optional guarded exchange CLI supports testnet only. See the [adapter guide](../crates/adapters/lighter/README.md)
for configuration, limits, examples and recovery.

## Protocol and provider

- [x] Add the Rust adapter and register it in the workspace, layer checks
  and crate-root checks. Keep adapter dependencies within L0/L1.
- [x] Map per-network perpetual market IDs, size and price grids, leverage,
  minimum sizes and notionals, public fees and funding units.
- [x] Expose market data and paper execution through the exchange ports.
  Reject inconsistent simulator settings and unsupported capabilities.
- [ ] Recheck live schemas, authentication, rate limits and testnet behavior
  against current official documentation before enabling exchange execution.
- [x] Route paper sessions through the central [provider selection](../bin/roboperp-bot/src/providers.rs)
  and expose the shared `PaperFeed` interface to the scheduler.
- [x] Translate native account records to the [shared IOC checks](../crates/exchange-port/src/reconciliation.rs).
  Preserve the testnet journal format and the signed transaction boundary.
- [x] Register supported capabilities and exact tests in the
  [adapter matrix](../crates/adapters/lighter/contracts.toml). The paper session
  and signed IOC transport are separate from full venue execution.

## Public data and paper mode

- [x] Consume WebSocket snapshots and incremental books. Check continuity,
  freshness and prices. Handle heartbeats, disconnects, bounded backoff,
  resubscription and connection counters.
- [x] Read REST metadata, closed candles and hourly funding. Detect missing
  history, recover from persisted candle boundaries and prioritize overdue funding.
- [x] Add `--mode paper --provider lighter` with isolated account names,
  a shared simulator ledger, venue minimums and public quotes.
- [x] Add `--auto` scheduling, strategy warmup, aligned candle boundaries
  and fresh quote checks. Include manual and automatic paper examples.
- [x] Cover malformed inputs, gaps, reconnects, provider contracts, minimum
  size checks and restart scheduling with offline tests.

## Private account and testnet submission

- [x] Implement token-based account snapshots and updates for balances,
  positions, orders and trades. Support token replacement, reconnection,
  bounded REST backfill, deduplication and fill quantity checks.
- [x] Pin the Rust signing dependency and document its license. Check IOC
  encoding and signature verification against a public Go vector and
  ephemeral test input. Restrict signing to testnet chain 300.
- [x] Synchronize the nonce, reserve before signing and verify the signature.
  Send a single IOC over a testnet-only WebSocket. Correlate acknowledgements
  by request ID and hash and surface uncertain outcomes without resubmission.
- [x] Add the optional `lighter-testnet` bot library feature. Lock and replay
  a durable journal, sync before transmission, preserve pending attempts
  across restarts and reject duplicate client IDs and nonces.
- [x] Reconcile a unique terminal order against the account, market, side,
  reduce-only flag and observed fills. Preserve unresolved attempts on
  missing evidence. Record order and trade IDs separately from the trade ledger.
- [x] Test loopback submission, refusals, ambiguous replies, competing writers,
  truncated journal records, duplicate reservations and restart recovery.
- [x] Sign testnet reduce-only stop loss and take profit for long and short
  positions. Check live order evidence for every requested leg in a single view.
- [x] Sign cancellation by client ID, venue order ID or single-market scope.
  Preserve uncertain attempts and distinguish fills from confirmed cancellations.
- [x] Journal management outcomes separately from IOC settlement. Test replay,
  missing orders, residuals, partial coverage and cancellation races offline.
- [ ] Verify native trigger states, both protective legs, residual orders,
  expiry, market-scoped cancellation and fill races on authorized testnet.
- [ ] Validate authenticated subscriptions, token renewal, signing and IOC
  delivery end to end on testnet with operator authorization and credentials.
- [ ] Review signing dependency security and maintenance. Expand interoperability
  coverage beyond the current IOC vector.
- [x] Handle recovery when an attempted transaction never appears in history.
  Release requires complete exhausted history, no matching order or orphan
  fill and an unchanged venue `nextNonce`; higher nonces and acknowledged
  attempts stay pending. Offline tests cover replay, scope and refusal paths.
- [x] Implement the optional testnet `ExecutionClient` with preconfigured
  leverage, scoped cancellation, durable submissions, recovery, IOC aggregation,
  protective fills, funding and account-wide perpetual exposure.
- [x] Validate both legs before submission and verify the stop before sending
  the target. Expose a caller-driven monitor for residual sibling cancellation.
- [x] Bind the bot's shared risk reservation to the canonical signing account.
  Keep the database, reservation policy and journal ownership in the bot.
- [ ] Verify fee, P&L, collateral, leverage and funding fields on authenticated
  testnet. Reconcile cash transfers and funding gaps with the durable risk ledger.
- [x] Integrate the runtime's client ID allocator, fresh quotes, risk reservations,
  fill posting and supervision of partial exits, expiry and monitor restarts.
  Added loopback offline execution-contract verification; the matrix entry
  remains disabled until authorized live qualification.
- [x] Wire a guarded testnet runtime (`GuardedTestnet` plus the feature-gated
  example) with entries paused until explicitly armed and a fresh ready
  status. Review readiness separately before considering mainnet.
  Mainnet orders always require explicit operator authorization.
- [x] Add an explicit testnet CLI route with paused maintenance, single-signal
  arming, venue cost checks and validation of externally supplied forecasts.
- [x] Reject journal replay of a released reservation when the recorded
  venue nonce differs from the reserved nonce in either direction.
- [ ] Qualify the CLI with PostgreSQL and an authorized testnet account, including
  restart after uncertain delivery and fresh funding observations.

## Offline milestone — `lighter-offline-v1`

- [x] Complete the offline provider implementation and guarded CLI checks.
  This Git tag covers simulated execution, loopback transport and replay.
  The signing dependency review, additional interoperability vectors and
  authenticated venue qualification remain open. The capability matrix
  keeps `execution = false` until qualification.

## Offline verification

The isolated Git index was tested on 2026-12-29. The suites below overlap.

- [x] `cargo xtask ci` passed. The default workspace suite reported 442
  passed, 10 ignored and zero failures. Roots, layers and adapter contracts
  passed. The hostile-input sweep ran 19 cases without panics. All 20 v1
  oracle events matched with zero gap.
- [x] With `lighter/testnet-signing` and `roboperp-bot/lighter-testnet` enabled,
  189 tests passed across the two packages. Six MongoDB tests were ignored.
  The adapter passed 39 unit tests and two integration tests. The bot passed
  21 library, nine binary and 118 integration tests.
- [x] Formatting and Clippy passed for both optional features with all targets
  and warnings denied.

- [ ] Run authorized live testnet verification separately. These checks used
  offline inputs and local servers for submissions. No venue orders were sent.

## References

- [Lighter developer documentation](https://docs.lighter.xyz/developers)
- [Official Python SDK and examples](https://github.com/elliottech/lighter-python)
- [Official Go SDK](https://github.com/elliottech/lighter-go)
- [Proposal for an official Rust SDK](https://github.com/elliottech/lighter-python/issues/91)
