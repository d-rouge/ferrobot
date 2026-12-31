# Pre-mainnet risk qualification

The testnet evidence below was collected with the earlier MongoDB store. The PostgreSQL store passes the same local restart, reservation and takeover tests; repeat the testnet scenarios with it before mainnet.

The shared path uses Hyperliquid BTC perpetual on testnet and separate MongoDB replica-set databases. The testnet probes use a 25 USDC allocation and a 30 USDC portfolio cap. The paper shadow uses the configured SampleBot strategy, risk settings and paper capital. It observes closed 5-minute and 15-minute bars, the same sampled order-book snapshots and the same public funding history.

## Testnet execution

| Scenario | Evidence |
| --- | --- |
| Protected entry, risk Reduce and risk Close | Confirmed on testnet in the earlier shared-path qualification: a 0.00350 BTC entry was reduced by 0.00023 with the stop verified over the 0.00327 residual, and a separate run closed the entire 0.00351 BTC reduce-only. The runs finished with zero exposure and zero owned open orders. The current qualification repeated the protected entry and the full risk close of 0.00347 BTC under the documented 500 bps review assumption. A separate 2 bps review returned Hold and cleaned up its protected 0.00347 BTC. |
| Native stop | A 0.00055 BTC short closed through the venue stop at 44,913 USDC. The runtime journal recorded `Stop`, a venue fill and fee of 0.011115 USDC at 09:52:42 UTC on 2026-12-15. Final exposure and owned orders were zero. |
| Native target | A 0.00055 BTC long closed through the venue take-profit at 45,044 USDC. The runtime journal recorded `Target`, a venue fill and fee of 0.011148 USDC at 10:03:42 UTC on 2026-12-15. Final exposure and all BTC orders were zero. |
| Hourly funding recovery | The runtime held 0.00055 BTC across 10:00 UTC on 2026-12-15. After a 22.331-second observation gap it recovered one charge of 0.000308 USDC, timestamped 10:00:00.026 by Hyperliquid. The second reconciliation retained exactly one payment. Scoped cleanup closed the residual and verified zero exposure and zero orders. |
| Stop replacement rejected | A controlled rejection at the adapter boundary left the original stop and target covering the verified 0.00055 BTC position. Both were later removed by the scoped cleanup, which verified flat. |
| Emergency reduce-only | A controlled rejection at the protection boundary exercised the shared emergency path. Testnet filled 0.00055 BTC at 44,888 USDC with a fee of 0.011109 USDC at 09:51:38 UTC on 2026-12-15. The checkpoint recorded the emergency intent and `Emergency` close. Final exposure and owned orders were zero. |
| Controller and strategy feeds | Hyperliquid testnet and local MongoDB. The operational exchange binary verified flat state and responded through `/live`, `/health`, `/settings`, `/status.portfolio`, `/start` and `/stop`. |
| Restart, concurrent reservation and stale owner | Simulated venue and real local MongoDB replica set. Includes a partial IOC with a lost acknowledgement, a concurrent stop and a scope switch after flat verification. |

The lifecycle example verifies execution against the lease-bound checkpoint and checks ending exposure and open orders. Run it on an isolated testnet account with a disposable local PostgreSQL [database](README.md#execution-database). [Qualification entrypoint](bin/roboperp-bot/examples/testnet_risk_path.rs)

```bash
ROBOPER_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_risk_qual_lifecycle' \
  cargo run --locked -p roboperp-bot --example testnet_risk_path -- funding
```

The same example accepts `stop`, `target`, `replace_rejected` and `emergency`. Native trigger scenarios wait for the venue's mark to cross the trigger and report a timeout if the requested leg fails to fill. The funding scenario opens before an hourly settlement, deliberately skips observation across the boundary, and compares one durable payment to the venue history. [Hyperliquid TP/SL](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/take-profit-and-stop-loss-orders-tp-sl) · [Hyperliquid funding](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding)

Risk review uses the displayed closing depth. Entry and IOC limits retain their configured slippage band. When the displayed book does not cover the position, `executable_close_price` prices the uncovered residual at the deepest visible level worsened by `thin_book_bps`, so `review_open` still decides Reduce or Close instead of skipping the review; the IOC remains limited to the configured band and native protection stays in place.

Rust and SampleBot replay matched all 20 regenerated fixture events. Formatting, Clippy, dependency layers, crate roots, nine hostile inputs, 242 workspace tests and both local MongoDB integration tests passed. The funding regression uses the observed 26 ms offset from the UTC boundary.

## Shadow gate

The testnet paper shadow ran from 09:53:23 to 10:58:37 UTC on 2026-12-15, including the 10:00 UTC funding settlement. The current Rust binary processed all 580 input rows, including 239 observations and 13 entry-candle evaluations. All 239 observation digests verified and the run recorded zero collection errors. Rust and the isolated paper SampleBot instance stayed flat, generated zero execution events and ended with 10,000 USDC in settled cash each. Rust's funding watermark reached the last observation and no action was pending. The testnet and controlled paper runs separately exercised trade execution and funding charges on open positions. [Shadow gate](ARCHITECTURE.md#114-shadow--dry-run-gate)

The observation tape SHA-256 is `37c43ff42a1a80853699f5edb412b1b50ee4c94368c987a297a243ee5d113455`. The current Rust candidate state SHA-256 is `62120ac9a83148dc6aa717378455f633a7e919822fee186115c46ee0502b3651`. Its source manifest SHA-256 is `5f93d706336f1af8df53ce23464bbd996c98abf22caf36fd30be748130400b0b`.

Two controlled paper windows use the running NestJS reference services and the Rust paper entrypoint on the same candles, book and funding rate. Both use the same local configuration and advance a synthetic clock. Their captures are separate from the live observation window.

| Controlled scenario | Outcome |
| --- | --- |
| Funding below the risk threshold | Both opened 0.01762 BTC at 45,600 USDC, recorded one funding charge of 0.00081052 USDC at the same timestamp and closed by stop at 44,222.17420408163 USDC. The journal action, reason, quantity, price and fee matched within 0.00000001 for numeric fields. Both ended flat. |
| Funding pushes the stop scenario over budget | Both opened the same position and recorded the same 0.040526 USDC funding charge. Rust reduced 0.00022 BTC, the smallest valid order at that price, before the stop closed the remaining 0.01740 BTC. The reconciled loss was 24.7270 USDC against a 25 USDC budget. Holding the full position until the same stop produced a loss of 25.0300 USDC in the SampleBot baseline. Both ended flat. The operator confirmed the Rust reduction as the expected outcome for this qualification. [Per-bot risk policy](RISK-POLICY.md#funding-and-open-position-risk) |

The controlled comparison also found a stop-price difference due to the price used to anchor the strategy stop. Both executions now base relative protection on the confirmed entry fill. The MongoDB takeover test verifies that the same basis survives a restart. A separate live testnet checkpoint verified a relative target of 45,539.0510090 after a fill at 45,209 and a stop at 44,988.965994. An independent venue read verified final BTC exposure and open orders were zero.

## Cutover review

The BTC perpetual engineering qualification is complete against the Rust risk policy. The controlled funding-induced reduction is the accepted behavioral difference from the historical baseline. The testnet and paper runs ended flat.

- The testnet account returned a 4.5 bps taker fee, which matches the paper shadow settings. The instrument precision recorded in the BTC entry checkpoint is five decimal places. This verifies the settings used in the run. Startup and runtime settings changes now reject a venue taker fee above the risk fee assumption or adapter slippage above the risk band, and older checkpoints without precision reconcile instead of assuming five decimals (covered by offline tests). [Known limits](#known-limits)
- The adapter accepts venue timestamps up to the configured `max_clock_skew_ms` lead (default 1000 ms) and alarms beyond it without mistaking network latency for skew. The shadow's first 116 valid quotes were 361 to 958 ms behind the recorded observation time. No future-timestamp case or address-based order limit was exercised in this live window; the rate-limit classification is covered by offline tests. [Quote validation](crates/adapters/hyperliquid/src/adapter.rs) · [Hyperliquid address limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits)
- The risk policy has a separate adverse stop-gap setting covered by offline tests. The account-wide portfolio guard adjusts its daily loss for venue deposits, withdrawals and transfers recorded after the stored daily baseline; this is covered by offline and local MongoDB tests but has not yet been exercised with a real testnet transfer. Mainnet cutover requires that check and operator sign-off. [Known limits](#known-limits)

## Known limits

- **Thin book.** The uncovered residual is priced on the levels returned by `l2Book`, at most 20 per side, worsened by `thin_book_bps`. On illiquid markets the estimate can be optimistic.
- **Close on a thin book.** The decision uses the full displayed book, but the reduce-only IOC stays within the slippage band. `Close` fills only the in-band liquidity; the residual stays protected by the venue stop and is reviewed again on the next book update.
- **Venue fee.** The taker fee is read once at startup. Controller edits of `fee_bps` are checked against that value; a venue fee-tier change during the run requires a restart.
- **Clock-skew alarm.** The alarm is informational: it is published in `clockSkew` in the bot state but does not block entries. A venue timestamp lagging beyond the tolerance can mean a local clock running ahead or a stale venue snapshot.
- **Account transfers.** The account guard adjusts the daily loss with the venue ledger movements after the stored daily baseline. Transfer fees are ignored, so the error, bounded by the fee, always reports a larger loss. USDC movements with an unestablished effect (`borrowLend`, `cStakingTransfer` and similar) and unknown entries block entries with `account_transfers_unavailable` for the rest of the day. `portfolioMargin` mode is not supported.
- **Funding carry.** The funding interval is read from `predictedFundings`, because `metaAndAssetCtxs` does not report it. `carry()` is used only by the contract tests, not by the runtime.

An external pause spanning several accounts or fleets remains optional. Venue-wide deployment and shadow certification follow the gates in [ARCHITECTURE.md](ARCHITECTURE.md#114-shadow--dry-run-gate).
