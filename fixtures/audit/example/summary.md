# Audit summary — audit-example — 2027-01-15

- Verdict: **non_determinabile**
- Scope: testnet / paper / BTC
- Window: [1800000000000, 1800086400000) UTC

## Completeness
- Journal events: 4 total, 4 in window
- Missing exit provenance: 1; missing candles: 0
- Decision audit log: not available (limits the verdict)

## Overview
- opening_equity: 1000
- closing_equity: 1004.5974
- realized_gross: 5.0
- realized_pnl: 4.5974
- fees: 0.20260
- funding: 0.2
- unrealized_pnl: 0
- Trades: opened 2, closed 2, wins 1, losses 1, mean R 0.4799338775510204081632653061

## Checks
| ID | State | Reason |
| --- | --- | --- |
| C01 | not_evaluable | requires audit tracking (PR-D6) and saved candles (PR-D3) |
| C02 | not_evaluable | requires saved StepInput/Decision records (PR-D6/D9) |
| C03 | not_evaluable | requires saved review inputs (PR-D6/D9) |
| C04 | not_evaluable | requires readiness and pause history (PR-D5/D7/D8) |
| C05 | not_evaluable | requires audit tracking and historical readiness (PR-D5..D8) |
| C06 | not_evaluable | requires order and protection tracking (PR-D7/D8) |
| C07 | not_evaluable | requires intent transitions and order outcomes (PR-D7/D8) |
| C08 | warn | n/a |
| C09 | not_applicable | exchange-only check; excluded in paper mode |
| C10 | warn | n/a |
| C11 | not_evaluable | requires connectivity, quote age and fallback history (PR-D7/D8) |
| C12 | not_evaluable | requires audit_log sequence tracking (PR-D2/D3/D5/D8) |
| C13 | not_evaluable | requires durable command and config history (PR-D5/D8) |
| C14 | pass | n/a |
| C15 | pass | n/a |

## Trades
- stop-trade LONG: closed (STOP), R -1.05952
- target-trade LONG: closed (TARGET), R 2.0193877551020408163265306122

## Limits
Only C08, C10, C14 and C15 are evaluated in PR-D0. Strategy/risk re-evaluation, tracking completeness, readiness history, venue reconciliation and missed-signal estimates are not yet available.
