# Audit summary — audit-example — 2027-01-15

- Verdict: **non_determinabile**
- Scope: testnet / paper / BTC
- Window: [1799971200000, 1800057600000) UTC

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
- Trades: opened 2, closed 2, wins 1, losses 1, mean R 0.45974

## Operations
- Ready time (ms)  0
- Blocked time (ms)  0
- Unknown time (ms)  86400000
- Submission to fill p95 (ms)  n/a
- Fill to verification p95 (ms)  n/a

## Decision replay
| Area | Total | Matching | Divergent | Unavailable | Omitted |
| --- | ---: | ---: | ---: | ---: | ---: |
| strategy | 0 | 0 | 0 | 0 | 0 |
| risk | 0 | 0 | 0 | 0 | 0 |

## Checks
| ID | State | Reason |
| --- | --- | --- |
| C01 | not_evaluable | Entry timeframe absent or changed |
| C02 | not_evaluable | Incomplete log, unavailable replay inputs or omitted reviews |
| C03 | not_evaluable | Incomplete log, unavailable replay inputs or omitted reviews |
| C04 | not_evaluable | Missing admission history or submission evidence |
| C05 | not_evaluable | Incomplete policy or account evidence |
| C06 | not_evaluable | Missing deadline, fill, plan or verified protection |
| C07 | not_evaluable | Incomplete order or intent history |
| C08 | warn | n/a |
| C09 | not_applicable | exchange-only check; excluded in paper mode |
| C10 | warn | n/a |
| C11 | not_evaluable | Incomplete data observations or missing connection thresholds |
| C12 | not_evaluable | Missing boundary evidence, lease history, late records or an uncertain interval |
| C13 | not_evaluable | Missing hash chain or subsequent decision evidence |
| C14 | pass | n/a |
| C15 | pass | n/a |

## Trades
- stop-trade LONG: closed (STOP), R -1.05952
- target-trade LONG: closed (TARGET), R 1.979

## Blocked signals (estimates)
Estimates use complete candles after the block. Stop takes precedence on a tie. Gross R excludes fees, funding and exit slippage. Estimates do not affect P&L or the verdict.

## Daily history
No comparable history (no history directory supplied)
