# Audit summary — test-bot — 2027-01-15

- Verdict: **non_conforme**
- Scope: testnet / paper / BTC
- Window: [1799971200000, 1800057600000) UTC

## Completeness
- Journal events: 2 total, 2 in window
- Missing exit provenance: 0; missing candles: 0
- Decision audit log: available

## Overview
- opening_equity: 1000
- closing_equity: 994.9025
- realized_gross: -5
- realized_pnl: -5.0975
- fees: 0.0975
- funding: 0
- unrealized_pnl: 0
- Trades: opened 1, closed 1, wins 0, losses 1, mean R -1.0195

## Operations
- Ready time (ms)  57599800
- Blocked time (ms)  150
- Unknown time (ms)  28800050
- Submission to fill p95 (ms)  20
- Fill to verification p95 (ms)  30

## Decision replay
| Area | Total | Matching | Divergent | Unavailable | Omitted |
| --- | ---: | ---: | ---: | ---: | ---: |
| strategy | 120 | 119 | 1 | 0 | 0 |
| risk | 0 | 0 | 0 | 0 | 0 |

## Checks
| ID | State | Reason |
| --- | --- | --- |
| C01 | not_evaluable | Missing closed candles or incomplete log |
| C02 | fail | n/a |
| C03 | not_evaluable | Incomplete log, unavailable replay inputs or omitted reviews |
| C04 | fail | Missing admission history or submission evidence |
| C05 | not_evaluable | Incomplete policy or account evidence |
| C06 | fail | n/a |
| C07 | pass | n/a |
| C08 | pass | n/a |
| C09 | not_applicable | exchange-only check; excluded in paper mode |
| C10 | pass | n/a |
| C11 | not_evaluable | Incomplete data observations or missing connection thresholds |
| C12 | pass | n/a |
| C13 | pass | n/a |
| C14 | pass | n/a |
| C15 | fail | n/a |

## Trades
- trade LONG: closed (STOP), R -1.0195

## Blocked signals (estimates)
Estimates use complete candles after the block. Stop takes precedence on a tie. Gross R excludes fees, funding and exit slippage. Estimates do not affect P&L or the verdict.

## Daily history
No comparable history (no history directory supplied)
