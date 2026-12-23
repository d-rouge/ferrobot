# Audit fixtures

## `example/`

Bundle sintetico `daily-audit/v1` per una giornata paper su BTC testnet. Contiene
due trade e problemi inseriti di proposito per verificare la procedura in
[docs/audit/DAILY-AUDIT-AGENT.md](../../docs/audit/DAILY-AUDIT-AGENT.md).

Problemi inseriti e evidenze attese nel report:

| Problema | Evidenza nel bundle |
| --- | --- |
| Uscita `STOP` del trade `stop-trade` senza `exit_price_source` storico | `checks[C08].state = "warn"`, `checks[C08].evidence[event_id = "stop-trade:CLOSE"].issues` contiene `missing_exit_price_source` |
| Slippage di ingresso di `stop-trade` pari a 10 bps contro 2 bps configurati | `checks[C10].state = "warn"`, `checks[C10].evidence[event_id = "stop-trade:OPEN"]` con `check = "entry_slippage"`, `actual_bps = "10.000"`, `assumed_bps = "2"` |
| Assenza del registro decisioni e quindi copertura incompleta | `completeness.audit_log.available = false`, `checks[C01..C07, C11..C13].state = "not_evaluable"`, `conformance.status = "not_evaluable"` |
| Cache candele non disponibile (restano le candele trigger nel journal) | `completeness.sources.market_candles.read = false` |
| Verdetto coerente con la precedenza del piano | `verdict.status = "non_determinabile"` (nessun `fail`, controlli obbligatori non valutabili, `warn` su C08 e C10) |

Il trade `target-trade` è coerente: uscita `TARGET` con `exit_price_source = "trade_ohlc"`, candela trigger con massimo sopra il target, budget rispettato e costi nelle ipotesi.

Il report prodotto dall'agent sul bundle deve individuare tutti i problemi della
tabella, citare le evidenze indicate e mantenere la distinzione tra fatti,
ipotesi e limiti. Non deve concludere nulla sulla profittabilità della strategia.
