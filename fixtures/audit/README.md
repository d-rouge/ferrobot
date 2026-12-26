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

## `violations/`

Il [report](violations/report.md) per il [bundle](violations/bundle.json)
mostra come documentare quattro violazioni sullo stesso trade sintetico.

| Controllo | Evidenza da verificare |
| --- | --- |
| C02 | Nel record 121 il motivo `unexpected_override` compare solo nella decisione registrata. Entrambe le azioni indicano un long. |
| C04 | Il record 122 documenta `entries_paused=true` prima dell’invio 123. La readiness iniziale ignota rende parziale la copertura. |
| C06 | Il fill 125 precede la conferma 126 di 30 ms, oltre i 10 ms configurati. |
| C15 | Per `trade` la perdita di 5.0975 include 0.0975 di fee e supera il budget di 5. |

C01, C03, C05 e C11 restano non valutabili. Le violazioni accertate
determinano comunque `non_conforme`. Nel [primo report](example/report.md)
le lacune in assenza di violazioni prevalgono invece sui due rilievi.

## Verifica

Ogni cartella contiene il bundle sintetico, la sintesi Rust `summary.md` e
un `report.md` di riferimento scritto seguendo la procedura. I test in
[audit.rs](../../bin/roboperp-bot/tests/it/audit.rs) confrontano la sintesi
con il renderer e verificano struttura, verdetto, coperture e riferimenti
dei report rispetto ai bundle. Non eseguono un modello linguistico.
Per verificare l’integrità dei file eseguire `sha256sum -c manifest.sha256`
dentro ciascuna cartella.
