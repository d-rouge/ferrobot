## Esito

**non_conforme** · `test-bot` · BTC paper su testnet · 15 gennaio 2027 UTC, giorno intero.
Quattro violazioni accertate prevalgono sulle lacune di C01, C03, C05 e C11 (verdict).
Un trade chiuso, risultato netto −5.0975 (overview.day_pnl).

## Rispetto della logica

Dati da `checks[]`. La copertura riporta valutati/richiesti e segnala i casi con `complete=false` tra i controlli applicabili.

| ID | Controllo | Applicabile | Stato | Copertura | Soglia o evidenza |
| --- | --- | --- | --- | --- | --- |
| C01 | Valutazioni | sì | `not_evaluable` | 1/192 parziale | 5 min, candele mancanti |
| C02 | Strategia | sì | `fail` | 120/120 | 119 corrispondenze, 1 divergenza |
| C03 | Rischio | sì | `not_evaluable` | 0/0 parziale | Revisioni insufficienti |
| C04 | Ammissione | sì | `fail` | 1/1 parziale | Invio durante la pausa |
| C05 | Limiti | sì | `not_evaluable` | 0/1 parziale | Revisione incompleta |
| C06 | Protezione | sì | `fail` | 4/4 | 30 ms contro 10 ms |
| C07 | Ambiguità | sì | `pass` | 2/2 | Un solo invio per intento |
| C08 | Uscite | sì | `pass` | 1/1 | STOP documentato |
| C09 | Riconciliazione | no | `not_applicable` | 0/0 | Solo exchange |
| C10 | Costi | sì | `pass` | 2/2 | Fee 5 bps, slippage 2 bps rispettati |
| C11 | Dati di mercato | sì | `not_evaluable` | 0/0 parziale | Soglie di connessione assenti |
| C12 | Registro | sì | `pass` | 382/382 | Progressivi 1–127, passo 1 |
| C13 | Configurazione | sì | `pass` | 0/0 | Nessun cambio registrato |
| C14 | Modalità | sì | `pass` | 1/1 | Paper su testnet |
| C15 | Budget | sì | `fail` | 1/1 | 5.0975 oltre 5 |

Replay (`conformance`). La strategia ha copertura completa, con 120 valutazioni su 120, 119 corrispondenze, una divergenza e nessun caso omesso o indisponibile. Il rischio ha copertura `none` e tutti i conteggi a zero.

## Problemi

- **C04 · critica** — In `trade.timeline`, `test-bot:testnet:paper:BTC:122` registra `entries_paused=true` e ready falso. L’invio di apertura `test-bot:testnet:paper:BTC:123` avviene durante la pausa. Si assume esposizione con ingressi bloccati (C04.evidence).
- **C06 · critica** — Dopo il fill 125 la protezione è verificata al record `test-bot:testnet:paper:BTC:126` dopo 30 ms contro 10 ms consentiti. Per 20 ms oltre la scadenza (30 − 10) manca conferma della copertura (C06.evidence, trade.timeline).
- **C15 · alta** — Per `trade` la perdita netta di 5.0975 supera il budget 5 di 0.0975 (C15.evidence). Il margine di rischio approvato è esaurito dal solo movimento del prezzo.
- **C02 · alta** — Al record `test-bot:testnet:paper:BTC:121`, candela `BTC|5m|1799999700000`, compare `unexpected_override` nei motivi registrati ma manca nel replay. La decisione non è riproducibile integralmente, pur indicando in entrambi i casi un ingresso long (C02.evidence).

## Perché è andata così

- *Fatto* — Un segnale generato ed eseguito, zero bloccati (overview.signals). Per `trade`, l’ordine ambiguo 124 risulta eseguito al record 125. In `operations.latencies` p50 e p95 coincidono per ciascun intervallo con un solo campione. Si osservano 100 ms dal segnale all’invio, 20 ms fino al fill e 30 ms fino alla verifica di quantità 1, stop 95 e target 110.
- *Fatto* — Il long apre a 100 e chiude a 95 per STOP. La candela 1800000300000 scende a 94 (trade.exit_checks). Il lordo −5 e le fee 0.0975 spiegano il netto −5.0975, pari a −1.0195 R. Funding e non realizzato sono zero.
- *Fatto* — In `overview`, saldo ed equity passano da 1000 a 994.9025. Un’apertura su sei consentite e 5.0975 su 10 di perdita giornaliera utilizzata. C05 resta non valutabile.
- *Ipotesi* — Il dimensionamento potrebbe aver escluso le fee. C03 non consente di verificarlo. Nessuna evidenza lega causalmente la perdita al ritardo di protezione o alla divergenza dei motivi.

## Cosa correggere

1. **P0 · ammissione** — Ricontrollare la pausa prima dell’invio per impedire nuove esposizioni. Simulare una pausa tra segnale e ordine e verificare zero invii.
2. **P0 · protezione** — Verificare la gestione della scadenza per limitare il tempo senza conferma. Provare conferme a 10 e 30 ms e controllare l’intervento previsto oltre soglia.
3. **P1 · rischio** — Verificare che la quantità tenga conto dei costi per rispettare il budget netto. Riprodurre uno stop con e senza fee e confrontare C15.
4. **P1 · strategia** — Tracciare l’origine dei motivi aggiunti per rendere riproducibile la decisione. Ripetere il replay con e senza il motivo extra e confrontare C02.

## Cosa ha funzionato

C07 documenta un solo invio per intento e la risoluzione dell’ambiguità. C08 conferma l’uscita da `trade_ohlc`. C12 verifica i confini e la continuità del registro senza cambi di lease né record tardivi (completeness.audit_log).

## Limiti

In `overview.readiness` risultano 28800050 ms ignoti, poi 150 ms di blocco e 57599800 ms pronti. Il tratto ignoto limita C04 senza invalidare la pausa osservata. Mancano cache candele, copertura delle valutazioni, revisioni sufficienti e soglie di connessione (C01, C03, C05, C11). Le operazioni sono documentate solo in parte. In `config` risultano binario `test` e policy `perpetual-bot-risk/v1`, senza cambi registrati. Un solo trade, nessuna stima di segnali mancati e nessuno storico (history.available=false) impediscono confronti e conclusioni sulla profittabilità.
