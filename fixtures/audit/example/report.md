## Esito

**non_determinabile** · `audit-example` · BTC paper su testnet · 15 gennaio 2027 UTC, giorno intero.
Nessuna violazione accertata. Dieci controlli non valutabili impediscono di concludere, anche con due rilievi (verdict).
Due trade chiusi, risultato netto +4.5974 (overview.day_pnl).

## Rispetto della logica

Dati da `checks[]`. La copertura riporta valutati/richiesti e segnala i casi con `complete=false` tra i controlli applicabili.

| ID | Controllo | Applicabile | Stato | Copertura | Soglia o evidenza |
| --- | --- | --- | --- | --- | --- |
| C01 | Valutazioni | sì | `not_evaluable` | 0/0 parziale | Timeframe indeterminato |
| C02 | Strategia | sì | `not_evaluable` | 0/0 parziale | Replay assente |
| C03 | Rischio | sì | `not_evaluable` | 0/0 parziale | Revisioni assenti |
| C04 | Ammissione | sì | `not_evaluable` | 0/2 parziale | Readiness ignota |
| C05 | Limiti | sì | `not_evaluable` | 0/2 parziale | Revisioni assenti |
| C06 | Protezione | sì | `not_evaluable` | 0/2 parziale | Scadenza ignota |
| C07 | Ambiguità | sì | `not_evaluable` | 0/2 parziale | Invii non ricostruibili |
| C08 | Uscite | sì | `warn` | 1/2 | Fonte STOP assente |
| C09 | Riconciliazione | no | `not_applicable` | 0/0 | Solo exchange |
| C10 | Costi | sì | `warn` | 4/4 | Fee ipotizzate 5 bps, slippage 10 contro 2 bps |
| C11 | Dati di mercato | sì | `not_evaluable` | 0/0 parziale | Osservazioni insufficienti |
| C12 | Registro | sì | `not_evaluable` | 0/0 parziale | Registro assente |
| C13 | Configurazione | sì | `not_evaluable` | 0/1 parziale | Catena hash non verificabile |
| C14 | Modalità | sì | `pass` | 1/1 | Paper su testnet |
| C15 | Budget | sì | `pass` | 2/2 | Perdite entro i budget |

Replay (`conformance`). Strategia e rischio hanno entrambi copertura `none` e tutti i conteggi a zero.

## Problemi

- **C08 · rilievo medio** — `stop-trade:CLOSE` riporta `missing_exit_price_source`. Il minimo 94.5 attraversa lo stop 95, ma manca la provenienza del prezzo di uscita (C08.evidence).
- **C10 · rilievo medio** — `stop-trade:OPEN` mostra 10.000 bps contro 2 bps ipotizzati (C10.evidence). Il long entra a 100.1 con ask 100, pagando 0.1 in più per unità rispetto all’ask.

## Perché è andata così

- *Fatto* — Il long `stop-trade` chiude in STOP con netto −5.2976, funding 0.2 e −1.05952 R, entro il budget 6. La candela è compatibile con lo stop (exit_checks).
- *Fatto* — `target-trade` raggiunge il TARGET a 110 con fonte `trade_ohlc`. Il netto è +9.895, pari a 1.979 R con budget 5.
- *Fatto* — In `overview` il lordo di 5.0 meno fee di 0.20260 e funding di 0.2 porta saldo ed equity da 1000 a 1004.5974. Il non realizzato è zero. Due aperture su sei consentite, perdita giornaliera utilizzata 0 su 10.
- *Ipotesi* — Un movimento tra quote e fill potrebbe spiegare lo slippage. Senza campioni di latenza in `operations` non si può distinguere il movimento di mercato da un ritardo di esecuzione.

## Cosa correggere

1. **P1 · registrazione** — Conservare registro decisionale, snapshot di readiness e cache candele per rendere verificabili ingresso e rischio. Simulare una giornata e verificare copertura e replay.
2. **P1 · uscite paper** — Salvare la fonte del prezzo a ogni STOP per consentire la ricostruzione. Verificare che C08 distingua eventi storici incompleti e nuovi eventi con candela.
3. **P2 · esecuzione** — Confrontare quote e fill su più ingressi per valutare la ricorrenza. Provare C10 con slippage entro e oltre 2 bps.

## Cosa ha funzionato

C14 conferma paper su testnet. C15 verifica entrambi i budget e `target-trade.exit_checks` documenta la candela di uscita.

## Limiti

In `completeness` mancano registro decisionale e cache market_candles. Restano le candele trigger del journal. La readiness è ignota per tutti gli 86400000 ms. Dei segnali si conoscono solo due esecuzioni (overview.signals). Strategia, blocchi e incidenti restano indeterminati. In `config` figurano binario `test` e policy `perpetual-bot-risk/v1`, senza catena verificabile. Due trade senza storico (history.available=false) né stime dei segnali mancati non permettono conclusioni sulla profittabilità.
