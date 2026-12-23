# Fase 3 · Regime Router 15m su BTCUSDT

**Decisione — fermare lo sviluppo delle estensioni di esecuzione per questo candidato.** Entrambe le finestre di validazione perdono rispetto alla liquidità. Il campione è insufficiente e il funding storico manca. Nessuna qualifica lab o paper. Il risultato riguarda la versione con uscite statiche e non misura il valore del trailing o del post-only.

| Gennaio 2025, UTC | Fase | Trade chiusi | Rendimento simulato | Drawdown massimo | Intervallo dei sei stress |
| --- | --- | ---: | ---: | ---: | ---: |
| 3–10 | In-sample | 7 | +0,868% | 0,575% | +0,257% … +0,864% |
| 10–17 | Validazione 1 | 5 | −0,536% | 1,066% | −0,567% … −0,324% |
| 17–24 | Validazione 2 | 9 | −1,412% | 2,151% | −1,471% … −1,005% |

Il candidato doveva raggiungere almeno lo 0% e ciascuno stress almeno il −1%. Nell’ultima finestra falliscono tutte e sette le varianti anche sul rendimento. Tutte le 21 simulazioni rispettano i sette giorni e il limite di drawdown del 5%, ma falliscono la copertura del funding e la soglia di 30 chiusure per finestra.

Nelle due validazioni il modulo ribassista chiude 5 trade con −118,87 USD complessivi, quello rialzista 9 con −73,40 USD. Il laterale non chiude alcun trade nelle tre finestre. Non è possibile valutarlo su questo campione. Questi importi sommano solo i trade chiusi di conti distinti. I rendimenti in tabella includono anche la valutazione dell’eventuale posizione residua.

I [risultati per caso](regime-router-15m-results.json) conservano ID, fase e dati restituiti da `validate`, inclusi gli hash e la ripartizione per modulo. Il primo tentativo (`baac57b8…`) si è interrotto per un identificativo segnale incompatibile con il controllo di rischio. La versione valutata usa l’identificativo canonico e recupera il regime dalla diagnostica. Il piano e le soglie sono rimasti invariati.

## Protocollo

Il [piano](regime-router-15m-plan.json) fissa una settimana in-sample e due successive di validazione walk-forward a parametri costanti, senza riottimizzazione. Ogni finestra riparte senza esposizione con 10.000 USD simulati, due giorni di storico e sette giorni di valutazione. Gli intervalli UTC escludono l’estremo finale. Il riferimento è la liquidità invariata. Le posizioni aperte a fine finestra sono valutate a mercato e restano escluse dalle statistiche dei trade chiusi.

Il periodo 24–31 gennaio è riservato. La procedura si ferma a `validate`. La [ricerca precedente](BTCUSDT-15m.md) ha già esplorato questo storico. La separazione temporale vale per questa esecuzione e non garantisce un campione indipendente. L’obiettivo è verificare il comportamento del motore e decidere se approfondire le funzionalità di esecuzione.

## Regole eseguite

Il [router Rust](../crates/strategies/src/regime_router.rs) ricalcola gli indicatori v1 sulle ultime 192 candele chiuse, compresa quella del segnale. Servono 191 barre contigue prima dell’attivazione. La finestra contiene sempre la sessione UTC corrente completa fino alla decisione. Nessuna entrata durante il riscaldamento.

- **Classificazione**. CHOP(14) ≥ 61,8 dà priorità al laterale. Con CHOP disponibile sotto soglia e ADX(14) ≥ 25, EMA21 sopra EMA55 seleziona il rialzo, sotto seleziona il ribasso. Negli altri casi si attende. ATR e RSI hanno periodo 14.
- **Laterale**. Bollinger a 20 barre e 2,2 deviazioni standard di popolazione. Long al tocco inferiore con RSI ≤ 35 e chiusura sotto la media. Short al tocco superiore con RSI ≥ 65 e chiusura sopra la media. Stop a 1,5 ATR dal prezzo eseguito. Target fisso alla media del segnale.
- **Ribasso**. L’ultimo rimbalzo verde con massimo entro 0,5 ATR da EMA21, EMA21 sotto EMA55, chiusura ≤ EMA55 e RSI crescente in [45, 55] arma lo short. Nessun requisito di ipervenduto. La chiusura sopra EMA55 annulla il setup. La rottura del minimo del rimbalzo o una candela rossa chiusa sotto EMA21 consuma il setup. Il trigger precede il riarmo ed è valido nelle cinque barre successive, una in più rispetto a R1. Il regime al trigger deve essere ribassista. Stop al maggiore fra EMA55 + 0,1 ATR e chiusura del segnale + 1,5 ATR. L’ancoraggio alla chiusura consente di fissare lo stop prima del book.
- **Rialzo**. Nelle ultime tre barre almeno un contatto con la zona EMA9–EMA21 con EMA9 sopra EMA21 e chiusura ≥ EMA21. Long su candela verde sopra EMA9 e VWAP, EMA9 sopra EMA21 e RSI ≥ 50. VWAP su HLC3 ponderato per volume BTC da mezzanotte UTC. Senza VWAP si attende. Stop al minimo delle tre barre meno 1,8 ATR.
- **Esecuzione**. Una posizione alla volta. Il regime di ingresso conserva le protezioni fino all’uscita. Il primo book sintetico dopo la decisione usa l’apertura a 5m, anche allo stesso timestamp. IOC protetto, nessuna coda maker, rebate o riprezzamento. Il segnale scade dopo 15 minuti o viene sostituito alla nuova decisione. Se il book ha già superato una protezione assoluta, l’ordine resta ineseguito. Stop prioritario in caso di doppio tocco nella stessa barra a 5m. Nei trend si chiude tutto a 2R o allo stop. Trailing e riduzione parziale con i relativi arrotondamenti restano fuori dalla simulazione.
- **Costi e rischio**. Commissione taker 5 pb, spread 2 pb, slippage configurato 2 pb, profondità 1 BTC per lato. Funding orario sintetico zero perché il CSV contiene solo candele. Rischio per operazione 0,25%, limite giornaliero 1% e massimo sei ingressi. I sei stress variano singolarmente commissione a 8 pb, spread a 6 pb, slippage di uscita a 6 pb, profondità a 0,01 BTC o moltiplicatore delle distanze ATR a 0,9 e 1,1. Il margine di 0,1 ATR sopra EMA55 rimane fisso.

## Riproduzione

Dalla radice del repository, con l’archivio mensile Binance USDⓈ-M BTCUSDT a 1m già disponibile e una nuova directory di destinazione. Il convertitore aggrega 44.640 barre in serie a 5m e 15m con volume base e verifica la continuità.

```bash
set -euo pipefail
archive=datasets/binance-btcusdt-1m/BTCUSDT-1m-2025-01.zip
echo "b69ca5b2c2d1ae00d68d2790d09138cb2a44085ff19e0da5dc98b569ea7e489e  $archive" | sha256sum -c -
project=datasets/router-jan25-reproduction
python3 -c 'import sys,zipfile;sys.stdout.buffer.write(zipfile.ZipFile(sys.argv[1]).read("BTCUSDT-1m-2025-01.csv"))' "$archive" |
  cargo run --offline -q -p roboperp-bot --example router_dataset -- "$project"
cargo build --offline -p roboperp-bot
bot=target/debug/roboperp-bot
id=$("$bot" --mode lab --dataset "$project" --action lock --config research/regime-router-15m-plan.json |
  python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])')
"$bot" --mode lab --dataset "$project" --action validate --id "$id"
```
