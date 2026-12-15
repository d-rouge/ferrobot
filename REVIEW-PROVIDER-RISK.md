# Review del provider di connessione e del risk engine

Review dell’albero di lavoro del 15 dicembre 2026. Il perimetro comprende il contratto [`Provider`](crates/exchange-port/src/provider.rs), l’adapter e il trasporto Hyperliquid, il crate `risk-engine` e il suo collegamento in [`risk_runtime.rs`](bin/roboperp-bot/src/risk_runtime.rs). Sono esclusi i punti già risolti nella [review Hyperliquid](REVIEW-HYPERLIQUID.md) e nella [review dell’Execution Plane](REVIEW-EXECUTION-PLANE.md).

**P0** indica un problema che lascia una posizione senza il controllo previsto nel live. **P1** indica un difetto da risolvere prima della qualifica su mainnet. **P2** indica un miglioramento di robustezza o di chiarezza del contratto. I comportamenti sono stati individuati leggendo il codice e non sono ancora stati riprodotti con test dedicati. Ogni criterio descrive il test di regressione da aggiungere.

## Stato di risoluzione

| ID | Priorità | Stato |
| --- | --- | --- |
| PR-01 | P0 | Risolto |
| PR-02 | P0 | Risolto |
| PR-03 | P1 | Aperto |
| PR-04 | P1 | Aperto |
| PR-05 | P1 | Aperto |
| PR-06 | P1 | Aperto |
| PR-07 | P1 | Aperto |
| PR-08 | P2 | Aperto |
| PR-09 | P2 | Aperto |
| PR-10 | P2 | Aperto |
| PR-11 | P1 | Aperto |
| PR-12 | P2 | Aperto |
| PR-13 | P2 | Aperto |
| PR-14 | P2 | Aperto |
| PR-15 | P2 | Aperto |

## P0 · Protezione della posizione nel live

### PR-01 · Con un book sottile il controllo di perdita smette di proteggere la posizione

**Evidenza.** `top_of_book_quote` conserva solo i livelli compresi nella banda di slippage dell’adapter, 2 bps di default. `executable_close_price` restituisce un errore quando quei livelli non coprono la quantità da chiudere, e il runtime lo trasforma in `Reconcile` invece che in `Reduce` o `Close`. Nei momenti di poca liquidità, cioè quando servirebbe di più, la posizione resta protetta soltanto dallo stop sulla venue. [Troncamento del book](crates/adapters/hyperliquid/src/adapter.rs#L508), [stima di chiusura](crates/risk-engine/src/inputs.rs#L36), [gestione dell’errore](bin/roboperp-bot/src/paper_runtime.rs#L1952), [percorso di qualifica](bin/roboperp-bot/src/qualification/execution.rs#L622).

**Correzione e verifica.** Calcolare il prezzo di chiusura sull’intero book disponibile, separando la banda usata per il limite IOC da quella usata per la stima del rischio. Se la liquidità non basta, usare un prezzo pessimistico, per esempio l’ultimo livello disponibile peggiorato di un margine configurato, e lasciare decidere `review_open`. Testare una posizione più grande della liquidità entro la banda: la revisione deve restituire `Reduce` o `Close`, non `Reconcile`.

**Risoluzione.** `book_quote` mantiene tutti i livelli L2 validati in `bid_levels`/`ask_levels` limitando alla banda IOC soltanto `bid_size`/`ask_size`, mentre `QualificationVenue::risk_book_quote` espone l’intera profondità senza parametro di banda. `executable_close_price` valuta la profondità completa e prezza l’eventuale residuo non coperto al peggior livello visibile peggiorato di `RiskConfig::thin_book_bps` (`100` bps di default, validato in `PerpetualRisk::new` e nel corpus ostile), lasciando decidere `review_open`. Test: `executable_close_walks_depth_and_prices_thin_residuals_pessimistically`, `thin_book_larger_than_band_or_displayed_depth_reduces_or_closes_instead_of_reconciling`, `paper_runtime_reduces_on_thin_book_when_position_exceeds_ioc_band_and_displayed_depth`, `exchange_runtime_reduces_or_closes_when_position_exceeds_band_and_displayed_depth`.

**Follow-up della review.** `executable_close_price` rifiuta livelli non ordinati o migliori del touch, perché renderebbero ottimistica la stima. La documentazione di `MarketQuote` distingue il quote di esecuzione, con `bid_size`/`ask_size` nella banda, dal quote di rischio, che copre l’intera profondità; i livelli sono sempre l’intero book visibile. La documentazione di `PositionRiskDecision` chiarisce che su un book sottile `Close` è un’esecuzione best effort: l’IOC riempie solo la liquidità nella banda, il residuo resta protetto dallo stop e viene rivisto all’aggiornamento successivo del book. Resta un limite noto: il residuo non coperto viene prezzato sui livelli restituiti da `l2Book`, al massimo 20 per lato, e il margine di `thin_book_bps` non è legato allo stop in gap di PR-07. Test aggiunto: casi negativi in `executable_close_walks_depth_and_prices_thin_residuals_pessimistically`.

### PR-02 · Basta un piccolo sfasamento dell’orologio per scartare dati validi

**Evidenza.** Il quote viene rifiutato se `book.time > now`. Lo stesso criterio si ripete in `PerpetualRisk::is_fresh` (`as_of <= now`), in `Provider::history` e nella guardia di portafoglio. Se l’orologio locale è indietro anche di pochi millisecondi rispetto alla venue, quote e revisioni falliscono in modo intermittente con `stale_quote` o `stale_risk_evidence`, e le revisioni di rischio possono saltare. [Quote](crates/adapters/hyperliquid/src/adapter.rs#L437), [freschezza](crates/risk-engine/src/perpetual.rs#L502), [storico](crates/adapters/hyperliquid/src/adapter/provider.rs#L371), [guardia](crates/risk-engine/src/portfolio.rs#L112).

**Correzione e verifica.** Introdurre un unico `max_clock_skew_ms` configurato, accettare timestamp futuri entro questa tolleranza e misurare lo sfasamento rispetto all’orario della venue, con un allarme quando supera la soglia. Testare un quote con timestamp 50 ms nel futuro, che deve essere accettato, e uno oltre la tolleranza, che deve essere rifiutato.

**Risoluzione.** `exchange-port` definisce `DEFAULT_MAX_CLOCK_SKEW_MS` (`1000` ms), esportato da `risk-engine` e usato come default serde di `RiskConfig::max_clock_skew_ms`; i valori negativi sono rifiutati da `PerpetualRisk::new` e dal corpus ostile, mentre `0` è valido. La tolleranza è applicata ai timestamp futuri di `HyperliquidAdapter::book_quote`, `Provider::history`, `PerpetualRisk::is_fresh`, `evaluate_account_risk_at`/`AccountGuardRequest`, `observation_time`, `fill_timestamp`/fill protettivo e alle finestre temporali di `risk_runtime`, con confronti saturati o conversioni checked. L’adapter espone `with_max_clock_skew_ms`, `max_clock_skew_ms`, `clock_skew_ms` e `clock_skew_alarm`, misurando lo skew firmato `venue - local` e alzando un allarme oltre soglia (vedi il follow-up qui sotto); `exchange_cli` collega `settings.risk.max_clock_skew_ms` all’adapter e il controller blocca la modifica a runtime del campo. Test: `quote_accepts_fifty_millisecond_future_skew_and_rejects_beyond_tolerance`, `history_accepts_small_future_skew_and_rejects_beyond_tolerance`, `clock_skew_tolerance_accepts_small_future_evidence_and_rejects_beyond_limit`, `requires_a_fresh_venue_snapshot` e `rejects_policy_limits_that_could_silently_disable_controls`.

**Follow-up della review.**

- La tolleranza deve stare in `0..=MAX_CLOCK_SKEW_LIMIT_MS` (`10_000` ms, `exchange_port::valid_clock_skew_ms`). La regola vale per `PerpetualRisk::new`, `evaluate_account_risk_at`, `AccountGuardRequest`, `observation_time` e `fill_timestamp`. `with_max_clock_skew_ms` restituisce ora un errore invece di riportare a zero i valori negativi.
- Lo sfasamento viene stimato rispetto al punto medio del tempo di andata e ritorno della richiesta `l2Book`. L’allarme scatta solo quando il timestamp della venue è fuori da `[invio − max, risposta + max]`, quindi la latenza di rete non viene più scambiata per sfasamento.
- L’allarme non è più permanente: si spegne alla prima osservazione nella tolleranza, mentre `clock_skew_alarm_count` ne conserva lo storico. Lo stato `clockSkew` (`skewMs`, `maxMs`, `alarm`, `alarmCount`) viene pubblicato nello stato runtime del bot exchange.
- Gli eventi di giornale exchange non escono più di sequenza. Se manca l’orario del fill, il ripiego locale non precede il quote a cui risponde. Un timestamp precedente all’ultimo evento viene portato all’orario di quell’evento se il divario resta entro la tolleranza; altrimenti viene rifiutato. Lo stesso vale per i fill di protezione.
- `Provider::history` considera chiusa una candela solo quando la sua chiusura è passata sull’orologio della venue, stimato come orologio locale più l’anticipo misurato. Un `as_of` futuro non può quindi restituire una candela ancora in formazione.
- Il percorso di qualifica usa `DEFAULT_MAX_CLOCK_SKEW_MS` in modo coerente sia per la `RiskConfig` sia per l’adapter, quindi non richiede modifiche.

Test aggiunti: `clock_skew_alarm_ignores_round_trip_latency_and_flags_real_offsets`, `clock_skew_tolerance_outside_policy_range_is_rejected`, `history_never_returns_a_candle_still_forming_on_an_in_sync_venue` e `venue_ahead_then_local_fill_times_stay_in_journal_order`; estesi `quote_accepts_fifty_millisecond_future_skew_and_rejects_beyond_tolerance`, `rejects_policy_limits_that_could_silently_disable_controls`, il test di freschezza della guardia di account e il corpus ostile.

## P1 · Classificazione, coerenza dei parametri e limiti

### PR-03 · Il limite di richieste per indirizzo di Hyperliquid può essere scambiato per un ordine rifiutato

**Evidenza.** `classify_venue` classifica i messaggi cercando sottostringhe generiche come `order`, `price` e `size`. Hyperliquid segnala il limite di richieste per indirizzo con un messaggio del tipo *«Too many cumulative requests sent … Place taker orders to free up …»*: se il testo è questo, finisce in `InvalidOrder` invece che in `RateLimit`. Il chiamante può allora trattare come rifiuto definitivo un errore che richiede di attendere. Il testo esatto va confermato su una risposta reale della venue. [Classificazione](crates/adapters/hyperliquid/src/transport.rs#L1705).

**Correzione e verifica.** Riconoscere esplicitamente i messaggi di limite noti prima della ricerca generica e preferire, dove disponibile, la struttura della risposta al testo libero. Aggiungere un test di classificazione per ogni messaggio della venue documentato.

### PR-04 · Le fee e lo slippage usati per il dimensionamento non vengono confrontati con la venue

**Evidenza.** Il risk engine stima il rischio per unità con `config.fee_bps`, mentre `Provider::fees()` non è chiamato nel runtime. Se la fee taker reale è più alta, la perdita stimata allo stop è sottostimata e il budget approvato viene superato. Allo stesso modo lo slippage dell’adapter (`with_slippage_bps`), che determina il limite IOC, è allineato a `RiskConfig::slippage_bps` solo per convenzione in `exchange_cli.rs`. [Fee della venue](crates/adapters/hyperliquid/src/adapter/provider.rs#L318), [stima del rischio](crates/risk-engine/src/lib.rs#L450), [allineamento slippage](bin/roboperp-bot/src/exchange_cli.rs#L458).

**Correzione e verifica.** All’avvio in modalità esecuzione rifiutare la configurazione se `fees().taker` supera `fee_bps / 10_000` o se lo slippage dell’adapter supera quello della policy di rischio. Testare una venue simulata con fee taker superiore alla configurazione: l’avvio deve fallire con un errore esplicito.

### PR-05 · Precisione di quantità fissata a 5 decimali quando manca il dato

**Evidenza.** In più punti la precisione mancante ricade su 5 decimali, il valore di BTC: `size_decimals.unwrap_or(5)` nel runtime di rischio, in `safety` e in `paper-venue`, e `None if signal.market == "BTC" => 5` nel risk engine. Su un mercato con precisione diversa la quantità di `Reduce` viene arrotondata alla griglia sbagliata: la venue può rifiutarla oppure la riduzione può risultare maggiore del necessario. [Runtime](bin/roboperp-bot/src/risk_runtime.rs#L1082), [risk engine](crates/risk-engine/src/lib.rs#L279), [safety](crates/safety/src/lib.rs#L270), [paper venue](crates/paper-venue/src/fill.rs#L221).

**Correzione e verifica.** Rendere la precisione obbligatoria e prenderla dai metadati della venue; l’assenza del dato deve produrre un errore o una riconciliazione. Testare una posizione su un mercato con precisione diversa da 5 e verificare la griglia della quantità di riduzione.

### PR-06 · La perdita giornaliera della guardia di account ignora depositi e prelievi

**Evidenza.** `evaluate_account_risk_at` calcola la perdita come `(start − account_value) / start`. Un deposito durante la giornata nasconde le perdite, mentre un prelievo blocca le entry senza motivo. `RiskDay` gestisce già `net_transfers` per il singolo bot, ma la guardia di account no. [Calcolo](crates/risk-engine/src/portfolio.rs#L188), [RiskDay](crates/risk-engine/src/perpetual.rs#L106).

**Correzione e verifica.** Passare alla guardia i trasferimenti netti dall’apertura del giorno e sottrarli dal valore dell’account. Testare un deposito con perdita sottostante oltre soglia, che deve bloccare, e un prelievo senza perdita, che deve consentire.

### PR-07 · Lo stop viene stimato con lo stesso slippage dell’ingresso

**Evidenza.** `review_open` e il dimensionamento stimano l’esecuzione dello stop a `stop × (1 − slippage)` usando lo slippage di ingresso. Uno stop-market in gap può eseguire molto peggio, e la perdita realizzata supererebbe il budget approvato senza che il modello lo preveda. [Dimensionamento](crates/risk-engine/src/lib.rs#L450), [revisione](crates/risk-engine/src/perpetual.rs#L468).

**Correzione e verifica.** Introdurre un `stop_gap_bps` separato e più conservativo, validato in `PerpetualRisk::new`, usato sia nel dimensionamento sia nello scenario di stop. Testare che, a parità di budget, un `stop_gap_bps` maggiore riduca la quantità approvata e anticipi la decisione di `Reduce`.

### PR-11 · La valutazione legacy `evaluate` non valida la configurazione

**Evidenza.** `PerpetualRisk::new` valida tutti i parametri, ma la funzione pubblica `evaluate`, usata dal replay di parità, no. Poiché `f64::min` ignora un operando NaN, un `max_margin_utilization` NaN disattiva il vincolo di margine. Un `max_daily_loss` NaN disattiva il limite giornaliero, mentre `max_daily_loss = 0` blocca ogni entry. [Vincolo di margine](crates/risk-engine/src/lib.rs#L479), [limite giornaliero](crates/risk-engine/src/lib.rs#L342).

**Correzione e verifica.** Condividere la validazione di `PerpetualRisk::new` con `evaluate`, senza cambiare la traccia di parità, oppure limitarne la visibilità al replay e documentarne lo scopo. Testare che un limite NaN produca un errore invece di un’entry consentita.

## P2 · Contratto e robustezza

### PR-08 · Semantica di `0` incoerente nella guardia di account

**Evidenza.** La documentazione di `AccountRiskLimits` afferma che `0` disattiva il singolo controllo. Per `max_margin_utilization`, invece, `0` blocca ogni trade con margine positivo e il controllo si disattiva con `1.0`. [Limiti](crates/risk-engine/src/portfolio.rs#L27), [controllo del margine](crates/risk-engine/src/portfolio.rs#L166).

**Correzione e verifica.** Usare `Option<f64>` per i limiti disattivabili, oppure correggere la documentazione e rifiutare `0` dove non ha senso. Testare il comportamento documentato per ogni limite a `0`.

### PR-09 · Una funzione pubblica permette di saltare il controllo di freschezza

**Evidenza.** `evaluate_account_risk` valuta lo snapshot alla sua stessa data con età massima zero, quindi lo snapshot risulta sempre fresco. Oggi la usano solo i test e il corpus, ma resta esportata e un chiamante futuro potrebbe usarla nel percorso live. [Funzione](crates/risk-engine/src/portfolio.rs#L55), [export](crates/risk-engine/src/lib.rs#L41).

**Correzione e verifica.** Spostarla sotto `#[cfg(test)]` o in un modulo riservato al corpus, lasciando pubblico solo `evaluate_account_risk_at`.

### PR-10 · `max_data_age_ms` non ha un limite superiore

**Evidenza.** `PerpetualRisk::new` richiede solo `max_data_age_ms > 0`. Con un valore come `i64::MAX` i controlli di freschezza di quote e protezione sono di fatto disattivati. [Costruttore](crates/risk-engine/src/perpetual.rs#L285).

**Correzione e verifica.** Fissare un massimo, per esempio legato all’intervallo del watchdog, e rifiutare valori superiori. Testare il rifiuto di un valore oltre il massimo.

### PR-12 · Il capitale operativo non considera la perdita non realizzata a mezzanotte

**Evidenza.** `RiskDay::open` calcola `operating_capital` sul saldo regolato, senza la perdita non realizzata, mentre `opening_equity` la include. Con una posizione in perdita portata oltre la mezzanotte UTC, il limite giornaliero, calcolato su `operating_capital`, risulta più largo del dovuto. [Apertura del giorno](crates/risk-engine/src/perpetual.rs#L42).

**Correzione e verifica.** Calcolare il capitale operativo sul valore minore tra saldo regolato ed equity di apertura. Testare l’apertura del giorno con una posizione in perdita: il limite giornaliero deve ridursi di conseguenza.

### PR-13 · `select()` può cambiare mercato con stream attivi

**Evidenza.** Il contratto `Provider` vieta di riassegnare gli stream esistenti, ma l’adapter Hyperliquid aggiorna `market`, `spot` e `spec` senza verificare se esistono sottoscrizioni attive. Quote ed esecuzioni passerebbero al nuovo mercato mentre gli stream continuano sul precedente. [Contratto](crates/exchange-port/src/provider.rs#L79), [adapter](crates/adapters/hyperliquid/src/adapter/provider.rs#L282).

**Correzione e verifica.** Restituire un errore da `select` quando esistono sottoscrizioni o lease attivi. Testare una sottoscrizione aperta seguita da `select` su un altro mercato.

### PR-14 · `protections()` verifica la protezione solo tramite il `cloid`

**Evidenza.** La funzione cerca gli ordini trigger per `client_order_id`, ma non controlla prezzo di trigger, quantità, lato e `reduce_only`. I chiamanti di qualifica fanno questi controlli a parte, con il rischio che un nuovo chiamante consideri coperta una posizione protetta in modo errato. [Contratto](crates/exchange-port/src/provider.rs#L171), [controllo in qualifica](bin/roboperp-bot/src/qualification/execution.rs#L614).

**Correzione e verifica.** Esporre una verifica unica, per esempio `covers(position, protection)`, che confronti trigger, quantità, lato e `reduce_only`. Testare uno stop con quantità insufficiente o lato sbagliato, che deve risultare non coperto.

### PR-15 · Validazioni minori dell’adapter

**Evidenza.**

- Un book con bid uguale ad ask viene accettato dall’adapter, mentre il risk engine richiede `ask > bid` e lo tratta come errore. [Adapter](crates/adapters/hyperliquid/src/adapter.rs#L475), [risk engine](crates/risk-engine/src/lib.rs#L438).
- L’intervallo di funding è fisso a 3600 s e il tasso letto non ha limiti di plausibilità. [Carry](crates/adapters/hyperliquid/src/adapter/provider.rs#L357).
- `with_slippage_bps` e `with_quote_max_age` accettano NaN, valori negativi o zero; zero disattiva il controllo di freschezza del quote. [Builder](crates/adapters/hyperliquid/src/adapter.rs#L317).
- Un `book.coin` vuoto supera il controllo di identità del mercato. [Quote](crates/adapters/hyperliquid/src/adapter.rs#L428).

**Correzione e verifica.** Scegliere una regola unica per il book bloccato, validare i parametri nel builder, imporre limiti di plausibilità al funding e richiedere che `book.coin` coincida con il mercato richiesto. Coprire ogni caso con un test negativo.

## Ordine suggerito

1. PR-01 e PR-02, che riguardano direttamente la protezione della posizione nel live.
2. PR-03, PR-04, PR-05, PR-06, PR-07 e PR-11 prima della qualifica su mainnet.
3. PR-08, PR-09, PR-10 e PR-12 in una PR di validazione di configurazione e input del risk engine.
4. PR-13, PR-14 e PR-15 in una PR sul contratto del provider.

## Verifiche svolte

- Dopo il follow-up di PR-01 e PR-02: `cargo fmt --check`, `cargo clippy --workspace --all-targets -D warnings`, `cargo test --offline --workspace`, `cargo xtask roots`, `cargo xtask layers`, `cargo xtask corpus` e `cargo xtask gap --fixture v1` (gap 0) riusciti. Non sono stati eseguiti i test che richiedono MongoDB o credenziali testnet.
- `cargo test --offline -p risk-engine -p exchange-port` riuscito, con 35 test.
- La review è stata svolta leggendo il codice. Nessun test con credenziali o esempio testnet è stato avviato e i rilievi non sono ancora stati riprodotti con test dedicati.
