# Review dell’integrazione dell’Execution Plane

Review dell’albero di lavoro dell’11 dicembre 2026, comprese le modifiche locali sopra `ffc5d85`. I problemi di connessione, ordini e dati del broker sono nel [backlog Hyperliquid](REVIEW-HYPERLIQUID.md). **P0** blocca l’uso live. **P1** indica un problema di sicurezza operativa, parità o verifica da correggere prima della qualifica.

## EP-01 · P0 · Il binario esegue soltanto il replay

**Evidenza.** `roboperp-bot` accetta solo `replay`. Il classificatore di `safety` valuta uno snapshot già raccolto, senza un flusso runtime che colleghi le invarianti S1–S8 alle scritture verso Hyperliquid. Restano da integrare persistenza degli intenti, lease e fencing, riconciliazione indipendente dalla strategia, guardia di portafoglio e pubblicazione della readiness. Gli esempi chiamano direttamente l’adapter e verificano un percorso diverso dal futuro percorso del motore. [Entrypoint](bin/roboperp-bot/src/main.rs#L23), [classificatore](crates/safety/src/lib.rs#L89), [invarianti S1–S8](ARCHITECTURE.md#4-execution-safety-cratessafety), [guardia](crates/risk-engine/src/portfolio.rs#L49).

**Correzione e verifica.** Integrare prima un percorso simulato del motore che persista l’intento, verifichi il lease e gli snapshot, invii l’azione e riconcili su conferma persa o riavvio. Verificare che un intento sconosciuto o un lease scaduto blocchino entry e modifiche concorrenti e che la readiness rifletta esposizione e copertura verificate.

## EP-02 · P1 · Esposizione flat, contabilità pendente e copertura possono divergere

**Evidenza.** `safety::classify` restituisce `Flat` anche con una posizione ancora aperta nel journal. La contabilità pendente si distingue soltanto tramite `detail`. Con size venue zero i rami `Flat` precedono la verifica di `open_orders`. Un chiamante che usa solo lo stato potrebbe quindi accettare un cambio di scope o una nuova entry a fronte di ordini residui, lookup fallito o ledger ancora aperto. Per posizioni protette, `covered` confronta il trigger della venue con il prezzo desiderato usando una tolleranza relativa fissa. Il prezzo arrotondato dall’adapter può superare quella tolleranza pur essendo un trigger valido. [Rami flat](crates/safety/src/lib.rs#L151), [copertura](crates/safety/src/lib.rs#L247), [arrotondamento TP/SL](crates/adapters/hyperliquid/src/adapter.rs#L680), [scope guard](ARCHITECTURE.md#scope-guard).

**Correzione e verifica.** Rendere tipizzato lo stato contabile e subordinare il permesso di entry o cambio scope alla verifica di intenti, posizione e ordini. Usare il prezzo effettivamente inviato e le unità della venue per la copertura. Testare venue flat con ledger aperto, ordini residui o errore di lettura, oltre a una protezione valida il cui trigger richiede arrotondamento.

## EP-03 · P1 · La guardia di portafoglio ignora provenienza e freschezza

**Evidenza.** `PortfolioSnapshot` contiene `as_of` e `source`, che `evaluate_account_risk` non legge. Il filtro sui valori finiti non include i limiti configurati. Un limite `NaN` rende false le relative comparazioni e può disattivare un controllo. `open_positions + reservations.count + 1` usa addizioni `u32` non controllate e può andare in panic con overflow nei build con controlli attivi. [Input](crates/risk-engine/src/portfolio.rs#L12), [validazione e limiti](crates/risk-engine/src/portfolio.rs#L49).

**Correzione e verifica.** Richiedere uno snapshot venue fresco nel percorso live, validare i limiti e usare somme checked o un tipo con capacità sufficiente per i contatori. Coprire snapshot vecchio o derivato dal journal, limiti non finiti, posizioni oltre soglia e overflow. Il chiamante deve ricevere un rifiuto motivato.

## EP-04 · P1 · Il gate di parità può usare tracce stantie o vuote

**Evidenza.** `cargo xtask ci` confronta le due tracce su disco, senza rigenerare il replay Rust. Il replay costruisce lo scenario in codice e nel workspace manca `fixtures/v1/` con il manifest descritto nell’architettura. Il comparatore sovrascrive eventi se lo stesso `event_id` ricorre in una traccia. Due tracce vuote producono zero differenze e quindi passano. Il README rimanda al generatore di esempi `domain` per ricreare entrambe le golden trace, mentre `xtask regen` usa l’oracolo NestJS per `samplebot.ndjson`. [Caricamento e confronto](xtask/src/main.rs#L86), [CI](xtask/src/main.rs#L174), [scenario Rust](bin/roboperp-bot/src/replay.rs#L126), [allineamento](xtask/src/compare.rs#L37), [fixture prevista](ARCHITECTURE.md#152-input-fixture-immutable-corpus), [rigenerazione README](README.md#checks).

**Correzione e verifica.** In CI generare la traccia Rust dal codice appena compilato e confrontarla con la golden dell’oracolo. Validare manifest, identità del produttore, non-vuotezza e unicità degli ID. Un cambio di comportamento con golden invariate deve far fallire il gate. Lo stesso vale per una traccia vuota o con eventi duplicati.

## EP-05 · P1 · Corpus per input ostili dichiarato ma assente

**Evidenza.** `AGENTS.md` prescrive di aggiungere il caso al corpus a ogni correzione di crash. `run_corpus` è uno stub che termina in errore e `run_ci` non lo chiama. La CI pubblicata esegue soltanto `cargo xtask ci`. I futuri fix ai panic dell’adapter e del risk engine non hanno ancora il percorso di verifica previsto dal repository. [Regole](AGENTS.md#changing-code), [stub corpus](xtask/src/main.rs#L108), [sequenza dei check](xtask/src/main.rs#L174), [workflow](.github/workflows/ci.yml#L11).

**Correzione e verifica.** Rendere il corpus riproducibile con fixture sintetiche e inserirne l’esecuzione nella CI. Partire dai regressori di [HL-13](REVIEW-HYPERLIQUID.md#hl-13--dati-numerici-esterni-possono-causare-panic) e [EP-03](#ep-03--p1--la-guardia-di-portafoglio-ignora-provenienza-e-freschezza). Il check deve fallire quando un input provoca panic e riportare la fixture coinvolta.

## Verifiche svolte

- `cargo test --locked --offline --workspace` riuscito. Il primo tentativo mirato a Hyperliquid ed exchange-port era bloccato dal sandbox alla bind su loopback. Il run del workspace autorizzato fuori sandbox ha eseguito anche le 11 integrazioni Hyperliquid con server locale. Il roundtrip che richiede credenziali è rimasto escluso.
- `cargo fmt --all --check`, `cargo xtask roots` e `cargo xtask layers` riusciti.
- `cargo clippy --locked --workspace --all-targets` con rete Cargo disabilitata riuscito, con un warning `clippy::single_match` nel [test Hyperliquid](crates/adapters/hyperliquid/tests/it/main.rs#L797).
- Gap `v1` pari a zero sui 20 eventi delle tracce disponibili. Il replay Rust generato durante la review coincide byte per byte con `traces/v1/roboperp.ndjson`. Il report del gap è stato scritto in una directory temporanea.
- La verifica è locale. Sono stati usati il broker simulato e la documentazione pubblica della venue. Nessun esempio o test con credenziali è stato avviato.

Il repository locale ha un solo commit su `main` e nessun remote Git configurato. La review usa quindi l’albero di lavoro disponibile e il relativo storico locale.
