# Review del provider di connessione e del risk engine

Stato al 15 dicembre 2026. Il perimetro comprende il contratto [`Provider`](crates/exchange-port/src/provider.rs), l’adapter e il trasporto Hyperliquid, il crate `risk-engine` e il suo collegamento in [`risk_runtime.rs`](bin/roboperp-bot/src/risk_runtime.rs).

Tutti i quindici rilievi sono stati corretti e verificati sul codice con test dedicati; le correzioni sono nella cronologia git. Questo documento conserva il dettaglio dell’ultimo rilievo corretto e i limiti noti che restano dopo le correzioni.

## Ultimo rilievo corretto

### PR-06 · La perdita giornaliera della guardia di account ignora depositi e prelievi

**Priorità.** P1, da risolvere prima della qualifica su mainnet.

**Evidenza.** `evaluate_account_risk_at` calcola la perdita giornaliera sul valore dell’account Hyperliquid. Un deposito durante la giornata nasconde le perdite, mentre un prelievo blocca le entry senza motivo. Il parametro `daily_net_transfers_usd` è già presente in [`evaluate_account_risk_at`](crates/risk-engine/src/portfolio.rs) e in [`AccountGuardRequest`](bin/roboperp-bot/src/account_guard.rs), ma oggi il percorso exchange passa `0`.

Il primo tentativo usava la variazione dell’allocazione interna del bot. Quel valore non è un movimento di denaro sull’account: un aumento di allocazione produceva una falsa perdita e una riduzione nascondeva perdite reali. È stato rimosso in [`qualification.rs`](bin/roboperp-bot/src/qualification.rs) durante la verifica.

**Correzione e verifica.** Leggere depositi, prelievi e trasferimenti dell’account dal ledger della venue (`userNonFundingLedgerUpdates`) dall’apertura del giorno UTC e passarne la somma come `daily_net_transfers_usd`. Testare un deposito con perdita sottostante oltre soglia, che deve bloccare, un prelievo senza perdita, che deve consentire, e una variazione di allocazione interna senza movimenti sulla venue, che non deve cambiare la decisione.

**Risoluzione.** `QualificationVenue::net_transfers_between` legge il ledger della venue tra l’apertura del giorno UTC e l’istante della guardia; `HyperliquidAdapter::net_transfers_between` interroga `userNonFundingLedgerUpdates` e somma con segno depositi, prelievi, trasferimenti interni/subaccount/vault come variazioni dell’account, fallendo chiuso su voci malformate o sconosciute. `run_entry_cycle` passa la somma in `AccountGuardRequest::daily_net_transfers_usd` e non usa più l’allocazione interna del bot. Test: `net_transfers_sum_deposits_withdrawals_and_transfers_in_the_utc_window`, `account_guard_blocks_a_deposit_masked_loss_from_the_venue_ledger`, `account_guard_allows_a_withdrawal_without_a_trading_loss`, `internal_allocation_change_without_venue_movement_keeps_the_guard_decision` e `account_guard_fails_closed_when_the_venue_ledger_is_unavailable`.

## Limiti noti

- **Book sottile.** Il residuo non coperto dal book viene prezzato sui livelli restituiti da `l2Book`, al massimo 20 per lato, peggiorati di `thin_book_bps`. Sui mercati poco liquidi la stima può risultare ottimistica.
- **`Close` su book sottile.** La decisione usa tutto il book visibile, ma l’IOC reduce-only resta limitato alla banda di slippage. `Close` riempie solo la liquidità nella banda; il residuo resta protetto dallo stop sulla venue e viene rivisto all’aggiornamento successivo del book.
- **Fee della venue.** La fee taker viene letta una volta all’avvio. Le modifiche di `fee_bps` dal controller vengono ricontrollate su quel valore; un cambio del livello di fee sulla venue durante l’esecuzione richiede un riavvio.
- **Allarme di sfasamento.** L’allarme sullo sfasamento dell’orologio è informativo: è pubblicato in `clockSkew` nello stato del bot ma non blocca le entry. Un timestamp della venue in ritardo oltre la tolleranza può indicare un orologio locale avanti oppure uno snapshot della venue vecchio.
- **`carry()`.** L’intervallo di funding viene letto da `predictedFundings`, perché `metaAndAssetCtxs` non lo riporta. Oggi `carry()` è usato solo dai test di contratto e non dal runtime.

## Verifiche svolte

- **Correzioni durante la verifica:**
  - PR-04: le modifiche di `fee_bps` dal controller vengono ricontrollate rispetto alla fee della venue (`runtime_fee_edit_below_venue_taker_is_rejected`).
  - PR-15: il parser di `predictedFundings` segue la forma reale `[coin, [[venue, dati]]]` (`funding_interval_is_read_from_the_live_predicted_fundings_shape`).
  - PR-03: `429` viene riconosciuto solo come token isolato, così un prezzo come `64290` non viene classificato come limite di richieste.
  - PR-06: la guardia account legge i trasferimenti netti dal ledger della venue (`userNonFundingLedgerUpdates`) dall’apertura UTC; l’allocazione interna del bot non viene più usata.
- **Comandi riusciti:** `cargo fmt --check`, `cargo clippy --workspace --all-targets -D warnings`, `cargo test --offline --workspace`, `cargo xtask roots`, `cargo xtask layers`, `cargo xtask corpus` (9 casi ostili, nessun panic) e `cargo xtask gap --fixture v1` (gap 0 su 20 eventi).
- **Non eseguiti:** i test che richiedono MongoDB o credenziali testnet sono ignorati. Nessun ordine è stato inviato, né su testnet né su mainnet.
