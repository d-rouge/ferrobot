# Ferrobot controllabile via MCP

**Stato** — Piano di implementazione da assegnare. Nessuna funzionalità MCP è già consegnata da questo documento. Base esaminata il 30 dicembre 2026 su `main` locale, commit `7f8590a`, incluse le modifiche presenti nel worktree. Prima di iniziare, aggiornare la matrice rispetto al commit effettivo della PR.

**Obiettivo verificabile** — Un agente con le autorizzazioni appropriate può scoprire le istanze, comprenderne lo stato, governare le sessioni, configurare le funzioni supportate, eseguire analisi e recuperare l'esito di ogni richiesta dopo una disconnessione. Deve riuscirci attraverso MCP senza shell, accesso al database, chiavi del broker o lettura diretta dei file del bot.

**Decisione** — Creare `roboperp-mcp`, processo Rust separato, con SDK ufficiale `rmcp` e trasporto locale `stdio`. Usare lo stesso servizio di controllo del bot per HTTP e MCP. Eseguire i lavori offline tramite i contratti Rust esistenti. Aggiungere Streamable HTTP solo per installazioni remote. La prima consegna utilizzabile è la lettura locale. La copertura operativa completa richiede anche scritture, ripristino, analisi e prove di isolamento.

**Aggiornamento, 31 dicembre 2026** — I processi dei bot e la coda dei lavori hanno un solo proprietario, [`roboperp-controller`](CONTROLLER.md). `roboperp-mcp` ne è un client: nessun supervisore e nessuna coda propri. Oggi il controller gestisce i soli bot paper. La coda dei lavori arriva con i backtest, e fino ad allora C05–C08 e C10 restano da adattare a questa scelta.

**Come usare il piano** — Chi coordina parte dalla [sequenza delle PR](#5-sequenza-di-consegna-per-agenti). Chi implementa incrocia [catalogo](#3-catalogo-da-implementare) e [contratto](#4-contratto-permessi-e-recupero). Chi verifica usa [matrice dei test](#6-piano-di-prova-e-criteri-per-il-reviewer) e [checklist finale](#7-rilascio-rollback-e-chiusura).

## 1. Perimetro e punti di integrazione

La misura di completezza è il **100% delle operazioni applicative** del [dispatcher](../bin/roboperp-bot/src/main.rs), dei [provider](../bin/roboperp-bot/src/providers.rs), del [controller](../bin/roboperp-bot/src/controller_http.rs) e dei relativi sottocomandi, per le modalità che le supportano. Ogni operazione deve avere un tool, un test positivo e uno negativo, oppure un'esclusione motivata e approvata. Pubblicare separatamente il conteggio di funzioni disponibili, condizionali, escluse e mancanti. Una funzione prevista ma mancante blocca la chiusura.

| Superficie attuale | Vincolo da preservare | Lavoro necessario |
| --- | --- | --- |
| `GET /live`, `/health`, `/status.portfolio`, `/settings` | Processo vivo, proprietario online, ammissione di ingressi e portafoglio sono segnali distinti | Proiezioni tipizzate e filtrate. Aggiungere origine, istante e disponibilità del dato |
| `POST /stop`, `/start` | Pausa e ripresa dei soli ingressi. Il processo resta attivo. Una ripresa accettata può lasciare `entriesAllowed=false` | Rendere osservabili pausa operatore e blocchi indipendenti. Confermare lo stato dopo il comando |
| `PUT` o `POST /settings` | Concorrenza ottimistica su `original` e `settings`, campi protetti e vincoli di configurazione | Anteprima, revisione e verifica dell'applicazione effettiva. In paper il router conserva uno snapshot, senza riconfigurare il motore |
| [Paper](../bin/roboperp-bot/src/paper_cli.rs) e [PaperSession](../bin/roboperp-bot/src/paper_session.rs) | Avvio via evento, stato persistito, due orologi, eventi e timer asincroni | Collegare i comandi alla coda della sessione. Correlare eventi e risposte anche durante i risvegli automatici |
| [Hyperliquid](../bin/roboperp-bot/src/exchange_cli.rs) | Un esecutore per allocazione, lease, checkpoint, audit e guardie. La configurazione determina la rete | Collegarsi al proprietario attivo. Supportare solo profili espliciti e verificati |
| [Lighter](../crates/adapters/lighter/README.md) | Paper manuale e automatico. CLI testnet separata, sperimentale, con feature `lighter-testnet`. La manutenzione può scrivere sul venue | Aggiungere una porta dedicata al ciclo esistente. Nessuna presunzione di parità con il controller Hyperliquid |
| Replay, rischio, backtest, Lab e audit | Formati e semantica già definiti nel [README](../README.md) e nel [piano di audit](../AUDIT-PLAN.md) | Adattatori espliciti, job recuperabili, artefatti verificati e paginati |

Restano all'operatore provisioning, installazione, segreti, autorizzazioni, modifica delle policy, deploy e qualificazione. I metodi interni degli adapter, gli esempi di trading e i comandi di sviluppo di `xtask` non costituiscono una API operativa. Niente shell generica, ordini arbitrari, cancellazioni globali, prelievi, reset di journal, override di rischio o accesso libero a MongoDB. Il controllo di una strategia passa dalle funzioni supportate dal runtime. Una nuova capacità di trading manuale richiederebbe una decisione separata sul motore.

**Mainnet exchange** — Prevedere osservazione filtrata solo se già autorizzata. Disabilitare nel server e nel bot qualsiasi mutazione, inclusi avvio, ripresa, manutenzione, variazioni del rischio e riavvio. Un'eventuale estensione richiede qualificazione, revisione separata e consenso esplicito dell'operatore per ogni azione reale secondo [AGENTS.md](../AGENTS.md) e [RISK-QUALIFICATION.md](../RISK-QUALIFICATION.md). Nessun test di questo piano autorizza operazioni reali. Il paper con dati pubblici etichettati `mainnet` rimane simulato e isolato.

## 2. Architettura proposta

```text
Host agente
  └─ stdio → roboperp-mcp connect                   processo senza privilegi
                 │ socket Unix privato, identità del peer
                 ▼
             roboperp-mcp serve                     policy, comandi, job, audit
                 ├─ socket Unix del bot → ControlService ← controller HTTP esistente
                 │                          └─ runtime proprietario → safety, risk, journal
                 ├─ worker isolati → replay, rischio, backtest, Lab, audit
                 └─ roboperp-controller → unico gestore di processi e coda dei lavori
Operatore → canale amministrativo separato → decisioni di approvazione
```

- **Server persistente**. Il client lancia `connect` con un percorso configurato dall'amministratore. Il processo inoltra i frame su una connessione privata per client. `serve` termina MCP con `rmcp` e conserva ownership dei job oltre la vita dell'host. La chiusura di stdin chiude il collegamento. Il bot continua a proteggere le posizioni se MCP si arresta. In lettura basta il server e un bot collegato, senza controller o worker.
- **Un solo punto di decisione nel bot**. Estrarre da `ControllerRouter` letture e comandi di dominio in `bin/roboperp-bot/src/control/`. Lasciare a HTTP metodi, status, limiti e serializzazione esistenti. Aggiungere un listener privato opt-in con richieste tipizzate e versionate, limiti, scadenze e verifica del peer. Il listener usa lo stesso stato e le stesse guardie. Nessun inoltro generico di URL. Le nuove funzioni private non ampliano le rotte HTTP pubblicate.
- **Dipendenze**. Aggiungere `bin/roboperp-mcp` a L5 e `crates/control-contract` con DTO, errori e versione del canale interno, dipendente al massimo da `domain`. Entrambi i binari consumano il contratto. Nessuna dipendenza del gateway da `roboperp-bot`, adapter, MongoDB o signer. Tenere `rmcp` nel gateway. Aggiornare workspace, lockfile, `MEMBERS` e `allowed` in [checks.rs](../xtask/src/checks.rs). Verificare anche eventuali `bin/*/src/lib.rs` non coperti oggi da `roots`.
- **Separazione dei carichi**. Il runtime effettua solo letture limitate e inoltra comandi al proprietario. Usare code limitate, priorità per la pausa, niente lock di stato durante I/O, limiti separati per job e comandi. Un backtest lento o un client bloccato non deve ritardare la riconciliazione. Nessuna nuova dipendenza di avvio del bot da MCP.
- **Perché questa scelta**. Un proxy delle sole rotte HTTP lascerebbe scoperti Lab, paper ed esiti incerti. Un wrapper dei processi per ogni richiesta perderebbe stato e rischierebbe un secondo esecutore. Integrare l'SDK nel processo firmatario allargherebbe il perimetro di fiducia e le conseguenze di un guasto. Il costo della separazione è un servizio locale e un contratto interno da versionare. Il primo target di deploy è Linux con socket Unix e utenti distinti.

### Protocollo e compatibilità

Usare [SDK Rust ufficiale](https://github.com/modelcontextprotocol/rust-sdk) e [versioni supportate da rmcp](https://docs.rs/rmcp/latest/rmcp/model/struct.ProtocolVersion.html). Verificare nel primo prototipo la linea 3.x con la versione Rust del workspace, attualmente 1.94.1. Fissare una release compatibile nel lockfile, abilitare solo le feature necessarie e documentare la coppia SDK/client provata. Se la verifica fallisce, bloccare la pubblicazione della relativa capacità e registrare il problema.

- Profilo principale [MCP 2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning). Supportare `server/discover` e metadati per richiesta, anche se la prima chiamata è `tools/list`. Per i client [2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) gestire separatamente `initialize`, `notifications/initialized` e capacità negoziate. Rifiutare versioni incompatibili prima di effettuare operazioni. Nessun passaggio implicito ad altra versione su errore applicativo.
- [stdio](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/stdio) con JSON-RPC 2.0 UTF-8, un messaggio per riga. Solo protocollo su stdout del client. Diagnostica filtrata su stderr. Limiti iniziali proposti di 1 MiB per richiesta, 256 KiB per risposta completa e 100 elementi per pagina. Applicarli prima di allocazioni illimitate, includendo il testo duplicato. Documentare limiti di profondità, tempi, code e concorrenza per profilo.
- [Tools](https://modelcontextprotocol.io/specification/2026-07-28/server/tools) come interfaccia completa. Generare `inputSchema` e `outputSchema` dai tipi Rust, descrizioni incentrate sugli effetti, annotazioni conservative e `structuredContent` con rappresentazione JSON equivalente in `content`. Esporre solo funzionalità implementate. Eventuali risorse di sola lettura per report e stato sono opzionali. Nessuna dipendenza da prompt, estensioni Tasks o memoria della conversazione.
- L'eventuale [Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http) usa lo stesso dispatcher su `/mcp`, listener separato disattivato di default. Richiedere TLS, [autorizzazione MCP](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization), metadati della risorsa protetta, verifica di emittente, audience, scadenza e permessi, controllo di Origin e Host, coerenza di versione, metodo e nome fra header e corpo. Mai inoltrare token al bot. Testare separatamente i profili effettivamente offerti.

## 3. Catalogo da implementare

I nomi indicano tool distinti. I gruppi delimitano le responsabilità delle PR. I permessi sono cumulabili solo per gli ambiti concessi. Per C03–C05 in exchange testnet richiedere anche `testnet_operate` su ogni mutazione. Per C01 e C10 richiedere il permesso originario per accedere ai risultati. `instance_id`, `project_id`, `dataset_id`, `profile_id` e `artifact_id` sono riferimenti opachi risolti dal server. I tool sulle istanze richiedono sempre la destinazione esplicita, anche con una sola istanza.

| ID e permesso | Tool proposti | Comportamento e criterio di accettazione |
| --- | --- | --- |
| C01 · `observe` | `instances_list`, `capabilities_get`, `operation_get` | Elencare solo risorse autorizzate. Restituire modalità, provider, rete, mercato, generazione, funzioni disponibili e motivi di indisponibilità. Recuperare un esito per ID o chiave dell'autore |
| C02 · `observe` | `bot_live`, `bot_health`, `portfolio_get`, `exposure_get`, `events_list` | Riprodurre stato corrente, blocchi, baseline di rischio, posizione e protezioni verificate, intenti pendenti, eventi e stato recorder. Dove manca una fonte mostrare `unknown`, distinguendo snapshot storico e dato corrente |
| C03 · `operate` | `entries_pause`, `entries_resume` | Stesso effetto di stop/start, con motivo enumerato. Restituire `operator_paused`, `entries_allowed`, cause e revisione. Pausa idempotente anche se i dati sono scaduti. Nessuna liquidazione |
| C04 · `observe` e `configure` | `settings_get`, `settings_preview`, `settings_apply` | Lettura filtrata, patch tipizzata su campi esplicitamente ammessi, diff, vincoli e necessità di riavvio. Applicazione condizionata alla revisione e verifica del risultato effettivo |
| C05 · `lifecycle` | `instance_launch`, `instance_shutdown`, `instance_restart` | Governare solo istanze gestite da `roboperp-controller`, tramite la sua API. Distinguere processo avviato, pronto e autorizzato agli ingressi. Verificare uscita pulita e cambio di generazione |
| C06 · `paper` | `paper_open`, `paper_send`, `paper_next_wakeup`, `paper_advance`, `paper_close` | Creare o riprendere una sessione isolata. Supportare gli eventi esterni consentiti e gli orologi del motore. Riutilizzare C03 per la pausa. Persistenza e ripristino verificati |
| C07 · `research` | `risk_contract`, `risk_review`, `strategies_list`, `datasets_list`, `dataset_validate`, `replay_run`, `backtest_run` | Riutilizzare contratto di rischio, strategie compilate, manifest e simulatore. Indicare copertura, costi, hash, risultati incompleti e confronto versione. Separare simulazioni da ogni effetto exchange |
| C08 · `research`, `lab_write`, `disclose` | `lab_list`, `lab_status`, `lab_show`, `lab_compare`, `lab_lock`, `lab_validate`, `lab_freeze`, `lab_holdout` | Mappare tutte le azioni Lab. Solo `lock` accetta il piano. Seguire `next_action`, lock e cronologia del progetto. Riservare anche la lettura dei punteggi holdout al permesso di disclosure |
| C09 · `audit_read` | `audit_day`, `audit_daily`, `audit_history` | Giorno UTC o intervallo consentito, soglie approvate, giorno precedente per daily. Restituire verdetto, copertura, differenze ed evidenze. Preservare `not_evaluable` e giorni parziali |
| C10 · permesso del lavoro originario | `jobs_list`, `job_get`, `job_cancel`, `artifacts_list`, `artifact_read` | Progresso, risultato, paginazione e cancellazione solo dove sicura. Autorizzare nuovamente ciascun accesso, anche con ID già noto |
| C11 · `testnet_operate` | `testnet_status`, `lighter_entry_preview`, `lighter_entry_submit` | Mostrare lease, riconciliazione e blocchi del proprietario. Per Hyperliquid usare C02–C05 e il ciclo strategico. Per Lighter replicare l'armamento esplicito di un solo segnale, poi tornare in pausa. Nessun fallback tra provider |

**Convenzioni comuni da fissare negli schemi M01**

| Famiglia | Input specifico | Dati minimi restituiti |
| --- | --- | --- |
| Letture di istanza | `instance_id`, eventuali `cursor` e `limit` | `generation`, `revision`, origine, freschezza, dato o motivo di indisponibilità |
| Controllo e configurazione | Destinazione, `generation`, `reason`, `expected_revision` quando richiesta. In anteprima `patch`, in applicazione `preview_id` | Stato prima e dopo, differenze ammesse, vincoli e revisione effettiva. Anteprima vincolata al soggetto e alla destinazione con scadenza |
| Sessioni e segnali | `profile_id` per l'avvio, `session_id` per il paper, evento tipizzato. Per Lighter testnet segnale in anteprima e `preview_id` all'invio | Riferimento all'istanza o sessione, esito e motivazione, prossimo passo consentito |
| Calcoli e audit | Dataset e specifica validata, oppure progetto ed esperimento, oppure istanza e finestra UTC secondo l'azione | `job_id` per i lavori lunghi, poi esito, copertura e riferimenti agli artefatti. Le richieste sincrone brevi restituiscono direttamente il dato |
| Risultati | `operation_id`, `job_id` o `artifact_id` secondo il tool, eventuale cursore opaco | Stato, digest ove presente, pagina tipizzata, `next_cursor` o fine dei risultati |

### Regole applicative da tradurre in codice

1. **Stato**. Usare [runtime_status.rs](../bin/roboperp-bot/src/runtime_status.rs) e le verifiche di freschezza del controller. Nel percorso Hyperliquid verificare heartbeat entro 15 s, lease non scaduto, riconciliazione entro 30 s, date mancanti o future. Riutilizzare le costanti del runtime. Un'esposizione non verificata non equivale a zero. Il paper può non avere descrizione della rete. Per eventi e audit adottare cursori legati a soggetto, filtro, ambito e limite temporale.
2. **Configurazione**. Rileggere l'originale completo sul server, verificare revisione e generazione, validare con gli stessi controlli di bootstrap e `active_settings`, inclusi costi e rischio. Applicare mediante il confronto atomico esistente. Nessun aggiornamento cieco dopo 409. Restituire separatamente revisioni salvata ed effettiva. Un salvataggio senza conferma del ciclo resta `pending`. Per paper fare staging di una configurazione validata per la sessione successiva, con `restart_required`. Impedire modifiche incompatibili con il checkpoint o con lo scope. Mai ricostruire impostazioni dai soli campi visibili al client.
3. **Ciclo di vita**. Il solo gestore per C05 e C06 è [`roboperp-controller`](CONTROLLER.md): `roboperp-mcp` ne è un client e non avvia, ferma o riavvia processi da sé. Accetta ID di profili immutabili, senza argomenti liberi, accesso a Docker o segnali arbitrari. Per exchange imporre testnet, avvio in pausa e autorizzazione anche alla manutenzione. Prima di arresto o riavvio exchange richiedere pausa, posizione verificata piatta, assenza di ordini e intenti pendenti, conferma del proprietario e nuova verifica prima dell'uscita. Bloccare dati incerti, mai forzare la terminazione. Attendere rilascio del lease e del lock del signer prima di un nuovo proprietario. Le istanze esterne offrono solo i controlli disponibili.
4. **Paper**. Usare `PaperSession::dispatch`, `wake_due` e `shutdown`. In offline ammettere candle, book, signal, funding_rate, funding_settled e protection. Gestire start, pause, next_wakeup e advance_time con tool dedicati. Escludere `OracleSettlement` interno. Lighter manuale accetta soltanto richieste `lighter_candle`, `lighter_book`, `lighter_funding` e i controlli ammessi. In automatico servono orologio monotono e soli comandi di pausa o interrogazione del prossimo risveglio, oltre alla chiusura gestita. Rifiutare prezzi e segnali iniettati. Non usare EOF per fermare l'automatico.
5. **Ricerca**. Adattare i quattro eventi in [risk_review.rs](../bin/roboperp-bot/src/risk_review.rs). Per replay esporre solo la fixture supportata e l'artefatto `trace/v1`. Il confronto con l'oracolo resta al gate `xtask gap`. Per backtest esporre anche `resources` e `compare_engine`, verificare exit code, record finale `backtest_result`, hash della traccia e del risultato. Un evento intermedio non basta. Per i dataset Lab vietare lettura grezza, copie alternative e backtest ordinari che aggirino le finestre riservate. Usare il [contratto Lab](../bin/roboperp-bot/src/backtest/lab.rs). Un gate fallito resta tale anche con exit code zero.
6. **Audit**. Isolare [audit.rs](../bin/roboperp-bot/src/audit.rs) in un worker con accesso al database di sola lettura predisposto dall'operatore. Mantenere la struttura per ambito e giorni fratelli usata da `history::compare`. Pubblicare bundle e summary solo dopo scrittura completa. Una riesecuzione non deve distruggere le prove precedenti. Nessuna correzione automatica del bot.
7. **Testnet**. Rispettare [S1–S8](../ARCHITECTURE.md#4-execution-safety-cratessafety), [policy di rischio](../RISK-POLICY.md), reservation, controllo account e matrice degli adapter. Per Lighter inviare il segnale tipizzato allo stesso `GuardedTestnet` attivo. Riutilizzare le verifiche del [percorso CLI](../bin/roboperp-bot/src/lighter_testnet/cli.rs), inclusi forecast, scadenza, mercato e disarmo dopo il tentativo. Se mancano feature, autorizzazione o qualificazione richiesta, tenere il tool disabilitato. La qualifica offline non abilita automaticamente il venue.

## 4. Contratto, permessi e recupero

### Chiamate

Versionare il risultato applicativo come `ferrobot.control/v1`, indipendentemente da MCP e dal contratto IPC. Ogni risposta contiene `schema`, `request_id`, `status`, `as_of_ms`, dati tipizzati oppure un errore classificato. Aggiungere `operation_id` alle mutazioni ammesse e `job_id` ai lavori asincroni. Esporre origine, revisione e generazione per dati del runtime. Usare UTC e `chrono`, stringhe decimali per i valori `Decimal`, unità esplicite, numeri finiti per i campi numerici nativi, enum chiusi e rifiuto dei campi sconosciuti. Non cambiare la precisione nei passaggi fra formati.

Esempio proposto di chiamata da un agente locale già autorizzato per paper, con il profilo MCP moderno.

```json
{
  "jsonrpc": "2.0",
  "id": 41,
  "method": "tools/call",
  "params": {
    "_meta": {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientInfo": {"name": "review-client", "version": "1.0"},
      "io.modelcontextprotocol/clientCapabilities": {}
    },
    "name": "entries_pause",
    "arguments": {
      "instance_id": "paper-demo",
      "generation": "g7",
      "idempotency_key": "pause-demo-01",
      "reason": "maintenance"
    }
  }
}
```

Esempio del solo `result.structuredContent` dopo la verifica della pausa.

```json
{
  "schema": "ferrobot.control/v1",
  "request_id": "req-41",
  "operation_id": "op-17",
  "status": "succeeded",
  "as_of_ms": 1800000000000,
  "data": {
    "instance_id": "paper-demo",
    "generation": "g7",
    "revision": "r9",
    "operator_paused": true,
    "entries_allowed": false,
    "reasons": ["controller_stop"]
  }
}
```

| Situazione | Risposta e azione dell'agente |
| --- | --- |
| Frame invalido, versione errata, metodo o tool sconosciuto | Errore di protocollo previsto dalla revisione MCP. Nessun accesso al runtime |
| Parametri applicativi invalidi, permesso negato o funzione indisponibile | `isError=true`, codice `invalid_input`, `forbidden` o `unsupported`. Nessun dettaglio su risorse altrui |
| Revisione superata o precedente 409 | `conflict` oppure `not_ready` secondo la causa. Rileggere lo stato, rivalutare e preparare una nuova richiesta |
| Store indisponibile prima dell'invio | `unavailable`. Indicare se è sicuro ripetere la lettura. Non ritentare automaticamente le scritture |
| Esito incerto dopo l'invio | `outcome_unknown` con ID, `retryable=false`. Consultare `operation_get` e la riconciliazione |
| Comando accettato, in attesa di consenso o job accodato | `pending_approval` o `queued`, con ID. Nessuna dichiarazione anticipata di successo |
| Valutazione conclusa con veto di rischio, gate fallito o dati incompleti | Separare esito tecnico da decisione, verdetto e copertura. Mantenere i motivi del dominio |

### Autorizzazione e protezione dei dati

- Negare per default. Per socket Unix verificare UID del peer e del servizio, permessi della directory e del socket. Associare l'UID a un profilo non modificabile dall'agente. Agenti con lo stesso UID condividono la stessa identità. Per separarli usare utenti distinti o autenticazione remota. `clientInfo`, motivazione, annotazioni dei tool e campi del prompt non provano l'identità.
- Intersecare permesso, istanza, generazione, rete, modalità, mercato, account interno e capacità del runtime. Controllare lista, chiamata diretta, coda, esecuzione, cache, pagine e download. Nessun permesso ereditato da un ID. Se l'istanza risponde con un ambito diverso, interrompere prima di qualsiasi modifica.
- Separare l'utente dell'agente da gateway, bot, controller e worker privilegiati. Isolare le rotte HTTP esistenti dalla rete dell'agente, anche su loopback condiviso. Testare che l'agente non possa evitare le policy raggiungendo HTTP, IPC interno, volumi, socket amministrativo o file del servizio. Senza isolamento concedere al massimo una demo con dati sintetici.
- Richiedere approvazione esterna per scritture testnet, operazioni che usano credenziali o possono comportare costi, e disclosure Lab. Per audit con credenziali richiedere autorizzazione esplicita sul carico e sull'ambito. Usare una CLI amministrativa locale su canale distinto con UID dell'operatore. Mostrare azione, destinatario, differenze ed effetti possibili. Registrare accettazione o rifiuto con scadenza, digest dei parametri, autore, revisione e generazione. Verificare e consumare una sola volta prima dell'effetto. Revoca, scadenza o nuova revisione invalidano la proposta. Nessun tool di autoapprovazione, nessun `confirm=true`.
- Proiettare solo campi ammessi. Escludere account grezzi, identificativi composti che li contengono, chiavi, URI, ambiente, path, dettagli di driver, payload venue ed errori originali. Solo i processi autorizzati gestiscono i segreti in memoria tramite `secrecy`. Testare anche log, stderr, output testuale, metriche e artefatti. Trattare testi di mercato, report e fixture come dati inerti. Nessun accesso a URL o file indicati da quei contenuti. Seguire le [pratiche di sicurezza MCP](https://modelcontextprotocol.io/specification/2026-07-28/basic/security_best_practices).

### Scritture e job

1. **Prenotare**. Richiedere `idempotency_key` a ogni scrittura, incluse creazione e cancellazione di job. Associare atomicamente soggetto, destinazione e chiave al digest canonico di tool, payload, generazione e precondizioni. Separare ID JSON-RPC e chiave applicativa. Stessa chiave e digest restituiscono lo stesso ID ed esito autorizzato. Digest diverso produce `conflict`. Per `entries_resume` e modifiche richiedere revisione attesa. La pausa può prevalere su una revisione vecchia nella stessa generazione e invalida le riprese preparate.
2. **Registrare**. Per la prima versione usare un solo writer per directory con lock esclusivo e registro append-only locale, sequenza, controllo di integrità, flush durevole prima dell'invio, spazio massimo e compattazione atomica. Persistenza separata dal journal di trading. Conservare tombstone per impedire il riuso delle chiavi scadute. Definire durata e quota per profilo. Se il registro è corrotto o pieno, bloccare nuove scritture MCP, avvisare l'operatore e mantenere il canale di emergenza indipendente del bot.
3. **Eseguire**. Serializzare per destinazione e verificare di nuovo policy, consenso, stato e revisione nel punto di modifica. Trasmettere `operation_id` al proprietario e correlare con revisione, intent ID, record audit o transizione Lab. Registrare fasi `pending_approval → queued → running → succeeded | failed | cancelled | outcome_unknown`, consentendo rifiuto o scadenza prima dell'esecuzione. Una lettura coincidente da sola non prova chi abbia applicato una scrittura. Non promettere esecuzione esattamente una volta tra processi.
4. **Riconciliare**. Dopo timeout o crash, cercare evidenza presso il proprietario o nella storia persistita. Se manca, conservare l'incertezza e bloccare operazioni incompatibili anche con una chiave diversa. Non riprodurre ordini, armamenti, riavvii o disclosure. Un intento `SUBMISSION_UNKNOWN` segue solo la riconciliazione del motore. Un holdout già disclosed resta consumato. Un job interrotto prima di produrre output verificabile non diventa riuscito.
5. **Isolare i worker**. Usare `Command` con eseguibile installato e vettori di argomenti costruiti dal server, ambiente ripulito, stdin dedicato, nessuna shell. Per backtest generare la configurazione in directory privata, per Lab usare il piano su stdin. Worker offline senza rete. Avviare il worker audit tramite profilo isolato con accesso alla sola fonte approvata. Imporre limiti di CPU, memoria, durata, disco, concorrenza e output. Risolvere ID sotto directory preaperte, vietare traversal, symlink e sostituzioni fra verifica e apertura. Usare pubblicazione atomica, digest, dimensioni e scadenza per gli artefatti.
6. **Annullare**. Distinguere la cancellazione MCP della richiesta dal `job_cancel` esplicito. Rispettare la semantica della versione negoziata. Un job già accettato sopravvive alla disconnessione. Consentire annullamento in coda e nei punti sicuri dei calcoli interrompibili. Attendere la chiusura del worker. Rifiutare annullamento di una disclosure avviata o di un comando già inviato al venue.
7. **Osservare**. Registrare esiti e dinieghi con ID, identità pseudonima, istante UTC, tool, destinazione opaca, hash, latenza e codice causa. Collegare i record al recorder esistente senza sostituirlo. Monitorare coda, saturazione, rifiuti, errori, esiti incerti e arretrato. Nessun dato ad alta cardinalità nelle etichette delle metriche.

## 5. Sequenza di consegna per agenti

Assegnare un responsabile per riga. Ogni riga è una PR o una serie di PR a singolo scopo. Separare le estrazioni meccaniche dalle modifiche funzionali. I percorsi MCP, gli schemi e le verifiche dedicate indicati sotto sono **da creare**. I codici T rimandano alla sezione 6. Nelle PR intermedie eseguire la parte applicabile di ogni scenario con dipendenze simulate. Elencare le prove ancora aperte senza marcarle come superate. M11 le ripete per intero sui binari integrati.

| PR | Dipende da | Responsabile e file principali | Risultato da far verificare |
| --- | --- | --- | --- |
| M00 | — | Architettura, `docs/mcp/coverage.toml`, `docs/mcp/decisions.md` | Inventario di route, flag, eventi, modalità ed esclusioni C01–C11. Prototipo SDK con due client e versioni registrate. Fissare carico di riferimento, budget di risorse e soglie verificabili per T14. T01 |
| M01 | M00 | Contratti, `Cargo.toml`, `Cargo.lock`, `crates/control-contract/`, `bin/roboperp-mcp/`, `xtask/src/checks.rs` | Schemi v1, errori, crate minimi, confini delle dipendenze e test di compatibilità. T01, T02 |
| M02 | M01 | Runtime, `controller_http.rs`, `src/control/`, `lib.rs`, `runtime_status.rs` del bot | Prima estrazione senza variazioni HTTP, poi listener privato inizialmente di lettura. T03, T04 |
| M03 | M01 | Protocollo, `roboperp-mcp/src/{main,transport,policy,catalog}.rs` | `connect` e `serve`, negoziazione, identità e filtri con runtime finto. T01, T02, T05 |
| M04 | M02, M03 | Integrazione, `roboperp-mcp/src/runtime/`, proiezioni del bot | C01 tranne `operation_get`, C02 e lettura C04. E2E su paper. Primo rilascio locale in sola lettura. T03–T05 |
| M05 | M03 | Affidabilità, `roboperp-mcp/src/{operations,approval,workers}/` | Registro, consenso, quote, artefatti e C10 con worker sintetico. Implementare `operation_get`. T05–T07 |
| M06 | M04, M05 | Controllo, `control/`, `exchange_cli.rs`, `controller_http.rs`, `recorder/` | C03 e C04 su paper e mock exchange, conferma effettiva e conflitti. T03, T04, T06, T08 |
| M07 | M05, M06 | Sessioni, `paper_cli.rs`, `paper_session.rs`, `paper_cli/automatic.rs`, client di `roboperp-controller` | C05 e C06 per paper, ripristino e Lighter simulato. T06, T09 |
| M08 | M05 | Ricerca, adattatori offline del gateway, `risk_review.rs`, `backtest/`, `replay.rs` solo se necessario | C07 e C08 in PR distinte, parità con CLI e isolamento holdout. T07, T10, T11 |
| M09 | M05 | Audit, adattatore dedicato, `audit.rs`, `audit/history.rs` | C09, storia, soglie e artefatti isolati. T05, T07, T12 |
| M10 | M06, M07 | Exchange, `exchange_cli.rs`, `lighter_testnet/`, `qualification/`, client di `roboperp-controller` | C05 exchange e C11 in PR separate per provider. Solo mock in CI. Abilitazione reale separata. T04, T06, T08, T13 |
| M11 | M07–M10 | QA e distribuzione, `xtask/src/`, `.github/workflows/ci.yml`, `docs/mcp/`, `README.md`, `ARCHITECTURE.md` | Controllo di copertura, corpus, prove E2E e runbook di installazione, esercizio e rollback. T01–T14 |
| M12 | M11 | Accesso remoto, feature `remote` e runbook dedicato | Solo se richiesto dal deployment. Streamable HTTP protetto e spento di default. T01, T05, T14, T15 |

M02 e M03 possono procedere in parallelo. Dopo M05 si possono separare ricerca, audit e controllo. Affidare modifiche comuni a workspace, lockfile, registro dei tool e CI a un solo integratore. Ogni agente aggiorna le proprie righe di copertura e i test nella PR che introduce la funzionalità.

**Mandato copiabile per ogni assegnazione**

> Implementa la riga Mxx di questo piano dopo aver verificato le dipendenze e letto AGENTS.md. Controlla issue e PR aperte e chiuse, assegnazioni e commit recenti su main. Se il lavoro è già presente, indica le prove. Rispetta le autorizzazioni per commenti e pubblicazione. Conserva le modifiche locali altrui. Implementa soltanto l'ambito assegnato e i relativi test Txx. Registra le differenze dai contratti, gli esiti e i limiti. Consegna al reviewer diff, comandi ripetibili, prove filtrate e istruzioni di rollback. Non usare segreti né contattare venue reali.

## 6. Piano di prova e criteri per il reviewer

Usare test unitari per policy, schemi e transizioni. Per ogni crate mantenere un unico binario d'integrazione `tests/it/main.rs` con moduli tematici. Eseguire anche il vero binario via pipe e socket temporanei, con clock controllato, utenti di prova, gateway e runtime distinti. Niente credenziali reali, feed pubblici, dati privati o dipendenza dal tempo di rete. Le prove con servizi locali isolati devono avere un job CI esplicito.

| ID | Esercizio minimo | Evidenza richiesta |
| --- | --- | --- |
| T01 | Due client, uno indipendente dall'SDK del server. Discovery moderna, richiesta diretta, handshake legacy, versioni errate, elenco paginato, chiamate concorrenti, annullamento ed EOF | Trascrizioni JSON-RPC filtrate. ID correlati, nessun log su stdout, nessun effetto su errore di protocollo. Confronto tra tool pubblicizzati e invocabili |
| T02 | Validare richiesta, risposta ed errore di ogni tool contro gli schemi versionati. Frame troncati, UTF-8 invalido, input profondi, sovradimensionati, duplicati, null, overflow, date future, campi ignoti | Rifiuto deterministico e limitato, nessun panic. Una richiesta valida successiva funziona su connessione ancora valida o riaperta. Aggiungere i casi al corpus |
| T03 | Stessa sequenza su HTTP, servizio interno e MCP con stato e clock equivalenti. Ripetere i test `controller_router_exercises_health_live_play_pause_settings_and_portfolio` e `controller_start_does_not_override_a_daily_loss_pause` | Identici effetti, conflitti, readiness e motivi visibili. 404, 400, 409, 503 e limite HTTP preesistenti invariati. Nessun dato sensibile nella proiezione |
| T04 | Heartbeat e riconciliazione ai limiti e oltre, lease perso, timestamp futuro, posizione protetta ma aperta, audit assente, perdita giornaliera, stop durante attesa di un segnale | Zero nuovi ingressi dopo pausa confermata. Ripresa respinta o ancora bloccata secondo il motore. Protezione e riconciliazione proseguono. Mai dichiarare flat un dato ignoto |
| T05 | Matrice ruolo × tool × ambito. Cambio di UID, ID altrui, chiamata diretta a tool nascosto, cursore rubato, accesso HTTP alternativo, approvazione scaduta, alterata, riusata o revocata. Inserire marcatori fittizi nei campi privati e istruzioni ostili nei report | Zero effetti vietati e zero marcatori nelle uscite, errori, trace, metriche o file esportati. Mancata autorizzazione osservabile senza rivelare risorse di altri utenti |
| T06 | Due client e due chiavi concorrenti, richiesta duplicata, stessa chiave con altri parametri, perdita di ACK, arresto del gateway prima e dopo invio e prima di registrare l'esito. Registro pieno, corrotto o già aperto | Un solo effetto per chiave, nessun reinvio cieco. Recupero dello stesso ID dopo restart o stato incerto esplicito. Un comando preparato prima di pausa o cambio generazione non può riattivare gli ingressi |
| T07 | Worker lento o interrotto, cancellazione concorrente, stdout parziale, disco pieno, coda satura, disconnessione, path ostili e cambio di symlink | Nessun job perso in silenzio, worker orfano o artefatto parziale pubblicato. Limiti rispettati, digest verificabili e nessuna uscita dalla directory assegnata |
| T08 | Due patch sulla stessa revisione, modifica HTTP tra preview e apply, rete o capitale modificati, fee sotto il minimo venue, errore del database, salvataggio senza attivazione | Una sola modifica ammessa, conflitto leggibile, nessuna sovrascrittura o falsa conferma. Confrontare configurazione attiva e risultato della successiva valutazione |
| T09 | Paper offline con `--clock event`, ingresso, pausa, evento duplicato, stop protettivo, ripristino e timer. Lighter manuale e automatico con feed simulato. Secondo avvio sullo stesso stato | Stessi eventi, posizione e journal della CLI. Una sola sessione, risposte non confuse con i timer, nessun replay del warmup, nessun ordine esterno |
| T10 | Confrontare rischio e replay con CLI. Eseguire backtest con [fixture comune](../bin/roboperp-bot/tests/fixtures/common/job.json) e profilo Hyperliquid sintetico. Alterare manifest, hash e record finale in copie temporanee | Decisioni e hash deterministici concordano. Rigetto di dati corrotti e risultati tronchi. Funding incompleto segnalato. Parità esatta del golden master con gap zero |
| T11 | Progetto temporaneo generato come in [lab.rs](../bin/roboperp-bot/tests/it/backtest/lab.rs). Percorrere tutte le azioni, inclusi gate fallito, compare incompatibile, freeze concorrente e crash dopo disclosure | Stesse transizioni della CLI, lock rispettato, nessun punteggio riservato da compare o altro canale, holdout consumato una sola volta |
| T12 | [Fixture di audit](../fixtures/audit/README.md), PostgreSQL di prova, confine UTC, daily contro day equivalente, storico con bot diverso, range parziale, evidenze mancanti, soglie superate, interruzione della scrittura | Stessi verdetti e riferimenti a evidenze a parità di input. Nessuna mutazione dei dati sorgente. Nessuna promozione di `not_evaluable` a esito positivo |
| T13 | Mock per entrambi i provider. Feature disattivata, rete errata, forecast vecchio, lease perso, doppio owner, ack ignoto, fill parziale, protezione mancante, revoca durante la coda, restart con esposizione | Tracciare S1–S8 con test nominativi. Intento durevole prima di IOC, nessun duplicato, fencing e isolamento verificati. Zero invii mainnet o su provider diverso. Lighter si disarma e torna al monitoraggio |
| T14 | E2E da installazione pulita. Più agenti, job pesanti, lettori lenti, arresto MCP e ripristino della versione precedente. Confronto con bot senza MCP a parità di input | Nessun salto dei cicli di sicurezza, nessun writer aggiuntivo, stato integro. Riportare code, memoria e latenze rispetto ai limiti fissati in M00. Verificare che il vecchio client HTTP funzioni dopo rollback |
| T15 | Solo remoto. Discovery autorizzazione, token mancante, scaduto, audience errata o privilegi insufficienti, Origin vietata, header discordanti, perdita di connessione | Risposte HTTP e JSON-RPC conformi al profilo, nessun token inoltrato, stesse policy della modalità locale. Porta chiusa senza feature e configurazione esplicite |

**Copertura automatica**. In M00 inserire per ogni operazione in `coverage.toml` almeno `source`, `mode`, `provider`, `tool`, `permission`, `effect`, `availability`, `positive_test`, `negative_test` e motivazione per le esclusioni. In M11 aggiungere `cargo xtask mcp` sul modello di [adapters.rs](../xtask/src/adapters.rs). Confrontare l'inventario con route ed enum effettivi tramite registri o test esaustivi nel bot, con gli schemi e con `tools/list` per profilo. Verificare che i test nominati esistano e vengano eseguiti. Far fallire la CI se si aggiunge una route senza copertura, un tool privo di policy o un test inesistente. Dimostrare il controllo introducendo in una copia di prova una discrepanza deliberata. Includere il gate in `cargo xtask ci`.

### Comandi ripetibili

Dalla radice del repository. Eseguire questa base prima e dopo la modifica, confrontando i risultati sullo stesso ambiente. Il gate completo include fmt, clippy, test del workspace, roots, layers, corpus, adapters e gap.

```bash
cargo xtask ci
cargo xtask gap --fixture v1
cargo test --locked -p roboperp-bot --test it controller_
cargo test --locked -p roboperp-bot --test it backtest::lab
cargo clippy --locked -p lighter --features testnet-signing --all-targets -- -D warnings
cargo test --locked -p lighter --features testnet-signing
cargo clippy --locked -p roboperp-bot --features lighter-testnet --all-targets -- -D warnings
cargo test --locked -p roboperp-bot --features lighter-testnet --lib --bin roboperp-bot
cargo test --locked -p roboperp-bot --features lighter-testnet --test it lighter_cli
```

Dopo l'introduzione dei rispettivi target e test, aggiungere i comandi seguenti. In CI verificare che i filtri selezionino davvero test e che il pacchetto del gateway non includa dipendenze verso i firmatari. Ripetere con la toolchain minima e quella della CI.

```bash
cargo build --locked -p roboperp-bot -p roboperp-mcp
cargo test --locked -p control-contract -p roboperp-mcp
cargo test --locked -p roboperp-mcp --test it
cargo clippy --locked -p control-contract -p roboperp-mcp --all-targets -- -D warnings
cargo tree --locked -p roboperp-mcp -e normal
cargo xtask mcp
```

Per le prove di persistenza usare esclusivamente un PostgreSQL locale usa e getta con database vuoti. Riprendere i comandi del [README](../README.md#checks). Aggiungere il terzo comando con la suite MCP dedicata, abilitata dalla feature di test `store-integration` e obbligatoria nella corsia CI con PostgreSQL. Il client MCP di prova comunica solo con il servizio. La configurazione del database locale è riservata al processo di test che prepara il worker. Per M12 aggiungere una corsia CI con `cargo test --locked -p roboperp-mcp --features remote` e clippy sulla stessa feature. Se si toccano immagini o Compose, mantenere le prove di replay e ripristino paper del [workflow](../.github/workflows/ci.yml).

```bash
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_test' \
  cargo test --locked -p roboperp-bot --test it -- --ignored --test-threads=1
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_test' \
  cargo test --locked -p telemetry --test it -- --ignored
ROBOPER_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:5432/roboperp_mcp_test' \
  cargo test --locked -p roboperp-mcp --features store-integration --test it store_local -- --test-threads=1
```

### Collaudo indipendente da parte del reviewer

M11 deve consegnare un profilo sintetico, un client di prova, una guida di avvio locale e le trascrizioni attese. Il reviewer deve poter completare i passaggi seguenti senza modificare il sorgente.

1. Avviare il profilo demo in una directory vuota, senza rete esterna. Collegare un client di sola lettura e un operatore paper. Confrontare le liste. Tentare la pausa con il primo client anche conoscendo il nome del tool. Verificare il diniego e lo stato invariato.
2. Con il secondo client aprire la sessione, inviare la sequenza paper fino all'ingresso e verificare esposizione e protezione. Applicare la pausa, perdere la risposta e ripetere la stessa richiesta. Recuperare un solo ID. Inviare l'evento che attiva la protezione e verificare chiusura simulata, journal e blocco di nuove entrate.
3. Preparare una modifica, cambiare l'originale da un altro client e verificare il conflitto. Rileggere, ripreparare e distinguere impostazioni attive da quelle in attesa di riavvio.
4. Avviare un backtest, chiudere il client e recuperare risultato e hash da un nuovo collegamento. Confrontare con CLI. Verificare una disclosure Lab interrotta e un audit incompleto.
5. Con un exchange finto simulare perdita del lease durante una ripresa e ack sconosciuto. Verificare il conteggio degli invii, poi spegnere MCP e osservare un altro ciclo di riconciliazione nel bot. Ripristinare il gateway ed escludere un secondo invio.

## 7. Rilascio, rollback e chiusura

**Ordine di abilitazione** — Sola lettura locale → ricerca e audit isolati → paper deterministico → paper con provider simulato → exchange mock → eventuale testnet con autorizzazione separata. Il remoto ha un gate autonomo. Prima di ogni passaggio registrare versione, profilo, responsabile della decisione e prove superate. Un esito tecnico positivo non dimostra redditività.

**Rollback** — Disabilitare prima le nuove scritture, revocare le proposte pendenti, salvare lo stato dei job e riconciliare gli esiti incerti. Arrestare il gateway lasciando il bot e le protezioni attivi. Disattivare il listener privato alla prima finestra sicura. Conservare journal, checkpoint, spool e registro delle operazioni. Ripristinare una versione compatibile con i dati persistiti o mantenere il servizio in sola lettura. Non riattivare automaticamente gli ingressi. Ripetere T03, T04, T06 e T14 prima della riapertura.

**Checklist da allegare a ogni PR**

- [ ] Commit di base, versione del compilatore, SDK, client, profili e dipendenze delle PR identificati.
- [ ] Righe C e T coperte, nomi completi dei test, prova positiva e negativa per ogni funzione. Ogni esclusione ha una motivazione verificabile.
- [ ] Comandi eseguiti, conteggi, exit code, controlli non eseguiti e relativi motivi. Per i bug, riproduzione prima della correzione e regressione dopo, con input ostile per ogni crash.
- [ ] Pure Rust, nessun `unsafe`, niente panic o indicizzazione non controllata in produzione. Attributi di root completi, test esistenti intatti, dipendenze permesse e gap zero.
- [ ] Schemi e trascrizioni filtrate, hash degli artefatti, prove di isolamento e riconciliazione, limiti residui e procedura di rollback.
- [ ] Il reviewer ha riprodotto i casi applicabili. Nessun effetto reale, segreto, pubblicazione o attivazione implicita. Ogni deroga a uno SHOULD di AGENTS.md è motivata.

**Criterio di chiusura** — M00–M11 accettate, matrice senza operazioni mancanti, T01–T14 verdi per i profili consegnati, documentazione di utilizzo verificata da un secondo esecutore. Riportare separatamente supporto offline, disponibilità testnet autorizzata per provider e accesso remoto. Ogni capacità ancora in attesa di qualificazione resta visibilmente disabilitata.
