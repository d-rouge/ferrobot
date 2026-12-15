# Review dell’adapter Hyperliquid

Review dell’albero di lavoro dell’11 dicembre 2026, comprese le modifiche locali sopra `ffc5d85`. Il perimetro comprende l’adapter, `hypersdk` 0.4.0, il contratto broker e gli esempi testnet. L’[integrazione con il motore e la CI](REVIEW-EXECUTION-PLANE.md) è trattata a parte.

**P0** indica un problema che blocca l’uso live. **P1** indica un difetto da risolvere prima di qualificare la robustezza dell’adapter. **P2** indica un miglioramento di verifica o operatività. I comportamenti qui sotto sono stati individuati nel codice. Ogni criterio descrive il test di regressione da aggiungere.

## Stato di risoluzione (dicembre 2026)

| ID | Stato | Correzione / evidenza |
| --- | --- | --- |
| HL-01 | Risolto | `ExchangeError::Ambiguous` + `ErrorShape::Ambiguous`; `send_action` non rispedisce un’azione dopo una possibile consegna, forza il rebuild del socket e lascia la riconciliazione al `cloid`. Test: `ambiguous_action_timeout_is_not_retried_over_http`. |
| HL-02 | Risolto | Inventario per OID anche senza `cloid`; validazione di cardinalità/stati; verifica degli ordini residui; `Some`/`None` con scope esplicito; `cancel_order` idempotente solo con evidenza della venue. Test: `cancellations_cover_orders_without_cloids_and_verify_residuals`, `cancel_all_without_symbol_covers_every_market`, `cancel_order_is_idempotent_and_verifies_the_venue`. |
| HL-03 | Risolto | Due stati correlati a stop/target; gambe mancanti/rifiutate/già eseguite producono errore o esito ambiguo; verifica che entrambi i `cloid` siano visibili prima di dichiarare la protezione. Test: `partial_protection_responses_are_not_reported_as_success`, `adapter_places_position_tpsl_protection_over_the_websocket`. |
| HL-04 | Risolto (fixture parziali da estendere) | Paginazione con deduplica `(tid, oid)`, lookup per OID oltre che per `cloid`, decisione basata su `orderStatus`/`historicalOrders`, `order_fills` ritentabile finché i fill non sono indicizzati, verifica dei totali rispetto a `origSz`, rifiuto dei token fee inattesi. Test: `adapter_resolves_fills_by_order_id_and_client_order_id`, `fills_without_cloid_are_resolved_by_order_id`. |
| HL-05 | Risolto | `verify_signer` (agente dell’account corretto, oppure chiave dell’account); ogni scrittura passa da `submit`; nessuna azione parte per un agente di un altro account. Test: `agent_for_another_account_is_rejected_before_writing`. |
| HL-06 | Risolto | Validazione del simbolo canonico (`-PERP`, rete, prodotto) prima di ogni I/O; alias supportati. Test: `requests_for_another_market_are_rejected_before_io`. |
| HL-07 | Risolto | Snapshot iniziale, riempimento dei gap e resync al reconnect da `candleSnapshot`; stream contiguo e deduplicato; `MarketDataState` espone readiness/degradazione e chiude il flusso se il gap non è risolvibile. Test: `candle_stream_fills_gaps_and_exposes_readiness`. |
| HL-08 | Risolto | Rifiuto del nuovo lavoro dopo `close`, generazione del socket nelle richieste, scadenza complessiva per operazione, rebuild che scarta i comandi accodati, nessun fallback HTTP dopo la chiusura. Test: `close_refuses_new_work_without_http_fallback`, `disconnect_fails_pending_requests_without_waiting_for_the_timeout`. |
| HL-09 | Risolto | Semafori separati letture/azioni, limiti su pending/route, buffer limitati, deadline complessiva, jitter deterministico e **token bucket pesato** per il budget richieste della venue (`info_weight`: 20 per `webData3`, 2 per le altre info, 1 per azione). Test: `token_bucket_enforces_weight_and_refills`, `info_weights_are_conservative`, `stalled_consumer_is_disconnected_instead_of_growing_memory`, `rate_limit_http_fallback_is_classified`. Restano i carichi concorrenti estremi. |
| HL-10 | Risolto | Routing per utente/DEX, conflitti L2Book respinti, errori generici non più diffusi a tutti, route chiuse su consumer lento, lease rilasciato anche a stream inattivo, subscribe/unsubscribe serializzati. Test: `subscriptions_route_by_account`, `stalled_consumer_is_disconnected_instead_of_growing_memory`, `subscription_errors_do_not_close_unrelated_streams`. |
| HL-11 | Risolto | `userAbstraction` non è più assunto `Standard`; `PortfolioMargin` restituisce un errore esplicito; l’esposizione HIP-3 viene rilevata via `webData3` e rifiutata invece di produrre uno snapshot parziale. Test: `hip3_exposure_is_reported_instead_of_a_partial_snapshot`. |
| HL-12 | Risolto | Validazione coin/timestamp/ordinamento/prezzi/book incrociato, timestamp della quotazione esposto, arrotondamento con il `PriceTick` della venue (Decimal, cifre significative), trigger validati e distinti. Test: `quote_validation_rejects_stale_unordered_and_crossed_books`. |
| HL-13 | Risolto | `szDecimals` validato prima di `Decimal::new`; somme/prodotti/divisioni checked su book, fill, saldi e mark price; test ostili su precisione/book/fill. Test: `precision_and_book_inputs_are_validated_without_panicking`, `fill_aggregation_rejects_unexpected_fee_tokens_and_overflow`. |
| HL-14 | Risolto | Allocatore di nonce condiviso per (rete, firmatario) nel processo. Test: `nonces_are_shared_per_network_and_signer`. L’esclusività tra processi resta un requisito operativo documentato. |
| HL-15 | Risolto | `Protocol` distinto da `MalformedInput`; body limitati e normalizzati; fallback azione via HTTP con timeout configurato; causa WS+HTTP preservata; contatori aggiornati su entrambi i trasporti. Test: `long_diagnostics_are_truncated_and_single_line`. |
| HL-16 | Risolto | `Fill.fee` è `Option<Decimal>`; l’ack IOC usa `None`; i totali indicizzati verificano token, quantità e `origSz`. Test: aggregazione fill e lookup. |
| HL-17 | Risolto | Il roundtrip esegue sempre il cleanup e fallisce se resta esposizione/ordini; il test live verifica lo stato finale; `testnet_cleanup` rilegge ordini e posizione. |
| HL-18 | In parte | Aggiunti 27 unit test e 28 test d’integrazione (più il live testnet), inclusi consumer fermo, 429, reconnect durante una scrittura, routing a due account e pagina di fill duplicata. Restano fixture per un picco di richieste concorrenti con misurazione del parallelismo, un fill parziale seguito da cancellazione e un cancel parzialmente rifiutato in ambiente live. |

**Limiti residui noti.** Il token bucket usa pesi conservativi (non la tabella esatta dei pesi Hyperliquid) e manca ancora una fixture che misuri il parallelismo massimo sotto picco; `PortfolioMargin` e HIP-3 sono rifiutati esplicitamente, non aggregati. Questi punti sono tracciati in `ARCHITECTURE.md` §11.1.2.

## P0 · Esito degli ordini e integrità del conto

### HL-01 · Esito sconosciuto dopo l’invio di un ordine

**Evidenza.** Dopo timeout, disconnessione o risposta WS inattesa, `send_action` può inviare la stessa azione firmata via HTTP. Il nonce identico limita il replay della stessa firma, ma una risposta «nonce già usato» può seguire un ordine WS già eseguito. Il fallback sostituisce l’errore originario e la classificazione può restituire un rifiuto definitivo o un errore marcato come ritentabile. Una nuova chiamata a `execute_ioc` firma con un nonce nuovo. Questo percorso contraddice S2, che richiede di passare a `SUBMISSION_UNKNOWN` e bloccare le nuove entry. [Invio WS/HTTP](crates/adapters/hyperliquid/src/transport.rs#L516), [firma](crates/adapters/hyperliquid/src/adapter.rs#L251), [classificazione](crates/exchange-port/src/error.rs#L74), [S2](ARCHITECTURE.md#4-execution-safety-cratessafety), [nonce Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets).

**Correzione e verifica.** Distinguere azione certamente non inviata, rifiuto definitivo ed esito sconosciuto dopo consegna possibile. Usare il fallback per una scrittura solo a fronte di mancato invio certo, applicare una scadenza firmata dove supportata e riconciliare gli esiti incerti sullo stesso intento. Nel test locale il broker registra un fill, perde la risposta e al successivo lookup ritarda l’indicizzazione. L’intento resta bloccato fino a riconciliazione e il mock riceve una sola azione di apertura.

### HL-02 · Cancellazione di emergenza con falsi successi

**Evidenza.** Le tre cancellazioni scartano `OkResponse::Cancel.statuses`. Hyperliquid può restituire `status: ok` con errori nei singoli elementi. Inoltre, `open_orders` esclude gli ordini senza `cloid`. Di conseguenza `cancel_order` può trovare assente un OID ancora aperto e `cancel_all_orders` lo omette. Il parametro `None` si risolve nel solo mercato configurato, mentre il contratto descrive la cancellazione di tutti gli ordini aperti. [Filtro ordini](crates/adapters/hyperliquid/src/adapter.rs#L631), [cancellazioni](crates/adapters/hyperliquid/src/adapter.rs#L817), [contratto](crates/exchange-port/src/traits.rs#L109), [risposte Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/error-responses).

**Correzione e verifica.** Conservare l’inventario completo per OID, definire esplicitamente lo scope di `Some(symbol)` e `None`, validare esito e cardinalità del batch e verificare gli ordini residui. Coprire un ordine senza `cloid`, una cancellazione parzialmente riuscita, un ordine riempito tra lettura e cancellazione e un account con due asset. Una cancellazione idempotente deve distinguere un ordine già assente da un ordine ancora aperto.

### HL-03 · Protezione TP/SL accettata con una gamba mancante

**Evidenza.** `place_protection` cicla sugli stati ricevuti senza confrontarne il numero con i due ordini richiesti. Un batch con zero o un solo stato positivo restituisce entrambi i `cloid` come protezione. Se una gamba riesce e l’altra fallisce, l’errore perde il dettaglio della gamba già accettata. Anche uno stato `Filled` confluisce nella stessa risposta di una protezione in attesa. [Batch e risposta](crates/adapters/hyperliquid/src/adapter.rs#L702), [risposte Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/error-responses).

**Correzione e verifica.** Correlare gli stati a stop e target, trattare risposte senza copertura completa come esiti parziali o incerti e verificare ordini ed esposizione prima di dichiarare la posizione protetta. Testare risposta vuota, un solo stato, stop rifiutato, target rifiutato e gamba eseguita prima della conferma. La riconciliazione conserva gli ID noti e identifica la gamba ancora aperta.

### HL-04 · La ricerca dei fill può concludere troppo presto che non c’è stata esecuzione

**Evidenza.** `find_order_fills` restituisce `None` per `unknownOid` e per ogni stato diverso da `Filled` quando la ricerca per `cloid` è vuota. Un ordine aperto o cancellato dopo un fill parziale può avere esecuzioni. Le righe di fill possono avere il solo OID, mentre la ricerca per `cloid` e quella delle protezioni non lo usano come secondo criterio. `order_fills` ignora il `cloid` ricevuto e segnala con `InvalidOrder` un fill ancora in indicizzazione. Una finestra a 2.000 righe viene correttamente rifiutata, ma l’adapter non la suddivide e una finestra fuori dallo storico conservato può apparire vuota. [Lookup e storico](crates/adapters/hyperliquid/src/adapter.rs#L330), [lookup per OID e cloid](crates/adapters/hyperliquid/src/adapter.rs#L556), [fill protettivi](crates/adapters/hyperliquid/src/adapter.rs#L760), [contratto](crates/exchange-port/src/traits.rs#L67), [storico e stati Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint).

**Correzione e verifica.** Correlare stato, OID, mercato e fill, tenere un cursore con deduplicazione per trade ID e preservare lo stato incerto finché il periodo e l’esito non sono verificati. Coprire fill parziale seguito da cancellazione, lookup inizialmente sconosciuto, fill senza `cloid`, righe duplicate al limite temporale e storico incompleto. Riservare `None` a una conclusione supportata da evidenza della venue.

### HL-05 · Account letto e account che riceve gli ordini possono divergere

**Evidenza.** L’indirizzo configurato viene validato sintatticamente e usato per le letture. Le azioni usano il firmatario, con `vaultAddress` sempre assente. La costruzione non verifica che il firmatario operi per l’account letto. Un agente valido associato a un account diverso può quindi produrre letture da A e scritture su B. La configurazione accetta inoltre chain ed endpoint custom indipendenti. [Costruzione](crates/adapters/hyperliquid/src/adapter.rs#L79), [account e firmatario](crates/adapters/hyperliquid/src/transport.rs#L309), [firma](crates/adapters/hyperliquid/src/transport.rs#L506), [account e API wallet](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets), [routing degli ordini](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint).

**Correzione e verifica.** Verificare l’identità effettiva associata al firmatario prima di abilitare le scritture, vincolare rete e destinazione e rifiutare i tipi di account non supportati. Coprire con fixture agente di un altro account, agente revocato, subaccount o vault e mismatch tra endpoint e rete. In ognuno di questi casi il mock deve osservare zero azioni di trading.

### HL-06 · Il simbolo richiesto può operare sul mercato sbagliato

**Evidenza.** `prepare_market`, `execute_ioc`, `place_protection`, `position_size` e altre operazioni ignorano il parametro `symbol` e usano `self.market`. `subscribe_candles` sottoscrive `self.market` e inserisce nella candela il simbolo richiesto dal chiamante. Un adapter BTC può quindi modificare BTC a fronte di una richiesta ETH o consegnare candele BTC etichettate ETH. [Preparazione e letture](crates/adapters/hyperliquid/src/adapter.rs#L408), [IOC](crates/adapters/hyperliquid/src/adapter.rs#L476), [stream](crates/adapters/hyperliquid/src/adapter.rs#L969).

**Correzione e verifica.** Validare il simbolo canonico a ogni ingresso prima dell’I/O. Un test con adapter BTC e chiamante ETH deve ottenere un errore per preparazione, ordine, cancellazione e sottoscrizione. Verificare a parte gli alias supportati.

## P1 · Trasporto, dati e precisione

### HL-07 · Reconnect del socket senza ripristino dello stato

**Evidenza.** `Connected` viene pubblicato prima di ripristinare le route e senza attendere conferme delle sottoscrizioni. I consumer di candele non ricevono un evento di disconnessione. `candle_snapshot` esiste ma non viene chiamato nel flusso di sottoscrizione. Il filtro di chiusura confronta la barra con l’ora locale alla ricezione e scarta gli aggiornamenti precedenti al confine, senza mantenere una barra candidata o recuperarla via snapshot. Una barra mancante può passare inosservata anche dopo il ritorno del socket. [Stato e replay](crates/adapters/hyperliquid/src/transport.rs#L985), [snapshot](crates/adapters/hyperliquid/src/transport.rs#L730), [stream](crates/adapters/hyperliquid/src/adapter.rs#L980), [recupero dopo disconnessione](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket).

**Correzione e verifica.** Esporre la prontezza per stream, riprendere dall’ultima candela chiusa verificata, recuperare il gap e unire snapshot e stream in ordine senza duplicati. Testare assenza di aggiornamenti al confine, disconnessione al cambio di barra, ack mancante, duplicati e orologio locale sfasato. Un gap irrisolto deve bloccare il consumo strategico del flusso.

### HL-08 · Timeout e chiusura non fermano il lavoro già accodato

**Evidenza.** `post_ws` considera inviata una richiesta quando `ConnectionHandle::post` la accoda. Il metodo di `hypersdk` 0.4.0 non conferma l’invio. Il worker SDK mantiene la coda dei comandi durante la riconnessione interna. Alla scadenza, `PendingSlot` rimuove solo il waiter, mentre un comando non ancora consumato può partire più tardi. `close` segnala il supervisore ma `info` e `send_action` possono ancora usare HTTP e `subscribe` continua ad accettare route. [Invio e slot](crates/adapters/hyperliquid/src/transport.rs#L760), [chiusura e fallback](crates/adapters/hyperliquid/src/transport.rs#L439), [sorgente SDK, coda e riconnessione](https://docs.rs/crate/hypersdk/0.4.0/source/src/hypercore/ws.rs).

**Correzione e verifica.** Vincolare richieste e accodamento alla generazione del socket e a una scadenza. Rifiutare nuovo lavoro a chiusura iniziata e chiudere i flussi pendenti. Nel mock una richiesta scaduta mentre è ancora in coda non deve partire alla riconnessione. Dopo `close` non devono partire fallback HTTP. Un’azione già trasmessa resta soggetta alla riconciliazione di HL-01.

### HL-09 · Backpressure, rate limit e deadline complessiva assenti

**Evidenza.** Sottoscrizioni, richieste pendenti e code SDK non hanno un limite applicativo. Il canale candele da 64 elementi agisce dopo una coda illimitata. Il retry usa un backoff deterministico e ogni tentativo dispone di un nuovo timeout. Gli errori delle risposte WS interrompono subito le letture, mentre l’HTTP ha percorsi di classificazione distinti. Un picco di richieste o un consumer lento può amplificare il carico durante il degrado. [Configurazione e code](crates/adapters/hyperliquid/src/transport.rs#L157), [retry e fallback](crates/adapters/hyperliquid/src/transport.rs#L445), [consumer candele](crates/adapters/hyperliquid/src/adapter.rs#L989), [limiti REST e WS](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits).

**Correzione e verifica.** Limitare concorrenza e memoria, assegnare un budget complessivo per operazione e dare priorità a riconciliazione e riduzione dell’esposizione. Usare jitter e applicare i budget specifici del trasporto. Testare un consumer fermo, un picco di richieste, 429 e fallback degradato, verificando memoria limitata, scadenze e avanzamento delle operazioni prioritarie.

### HL-10 · Routing e lifecycle delle sottoscrizioni incompleti

**Evidenza.** `subscription_matches` consegna tutti i `UserFills` a tutte le route omonime, anche quando il payload contiene un account diverso. Lo stesso schema ignora il DEX per `AllMids` e i parametri del canale per `L2Book` sullo stesso asset. Un errore generico WS viene diffuso a tutti e chiude anche consumer candele estranei. Se il consumer candele chiude il proprio receiver mentre il mercato è inattivo, il forwarding può restare sospeso su `incoming.recv()` mantenendo il lease. La rimozione dell’ultimo lease e una nuova iscrizione sono inoltre serializzate con lock distinti. [Routing](crates/adapters/hyperliquid/src/transport.rs#L1220), [distribuzione errori](crates/adapters/hyperliquid/src/transport.rs#L1019), [rimozione lease](crates/adapters/hyperliquid/src/transport.rs#L825), [forwarding](crates/adapters/hyperliquid/src/adapter.rs#L989), [formati delle sottoscrizioni](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions).

**Correzione e verifica.** Instradare per identità verificabile del canale e limitare i canali senza identità sufficiente a sessioni dedicate. Gestire il rilascio del lease anche a stream inattivo e coordinare subscribe, unsubscribe e replay. Coprire due account, un errore su una sola sottoscrizione, drop a mercato fermo e subscribe concorrente all’ultimo unsubscribe.

### HL-11 · Saldi e limiti usano uno stato parziale o con modalità presunta

**Evidenza.** Ogni errore di `userAbstraction` viene convertito in `Standard`. `PortfolioMargin` segue lo stesso ramo dei saldi standard. Lo snapshot definito account-wide legge il clearinghouse predefinito e per Unified usa solo USDC e P&L di quella lettura. Una posizione su un altro DEX può restare fuori da notional, margine e conteggio. Le letture sono sequenziali e lo snapshot conserva un unico timestamp anche se parte del saldo arriva dopo. [Saldi](crates/adapters/hyperliquid/src/adapter.rs#L281), [snapshot](crates/adapters/hyperliquid/src/adapter.rs#L885), [clearinghouse](crates/adapters/hyperliquid/src/transport.rs#L626), [modalità conto Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/account-abstraction-modes).

**Correzione e verifica.** Esporre solo snapshot con modalità, perimetro e freschezza verificati. Implementare le modalità dichiarate o restituire un errore esplicito, vincolando il supporto ai tipi di conto e mercati realmente coperti. Testare timeout della modalità, conto portfolio margin, margine su più DEX e snapshot con componenti di età diversa.

### HL-12 · Quotazione e protezione senza vincoli di freschezza e precisione

**Evidenza.** `top_of_book` verifica che entrambi i lati esistano, ma ignora coin e timestamp della risposta e non verifica ordinamento, prezzi positivi o book incrociato. La quotazione normalizzata perde il timestamp. `execute_ioc` usa una banda indipendente da quella passata a `top_of_book` e passa il limite da `Decimal` a `f64` prima dell’arrotondamento direzionale. Il tick esposto è il solo limite ai decimali, mentre il prezzo Hyperliquid è soggetto anche alle cifre significative. `place_protection` usa la precisione fornita dal chiamante e arrotonda stop e target con la stessa regola IOC. Le protezioni sono trigger market, con una propria tolleranza di slippage separata da quella IOC. [Book](crates/adapters/hyperliquid/src/adapter.rs#L179), [IOC](crates/adapters/hyperliquid/src/adapter.rs#L476), [protezione](crates/adapters/hyperliquid/src/adapter.rs#L674), [tick e lot](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/tick-and-lot-size), [trigger e slippage TP/SL](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/take-profit-and-stop-loss-orders-tp-sl).

**Correzione e verifica.** Trasportare mercato e timestamp della quotazione, validare book e banda, usare una sola policy e quantizzare in decimale con i metadata del mercato. Definire la regola per i trigger separatamente da quella IOC e conservare i trigger effettivi. Coprire quote stale, livello incrociato, bps non validi, prezzi sul confine di una cifra significativa, precisione discordante, stop e target invertiti o coincidenti dopo arrotondamento.

### HL-13 · Dati numerici esterni possono causare panic

**Evidenza.** `resolve_market` accetta qualsiasi precisione rappresentabile da `u8`, poi `step_size_for` usa `Decimal::new`, che va in panic per scale oltre il massimo della libreria. Le somme di profondità, i prodotti dei fill, le aggregazioni del conto e la divisione nel mark price usano aritmetica decimale non controllata su valori ricevuti. Un valore deserializzabile può generare overflow durante il calcolo. [Precisione dei metadata](crates/adapters/hyperliquid/src/adapter.rs#L142), [costruzione e aggregazione](crates/adapters/hyperliquid/src/adapter.rs#L359), [mark price](crates/adapters/hyperliquid/src/adapter.rs#L938).

**Correzione e verifica.** Validare intervalli e relazioni alla frontiera della venue, usare operazioni checked e propagare errori di dati esterni. Per ogni correzione di crash aggiungere test e caso nel corpus di input ostili previsto da `AGENTS.md`. Il broker simulato deve poter inviare precisioni e numeri fuori range senza terminare il processo.

### HL-14 · Nonce per connessione, mentre Hyperliquid lo condivide per firmatario

**Evidenza.** Ogni costruttore crea un `NonceHandler` indipendente. I cloni della stessa connessione lo condividono, mentre due adapter creati separatamente con lo stesso agente possono generare lo stesso nonce nello stesso millisecondo. La venue mantiene una finestra di nonce per firmatario anche se l’agente firma per ambiti diversi. [Allocazione](crates/adapters/hyperliquid/src/transport.rs#L344), [regole venue](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets).

**Correzione e verifica.** Condividere l’allocazione per rete e firmatario nello stesso processo e definire l’esclusività del firmatario tra processi. Verificare unicità con più adapter concorrenti e comportamento a riavvio e a salto dell’orologio.

### HL-15 · Risposte e diagnostica perdono il contesto dell’errore

**Evidenza.** Risposte venue non decodificabili diventano `MalformedInput`, che nel contratto indica un errore del chiamante. Il fallback `/exchange` riclassifica le stringhe del SDK e usa il timeout di cinque secondi fissato dal SDK, anche con una configurazione differente. Altri percorsi mantengono il body completo, che può finire in un errore riportato al chiamante. Le risposte HTTP fallite non aggiornano gli stessi contatori degli errori WS. [Conversione](crates/adapters/hyperliquid/src/transport.rs#L114), [fallback HTTP](crates/adapters/hyperliquid/src/transport.rs#L552), [body e diagnostica](crates/adapters/hyperliquid/src/transport.rs#L797), [client HTTP del SDK](https://docs.rs/crate/hypersdk/0.4.0/source/src/hypercore/http.rs).

**Correzione e verifica.** Usare tipi distinti per input, protocollo, rate limit, rifiuto e azione incerta. Registrare codici e operazioni con diagnostica limitata e normalizzata su WS e HTTP, preservando la causa originaria. Verificare parità di classificazione tra trasporti, applicazione del timeout configurato e assenza di body integrali nei normali messaggi operativi.

### HL-16 · Fee e totali fill possono essere contabilizzati prima della verifica

**Evidenza.** L’ack IOC restituisce `fee: 0` come normale campo `Decimal`, anche quando la fee reale deve ancora arrivare. Le somme dei fill non distinguono il token della commissione fornito nei dati SDK e non verificano che i totali indicizzati coprano la quantità eseguita. La stessa assenza di una fee è quindi indistinguibile da una fee realmente zero. [Ack IOC](crates/adapters/hyperliquid/src/adapter.rs#L529), [aggregazione](crates/adapters/hyperliquid/src/adapter.rs#L387), [schema Fill nel SDK](https://docs.rs/hypersdk/0.4.0/hypersdk/hypercore/types/struct.Fill.html).

**Correzione e verifica.** Separare ack di esecuzione e consuntivo contabile. Conservare stato della contabilizzazione, valuta, fee e quantità riconciliata. Coprire aggiornamenti ritardati, più fill per ordine, fee zero, rebate e fee in valuta inattesa.

## P2 · Qualifica operativa

### HL-17 · Gli strumenti testnet possono lasciare esposizione residua

**Evidenza.** Il roundtrip CLI può uscire tramite `?` dopo l’entry, prima della chiusura. Il test ignorato tenta il cleanup ma scarta i relativi errori e non effettua una verifica finale nel percorso di cleanup. Lo script separato interviene solo su BTC e verifica la posizione, senza rileggere gli ordini residui. Il README promette che gli esempi lasciano il conto flat. [Roundtrip CLI](crates/adapters/hyperliquid/examples/testnet_roundtrip.rs#L68), [cleanup nel test](crates/adapters/hyperliquid/tests/it/main.rs#L714), [script](crates/adapters/hyperliquid/examples/testnet_cleanup.rs#L24), [quick start](README.md#hyperliquid-adapter-quick-start).

**Correzione e verifica.** Rendere esplicito lo scope del conto di prova e controllare esposizione e ordini residui anche in errore. Simulare un fill parziale sulla chiusura e un cancel rifiutato. L’esito deve riportare lo stato residuo e fallire esplicitamente se non verificabile.

### HL-18 · Suite locale concentrata sui percorsi regolari

**Evidenza.** I test locali esistenti verificano, tra l’altro, reconnect, fallback di lettura, correlazione post, firme, IOC e protezioni su fixture regolari. La suite condivisa richiede ipotesi specifiche del mock e il roundtrip testnet è opt-in. La copertura attuale lascia scoperti gli esiti parziali e i guasti successivi all’invio elencati sopra. [Suite locale](crates/adapters/hyperliquid/tests/it/main.rs#L528), [suite condivisa](crates/exchange-port/src/contract_tests.rs#L67), [limiti già dichiarati](ARCHITECTURE.md#1112-hyperliquid-status-and-known-limitations).

**Correzione e verifica.** Estendere il broker simulato con risposte parziali, dati in ritardo, rate limit e riconnessioni durante le scritture. Parametrizzare i test condivisi per le semantiche di ciascuna venue. Tenere i casi di regressione riproducibili in CI con fixture sintetiche.
