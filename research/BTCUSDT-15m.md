# Registro dei confronti · BTCUSDT a 15 minuti

## Fase 11 · Scenario Lighter Standard senza commissioni · 26 dicembre 2026

**Confronto buy and hold a costo zero.** Dal 01/02/2024 al 21/12/2026 UTC, il long passivo 1× sullo stesso perpetual Binance BTCUSDT passa da 42.560,50 a 45.026,70 USDT per BTC. Rendimento cumulato +5,79%, CAGR +1,97%, drawdown massimo −67,21% alle chiusure di 15 minuti. Capitale finale simulato 10.579,46 USDT su 10.000. Funding escluso. Il prezzo del perpetual può differire dallo spot.

**EMA 12/48 long e short è prima per rendimento cumulato recente tra le configurazioni con almeno due ingressi al giorno in media.** Se la frequenza desiderata è compresa fra uno e due ingressi, prevale EMA 24/96. Con il punteggio storico 30/70 e una soglia di almeno un ingresso al giorno prevale invece la rottura del canale a 96 barre.

[Classifica delle 489 configurazioni con almeno un ingresso al giorno in media](BTCUSDT-15m-F11.csv). Ricalcolate le 216 configurazioni della fase 8 e le 900 della matrice di fase 9 con segnali a 15m. Tra le 489 ammesse, 155 sono in utile a costo zero. Il bot NestJS su 5m è escluso. Il test usa i prezzi Binance BTCUSDT dal 01/02/2024 al 21/12/2026. Non sono esecuzioni su Lighter.

| Regola long/short | Trade | Media/giorno | Netto a costo zero | DD | 1 pb per lato | 2 pb per lato | Punteggio 30/70 |
|---|---:|---:|---:|---:|---:|---:|---:|
| EMA 12/48 | 2.697 | 2,56 | +200,27% | −23,91% | +73,96% | +2,90% | +30,68% |
| EMA 24/96 | 1.746 | 1,65 | +182,51% | −34,07% | +97,09% | +39,39% | +28,90% |
| Rottura 96 | 1.094 | 1,04 | +86,73% | −30,59% | +50,11% | +20,67% | +37,45% |

- **Regole.** Long se la candela apre sotto o sulla EMA veloce e chiude sopra, con EMA veloce sopra la lenta. Short speculare. Esecuzione all’apertura successiva, stop all’1%, obiettivo al 2% oppure uscita quando le medie cambiano ordine. Dopo stop o target si richiede la disattivazione del segnale prima del rientro. Rottura 96 entra oltre il massimo o minimo delle precedenti 96 barre ed esce alla rottura opposta su 48 barre, stop 0,5%, nessun TP fisso.
- **Rischio.** Come nelle fasi 8 e 9, overnight, massimo 10 ingressi UTC, 1× di esposizione massima iniziale, rischio massimo previsto 1% e chiusura alla soglia giornaliera del 5%. Gli stress addebitano un costo proporzionale su entrambi i lati, anche sui limiti, ricalcolando le quantità. Un punto base equivale a 0,01%. La [tabella ufficiale Lighter Core](https://docs.lighter.xyz/trading/trading-fees) indica zero commissioni su ordini ordinari Standard, latenza taker 300 ms e costo di 1 pb per TWAP, ordini avanzati e RFQ. Non è stata verificata la classificazione effettiva delle singole protezioni. Funding, latenza, spread e coda reali non osservati. Gli stress sono ipotesi.
- **Copertura e trasferimenti.** EMA 12/48 ha registrato 1.321 long e 1.376 short, massimo 8 ingressi, 867 giorni con almeno due ingressi, 19 senza ingressi e 527 giorni positivi su 1.055. Profit factor 1,10. Su 10.000 USDT, applicando la regola di prelievo della fase 8, il test a costo zero trasferisce 11.198,88 USDT in 51 giornate e conserva 10.000 USDT. A 1 pb per lato trasferisce 5.749,13 in 26 giornate, con residuo 9.899,91. I rendimenti della tabella sono senza prelievi.
- **Verifiche.** La EMA 12/48 bidirezionale sarebbe risultata prima anche selezionando per rendimento a costo zero fino al 31/12/2025 con almeno due ingressi medi nel periodo (+114,68%). Ripartendo da liquidità nel 2026 rende +40,21%. Dal 29/10/2022 al 31/01/2024 perde il 7,28%. Il punteggio pesa i CAGR di questo periodo e del successivo al 30% e 70%. Le finestre si riavviano separatamente. Un secondo calcolo ha verificato ingressi, quantità, saldi per trade e saldi giornalieri del candidato 12/48. Storico già esplorato. Nessuna qualifica per il trading reale.

## Fase 10 · EMA ATR Pullback con leva massima 3×

[24 simulazioni](BTCUSDT-EMA-ATR.csv) · [270 operazioni simulate nei 30 giorni con limite 10](BTCUSDT-EMA-ATR-30g.csv). Le date del registro indicano aperture delle barre UTC. Fee, slippage, netto e DD nel CSV sono frazioni. Non sono dati esportati dal bot.

Parametri desiderati dello screenshot e dell’operatore. EMA20/50 su 15m, EMA20 e ATR14 su 5m, stop 1,2 ATR, TP 1,5R, rischio 1%, perdita giornaliera 5%, leva massima 3×. Si usano le condizioni di ingresso descritte sotto. Il codice NestJS locale in `sampleBot/src/risk/risk.service.ts` limita la quantità per budget allo stop inclusi costi e per margine disponibile. Il limite giornaliero blocca ingressi sulla perdita realizzata UTC rapportata al capitale iniziale. Non chiude forzatamente. Una posizione alla volta. In `src/execution/paper-venue.ts` la priorità è allo stop anche sulla barra d’ingresso e il target paga la stessa fee. Il codice dell’adattatore locale imposta entrambe le protezioni a mercato.

**Ipotesi di replica.** Binance BTCUSDT, 10.000 USDT iniziali, quantità arrotondata per difetto a 5 decimali, minimo 10 USDT, margine utilizzabile 100%, cooldown predefinito di due barre, OHLC 5m, apertura successiva come riferimento senza spread, costi 0,045% e slippage avverso predefinito 0,02% per lato. Gap al prezzo di apertura, chiusura finale forzata. Esclusi profondità, funding e altri filtri. Mancano impostazioni effettive e registro operativo del bot. Test storico indipendente, senza parità verificata.

Sul 22/11–21/12/2026 il limite di 6 dà 178 ingressi e −30,05%. Con 10 si ottengono 270 ingressi e −35,89%. Su questi stessi fill il risultato di prezzo dopo slippage è +774,04 USDT e le commissioni 4.363,26 USDT. Azzerando lo slippage si ottiene −14,90% o −6,73% con TP maker ipotetico. Cambiando costi e slippage si ricalcolano anche prezzi, quantità e segnali ammessi. Dal 29/10/2022 con limite 10 e costi base il saldo si riduce a 3,33 USDT dopo 2.181 trade e non consente più ordini minimi. La frequenza pluriennale è quindi condizionata dall’esaurimento del capitale.

### Precisazione sul paper Hyperliquid

Il bot osservato gira in paper su Hyperliquid. Il modello precedente applicava l’intera banda di slippage all’ingresso. In `sampleBot/src/execution/paper-venue.ts`, `executeIoc` calcola invece il prezzo medio sui livelli del book disponibili entro la banda, con possibile riempimento parziale. Solo in assenza dei livelli usa il limite. Stop e target vengono ricalcolati sul prezzo eseguito. Il tasso taker può essere aggiornato dal profilo dell’account.

Sensibilità su Binance dal 22/11 al 21/12/2026, mantenendo dimensionamento con banda di 2 pb, costi di 4,5 pb e slippage in uscita di 2 pb. Si varia il prezzo di ingresso rispetto all’apertura. Nessuna osservazione diretta del book Hyperliquid.

| Penalità ingresso | Ingressi con tetto 6 | Netto | Ingressi con tetto 10 | Netto |
|---|---:|---:|---:|---:|
| 0 pb | 178 | −15,50% | 269 | −23,69% |
| 1 pb | 178 | −20,06% | 269 | −29,22% |
| 2 pb | 178 | −30,05% | 270 | −35,89% |

## Verifica della frequenza EMA ATR Pullback · 23 dicembre 2026

Il riferimento EMA + ADX dei confronti precedenti usa ingressi 15m. Il codice NestJS locale in `roboperp/strategies/src/ema-atr-pullback.ts` e `parameters.ts` prevede trend 15m e ingressi 5m. Il bot può sovrascrivere i parametri di avvio con le impostazioni salvate, incluso il limite di aperture per giorno UTC. Il valore predefinito in `sampleBot/src/config.schema.ts` è 4.

Simulazione diagnostica sui 30 giorni completi disponibili dal 22/11/2026 al 21/12/2026 UTC. Binance BTCUSDT, 20 giorni di inizializzazione, trend EMA 20/50 su 15m chiusi. La barra precedente deve toccare la propria EMA20. La nuova chiusura deve superare la sua EMA20 e il massimo precedente per long, oppure scendere sotto la sua EMA20 e il minimo precedente per short, nella direzione del trend. Entrata all’apertura successiva, stop a 1,2 ATR(14), obiettivo 1,5R, controllo al minuto, una posizione e cooldown di due barre 5m. La variante con ingresso 15m mantiene la stessa attesa temporale.

| Ingresso | Segnali lordi | Aperture con limite 4 | Limite 6 | Limite 10 |
|---|---:|---:|---:|---:|
| 5m | 571 | 120 | 178 | 270 |
| 15m | 178 | 97 | 107 | 109 |

Con limite 6 e ingresso 5m, 116 segnali trovano la posizione occupata, 259 il limite raggiunto e 18 il cooldown. Il tetto di 6 è ipotetico. Questa ricostruzione isola la frequenza e omette limiti di perdita, esecuzione reale, costi e altri filtri. Non valuta il P&L né dimostra la parità con il bot in esecuzione. Per verificarla occorrono configurazione effettiva e storico delle decisioni e aperture sul medesimo feed.

## Fase 9 · Regimi, canali e volume per prezzo · 23 dicembre 2026

**Il breakout del canale a 20 giorni è il risultato storico migliore della matrice con stop taker.** In entrambe le direzioni, stop 0,5%, nessun TP fisso e ingresso maker simulato, rende +120,82% con drawdown −25,33%. Con ingresso taker rende +113,53% con drawdown −30,45%. La variante maker ha 167 operazioni su 1.055 giorni, 951 giorni senza ingressi e solo 39 con almeno due. Su 10.000 USDT iniziali e prelievi a fine giornata solo se senza posizione, trasferisce 9.206,12 USDT in appena 6 giornate, lasciando 10.000 USDT. Non offre dunque un flusso quotidiano.

**Per il collaudo**, 61 configurazioni con ingresso maker e 61 con ingresso taker hanno almeno due trade al giorno in media. Nessuna è positiva dopo i costi senza prelievi, anche nello scenario con stop maker. Il POC a 7 giorni con ingresso maker, long/short, stop 1% senza TP, offre 2.150 operazioni, massimo 10 al giorno, ma 548 giorni vuoti e rendimento −43,36%. Solo per replay. Il profilo di volume da solo non ha prodotto un vantaggio stabile.

[CSV con 2.700 simulazioni, inclusi i sottoperiodi per lo scenario SL taker](BTCUSDT-15m-F9.csv). Il router originale è confrontato separatamente qui sotto. Tutte le prove coprono il 01/02/2024 – 21/12/2026. Si usano gli stessi 71 ZIP con checksum verificati. Le simulazioni non inviano ordini.

### Regime superiore con i moduli della fase 5

Si mantengono le uscite originali e i moduli bull pullback, bear flag e Bollinger/RSI della fase 5. Si sostituisce solo il classificatore fra queste quattro prove. Entrate e stop taker, obiettivi maker. Rispetto alla fase 5 si applicano i limiti e i costi della fase 8. I contributi sono punti percentuali sul capitale iniziale, attribuiti al regime di ingresso.

| Classificatore | Trade | Netto | DD | Bull | Bear | Laterale |
|---|---:|---:|---:|---:|---:|---:|
| 15m originale | 1056 | −23,23% | −44,33% | +3,28% | −24,97% | −1,55% |
| 1H | 1158 | −49,44% | −57,70% | −4,52% | −21,06% | −23,85% |
| 4H | 956 | −51,07% | −60,39% | +2,59% | −22,50% | −31,16% |
| 1H + 4H | 411 | −2,04% | −21,77% | +11,43% | −5,95% | −7,52% |

Il classificatore originale a 15m usa EMA 21/55. Per i timeframe superiori e i nuovi router della matrice si usano EMA 20/50. Priorità al laterale con CHOP(14) ≥ 61,8, altrimenti trend nella direzione delle EMA se ADX(14) ≥ 25. Negli altri casi si rimane senza nuovi ingressi. La conferma 1H + 4H richiede la stessa classe su entrambi. Ogni posizione conserva le regole del modulo iniziale.

### Confronto a parità di rischio e uscita protettiva

Long/short, ingresso maker simulato, stop taker allo 0,5% di distanza, nessun TP fisso. Netto cumulato e DD sulle chiusure a 15 minuti. Le ultime due colonne sono simulazioni indipendenti fino al 31/12/2025 e dal 01/01/2026. Ciascuna riparte senza posizione. Il confronto continuo può differire dalla concatenazione.

| Regola | Trade | Netto | DD | Fino al 2025 | 2026 |
|---|---:|---:|---:|---:|---:|
| Canale 1H | 1383 | −56,92% | −71,14% | −53,61% | −7,13% |
| Canale 4H | 543 | +8,93% | −38,18% | +16,27% | −6,31% |
| Canale 1D | 167 | +120,82% | −25,33% | +43,97% | +53,38% |
| Sweep 1H | 1640 | −67,83% | −70,68% | −42,73% | −43,82% |
| Sweep 4H | 780 | −56,39% | −64,22% | −40,74% | −26,41% |
| Sweep 1D | 285 | −28,44% | −45,40% | +1,16% | −29,26% |
| VWAP UTC | 3274 | −95,36% | −95,48% | −88,35% | −60,12% |
| Londra | 1345 | −62,24% | −69,28% | −58,59% | −8,83% |
| New York | 1090 | −60,38% | −62,49% | −40,67% | −33,23% |
| Area 24h | 2915 | −82,90% | −83,58% | −69,84% | −43,53% |
| Area 7g | 913 | −34,73% | −49,32% | +0,32% | −34,94% |
| POC 24h | 5097 | −97,94% | −98,22% | −93,21% | −69,65% |
| POC 7g | 2155 | −45,57% | −73,53% | −48,33% | +5,35% |
| Flusso | 6996 | −98,74% | −98,93% | −93,66% | −80,16% |
| Break volume | 2990 | −82,21% | −86,35% | −61,27% | −54,07% |
| Router 15m | 1501 | −72,40% | −76,00% | −57,78% | −34,61% |
| Router 1H | 1216 | −60,30% | −64,78% | −35,87% | −38,11% |
| Router 4H | 1088 | −46,15% | −60,66% | −18,06% | −34,28% |
| Router 1H+4H | 458 | −7,80% | −31,65% | +5,28% | −12,42% |
| Router 4H senza volumi | 1086 | −51,44% | −60,17% | −16,43% | −41,89% |
| Router 4H lento | 410 | −21,73% | −38,29% | −17,32% | −5,33% |
| Canale 4H + flusso | 478 | +19,50% | −38,85% | +16,90% | +2,22% |
| Area 24h + flusso | 954 | −31,12% | −33,63% | −9,86% | −23,59% |
| VWAP + flusso | 1144 | −60,78% | −61,46% | −50,78% | −20,31% |
| Router 4H no filtro POC | 1179 | −50,84% | −61,68% | −18,08% | −39,98% |

Il filtro di flusso sul canale 4H ha migliorato il rendimento da +8,93% a +19,50%, ma con drawdown vicino al 39%. Il router 4H con filtro POC perde il 46,15% contro il 50,84% senza quel filtro. I profili di volume stimati non garantiscono esecuzioni sui livelli identificati.

### Verifica della selezione

Fra le varianti con almeno 50 operazioni fino al 2025, massimizzando rendimento meno drawdown assoluto, la scelta con ingresso maker sarebbe stata il canale giornaliero solo long, stop 0,5%, senza TP. Ha reso +58,43% fino al 2025 e −1,35% nel 2026. Il router maker selezionato con lo stesso criterio (1H + 4H solo long, stop 1%, TP 2R) passa da +16,18% a −6,33%. Il +120,82% della variante bidirezionale emerge dal confronto a posteriori. Nessun periodo è indipendente dalle esplorazioni precedenti.

### Regole della matrice

- **Campione.** 25 logiche × 3 direzioni × 2 stop (0,5% e 1%) × 3 obiettivi (nessuno, 1R o 2R) × 2 ingressi × 3 scenari di costo. R è la distanza iniziale dallo stop. Segnali alla chiusura 15m, canali sulle 20 barre superiori complete precedenti l’inizio della barra di segnale. Regime sull’ultima barra completa disponibile alla sua chiusura. Una sola posizione, overnight ammesso. Si mantengono limite 10 ingressi UTC, rischio massimo stimato 1%, chiusura e pausa al 5%, dimensionamento massimo 1× e prelievi simulati della fase 8. Nel CSV i rendimenti e i drawdown sono senza prelievi. Le ultime sei colonne sono calcolate solo per SL taker.
- **Costi.** 0,045% taker, 0,015% maker. Stop taker nel caso principale, stop maker ipotetico nel secondo, 0,01% aggiuntivo sulle esecuzioni taker nel terzo. TP maker, altre uscite taker. Il limite maker è posto allo 0,05% sotto la chiusura per comprare o sopra per vendere. Non si entra se già eseguibile all’apertura. Serve attraversamento effettivo entro i successivi 15 minuti, altrimenti si annulla. Prezzo al limite, stop prioritario, nessun TP nel minuto di riempimento maker. Gli OHLC a un minuto non provano la priorità in coda, lo spread o la liquidità disponibile. Nessun funding reale.
- **Canali e livelli.** Massimo e minimo delle ultime 20 barre 1H, 4H o 1D formano resistenza e supporto. Ingresso alla chiusura oltre il livello, uscita oltre la mediana mobile in senso contrario. Sweep indica una violazione seguita da chiusura rientrata, verde sul supporto o rossa sulla resistenza, con uscita al superamento della mediana verso il centro. VWAP usa lo stesso rientro a ±2 ATR(14) dal VWAP UTC, obiettivo al VWAP. Londra e New York usano la rottura del range della prima ora dalle 08:00 e 09:30 locali nelle tre ore successive, con ora legale e uscita sul centro del canale a 20 barre 15m.
- **Volume per prezzo.** Ogni ora si ricostruiscono profili mobili di 24 ore e 7 giorni. I BTC di ogni minuto sono assegnati alla fascia del prezzo medio di scambio (controvalore / quantità). Fasce geometriche con rapporto 1,002. Il POC è il centro geometrico della fascia più scambiata. L’area di valore si espande dal POC scegliendo il vicino con volume maggiore fino al 70% dei BTC. Le strategie Area comprano o vendono il rientro dagli estremi con uscita al POC. Le strategie POC seguono un attraversamento del centro tra apertura e chiusura, uscendo all’attraversamento opposto. È una stima da candele, non una ricostruzione tick per tick.
- **Flusso.** Volume della barra superiore alla media delle precedenti 20 e quota di BTC acquistata aggressivamente sopra il 55% per long o sotto il 45% per short. Prova autonoma, conferma delle rotture a 15m e filtro di canale 4H, area 24h o VWAP. La prova autonoma e le rotture 15m escono al centro del canale 15m.
- **Router della matrice.** Nei trend si segue la rottura a 20 barre 15m nella direzione del regime solo dal lato coerente del POC settimanale. Nel laterale si usa il rientro nell’area 24h. Variante lenta con rotture su 20 barre 4H. La variante senza filtro POC mantiene il modulo laterale, quella senza volumi lo sostituisce con sweep 1H. Le uscite seguono il modulo di ingresso. Le operazioni restano esposte a gap, ritardi e costi non osservabili negli archivi.

## Fase 8 · Overnight e commissioni per esecuzione · 23 dicembre 2026

**Nessuna delle varianti con almeno due ingressi al giorno in media ha chiuso in utile dopo i costi senza prelievi.** La migliore in questa fascia è EMA 24/96 long/short con stop all’1% e obiettivo a 1R. Dal 01/02/2024 al 21/12/2026 ha generato 2.244 ingressi, 2,13 al giorno, 728 giorni con almeno due ingressi e massimo 7. È un campione per il collaudo paper. Con stop taker si contano 729 stop, 1.037 target e 478 altre uscite. Anche con prelievi simulati, su 10.000 USDT iniziali restano 4.584,51 sul conto e 456,28 trasferiti, per una perdita complessiva di 4.959,21 USDT.

[CSV con 651 simulazioni e prelievi](BTCUSDT-15m-F8.csv). Si confrontano le 72 regole della fase 7 con TP assente, 1R o 2R, più il controllo swing 7/28 senza TP. I tre scenari assegnano al TP lo 0,015% assumendo esecuzione maker. Gli ingressi e le uscite a segnale, giornaliere o di fine storico sono taker allo 0,045%. SL taker usa lo 0,045% allo stop, SL maker lo 0,015% ipotetico. Slippage aggiunge 0,01% a ogni esecuzione taker, inclusi gli stop. Le ultime due colonne indicano il migliore fra i profili frequenti e il suo drawdown a 15 minuti.

| Scenario | Positivi | Positivi con media ≥2 | Netto migliore ≥2 | DD |
|---|---:|---:|---:|---:|
| SL taker | 7/216 | 0/67 | -52,04% | -61,95% |
| SL maker | 9/216 | 0/67 | -41,16% | -55,20% |
| Slippage | 3/216 | 0/67 | -64,36% | -69,58% |

Con stop taker, la migliore delle 216 prove intraday per rendimento cumulato è EMA 48/192 solo long con stop all’1% senza TP. Rende +22,50% con DD −36,64% e appena 0,30 ingressi al giorno. La ricerca è esplorativa, senza campione indipendente. Il confronto non isola l’effetto dell’overnight perché cambiano anche rischio, uscite e costi.

- **Rischio.** Una posizione alla volta, massimo 10 ingressi UTC incluse inversioni, esposizione massima iniziale 1×. Budget massimo per trade dell’1% comprensivo dei costi taker stimati su entrambi i lati, anche quando lo stop beneficia della tariffa maker. Al 5% di perdita giornaliera si simula la chiusura e si sospendono gli ingressi fino al giorno UTC successivo. La soglia usa il minore fra saldo ed equity di apertura e include il P&L aperto. Il budget residuo limita i nuovi ingressi. I salti di prezzo possono superare questi limiti.
- **Esecuzione.** Rimossa la chiusura delle 23:45. Stop e target si controllano al minuto. R è la distanza iniziale dallo stop. Priorità allo stop se la sequenza è incerta. Dopo stop o target si attende che il segnale di ingresso si disattivi. Il tocco del livello simula il riempimento, senza verifica della coda ordini. La [documentazione Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/take-profit-and-stop-loss-orders-tp-sl) distingue TP/SL market e limit. Le barre Binance non riproducono il mark price Hyperliquid. Funding reale escluso, anche sulle posizioni overnight.
- **Trasferimenti simulati.** Come nella fase 7 si preleva l’eccedenza sopra 10.000 USDT dopo recupero delle perdite, solo a fine giornata senza posizione. Sono esclusi eventuali costi di trasferimento. Nessun ordine, trasferimento o cambio di configurazione operativa.

## Fase 7 · Intraday per collaudo e per trasferimento degli utili · 23 dicembre 2026

**Il 7/28 resta il riferimento swing.** Per il collaudo intraday EMA 12/48 genera 2.736 ingressi su 1.055 giorni, almeno due in 884 giorni e almeno uno ogni giorno. Dopo i costi perde il 18,10%. Nessuna delle 72 configurazioni provate ha un rendimento netto positivo. Il confronto con esecuzioni reali resta da svolgere. I risultati qui sotto derivano solo da simulazioni storiche.

[CSV con frequenza, rendimento, drawdown e prelievi simulati per 72 configurazioni](BTCUSDT-15m-F7.csv)

| Profilo long/short, stop 1% | Ingressi/giorno | Giorni con almeno 2 ingressi | Lordo | Netto | DD |
|---|---:|---:|---:|---:|---:|
| Rottura a 12 barre | 4,65 | 1.049 | −9,30% | −45,79% | −45,83% |
| Falso breakout a 24 barre | 2,91 | 928 | −0,66% | −28,44% | −28,56% |
| EMA 12/48 | 2,59 | 884 | +10,95% | −18,10% | −22,12% |
| EMA 24/96 | 1,79 | 590 | +6,18% | −13,83% | −15,80% |

### Protocollo esplorativo

Dal 01/02/2024 al 21/12/2026 inclusi. Massimo sei ingressi al giorno UTC, inversioni incluse. Ipotesi per il collaudo con rischio allo stop dello 0,1%, pausa giornaliera allo 0,5%, massimo 1× e costi di 6 pb per lato inclusi nel dimensionamento. Nessun nuovo ingresso dalle 23:45 UTC e chiusura a quell’apertura per azzerare le posizioni prima del cambio di giorno. Stop a 0,5% o 1% controllato al minuto. Dopo lo stop si attende che il segnale di ingresso si disattivi. Segnali su barra chiusa a 15 minuti, esecuzione all’apertura successiva. N pari a 12, 24, 48 o 96 barre. Long, short e combinata. Finestre del canale escluse le barre di segnale. Funding, latenza e profondità esclusi. La colonna lordo simula costi nulli con quantità ricalcolate.

- **Rottura.** Chiusura fuori dal canale di N barre, uscita alla rottura opposta del canale a N/2.
- **Falso breakout.** Long se il minimo scende sotto il canale e la candela verde richiude nella metà inferiore. Short speculare. Uscita al superamento della linea centrale mobile.
- **EMA.** Long con EMA N sopra EMA 4N e candela che apre sotto o sulla EMA N della barra chiusa e chiude sopra. Short speculare. Uscita al cambio di direzione delle medie. Il profilo 12/48 con stop 1% offre più ingressi giornalieri e include entrambi i lati. Non è stato attivato sul bot.

### Ciclo di verifica proposto

1. Conservare per ogni decisione la versione della strategia e del rischio, l’orario UTC della barra chiusa, il dataset, il lato, il motivo, la quantità richiesta e gli identificativi di correlazione. Confrontare anche segnali ignorati, ordini rifiutati e mancati riempimenti.
2. Confrontare sullo stesso feed e stato iniziale segnale, autorizzazione del rischio, quantità arrotondata e protezioni. Poi distinguere le differenze di esecuzione misurando latenza, prezzo medio, riempimenti parziali, commissioni, funding e saldo riconciliato. Un diverso prezzo eseguito da solo non prova un errore logico.
3. Isolare la prima divergenza, riprodurla in replay, aggiungere una regressione, correggere e ripetere sullo stesso campione prima di verificare la versione successiva. Tenere separati i dati delle diverse versioni. Nessun ordine reale o trasferimento eseguito.

### Capitale trasferibile

Esempio con 10.000 USDT iniziali. A fine giorno, a posizioni chiuse, si simula il prelievo della sola eccedenza sopra 10.000, dopo il recupero delle perdite precedenti. Il giorno seguente si opera con il residuo. Si applicano i fattori giornalieri a capitale ridotto, assumendo quantità frazionabili e costi proporzionali. Nessun reintegro, costo di trasferimento o rendimento sui fondi prelevati. Le colonne netto e DD descrivono invece il percorso senza prelievi.

EMA 12/48 con stop all’1% ha 410 giorni positivi ma solo cinque giornate con eccedenza trasferibile. Il residuo di 8.091,33 USDT più 121,44 USDT prelevati produce una perdita complessiva di 1.787,22 USDT sui valori non arrotondati. Per il secondo obiettivo contano residuo più prelievi meno capitale conferito, stabilità dei trasferimenti e drawdown. L’importo prelevato isolatamente può essere fuorviante.

## Fase 6 · Rottura dei massimi a 7 giorni e dei minimi a 28 giorni · 22 dicembre 2026

**Il canale 7/28 ha reso +73,07% cumulato dal 1° febbraio 2024 al 21 dicembre 2026, con drawdown massimo del 13,10%.** Con lo stesso rischio, il solo long a 7 giorni ha reso +49,02% con drawdown del 9,43%. Il modello 7/28 ha aperto al massimo due posizioni al giorno nel periodo recente e tre sull’intero campione. Il limite configurato è sei.

**Il risultato dipende da pochi trade.** Prima dell’ultimo short il capitale era a +48,13%. La posizione aperta il 12 novembre 2026 non aveva ancora ricevuto un segnale di uscita. Chiuderla per convenzione a fine storico aggiunge 24,93 punti percentuali del capitale iniziale. Il vantaggio finale sul solo long dipende da questa posizione. Nel 2025 il 7/28 ha perso il 2,89%. La versione solo long resta un riferimento più semplice e con drawdown inferiore.

![Equity giornaliera del canale 7/28, del solo long e del riferimento EMA + ADX](BTCUSDT-15m-F6.svg)

[Confronto di 220 simulazioni](BTCUSDT-15m-F6.csv) · [Registro dei 103 trade con 10.000 USDT iniziali simulati](BTCUSDT-15m-F6-trade.csv) · [Grafico](BTCUSDT-15m-F6.svg)

### Regole da replicare

Si prendono le decisioni alla chiusura di ogni candela BTCUSDT perpetual a 15 minuti. Una settimana equivale a 672 barre e quattro settimane a 2.688. I livelli sono mobili, calcolati sui massimi e minimi delle barre precedenti, **escludendo la barra del segnale**. Si usano confronti stretti. L’esecuzione avviene all’apertura successiva.

| Evento | Azione |
|---|---|
| Chiusura sopra il massimo dei 7 giorni precedenti | Chiudere un eventuale short e aprire long se consentito |
| Chiusura sotto il minimo dei 7 giorni precedenti | Chiudere il long |
| Chiusura sotto il minimo dei 28 giorni precedenti | Aprire short se consentito, anche subito dopo la chiusura del long |
| Stop iniziale a distanza dell’1% dal prezzo di ingresso | Chiudere al primo tocco, senza attendere la barra a 15 minuti |
| Altri casi | Mantenere la posizione o restare liquidi |

Nessun take profit, nessun indicatore aggiuntivo. Dopo lo stop si attende almeno una chiusura che non confermi più il segnale di ingresso nella stessa direzione prima di riattivarlo. Le uscite protettive sono verificate sui minuti. Se l’apertura salta lo stop si usa il prezzo di apertura. Una sola posizione, nessun incremento, ogni inversione conta come un nuovo ingresso.

- **Profilo principale.** Rischio massimo previsto allo stop 0,5% del saldo, inclusi costi ipotizzati dello 0,06% per lato. Quantità = minimo tra saldo / [ingresso × (1 + costo)] e budget / [distanza stop + costo × (ingresso + stop)]. Per un long con budget intero corrisponde a circa il 44,7% del capitale in posizione. Esposizione iniziale massima 1×. Reinvestimento dei risultati.
- **Controlli giornalieri.** Massimo 6 ingressi in totale per giorno UTC. Pausa fino alla mezzanotte successiva al raggiungimento dell’1% di perdita, anche non realizzata. Budget residuo come in fase 3B. Le posizioni già aperte restano gestite dal sistema. Il peggior giorno ha perso il 3,71% perché una posizione in guadagno può restituire parte del profitto. La variante con chiusura obbligatoria all’1% ha reso +23,61%, DD −11,60%, con 46 uscite forzate e 160 operazioni. Possibili superamenti per gap.
- **Profilo alternativo.** Rischio 1%, pausa al 2%, medesimo stop e limite di 6 ingressi. Il 7/28 ha reso +171,15%, DD −22,81%, peggior giornata −6,51%. Entrambi i profili escludono funding reale, vincoli di taglia, profondità e latenza effettiva.

### Confronto recente con rischio dello 0,5%

Rendimenti cumulati dopo i costi simulati dal 01/02/2024. Max/g indica ingressi massimi in un giorno. DD è il drawdown sulle chiusure a 15 minuti, PF il rapporto fra somme dei profitti e delle perdite nette assolute. Il 2026 è testato anche separatamente dal 1° gennaio al 21 dicembre partendo senza posizione.

| Strategia | Trade | Max/g | Netto | DD | PF | 2026 |
|---|---:|---:|---:|---:|---:|---:|
| Long/short 7/28 | 103 | 2 | +73,07% | −13,10% | 2,33 | +34,47% |
| Long 7 | 65 | 2 | +49,02% | −9,43% | 2,41 | +4,95% |
| Short 28 | 39 | 2 | +15,37% | −12,38% | 1,93 | +27,48% |
| Long/short 7/7 | 157 | 3 | +43,86% | −18,17% | 1,57 | +27,72% |
| Short 7 | 100 | 3 | −5,04% | −25,13% | 0,87 | +24,13% |
| Long + falso massimo | 77 | 3 | +45,84% | −10,78% | 2,13 | +4,43% |
| Short falso massimo | 60 | 5 | −1,31% | −7,39% | 0,93 | −5,87% |
| 7/7 con filtro EMA short | 125 | 2 | +53,52% | −13,97% | 1,81 | +27,68% |
| EMA + ADX long | 203 | 2 | +6,43% | −5,61% | 1,19 | +2,75% |
| EMA + ADX L/S | 445 | 2 | +2,60% | −14,90% | 1,03 | +12,78% |

Il 7/28 totalizza **64 long, 39 short, 18 operazioni vincenti su 103** e fino a 16 perdite consecutive. È esposto sul 46,3% delle barre e ha un rendimento composto annualizzato del 20,91%. Togliendo a posteriori i tre maggiori guadagni e lasciando invariati gli altri fattori di rendimento rimane +4,87%. Senza i cinque maggiori il risultato scende a −12,21%. È una misura della concentrazione, non una nuova simulazione di esecuzione.

| Periodo nella simulazione continua | 7/28 | Solo long 7 |
|---|---:|---:|
| Feb–dic 2024 | +32,53% | +39,51% |
| 2025 | −2,89% | +1,78% |
| 2026 al 21 dicembre | +34,47% | +4,95% |

### Storico e pesi

Inizio il 29/10/2022 per dare a tutti i canali 28 giorni completi di storico. Prima termina il 31/01/2024. La selezione recente copre il periodo 01/02/2024 – 31/12/2025, incluso nella colonna Dal febbraio 2024. Intero usa tutto lo storico utile fino al 21/12/2026. Ogni colonna riparte da liquidità. Il punteggio storico pesa il CAGR del primo periodo al 30% e il CAGR dal 01/02/2024 al 70%.

| Strategia | Prima | Selezione recente | Dal febbraio 2024 | Intero | Punteggio |
|---|---:|---:|---:|---:|---:|
| Long/short 7/28 | +19,79% | +28,70% | +73,07% | +107,31% | +19,26% |
| Long 7 | +21,92% | +41,99% | +49,02% | +81,69% | +15,48% |
| Short 28 | −2,24% | −9,50% | +15,37% | +12,78% | +3,02% |
| Long/short 7/7 | +17,35% | +12,64% | +43,86% | +68,81% | +13,46% |
| Short 7 | −6,30% | −23,50% | −5,04% | −11,03% | −2,75% |
| Long + falso massimo | +24,84% | +41,32% | +45,84% | +82,06% | +15,55% |
| Short falso massimo | −5,23% | +6,09% | −1,31% | −7,69% | −1,57% |
| 7/7 con filtro EMA short | +16,64% | +20,24% | +53,52% | +79,06% | +15,10% |
| EMA + ADX long | +2,42% | +3,58% | +6,43% | +9,00% | +2,10% |
| EMA + ADX L/S | +2,27% | −9,03% | +2,60% | +4,92% | +1,16% |

### Stabilità del canale 7/28

Variazioni sul periodo recente. Lo scenario centrale usa 6 pb per lato, con un punto base pari allo 0,01%. Si ricalcolano quantità e saldo per ciascuna prova. Gli addebiti sono ipotesi sfavorevoli sul nozionale aperto ogni 8 ore UTC, per entrambi i lati. Non sono tassi di funding osservati. Le soglie giornaliere sono rispettivamente 1% e 2%.

| Prova | Netto rischio 0,5% | DD | Netto rischio 1% | DD |
|---|---:|---:|---:|---:|
| Costi 0 pb | +95,32% | −12,96% | +237,78% | −22,29% |
| Costi 3 pb | +83,26% | −13,04% | +200,94% | −22,57% |
| Costi 6 pb | +73,07% | −13,10% | +171,15% | −22,81% |
| Costi 10 pb | +61,74% | −13,16% | +139,49% | −23,09% |
| Ritardo di 1 minuto in ingresso | +71,40% | −13,20% | +166,09% | −22,99% |
| Addebito di 1 pb ogni 8 ore | +62,26% | −14,10% | +139,85% | −24,57% |
| Addebito di 3 pb ogni 8 ore | +42,55% | −16,06% | +87,34% | −27,98% |
| 10 pb per lato + 1 pb ogni 8 ore + ritardo di 1 minuto | +50,84% | −14,18% | +109,60% | −24,88% |
| Massimo un ingresso al giorno | +74,81% | −12,44% | +176,66% | −22,37% |
| Chiusura alla soglia giornaliera | +23,61% | −11,60% | +47,42% | −21,98% |

Con il profilo principale, modificando le finestre a posteriori si ottengono i rendimenti cumulati seguenti. L’uscita usa la durata del canale long anche per chiudere lo short. Le nove varianti condividono gran parte dei trade e non costituiscono nove conferme indipendenti.

| Giorni long e uscita / giorni short | 21 | 28 | 35 |
|---|---:|---:|---:|
| 5 | +43,37% | +44,52% | +51,19% |
| 7 | +68,78% | +73,07% | +81,05% |
| 10 | +68,68% | +72,10% | +80,04% |

### Come è stata scelta la regola

1. **Ricerca esplorativa.** 1.200 combinazioni fino al 31/12/2025, con rischio 1%, pausa 2% e 6 ingressi massimi. Dieci regole fra rotture di canale, falsi superamenti con e senza filtro di trend, soglie relative alla media e incroci di medie. Dieci finestre da 12 ore a 28 giorni, stop dall’1% al 4% a passi di un punto e tre direzioni. Almeno 30 trade complessivi e 8 per sottoperiodo. Punteggio di selezione sui CAGR 30/70 fino al 2025, meno metà della perdita massima dal picco peggiore fra i due periodi. Ordinamento sulla mediana dei punteggi per finestra e stop vicini, incluso il candidato. Il miglior gruppo era il long a 7 giorni con stop all’1%. Il risultato è rimasto tale riservando 28 giorni interi al riscaldamento invece dei 6 iniziali.
2. **Combinazioni.** Prima di esaminare il 2026 per queste regole, al long a 7 giorni è stato aggiunto lo short sul minimo a 7 giorni, sul minimo a 28 giorni, sul minimo a 7 giorni solo con EMA 672 sotto EMA 2.688 o sul falso massimo. Quest’ultimo richiede lo stesso filtro EMA e una barra rossa con massimo oltre il canale a 7 giorni e chiusura nella sua metà superiore. Lo short da falso massimo si chiude alla prima rottura di uno dei due estremi. I riferimenti EMA + ADX della fase 5 conservano lo stop del 2% e usano i nuovi limiti comuni. Il 7/28 è risultato il migliore **dopo** aver osservato il 2026. Fino a fine 2025 il solo long lo precedeva. Lo storico era già stato esplorato in fasi passate.
3. **Verifica temporale.** Riavviando ogni febbraio e agosto, da febbraio 2024, il 7/28 con rischio 0,5% ha reso +20,47%, +8,02%, +3,59%, −1,61%, +1,40% e +20,87% nelle sei finestre, per +62,57% composto. Nell’ultima la prova termina il 21/12/2026. Una verifica walk-forward aggiuntiva sceglie ogni volta tra long 7, 7/7 e 7/28 sul rendimento meno il drawdown assoluto dei 12 mesi precedenti. Ha scelto solo long nelle prime cinque finestre e 7/28 nell’ultima, con +70,10% composto e DD −9,43%. La rosa delle regole è stata definita retrospettivamente. Manca una prova su dati futuri.
4. **Controlli.** Verificati i 71 SHA-256 locali e i 2.221.920 minuti consecutivi. Un secondo calcolo indipendente dagli ZIP ha riprodotto orari, direzioni, quantità, prezzi, saldi giornalieri e drawdown per il long e il 7/28 a entrambi i rischi sul periodo recente. Verificati il limite giornaliero e la riconciliazione dei risultati. Nessuna modifica al bot.

## Fase 5 · Regime Router 15m · 22 dicembre 2026

**Il router completo R1 ha reso +0,18% contro +6,84% di EMA + ADX long/short, con drawdown rispettivamente −19,35% e −11,82%.** Con 798 operazioni R1 è molto sensibile ai costi. A 3 pb per lato precede il riferimento, a 6 pb il margine è quasi esaurito. Nel portafoglio R1 il contributo bull di +8,67 punti percentuali è quasi annullato dal bear (−8,51 punti). Solo 8 ingressi laterali consentono poche conclusioni.

**R7 ibrido** rende +5,41% con drawdown −7,12%. Riduce il drawdown di 4,70 punti rispetto al riferimento bidirezionale, ma rende 1,43 punti in meno. R7 modifica anche le uscite, quindi questa differenza non si può attribuire interamente al classificatore. Il riferimento solo long ottiene +7,59% e drawdown −5,14%.

**R6 con rischio ricalibrato** perde il 22,47%. La calibrazione ha scelto un budget per trade del 2% fra febbraio e luglio 2025, contro lo 0,25% nelle altre cinque finestre. Quel semestre ha perso il 26,73% contro il 12,80% di R1. Un budget giornaliero del 2% non ha impedito una perdita giornaliera del 3,27%, perché la pausa blocca solo gli ingressi.

[CSV con 96 risultati, parametri, calibrazione e conteggi per regime](BTCUSDT-15m-F5.csv). Studio offline della [proposta v3, §§17 e 17.1](../STRATEGY-PROPOSAL.md#17-acceptance-case-regime-router-15m-v3), con interpretazioni esplicite sotto. Nessuna modifica al bot. La simulazione non certifica la parità con un’implementazione di produzione.

### Confronto a rischio fisso

Sei finestre dal 01/02/2024 al 21/12/2026. Si chiude alla fine di ciascuna e si riparte senza posizione reinvestendo il capitale. Budget massimo dello 0,5% per operazione, un ingresso al giorno UTC e pausa all’1%. Stessa esposizione massima 1×. Rendimento cumulato con costi per lato in punti base. Il caso centrale usa 6 pb, incluso slippage. DD è il drawdown massimo alle chiusure di 15 minuti. PF è il rapporto fra somme dei profitti e delle perdite nette assolute. Il lordo risimula con costi zero e adegua le quantità.

| Variante | Trade | Lordo | 3 pb | 6 pb | 10 pb | DD a 6 pb | PF | Finestre positive su 6 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R1 completo | 798 | +87,97% | +34,77% | +0,18% | −28,80% | −19,35% | 1,00 | 4 |
| R2 bull | 484 | +37,02% | +15,61% | −0,84% | −16,96% | −20,10% | 0,99 | 3 |
| R3 bear | 469 | +21,49% | −1,91% | −19,01% | −35,30% | −25,60% | 0,78 | 1 |
| R4 laterale | 29 | −0,10% | −1,75% | −3,13% | −4,57% | −3,70% | 0,49 | 2 |
| R5 bull + bear | 796 | +83,57% | +31,94% | −1,66% | −29,91% | −19,78% | 0,99 | 3 |
| R7 ibrido | 438 | +20,53% | +12,50% | +5,41% | −2,82% | −7,12% | 1,07 | 3 |
| REF L/S | 434 | +22,11% | +14,00% | +6,84% | −1,47% | −11,82% | 1,09 | 3 |
| REF long | 200 | +14,71% | +10,99% | +7,59% | +3,48% | −5,14% | 1,23 | 4 |

### Rischio ricalibrato con walk-forward

R6 è R1 con ricalibrazione. Per ogni strategia si provano le stesse 80 combinazioni nei 12 mesi precedenti al 1° febbraio e al 1° agosto. Budget per trade 0,25%, 0,5%, 1%, 1,5%, 2%. Limite di 1, 2, 3 o 5 ingressi e pausa all’1%, 2%, 3% o 5%. Vince il maggior rendimento netto a 6 pb meno il valore assoluto del drawdown, a parità si privilegia la prima combinazione in ordine crescente. Non è prevista l’astensione in caso di calibrazioni negative. Si congelano i parametri per i sei mesi seguenti. I moduli conservano i propri stop e le proprie uscite, senza ripetere la ricerca sulle uscite di fase 4.

| Variante | Trade | Lordo | 3 pb | 6 pb | 10 pb | DD a 6 pb | PF | Finestre positive su 6 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R6 completo | 839 | +24,06% | −3,31% | −22,47% | −40,26% | −30,46% | 0,85 | 3 |
| R2 bull | 500 | +19,18% | +1,40% | −12,74% | −27,52% | −27,40% | 0,93 | 2 |
| R3 bear | 469 | +12,96% | −1,13% | −11,03% | −20,24% | −14,38% | 0,77 | 1 |
| R4 laterale | 29 | −0,80% | −1,94% | −2,88% | −3,91% | −3,17% | 0,37 | 2 |
| R5 bull + bear | 807 | +22,79% | −3,72% | −22,40% | −39,86% | −30,00% | 0,85 | 3 |
| R7 ibrido | 446 | +9,22% | +5,47% | +2,04% | −2,08% | −4,29% | 1,05 | 3 |
| REF L/S | 437 | +10,12% | +6,38% | +2,96% | −1,14% | −6,58% | 1,08 | 3 |
| REF long | 201 | +13,34% | +7,75% | +2,71% | −3,26% | −13,42% | 1,05 | 4 |

### Confronto continuo con i pesi iniziali

Rischio fisso, 6 pb per lato. Ogni colonna copre una simulazione senza chiusure semestrali. Prima va dal 07/10/2022 al 31/01/2024, dopo dal 01/02/2024 al 21/12/2026. Il punteggio pesa i CAGR 30% prima e 70% dopo. L’assenza di riavvii spiega le differenze rispetto alle sei finestre. R6 richiede calibrazione e resta nella tabella walk-forward.

| Variante | Prima | Dopo | Intero | Punteggio |
|---|---:|---:|---:|---:|
| R1 completo | −31,42% | +0,50% | −31,07% | −7,34% |
| R2 bull | −8,48% | −0,84% | −9,92% | −2,15% |
| R3 bear | −20,37% | −18,76% | −35,31% | −9,61% |
| R4 laterale | −0,61% | −3,13% | −3,72% | −0,91% |
| R5 bull + bear | −30,97% | −1,35% | −31,91% | −7,68% |
| R7 ibrido | +1,83% | +3,92% | +5,82% | +1,35% |
| REF L/S | +1,70% | +6,28% | +8,09% | +1,88% |
| REF long | +2,07% | +7,59% | +9,82% | +2,27% |

### Risultati per finestra a 6 pb

Ogni colonna parte il primo giorno del mese indicato. WF indica rischio ricalibrato.

| Variante | Rischio | Feb 24 | Ago 24 | Feb 25 | Ago 25 | Feb 26 | Ago 26 |
|---|---|---:|---:|---:|---:|---:|---:|
| R1 completo | Fisso | +4,83% | −1,19% | −12,80% | +0,23% | +5,73% | +4,67% |
| R2 bull | Fisso | +6,96% | +1,19% | −8,37% | −4,21% | −0,67% | +5,10% |
| R3 bear | Fisso | −7,05% | −8,94% | −8,68% | −0,50% | +5,53% | −0,22% |
| R4 laterale | Fisso | −1,41% | +0,36% | −0,13% | +0,73% | −1,78% | −0,92% |
| R5 bull + bear | Fisso | +4,83% | −2,32% | −12,90% | −0,44% | +6,36% | +4,13% |
| R7 ibrido | Fisso | +4,26% | −2,16% | +2,72% | −2,03% | −1,04% | +3,76% |
| REF L/S | Fisso | +2,37% | −3,19% | −0,18% | −1,25% | +0,79% | +8,50% |
| REF long | Fisso | +3,16% | +2,83% | +1,30% | −1,36% | −2,24% | +3,83% |
| R6 completo | WF | +1,37% | −0,30% | −26,73% | −0,23% | +2,96% | +1,92% |
| R2 bull | WF | +3,49% | −2,83% | −11,15% | −2,90% | −2,10% | +2,74% |
| R3 bear | WF | −3,45% | −4,92% | −4,40% | −0,79% | +2,88% | −0,69% |
| R4 laterale | WF | −0,70% | +0,18% | −0,02% | +0,36% | −2,14% | −0,58% |
| R5 bull + bear | WF | +2,58% | −0,87% | −26,82% | −0,56% | +3,27% | +1,55% |
| R7 ibrido | WF | +1,67% | −1,33% | +1,36% | −1,00% | −0,51% | +1,89% |
| REF L/S | WF | +0,74% | −1,58% | −0,19% | −0,61% | +0,42% | +4,23% |
| REF long | WF | +1,34% | +1,43% | +5,05% | −5,61% | −1,12% | +1,92% |

### Attribuzione per regime del segnale di ingresso a 6 pb

Il contributo misura il P&L in percentuale del capitale iniziale. I contributi si sommano al risultato totale salvo arrotondamenti. Le ultime due colonne concatenano solo i fattori dei trade chiusi appartenenti a quel regime. Il DD a trade chiusi può sottostimare le perdite durante le posizioni. Le prove R2–R4 invece simulano il modulo da solo con tutto il budget disponibile. Una posizione aperta o un limite di ingressi può impedire altri segnali nel router completo.

| Variante | Rischio | Regime | Trade | Di cui long | Contributo | Rendimento concatenato | DD a trade chiusi |
|---|---|---|---:|---:|---:|---:|---:|
| R1 completo | Fisso | Bull | 431 | 431 | +8,67% | +8,89% | −13,38% |
| R1 completo | Fisso | Bear | 359 | 0 | −8,51% | −7,94% | −16,73% |
| R1 completo | Fisso | Laterale | 8 | 7 | +0,02% | −0,06% | −0,91% |
| R7 ibrido | Fisso | Bull | 198 | 198 | +7,92% | +8,06% | −3,85% |
| R7 ibrido | Fisso | Bear | 234 | 0 | −4,05% | −3,89% | −7,34% |
| R7 ibrido | Fisso | Laterale | 6 | 2 | +1,54% | +1,50% | −0,50% |
| REF L/S | Fisso | Bull | 200 | 192 | +5,66% | +5,74% | −4,37% |
| REF L/S | Fisso | Bear | 222 | 5 | +3,26% | +3,18% | −8,65% |
| REF L/S | Fisso | Laterale | 12 | 2 | −2,07% | −2,07% | −2,32% |
| REF long | Fisso | Bull | 193 | 193 | +7,66% | +7,65% | −4,22% |
| REF long | Fisso | Bear | 5 | 5 | +0,19% | +0,18% | −0,37% |
| REF long | Fisso | Laterale | 2 | 2 | −0,26% | −0,24% | −0,24% |
| R6 completo | WF | Bull | 439 | 439 | −10,66% | −10,94% | −22,98% |
| R6 completo | WF | Bear | 391 | 0 | −11,66% | −12,79% | −16,58% |
| R6 completo | WF | Laterale | 9 | 8 | −0,15% | −0,18% | −0,46% |
| R7 ibrido | WF | Bull | 200 | 200 | +3,51% | +3,54% | −2,17% |
| R7 ibrido | WF | Bear | 240 | 0 | −2,22% | −2,18% | −3,79% |
| R7 ibrido | WF | Laterale | 6 | 2 | +0,76% | +0,75% | −0,25% |
| REF L/S | WF | Bull | 201 | 193 | +2,64% | +2,66% | −2,45% |
| REF L/S | WF | Bear | 224 | 5 | +1,36% | +1,35% | −4,51% |
| REF L/S | WF | Laterale | 12 | 2 | −1,04% | −1,04% | −1,17% |
| REF long | WF | Bull | 194 | 194 | +2,90% | +2,90% | −11,18% |
| REF long | WF | Bear | 5 | 5 | −0,07% | −0,07% | −0,24% |
| REF long | WF | Laterale | 2 | 2 | −0,12% | −0,12% | −0,12% |

### Regole e ipotesi della simulazione

- **Regime.** A ogni chiusura di 15 minuti, priorità al laterale se CHOP(14) ≥ 61,8. Altrimenti con ADX(14) ≥ 25 si usa bull se EMA21 > EMA55 e bear se EMA21 < EMA55. Negli altri casi nessun nuovo ingresso per il router. Una sola posizione, gestita fino alla chiusura dal modulo iniziale anche al cambio di regime. Esecuzione all’apertura successiva. Possibile nuovo segnale se la posizione è chiusa e i limiti lo consentono.
- **R1 e R6.** Tutti i moduli seguenti. R2, R3 e R4 ne attivano uno alla volta. R5 esclude il laterale.
- **Bull.** Nelle ultime tre barre almeno un contatto con la zona EMA9–EMA21 con EMA9 sopra EMA21 e chiusura almeno alla EMA21. Ingresso long su candela verde sopra EMA9, EMA9 sopra EMA21, RSI(14) ≥ 50 e chiusura sopra VWAP giornaliero UTC su HLC3 ponderato per volume BTC. Stop al minimo delle tre barre meno 1,8 ATR(14). Vendita di metà a 2R, poi stop crescente a EMA21 meno 0,1 ATR.
- **Bear.** Rimbalzo verde con massimo entro 0,5 ATR dalla EMA21, EMA21 sotto EMA55, chiusura non sopra EMA55 e RSI crescente in [45, 55], senza obbligo di ipervenduto. Validità quattro barre successive, annullato da chiusura sopra EMA55. Rottura del minimo dell’ultimo rimbalzo o candela rossa chiusa sotto EMA21 consuma il setup. Ingresso short se il regime al trigger è bear. Stop al maggiore fra EMA55 + 0,1 ATR e ingresso + 1,5 ATR. Dopo 1R favorevole trailing a 1 ATR dal minimo raggiunto.
- **Laterale.** Bollinger 20 a 2,2 deviazioni standard di popolazione. Long al tocco della banda inferiore con RSI ≤ 35 e chiusura sotto la media, short al tocco superiore con RSI ≥ 65 e chiusura sopra la media. Stop 1,5 ATR. Obiettivo fisso alla media del segnale. Ingresso saltato se già oltre il target. Solo 35 segnali grezzi, 29 operazioni nel modulo isolato. Esecuzione simulata alla successiva apertura in sostituzione del post-only, senza ipotesi di rebate o coda.
- **REF.** EMA20/50 concordi su 15 minuti, 1H e 4H completi e ADX(14) > 30 a 15 minuti. Stop al 2%, uscita quando cambia la direzione a 15 minuti. Dopo stop si attende un cambio di trend. L/S opera in entrambe le direzioni, long solo al rialzo.
- **R7.** Nei trend usa il riferimento solo nella direzione del regime, con TP a 1,5R sugli short. Nel laterale usa il rientro RSI sopra 30 per long o sotto 70 per short, con uscita all’evento opposto e stop al 2%. La combinazione è un’ipotesi di ricerca.
- **Esecuzione e controlli.** R indica la distanza iniziale dallo stop. Controllo stop e obiettivi al minuto, stop prioritario se la sequenza è ambigua, gap avversi all’apertura, aggiornamento del trailing su barre di 15 minuti chiuse. Budget residuo e pausa UTC come in fase 3B. Verificati prodotto dei rendimenti per trade, conteggi per regime e controllo REF long della fase 4. Funding, profondità, precisione degli ordini e latenza esclusi. Le soglie e i moduli sono stati studiati su dati storici già esplorati, senza conferma su dati nuovi.

## Fase 4 · Trailing stop e gestione del rischio · 22 dicembre 2026

**Sul long il trailing ha ridotto il rendimento in tutte le varianti provate.** A rischio e stop iniziale identici, su 200 operazioni l’uscita al cambio di segnale rende +7,59% con drawdown −5,14%. Realizzare metà posizione e seguire il resto con un trailing riduce il drawdown a −4,04% e il rendimento a +2,70%. Il trailing immediato perde il 4,87%.

Con rischio ricalibrato ogni sei mesi, la famiglia long con stop iniziale e uscita al cambio di segnale chiude a **+24,11%** con drawdown −8,90%. È la famiglia migliore identificata a posteriori. Scegliendo anche la famiglia prima di ciascuna finestra il long rende **+20,13%** con drawdown −8,63%. Lo short con uscita a segnale guadagna +8,89%, ma l’ultima finestra da sola rende +11,36% dopo quattro finestre iniziali negative. I risultati long e short separati non si sommano perché la modalità combinata condivide i limiti e calibra parametri propri.

[Parametri e risultati per ogni finestra, 216 righe CSV](BTCUSDT-15m-F4.csv). Le date indicano il primo giorno del mese UTC. La colonna finale identifica la famiglia scelta usando solo il periodo di calibrazione.

### Come leggere il confronto

Test dal 01/02/2024 al 21/12/2026, sei finestre consecutive. Rendimento cumulato al netto di 6 pb per lato, funding escluso. DD è il drawdown massimo sulle chiusure a 15 minuti. PF è il rapporto tra profitti e perdite assolute dei trade chiusi, al netto dei costi. La media per trade è il risultato monetario totale diviso per numero di operazioni e capitale iniziale. Sharpe e Sortino usano rendimenti giornalieri UTC, riferimento zero e annualizzazione su 365 giorni. Per Sortino si usa la radice della media dei quadrati dei soli scostamenti negativi su tutti i giorni. Calmar = CAGR / |DD|.

Ogni famiglia mantiene il tipo di uscita e ricalibra i suoi parametri. La riga Selezione consente anche il cambio di famiglia. Il Controllo ripete il profilo fisso della fase 3B con chiusura e riavvio a ogni finestra. Questo spiega eventuali differenze dal test continuo. L/S opera in entrambe le direzioni.

### Rischio fisso per isolare le uscite

Rischio massimo 0,5%, stop iniziale 2%, un ingresso al giorno, pausa all’1%. Si ricalibrano solo i parametri delle uscite.

| Lato | Uscita | Trade | Netto | DD | Giorno peggiore | PF | Sharpe | Sortino | Calmar | Media/trade |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Long | Segnale | 200 | +7,59% | −5,14% | −0,78% | 1,23 | 0,54 | 1,12 | 0,50 | +0,04% |
| Long | TP fisso | 200 | +2,38% | −4,06% | −0,63% | 1,07 | 0,23 | 0,41 | 0,20 | +0,01% |
| Long | Trailing immediato | 200 | −4,87% | −5,11% | −0,56% | 0,76 | -0,74 | -1,25 | -0,34 | −0,02% |
| Long | Trailing differito | 200 | +0,80% | −4,26% | −0,61% | 1,03 | 0,10 | 0,16 | 0,06 | +0,00% |
| Long | Pareggio + trailing | 200 | −5,23% | −5,47% | −0,61% | 0,75 | -0,79 | -1,26 | -0,34 | −0,03% |
| Long | TP parziale + trailing | 200 | +2,70% | −4,04% | −0,63% | 1,08 | 0,26 | 0,46 | 0,23 | +0,01% |
| Long | Selezione | 200 | −0,85% | −4,31% | −0,63% | 0,97 | -0,07 | -0,12 | -0,07 | −0,00% |
| Long | Controllo | 200 | +7,59% | −5,14% | −0,78% | 1,23 | 0,54 | 1,12 | 0,50 | +0,04% |
| Short | Segnale | 237 | −1,37% | −13,24% | −0,95% | 0,97 | -0,07 | -0,13 | -0,04 | −0,01% |
| Short | TP fisso | 237 | +2,07% | −4,47% | −0,62% | 1,05 | 0,22 | 0,35 | 0,16 | +0,01% |
| Short | Trailing immediato | 237 | −11,08% | −11,20% | −0,68% | 0,53 | -2,09 | -2,81 | -0,36 | −0,05% |
| Short | Trailing differito | 237 | −1,69% | −6,87% | −0,60% | 0,95 | -0,18 | -0,27 | -0,09 | −0,01% |
| Short | Pareggio + trailing | 237 | −3,91% | −8,31% | −0,60% | 0,85 | -0,50 | -0,74 | -0,17 | −0,02% |
| Short | TP parziale + trailing | 237 | +0,76% | −5,56% | −0,63% | 1,02 | 0,09 | 0,14 | 0,05 | +0,00% |
| Short | Selezione | 237 | −4,36% | −8,20% | −0,60% | 0,83 | -0,57 | -0,83 | -0,19 | −0,02% |
| Short | Controllo | 237 | −1,37% | −13,24% | −0,95% | 0,97 | -0,07 | -0,13 | -0,04 | −0,01% |
| L/S | Segnale | 434 | +6,84% | −11,82% | −0,95% | 1,09 | 0,36 | 0,71 | 0,20 | +0,02% |
| L/S | TP fisso | 434 | +0,50% | −6,85% | −0,75% | 1,01 | 0,06 | 0,10 | 0,03 | +0,00% |
| L/S | Trailing immediato | 434 | −8,61% | −9,27% | −0,68% | 0,83 | -0,80 | -1,32 | -0,33 | −0,02% |
| L/S | Trailing differito | 434 | −4,95% | −12,34% | −0,75% | 0,93 | -0,34 | -0,53 | -0,14 | −0,01% |
| L/S | Pareggio + trailing | 434 | −6,46% | −12,66% | −0,75% | 0,90 | -0,48 | -0,75 | -0,18 | −0,01% |
| L/S | TP parziale + trailing | 434 | +0,39% | −7,98% | −0,75% | 1,01 | 0,05 | 0,08 | 0,02 | +0,00% |
| L/S | Selezione | 434 | −5,60% | −11,79% | −0,75% | 0,91 | -0,38 | -0,62 | -0,17 | −0,01% |
| L/S | Controllo | 434 | +6,84% | −11,82% | −0,95% | 1,09 | 0,36 | 0,71 | 0,20 | +0,02% |

### Rischio e limiti ricalibrati

| Lato | Uscita | Trade | Netto | DD | Giorno peggiore | PF | Sharpe | Sortino | Calmar | Media/trade |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Long | Segnale | 202 | +24,11% | −8,90% | −2,73% | 1,30 | 0,64 | 1,39 | 0,87 | +0,12% |
| Long | TP fisso | 201 | +9,20% | −8,94% | −1,58% | 1,14 | 0,47 | 0,79 | 0,35 | +0,05% |
| Long | Trailing immediato | 202 | −5,05% | −12,58% | −1,88% | 0,91 | -0,18 | -0,33 | -0,14 | −0,02% |
| Long | Trailing differito | 201 | +10,76% | −8,02% | −1,88% | 1,17 | 0,44 | 0,85 | 0,45 | +0,05% |
| Long | Pareggio + trailing | 202 | +4,88% | −10,04% | −1,88% | 1,09 | 0,25 | 0,45 | 0,17 | +0,02% |
| Long | TP parziale + trailing | 201 | +6,96% | −9,04% | −1,58% | 1,11 | 0,34 | 0,59 | 0,26 | +0,03% |
| Long | Selezione | 202 | +20,13% | −8,63% | −2,73% | 1,27 | 0,56 | 1,21 | 0,76 | +0,10% |
| Long | Controllo | 200 | +7,59% | −5,14% | −0,78% | 1,23 | 0,54 | 1,12 | 0,50 | +0,04% |
| Short | Segnale | 237 | +8,89% | −14,49% | −1,65% | 1,30 | 0,42 | 1,05 | 0,21 | +0,04% |
| Short | TP fisso | 237 | −0,45% | −10,05% | −1,65% | 0,98 | -0,01 | -0,02 | -0,02 | −0,00% |
| Short | Trailing immediato | 240 | −11,90% | −11,97% | −0,94% | 0,44 | -1,88 | -2,40 | -0,36 | −0,05% |
| Short | Trailing differito | 238 | −5,02% | −8,52% | −1,00% | 0,80 | -0,59 | -0,87 | -0,21 | −0,02% |
| Short | Pareggio + trailing | 240 | −6,96% | −10,32% | −1,00% | 0,68 | -0,84 | -1,25 | -0,24 | −0,03% |
| Short | TP parziale + trailing | 237 | −1,48% | −10,78% | −1,65% | 0,95 | -0,09 | -0,16 | -0,05 | −0,01% |
| Short | Selezione | 239 | +8,11% | −14,88% | −1,65% | 1,31 | 0,39 | 0,99 | 0,18 | +0,03% |
| Short | Controllo | 237 | −1,37% | −13,24% | −0,95% | 0,97 | -0,07 | -0,13 | -0,04 | −0,01% |
| L/S | Segnale | 436 | +2,07% | −20,06% | −2,29% | 1,03 | 0,12 | 0,30 | 0,04 | +0,00% |
| L/S | TP fisso | 434 | −15,48% | −19,54% | −0,78% | 0,73 | -1,46 | -2,08 | -0,29 | −0,04% |
| L/S | Trailing immediato | 437 | −11,61% | −14,70% | −1,14% | 0,79 | -0,68 | -1,34 | -0,28 | −0,03% |
| L/S | Trailing differito | 437 | −8,85% | −14,41% | −1,14% | 0,86 | -0,49 | -0,96 | -0,22 | −0,02% |
| L/S | Pareggio + trailing | 437 | −14,99% | −17,01% | −0,72% | 0,59 | -1,84 | -2,61 | -0,32 | −0,03% |
| L/S | TP parziale + trailing | 434 | −11,45% | −15,81% | −0,92% | 0,81 | -0,88 | -1,42 | -0,26 | −0,03% |
| L/S | Selezione | 437 | +3,16% | −20,06% | −2,29% | 1,05 | 0,16 | 0,40 | 0,05 | +0,01% |
| L/S | Controllo | 434 | +6,84% | −11,82% | −0,95% | 1,09 | 0,36 | 0,71 | 0,20 | +0,02% |

### Stabilità per finestra con rischio ricalibrato

| Lato | Uscita | Feb 24 | Ago 24 | Feb 25 | Ago 25 | Feb 26 | Ago 26 |
|---|---|---:|---:|---:|---:|---:|---:|
| Long | Segnale | +2,66% | +13,27% | +7,05% | +0,51% | −2,10% | +1,32% |
| Long | TP fisso | −0,75% | +5,66% | +2,09% | +3,39% | −1,39% | +0,04% |
| Long | Trailing immediato | −0,70% | −8,48% | +5,93% | +0,28% | −1,61% | −0,05% |
| Long | Trailing differito | −1,36% | +1,98% | +9,12% | +2,17% | −1,61% | +0,36% |
| Long | Pareggio + trailing | −0,04% | −4,10% | +9,41% | +1,64% | −1,58% | −0,05% |
| Long | TP parziale + trailing | +0,12% | +0,80% | +3,94% | +3,16% | −1,36% | +0,20% |
| Long | Selezione | −0,04% | +13,27% | +7,05% | +0,51% | −1,36% | −0,05% |
| Long | Controllo | +3,16% | +2,83% | +1,30% | −1,36% | −2,24% | +3,83% |
| Short | Segnale | −0,55% | −2,26% | −0,33% | −0,09% | +1,02% | +11,36% |
| Short | TP fisso | +0,13% | −2,42% | +0,70% | −0,35% | +0,48% | +1,04% |
| Short | Trailing immediato | −0,26% | −0,58% | −0,42% | −0,50% | −0,65% | −9,75% |
| Short | Trailing differito | +0,07% | −1,02% | +0,05% | −0,28% | +0,21% | −4,09% |
| Short | Pareggio + trailing | −0,02% | −2,30% | −0,42% | −0,49% | +0,21% | −4,09% |
| Short | TP parziale + trailing | +0,10% | −2,22% | +0,60% | −0,42% | +0,47% | −0,01% |
| Short | Selezione | +0,07% | −2,30% | −0,42% | −0,50% | +0,21% | +11,36% |
| Short | Controllo | −0,82% | −5,85% | −1,71% | +0,12% | +2,71% | +4,50% |
| L/S | Segnale | +0,05% | −6,16% | +0,82% | −0,63% | +0,82% | +7,63% |
| L/S | TP fisso | +0,27% | −12,49% | −1,23% | −0,67% | −0,65% | −1,19% |
| L/S | Trailing immediato | −0,96% | −9,34% | +3,64% | −0,92% | −3,07% | −1,08% |
| L/S | Trailing differito | +0,10% | −9,34% | +3,64% | −1,59% | −1,31% | −0,21% |
| L/S | Pareggio + trailing | +0,03% | −12,19% | −0,76% | −0,91% | −0,64% | −0,95% |
| L/S | TP parziale + trailing | +0,37% | −11,37% | +1,11% | −0,70% | −0,98% | +0,13% |
| L/S | Selezione | +0,10% | −6,16% | +3,64% | −0,91% | −0,65% | +7,63% |
| L/S | Controllo | +2,37% | −3,19% | −0,18% | −1,25% | +0,79% | +8,50% |

### Sensibilità ai costi con rischio ricalibrato

Parametri bloccati, simulazione ripetuta a ciascun costo per lato con dimensionamento e pareggio aggiornati. Parziali conta i target al 50% raggiunti. Stop modificati conta le uscite su stop dopo almeno una stretta del trailing, incluso un eventuale successivo pareggio.

| Lato | Uscita | 0 pb | 3 pb | 6 pb | 10 pb | Vincenti a 6 pb | Parziali | Stop modificati |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Long | Segnale | +44,73% | +33,94% | +24,11% | +12,28% | 62 | 0 | 0 |
| Long | TP fisso | +27,70% | +17,84% | +9,20% | −0,90% | 70 | 0 | 0 |
| Long | Trailing immediato | +9,10% | +1,61% | −5,05% | −12,88% | 59 | 0 | 128 |
| Long | Trailing differito | +28,76% | +19,18% | +10,76% | +0,96% | 67 | 0 | 72 |
| Long | Pareggio + trailing | +20,25% | +12,11% | +4,88% | −3,53% | 67 | 0 | 82 |
| Long | TP parziale + trailing | +24,32% | +15,09% | +6,96% | −2,55% | 65 | 44 | 40 |
| Long | Selezione | +38,93% | +29,14% | +20,13% | +9,21% | 57 | 4 | 31 |
| Long | Controllo | +14,71% | +10,99% | +7,59% | +3,48% | 66 | 0 | 0 |
| Short | Segnale | +16,69% | +12,60% | +8,89% | +4,39% | 78 | 0 | 0 |
| Short | TP fisso | +5,94% | +2,60% | −0,45% | −4,31% | 81 | 0 | 0 |
| Short | Trailing immediato | −6,58% | −9,35% | −11,90% | −14,94% | 69 | 0 | 209 |
| Short | Trailing differito | +1,01% | −2,13% | −5,02% | −8,47% | 99 | 0 | 85 |
| Short | Pareggio + trailing | −1,20% | −4,16% | −6,96% | −10,20% | 69 | 0 | 113 |
| Short | TP parziale + trailing | +4,84% | +1,52% | −1,48% | −5,16% | 81 | 33 | 33 |
| Short | Selezione | +15,78% | +11,80% | +8,11% | +3,75% | 68 | 0 | 88 |
| Short | Controllo | +5,79% | +2,04% | −1,37% | −5,46% | 77 | 0 | 0 |
| L/S | Segnale | +19,23% | +9,62% | +2,07% | −6,78% | 122 | 0 | 0 |
| L/S | TP fisso | −2,26% | −9,53% | −15,48% | −21,69% | 152 | 0 | 0 |
| L/S | Trailing immediato | +2,30% | −5,46% | −11,61% | −18,22% | 121 | 0 | 229 |
| L/S | Trailing differito | +5,81% | −2,37% | −8,85% | −15,80% | 131 | 0 | 104 |
| L/S | Pareggio + trailing | −4,17% | −11,26% | −14,99% | −22,10% | 106 | 0 | 131 |
| L/S | TP parziale + trailing | +2,72% | −5,12% | −11,45% | −18,14% | 147 | 111 | 89 |
| L/S | Selezione | +20,75% | +10,89% | +3,16% | −5,80% | 126 | 0 | 85 |
| L/S | Controllo | +22,11% | +14,00% | +6,84% | −1,47% | 143 | 0 | 0 |

### Protocollo e limiti

Segnali EMA 20/50 concordi su 15 minuti, 1H e 4H, ADX(14) > 30 a 15 minuti. Apertura alla barra successiva. Dopo un’uscita anticipata si attende un cambio di trend a 15 minuti. Tutte le varianti mantengono lo stop iniziale e l’uscita di sicurezza al cambio di segnale. La famiglia Segnale non ha altre uscite.

Ogni febbraio e agosto si massimizza il rendimento netto cumulato meno il valore assoluto del drawdown massimo sui 12 mesi precedenti. In caso di parità si mantiene il primo candidato. A fine finestra si chiude e si reinveste il capitale nella successiva. L’ultima finestra è parziale. Il peso al periodo recente è ottenuto qui riservando ai test il solo periodo post gennaio 2024. Queste classifiche non sono i punteggi 70/30 delle fasi precedenti.

1. **Rischio e stop.** 45 coppie con uscita a segnale, senza tetti giornalieri. Budget massimo per trade 0,25%, 0,5%, 1%, 1,5% o 2%. Stop a 0,5%, 1%, 1,5%, 2%, 3% o a 1, 1,5, 2, 3 ATR(14). Quantità dimensionata per includere i costi allo stop, fino a 1×. Un budget alto con stop stretto può rimanere inutilizzato.
2. **Uscite.** A parità di coppia scelta, 197 configurazioni per finestra e direzione. Segnale (1), TP a 1, 1,5, 2 o 3R (4), trailing immediato (8), differito (32), pareggio più trailing (120), metà posizione al TP e trailing da quel livello (32). R è la distanza iniziale dallo stop in prezzo. Attivazione a 0, 0,5, 1, 1,5 o 2R. Distanza trailing pari a 0,5%, 1%, 1,5% o 2% del prezzo iniziale oppure a 1, 1,5, 2 o 3 ATR. Pareggio comprensivo dei costi a 0,5, 1 o 1,5R.
3. **Limiti.** Per ciascuna famiglia già selezionata si confrontano 1, 2, 3 o 5 ingressi e soglie giornaliere di 1%, 2%, 3% o 5% con pausa e budget residuo come in fase 3B. Nessuna chiusura forzata al limite. La scelta tra famiglie avviene prima di questa fase. Ricerca sequenziale, senza testare il prodotto cartesiano completo.
4. **Esecuzione.** Stop e TP verificati sui minuti. Se l’apertura non risolve l’ordine dei tocchi si applica prima lo stop. Gap avversi eseguiti all’apertura. Trailing dal miglior estremo raggiunto, con ATR dell’ultima barra completa a 15 minuti. Aggiornamenti solo in senso protettivo, efficaci dal minuto successivo. Il pareggio può intervenire prima o dopo l’attivazione del trailing.

Verificati checksum dei 71 archivi, coerenza con le barre di fase 3, saldo rispetto ai profitti e alle perdite per trade, capitalizzazione giornaliera e corrispondenza dei controlli. Storico già esplorato. La selezione della famiglia EMA e della soglia ADX ha beneficiato di queste stesse date. Restano da verificare su dati nuovi l’efficacia e la stabilità, inclusi funding, vincoli di esecuzione e slittamenti reali.

## Fase 3B · Rischio per operazione e limiti giornalieri

**Dal 01/02/2024 al 21/12/2026 il long con rischio 0,5%, massimo un ingresso e pausa all’1% ha reso +7,59% con drawdown −5,14%.** Senza protezioni il rendimento era +31,39% e il drawdown −20,57%. Il limite di due ingressi da solo non cambia i risultati. Nel long di base solo cinque giornate hanno avuto due ingressi. Il vantaggio osservato imponendo un solo ingresso dipende da pochi casi.

Si confrontano le tre direzioni con ADX > 30 fisso e conferma EMA 20/50 su 15 minuti, 1H e 4H. Test continuo senza ricalibrazione o chiusure semestrali. Le basi short e combinate differiscono quindi dal walk-forward. Costi dello 0,06% per lato, funding escluso. Scenari esplorativi scelti dopo la fase 3, senza modifiche al bot.

- **Base** investe tutto a 1×. **Stop 2%** aggiunge uno stop fisso a distanza del 2% dal prezzo di ingresso. Dopo lo stop si attende il cambio del trend a 15 minuti.
- **Rischio 0,5%** mantiene lo stop e limita la perdita prevista, costi inclusi, allo 0,5% del saldo. Quantità = budget diviso per la somma di distanza dallo stop e costi unitari di ingresso e uscita allo stop, con esposizione massima 1×. Per il long equivale a circa il 23,6% di capitale esposto. **Max 1** e **Max 2** aggiungono soltanto il tetto di ingressi UTC. Se il segnale persiste può entrare il giorno dopo.
- **Pausa** e **Chiusura** aggiungono al profilo Max 2 una soglia giornaliera dell’1%. Le righe Max 1 + pausa o chiusura usano invece un ingresso. Le percentuali accanto a Chiusura indicano variazioni del rischio per trade, mantenendo due ingressi e soglia giornaliera dell’1%.
- A mezzanotte UTC la soglia è calcolata sul minore tra saldo ed equity di apertura. Il budget per trade è limitato anche dal budget giornaliero iniziale e residuo, considerando il P&L aperto. La pausa blocca gli ingressi fino a mezzanotte al raggiungimento della soglia. La chiusura forza anche l’uscita, stimandone il costo. Controllo degli estremi a un minuto, esecuzione alla soglia o all’apertura in caso di salto avverso. Nessuna garanzia contro gap. Simulazione semplificata ispirata alla [politica di rischio](../RISK-POLICY.md), senza motore di esecuzione, tetto di allocazione esterno o riduzioni parziali.
- DD è il drawdown massimo alle chiusure a 15 minuti. Peggior trade è riferito al saldo all’ingresso. Peggior giorno misura l’equity da mezzanotte a mezzanotte, quindi può essere meno negativo del minimo intragiornaliero che ha attivato la pausa. Max indica gli ingressi massimi osservati in un giorno, G2 i giorni con più di un ingresso, Pause i giorni con blocco per perdita e Forzate le chiusure per limite giornaliero.

### Long

| Scenario | Direzione | Trade | Netto | DD | Peggior trade | Peggior giorno | Max | G2 | Stop | Pause | Forzate |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Base | Long | 203 | +31,39% | −20,57% | −6,15% | −6,15% | 2 | 5 | 0 | 0 | 0 |
| Stop 2% | Long | 203 | +23,77% | −21,92% | −2,12% | −3,61% | 2 | 5 | 28 | 0 | 0 |
| Rischio 0,5% | Long | 203 | +6,41% | −5,61% | −0,50% | −0,86% | 2 | 5 | 28 | 0 | 0 |
| Max 2 | Long | 203 | +6,41% | −5,61% | −0,50% | −0,86% | 2 | 5 | 28 | 0 | 0 |
| Max 1 | Long | 200 | +7,57% | −5,14% | −0,50% | −0,78% | 1 | 0 | 26 | 0 | 0 |
| Pausa | Long | 203 | +6,43% | −5,61% | −0,50% | −0,86% | 2 | 5 | 28 | 1 | 0 |
| Chiusura | Long | 203 | +5,83% | −5,81% | −0,50% | −0,98% | 2 | 5 | 28 | 2 | 2 |
| Chiusura 1% | Long | 203 | +13,61% | −9,71% | −1,00% | −1,00% | 2 | 6 | 10 | 31 | 25 |
| Chiusura 0,25% | Long | 203 | +3,25% | −2,84% | −0,25% | −0,43% | 2 | 5 | 28 | 0 | 0 |
| Max 1 + pausa | Long | 200 | +7,59% | −5,14% | −0,50% | −0,78% | 1 | 0 | 26 | 1 | 0 |
| Max 1 + chiusura | Long | 200 | +6,98% | −5,33% | −0,50% | −0,98% | 1 | 0 | 26 | 2 | 2 |

### Short

| Scenario | Direzione | Trade | Netto | DD | Peggior trade | Peggior giorno | Max | G2 | Stop | Pause | Forzate |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Base | Short | 242 | −28,38% | −51,10% | −4,88% | −5,36% | 2 | 14 | 0 | 0 | 0 |
| Stop 2% | Short | 242 | −20,05% | −48,90% | −2,12% | −4,30% | 2 | 14 | 37 | 0 | 0 |
| Rischio 0,5% | Short | 242 | −3,89% | −14,55% | −0,50% | −1,02% | 2 | 14 | 37 | 0 | 0 |
| Max 2 | Short | 242 | −3,89% | −14,55% | −0,50% | −1,02% | 2 | 14 | 37 | 0 | 0 |
| Max 1 | Short | 235 | −2,10% | −13,41% | −0,50% | −0,95% | 1 | 0 | 35 | 0 | 0 |
| Pausa | Short | 242 | −3,60% | −14,36% | −0,50% | −1,00% | 2 | 14 | 37 | 1 | 0 |
| Chiusura | Short | 242 | −3,61% | −14,36% | −0,50% | −1,00% | 2 | 14 | 37 | 1 | 1 |
| Chiusura 1% | Short | 235 | −5,00% | −23,77% | −1,00% | −1,00% | 2 | 8 | 24 | 40 | 21 |
| Chiusura 0,25% | Short | 242 | −1,86% | −7,55% | −0,25% | −0,51% | 2 | 14 | 37 | 0 | 0 |
| Max 1 + pausa | Short | 235 | −1,88% | −13,22% | −0,50% | −0,95% | 1 | 0 | 35 | 1 | 0 |
| Max 1 + chiusura | Short | 235 | −1,89% | −13,22% | −0,50% | −0,96% | 1 | 0 | 35 | 1 | 1 |

### L/S

| Scenario | Direzione | Trade | Netto | DD | Peggior trade | Peggior giorno | Max | G2 | Stop | Pause | Forzate |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Base | L/S | 445 | −5,90% | −54,84% | −6,15% | −6,15% | 2 | 22 | 0 | 0 | 0 |
| Stop 2% | L/S | 445 | −1,05% | −51,93% | −2,12% | −4,30% | 2 | 22 | 65 | 0 | 0 |
| Rischio 0,5% | L/S | 445 | +2,26% | −15,10% | −0,50% | −1,02% | 2 | 22 | 65 | 0 | 0 |
| Max 2 | L/S | 445 | +2,26% | −15,10% | −0,50% | −1,02% | 2 | 22 | 65 | 0 | 0 |
| Max 1 | L/S | 432 | +6,03% | −12,43% | −0,50% | −0,95% | 1 | 0 | 61 | 0 | 0 |
| Pausa | L/S | 445 | +2,60% | −14,90% | −0,50% | −1,00% | 2 | 22 | 65 | 2 | 0 |
| Chiusura | L/S | 445 | +2,01% | −15,38% | −0,50% | −1,00% | 2 | 22 | 65 | 3 | 3 |
| Chiusura 1% | L/S | 437 | +8,15% | −22,45% | −1,00% | −1,00% | 2 | 16 | 26 | 71 | 54 |
| Chiusura 0,25% | L/S | 445 | +1,33% | −7,79% | −0,25% | −0,51% | 2 | 22 | 65 | 0 | 0 |
| Max 1 + pausa | L/S | 432 | +6,28% | −12,22% | −0,50% | −0,95% | 1 | 0 | 61 | 2 | 0 |
| Max 1 + chiusura | L/S | 432 | +5,67% | −12,71% | −0,50% | −0,98% | 1 | 0 | 61 | 3 | 3 |

## Fase 3 · Cinque varianti EMA e verifica walk-forward · 22 dicembre 2026

**Il risultato migliore della verifica è EMA 20/50 long su 15 minuti, 1H e 4H con ADX(14) > 30 a 15 minuti.** Dal 1° febbraio 2024 al 21 dicembre 2026 il rendimento cumulato è +31,39% dopo 6 pb per lato, con 203 operazioni e drawdown massimo −20,57%. La base senza ADX ha reso +7,22% con 413 operazioni e drawdown −32,79%. Il long passivo continuo ha reso +5,67%.

Il filtro ha selezionato meno ingressi. Il rendimento lordo scende dal 76,00% al 67,63%, mentre il risparmio sui costi migliora il saldo finale. La soglia di pareggio storica è 12,72 pb per lato, escluso il funding. Due finestre consecutive hanno perso. Nessuna variante short o combinata è positiva nel complesso a 6 pb per lato.

### Verifica walk-forward

Ogni 1° febbraio e 1° agosto dal 2024 si sceglie separatamente per strategia e direzione la configurazione A o B con il rendimento cumulato maggiore nei 12 mesi appena conclusi, dopo 6 pb per lato. In caso di parità si usa A. Si rimane investiti secondo le regole anche se entrambe hanno perso in calibrazione. MTF è il controllo senza scelta. Parametri bloccati per i sei mesi successivi, ultimo periodo fino al 21 dicembre 2026. Si chiude a ogni confine, si riparte senza posizione con indicatori già inizializzati e si reinveste il capitale. Totale composto dai rendimenti non arrotondati. DD misura il drawdown massimo della serie concatenata alle chiusure di 15 minuti.

Ogni colonna indica mese iniziale, configurazione selezionata e risultato successivo. L/S significa long e short con inversione. Ordinamento per rendimento cumulato.

| Variante | Direzione | Feb 24 | Ago 24 | Feb 25 | Ago 25 | Feb 26 | Ago 26 | Trade | Totale | DD |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ADX | Long | B +12,28% | B +9,14% | B +8,67% | B −6,96% | B −8,44% | B +15,82% | 203 | +31,39% | −20,57% |
| Volatilità | Long | A +6,50% | B +11,97% | B +2,79% | B −10,57% | B −9,79% | A +14,16% | 246 | +12,88% | −28,55% |
| Asimmetrica | Long | A +11,09% | B +6,41% | B +1,71% | B −12,51% | B −4,58% | B +11,35% | 284 | +11,76% | −28,19% |
| MTF | Long | A +8,06% | A +11,46% | A −6,34% | A −9,32% | A −7,72% | A +13,59% | 413 | +7,22% | −32,79% |
| Volatilità | L/S | B +9,37% | B −13,89% | B −14,05% | B −4,98% | B −3,56% | B +25,36% | 473 | −7,01% | −49,18% |
| TP/SL | Short | A +2,15% | A −7,29% | A +2,89% | A −9,80% | A −0,85% | B −3,60% | 422 | −15,98% | −30,09% |
| ADX | L/S | B −1,28% | B −25,35% | A −4,32% | B −8,95% | B +1,71% | A +27,79% | 494 | −16,56% | −57,86% |
| Asimmetrica | L/S | B +8,65% | B −16,58% | B −8,33% | B −14,43% | A −5,74% | B +17,25% | 417 | −21,43% | −50,36% |
| MTF | L/S | A +2,67% | A −22,54% | A −8,66% | A −12,30% | A −5,77% | A +30,16% | 835 | −21,87% | −56,86% |
| TP/SL | Long | A −8,93% | B +1,30% | B −9,90% | B −3,09% | B −5,00% | B +1,38% | 413 | −22,42% | −26,19% |
| Volatilità | Short | B −6,27% | B −23,09% | B −16,38% | B +6,25% | B +6,90% | B +12,72% | 253 | −22,82% | −42,92% |
| Trailing | Short | A +5,68% | A −14,05% | A −0,42% | A −13,97% | B −7,85% | B +5,55% | 422 | −24,31% | −42,68% |
| MTF | Short | A −4,99% | A −30,50% | A −2,47% | A −3,29% | A +2,11% | A +14,59% | 422 | −27,14% | −52,37% |
| ADX | Short | B −12,08% | B −31,61% | A −5,93% | A −3,79% | B +11,09% | A +14,76% | 283 | −30,61% | −51,85% |
| Asimmetrica | Short | B −2,41% | B −21,60% | B −9,87% | B −2,19% | A +1,87% | A +0,65% | 143 | −30,85% | −47,25% |
| Trailing | Long | B −6,54% | A −11,88% | B −11,19% | B −8,48% | B −4,33% | B +0,56% | 413 | −35,61% | −45,33% |
| TP/SL | L/S | A −6,98% | A −11,83% | B −6,73% | B −13,35% | B −2,19% | B −2,27% | 835 | −36,64% | −47,21% |
| Trailing | L/S | A −2,72% | A −24,26% | A −14,63% | B −12,83% | B −11,84% | B +6,14% | 835 | −48,69% | −60,93% |

**Controllo della scelta ADX long.** Rendimenti netti dei 12 mesi precedenti ciascuna decisione. La soglia 30 è stata scelta ogni volta. Anche il test continuo a soglia 30 restituisce 203 operazioni e +31,39%.

| ADX long | Feb 24 | Ago 24 | Feb 25 | Ago 25 | Feb 26 | Ago 26 |
|---|---:|---:|---:|---:|---:|---:|
| A, >25 | −10,95% | +5,60% | +18,47% | +8,23% | −11,02% | −16,52% |
| B, >30 | −6,69% | +12,81% | +22,55% | +18,60% | +1,10% | −14,81% |

### Confronto continuo con le fasi precedenti

Configurazione A per ogni variante, più la B selezionata in tutte le finestre ADX long come approfondimento successivo. Trade, lordo, costi e DD si riferiscono al periodo dal 01/02/2024. Prima copre il 07/10/2022 – 31/01/2024. Intero copre il 07/10/2022 – 21/12/2026 senza interruzioni. DD, prima, intero e punteggio usano 6 pb per lato. Punteggio = 30% del CAGR precedente + 70% del CAGR recente.

| Variante | Direzione | Trade | Lordo | 3 pb | 6 pb | 10 pb | DD | Prima | Intero | Punteggio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ADX B | Long | 203 | +67,63% | +48,40% | +31,39% | +11,69% | −20,57% | +17,94% | +54,96% | +10,93% |
| Volatilità | Long | 317 | +52,76% | +26,30% | +4,43% | −18,97% | −32,34% | +24,45% | +29,96% | +6,47% |
| ADX | Long | 271 | +55,04% | +31,78% | +12,00% | −9,83% | −28,19% | +11,73% | +25,14% | +5,43% |
| Asimmetrica | Long | 343 | +53,51% | +24,96% | +1,71% | −22,69% | −32,47% | +17,93% | +19,95% | +4,41% |
| MTF | Long | 413 | +76,00% | +37,37% | +7,22% | −22,95% | −32,79% | +11,29% | +19,32% | +4,24% |
| ADX | L/S | 569 | +69,79% | +20,68% | −14,22% | −45,59% | −57,81% | +13,97% | −2,24% | −0,50% |
| Asimmetrica | L/S | 503 | +28,21% | −5,20% | −29,91% | −53,14% | −56,50% | +33,04% | −6,75% | −0,86% |
| Volatilità | L/S | 634 | +60,00% | +9,37% | −25,24% | −54,98% | −62,10% | +17,78% | −11,95% | −2,75% |
| Asimmetrica | Short | 160 | −16,48% | −24,14% | −31,09% | −39,38% | −45,16% | +12,81% | −22,26% | −5,60% |
| ADX | Short | 298 | +9,51% | −8,42% | −23,41% | −39,66% | −49,08% | +2,00% | −21,88% | −5,72% |
| Volatilità | Short | 317 | +4,74% | −13,40% | −28,40% | −44,44% | −56,33% | −5,36% | −32,25% | −8,87% |
| MTF | L/S | 831 | +112,41% | +29,02% | −21,63% | −59,69% | −56,73% | −14,84% | −33,26% | −9,10% |
| TP/SL | Short | 418 | +32,69% | +3,27% | −19,62% | −42,46% | −30,87% | −22,38% | −37,61% | −10,34% |
| MTF | Short | 418 | +20,69% | −6,08% | −26,91% | −47,68% | −52,28% | −23,48% | −44,07% | −12,71% |
| TP/SL | Long | 413 | +2,32% | −20,14% | −37,67% | −55,20% | −39,94% | −13,37% | −46,00% | −13,66% |
| Trailing | Long | 413 | +0,20% | −21,79% | −38,96% | −56,13% | −44,44% | −12,60% | −46,65% | −13,91% |
| Trailing | Short | 418 | −0,39% | −22,48% | −39,68% | −56,83% | −46,26% | −38,73% | −63,04% | −20,54% |
| TP/SL | L/S | 831 | +35,77% | −17,52% | −49,90% | −74,22% | −56,28% | −32,76% | −66,31% | −22,69% |
| Trailing | L/S | 831 | −0,19% | −39,38% | −63,18% | −81,06% | −66,98% | −46,45% | −80,28% | −31,78% |

### Protocollo F3

Base MTF della fase 2. Ingresso all’apertura successiva quando le EMA 20/50 concordano su 15 minuti, 1H e 4H chiusi. Uscita al cambio di direzione a 15 minuti. I filtri aggiuntivi agiscono solo sull’ingresso. ADX e ATR usano lo smussamento di Wilder a 14 periodi su 15 minuti.

| Variante | A | B |
|---|---|---|
| ADX | ADX > 25 | ADX > 30 |
| Trailing | 3 ATR | 4 ATR |
| TP/SL | Obiettivo 2%, stop 1% | Obiettivo 3%, stop 1,5% |
| Volatilità | ATR / chiusura sopra la media dei 96 rapporti precedenti | Sopra 1,25 volte la stessa media |
| Asimmetrica | Long ADX > 20, short ADX > 30 e chiusura sotto il minimo delle 20 barre precedenti | Stesse regole con soglie 25 e 35 |

Il trailing parte dal prezzo di ingresso e si stringe solo dopo ogni chiusura di 15 minuti, usando il massimo della barra meno la distanza per i long e il minimo più la distanza per gli short. Per TP/SL le percentuali si applicano all’ingresso. Si verifica il primo contatto sulle barre a un minuto, con stop prioritario se entrambi i livelli sono toccati nello stesso minuto e prezzo di apertura per salti oltre lo stop. Dopo queste uscite si attende un cambio di direzione a 15 minuti prima di rientrare.

**Controlli e limiti.** Ricontrollati i 71 checksum locali e l’aggregazione OHLCV. Riprodotti i tre riferimenti MTF di fase 2. Verificati saldo e prodotto dei fattori per trade, inclusa una seconda ricostruzione delle operazioni ADX long B. Lo storico era già stato esplorato per scegliere la famiglia EMA e il confronto tra varianti avviene a posteriori. La verifica cronologica riduce il rischio di usare dati futuri nella calibrazione, ma resta da confermare su dati nuovi. Restano esclusi funding, liquidazioni e vincoli di esecuzione descritti sotto.

## Fase 2 · Filtri di trend e rotture · 22 dicembre 2026

**EMA 20/50 long con conferma 1H e 4H è l’unica delle 12 nuove configurazioni positiva dal 1° febbraio 2024 a 6 punti base per lato.** Il rendimento cumulato è +7,22% contro +5,67% del long passivo sullo stesso perpetual. Il drawdown massimo è −32,79% contro −67,21%. Rispetto a EMA long senza filtri, le operazioni scendono da 980 a 413.

Il vantaggio è sensibile ai costi. Il pareggio della strategia è a 6,84 punti base per lato, solo 0,84 oltre l’ipotesi centrale. Il 2025 si chiude a −20,88%. Il funding manca per entrambe le alternative e potrebbe cambiare il confronto. Nessuna verifica su dati nuovi.

**EMA + ADX long guida la classifica ponderata** grazie al rendimento del primo periodo (+36,41%). Dal febbraio 2024 perde il 6,32%. Tra le combinazioni long/short, la conferma 1H e 4H ottiene il miglior rendimento recente, pari a −21,63%.

### Risultati ordinati per punteggio

Operazioni, rendimenti per costo e drawdown massimo (DD) si riferiscono al 01/02/2024 – 21/12/2026. I costi in punti base (pb) si applicano per lato. DD, periodo precedente (07/10/2022 – 31/01/2024), intero campione e punteggio usano 6 pb. Il punteggio combina i CAGR con pesi 30% prima e 70% dopo. EMA base ripete il controllo della fase 1B.

| Strategia | Direzione | Operazioni | Lordo | 3 pb | 6 pb | 10 pb | DD | Prima | Intero | Punteggio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| EMA + ADX | Long | 577 | +87,22% | +32,44% | −6,32% | −40,95% | −42,04% | +36,41% | +27,79% | +6,39% |
| EMA + 1H/4H | Long | 413 | +76,00% | +37,37% | +7,22% | −22,95% | −32,79% | +11,29% | +19,32% | +4,24% |
| EMA + 1H/4H | Long/short | 831 | +112,41% | +29,02% | −21,63% | −59,69% | −56,73% | −14,84% | −33,26% | −9,10% |
| EMA base | Long | 980 | +58,67% | −11,87% | −51,05% | −77,65% | −64,95% | +15,06% | −43,68% | −11,97% |
| EMA + 1H/4H | Short | 418 | +20,69% | −6,08% | −26,91% | −47,68% | −52,28% | −23,48% | −44,07% | −12,71% |
| EMA + ADX | Long/short | 1220 | +63,37% | −21,44% | −62,22% | −85,77% | −73,04% | −7,89% | −65,16% | −21,84% |
| Supertrend | Long | 1177 | +49,19% | −26,37% | −63,66% | −85,83% | −78,51% | −13,92% | −68,72% | −23,92% |
| EMA + ADX | Short | 643 | −12,74% | −40,68% | −59,68% | −75,90% | −70,67% | −32,48% | −72,74% | −26,61% |
| EMA base | Short | 981 | +7,50% | −40,33% | −66,88% | −84,89% | −76,69% | −52,81% | −84,35% | −35,27% |
| Donchian + volume | Long | 1307 | −36,02% | −70,79% | −86,67% | −95,31% | −89,99% | −29,97% | −90,66% | −42,25% |
| Supertrend | Short | 1178 | +2,36% | −49,52% | −75,10% | −90,30% | −85,20% | −63,92% | −91,01% | −42,89% |
| EMA base | Long/short | 1961 | +70,57% | −47,41% | −83,79% | −96,62% | −88,85% | −45,70% | −91,19% | −43,83% |
| Donchian + volume | Short | 1321 | −38,04% | −71,96% | −87,31% | −95,59% | −89,38% | −74,05% | −96,66% | −54,96% |
| Supertrend | Long/short | 2355 | +52,71% | −62,83% | −90,95% | −98,63% | −95,09% | −68,94% | −97,19% | −57,16% |
| Donchian + volume | Long/short | 2628 | −60,36% | −91,81% | −98,31% | −99,79% | −98,56% | −81,83% | −99,69% | −74,71% |

### Stabilità del periodo recente a 6 pb per lato

Ogni finestra riparte senza posizioni, con gli indicatori già inizializzati. L’eventuale chiusura a fine anno può cambiare il risultato rispetto alla simulazione continua.

| Strategia | Direzione | 2024 dal 1° febbraio | 2025 | 2026 fino al 21 dicembre |
|---|---|---:|---:|---:|
| EMA + ADX | Long | +44,55% | −26,02% | −12,40% |
| EMA + 1H/4H | Long | +26,56% | −20,88% | +7,07% |
| EMA + 1H/4H | Long/short | −8,25% | −35,74% | +32,91% |
| EMA base | Long | +12,37% | −31,85% | −36,09% |
| EMA + 1H/4H | Short | −27,51% | −18,78% | +24,13% |
| EMA + ADX | Long/short | −33,40% | −46,07% | +4,93% |
| Supertrend | Long | +13,79% | −47,60% | −39,05% |
| EMA + ADX | Short | −53,93% | −27,10% | +19,78% |
| EMA base | Short | −52,28% | −32,64% | +2,78% |
| Donchian + volume | Long | −24,32% | −57,25% | −58,80% |
| Supertrend | Short | −52,81% | −48,95% | +3,09% |
| EMA base | Long/short | −46,37% | −54,09% | −34,31% |
| Donchian + volume | Short | −58,78% | −32,77% | −53,63% |
| Supertrend | Long/short | −46,30% | −73,25% | −37,17% |
| Donchian + volume | Long/short | −68,81% | −71,25% | −80,90% |

### Regole e controlli F2

Stessi dati, finestre, dimensionamento e limiti della fase 1B. Per ogni quarto d’ora UTC si usano anche il massimo, il minimo e la somma dei volumi in BTC dei 15 minuti. Segnali alla chiusura, esecuzione all’apertura successiva. Le inversioni pagano uscita e nuovo ingresso. Parametri fissi senza ottimizzazione.

- **EMA + ADX.** Si entra nella direzione EMA 20/50 a 15 minuti quando ADX Wilder a 14 periodi supera 25, anche se l’incrocio è già avvenuto.
- **EMA + 1H/4H.** Si entra quando EMA 20/50 a 15 minuti, 1 ora e 4 ore concordano. Si usano solo le ultime barre complete, allineate alla mezzanotte UTC. Entrambi i filtri EMA condizionano solo gli ingressi. Al cambio di direzione delle EMA a 15 minuti si esce comunque, invertendo solo se il filtro lo consente. EMA20 sopra EMA50 indica long, altrimenti short.
- **Donchian + volume.** Chiusura oltre il massimo o sotto il minimo delle precedenti 20 barre con volume superiore a 1,5 volte la media delle stesse 20 barre. Uscita alla chiusura oltre il limite opposto delle precedenti 10 barre anche senza conferma del volume.
- **Supertrend.** Bande sul punto medio tra massimo e minimo ±3 ATR Wilder a 10 periodi. La banda superiore può salire solo se la chiusura precedente era sopra la banda superiore precedente, regola speculare per l’inferiore. Stato iniziale short alla decima barra di riscaldamento. Passaggio long sopra la banda superiore e short sotto l’inferiore, a chiusura.
- **Verifiche.** Ricontrollati i 71 archivi, la corrispondenza delle aperture e chiusure con F1 e il saldo rispetto al prodotto dei rendimenti per operazione. Ripetuto il calcolo EMA long 1H/4H con serie orarie e quadrorarie separate, confermando 413 operazioni, +76,00% lordo e +7,22% dopo i costi.

## Fase 1B · Confronto delle direzioni · 22 dicembre 2026

**Tutte e nove le configurazioni perdono dopo i costi nel periodo recente.** RSI solo long conserva il miglior punteggio. EMA long/short ottiene il lordo più alto, ma effettua 1.961 operazioni complete. Le righe long ripetono i controlli della Fase 1.

Operazioni, lordo, risultati a 3 e 6 punti base per lato e drawdown a 6 punti base si riferiscono al periodo 01/02/2024 – 21/12/2026. Prima indica il campione fino al 31/01/2024. Prima, intero e punteggio usano 6 punti base per lato. Ordine per punteggio sui CAGR con pesi 30% prima e 70% dopo.

| Strategia | Direzione | Operazioni | Lordo | 3 pb | 6 pb | Drawdown max | Prima | Intero | Punteggio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| RSI 14 | Long | 349 | +3,09% | −16,39% | −32,18% | −56,16% | +4,68% | −29,01% | −7,75% |
| EMA 20/50 | Long | 980 | +58,67% | −11,87% | −51,05% | −64,95% | +15,06% | −43,68% | −11,97% |
| RSI 14 | Short | 348 | −27,52% | −41,20% | −52,29% | −64,23% | −61,41% | −81,37% | −31,24% |
| EMA 20/50 | Short | 981 | +7,50% | −40,33% | −66,88% | −76,69% | −52,81% | −84,35% | −35,27% |
| RSI 14 | Long/short | 697 | −25,28% | −50,83% | −67,64% | −71,79% | −59,61% | −86,77% | −37,54% |
| EMA 20/50 | Long/short | 1961 | +70,57% | −47,41% | −83,79% | −88,85% | −45,70% | −91,19% | −43,83% |
| MACD 12/26/9 | Long | 4040 | −36,72% | −94,40% | −99,50% | −99,55% | −81,10% | −99,91% | −80,36% |
| MACD 12/26/9 | Short | 4040 | −57,01% | −96,19% | −99,66% | −99,70% | −92,01% | −99,97% | −85,83% |
| MACD 12/26/9 | Long/short | 8080 | −72,79% | −99,79% | −99,998328% | −99,998348% | −98,49% | −99,999975% | −97,19% |

### Come si passa da +58,67% a −51,05%

EMA solo long, periodo recente. Con 100 USDT iniziali e reinvestimento completo, il capitale simulato senza costi arriva a 158,67 USDT. La media geometrica lorda per ciclo è appena +0,0471%. Il costo ipotizzato è 0,06% in entrata e 0,06% in uscita, circa 0,12% per ciclo.

Per ogni long il fattore di crescita è (prezzo di uscita / prezzo di ingresso) × (1 − costo) / (1 + costo). Su 980 cicli il capitale finale diventa **158,67012 × (0,9994 / 1,0006)^980 = 48,95 USDT**. La differenza include l’effetto del capitale reinvestito. Se lo 0,06% è complessivo, diviso in 0,03% per lato, restano 88,13 USDT. Verificato sia sul saldo aggiornato a ogni operazione sia sul prodotto dei singoli fattori.

### Protocollo delle direzioni

Si applica il protocollo F1 sotto riportato con le seguenti estensioni.

- EMA e MACD utilizzano lo stato opposto al long per lo short. RSI apre short al rientro sotto 70 e chiude al recupero sopra 30. Prima del primo segnale RSI resta liquido.
- Nelle prove a direzione singola il segnale opposto chiude la posizione. Nella prova combinata la chiude e apre quella inversa alla stessa apertura, pagando entrambi i lati. Nessuna posizione simultanea.
- Quantità = capitale / [prezzo di ingresso × (1 + costo)]. Per lo short il profitto è quantità × (ingresso − uscita) meno i costi su entrambi i nozionali. Dimensionamento a 1× all’ingresso, senza ribilanciamento durante il trade. Funding, liquidazioni e margine di mantenimento esclusi. Le perdite prossime al 100% presuppongono che si possano negoziare quantità arbitrariamente piccole.

## Fase 1 · 22 dicembre 2026 · Solo long

**Nessuna delle tre strategie ha guadagnato dopo i costi simulati dal 1° febbraio 2024.** RSI ha perso meno e ha avuto il drawdown più contenuto. EMA ha ottenuto il rendimento lordo più alto, ma le 980 operazioni hanno assorbito il vantaggio. Il MACD ha perso anche a costi zero. Tutti i risultati escludono il funding.

### Classifica da aggiornare nelle prossime fasi

Ordine per punteggio = 30% del rendimento annualizzato composto (CAGR) fino al 31 gennaio 2024 + 70% del CAGR dal 1° febbraio 2024. I pesi sono un’ipotesi di ricerca. Il punteggio serve a confrontare periodi di durata diversa e non rappresenta un rendimento realizzato. La data separa i campioni senza attribuire causalità ai flussi istituzionali.

| ID | Strategia | CAGR prima | CAGR dopo | Punteggio | Rendimento dopo | Rendimento intero campione |
|---|---|---:|---:|---:|---:|---:|
| F1-01 | RSI 14 | +3,53% | −12,58% | **−7,75%** | −32,18% | −29,01% |
| F1-02 | EMA 20/50 | +11,22% | −21,91% | −11,97% | −51,05% | −43,68% |
| F1-03 | MACD 12/26/9 | −71,70% | −84,07% | −80,36% | −99,50% | −99,91% |
| Rif. | Long passivo sul perpetual | +77,38% | +1,93% | +24,56% | +5,67% | +125,38% |

Per aggiungere una fase, conservare gli ID precedenti e aggiungere righe con nuovi ID, regole e data. Se cambiano campione, costi, funding o rischio, ricalcolare anche i riferimenti in una tabella separata.

### Risultati per finestra

Rendimenti cumulati dopo lo 0,06% per lato. Il drawdown massimo misura la perdita dal picco del capitale alle chiusure di 15 minuti. Le operazioni sono cicli completi. Esposizione = quota di barre in posizione.

| Periodo UTC incluso | Strategia | Rendimento | Drawdown max | Operazioni | Vincenti | Esposizione |
|---|---|---:|---:|---:|---:|---:|
| 01/02/2024 – 21/12/2026 | RSI | −32,18% | −56,16% | 349 | 62,8% | 50,4% |
| | EMA | −51,05% | −64,95% | 980 | 25,8% | 51,8% |
| | MACD | −99,50% | −99,55% | 4.040 | 27,5% | 50,0% |
| | Passivo | +5,67% | −67,21% | 1 | 100% | 100% |
| 07/10/2022 – 31/01/2024 | RSI | +4,68% | −20,39% | 160 | 61,3% | 48,4% |
| | EMA | +15,06% | −32,48% | 470 | 23,8% | 50,6% |
| | MACD | −81,10% | −81,63% | 1.819 | 24,2% | 50,4% |
| | Passivo | +113,04% | −27,10% | 1 | 100% | 100% |
| 07/10/2022 – 21/12/2026 | RSI | −29,01% | −56,16% | 509 | 62,3% | 49,8% |
| | EMA | −43,68% | −64,95% | 1.450 | 25,2% | 51,4% |
| | MACD | −99,91% | −99,91% | 5.859 | 26,5% | 50,1% |
| | Passivo | +125,38% | −67,21% | 1 | 100% | 100% |

### Quanto incidono i costi dal 1° febbraio 2024

Un punto base (pb) equivale allo 0,01%. Ogni colonna applica il costo sia in entrata sia in uscita. Il pareggio indica il costo massimo per lato compatibile con un rendimento cumulato pari a zero.

| Strategia | 0 pb | 3 pb | 6 pb | 10 pb | Pareggio |
|---|---:|---:|---:|---:|---:|
| RSI | +3,09% | −16,39% | −32,18% | −48,70% | 0,44 pb |
| EMA | +58,67% | −11,87% | −51,05% | −77,65% | 2,36 pb |
| MACD | −36,72% | −94,40% | −99,50% | −99,98% | Già in perdita |
| Passivo | +5,79% | +5,73% | +5,67% | +5,58% | — |

**La graduatoria dipende dai costi.** A 3 pb EMA precede RSI, a 6 pb l’ordine si inverte. Per la prossima fase vale la pena verificare se un filtro sugli incroci EMA riduce il numero di operazioni mantenendo il rendimento lordo. Validare su nuovi dati prima di trarre conclusioni operative.

### Stabilità per anno

| Strategia | 2022 dal 7 ottobre | 2023 | 2024 intero | 2025 | 2026 fino al 21 dicembre |
|---|---:|---:|---:|---:|---:|
| RSI | −9,13% | +12,51% | +36,56% | −1,32% | −49,48% |
| EMA | −8,31% | +33,47% | +5,65% | −31,85% | −36,09% |
| MACD | −48,74% | −56,79% | −83,38% | −81,36% | −86,35% |
| Passivo | −17,22% | +155,56% | +120,82% | −6,46% | −48,67% |

Ogni anno e ogni finestra ripartono senza posizione con indicatori già inizializzati. Il test continuo attraversa le date di separazione senza chiusure forzate intermedie. Le colonne annuali non si concatenano esattamente.

### Protocollo F1

- **Dati.** Binance USDⓈ-M BTCUSDT perpetual in `datasets/binance-btcusdt-1m/`. Dal 01/10/2022 al 21/12/2026 UTC inclusi. Verificati 71 ZIP contro i rispettivi SHA-256 locali, 2.221.920 minuti consecutivi senza duplicati, orari di chiusura e coerenza OHLC. 148.128 barre complete da 15 minuti, allineate a :00, :15, :30, :45 UTC, usando prima apertura e ultima chiusura. Prime 576 barre riservate all’inizializzazione. SHA-256 della concatenazione dei digest binari degli ZIP ordinati per nome: `04fe0633db47511ec00030458769b134bf310e914b8bcd42e3b2aa0bf7661eb9`.
- **Selezione.** [Gemini, indicatori diffusi nelle criptovalute](https://www.gemini.com/cryptopedia/crypto-indicators-token-metrics-crypto-fear-and-greed-index) e [Fidelity, incroci MACD](https://www.fidelity.com/learning-center/trading-investing/technical-analysis/technical-indicator-guide/ma). Mancano dati rappresentativi sulla frequenza d’uso delle singole regole per BTC a 15 minuti. Le tre configurazioni sono esempi diffusi scelti per il test, senza ottimizzazione sul campione.
- **RSI.** Wilder a 14 periodi. Ingresso quando RSI passa da ≤30 a >30, uscita da ≥70 a <70. Negli altri casi mantiene lo stato. Medie iniziali sui primi 14 cambiamenti, poi coefficiente 1/14. RSI neutro a 50 se entrambe le medie sono nulle.
- **EMA.** Long se EMA20 > EMA50, altrimenti liquido. Per tutte le EMA si usa la prima osservazione come seme e coefficiente 2/(N+1).
- **MACD.** Long se EMA12 − EMA26 supera la propria EMA9, altrimenti liquido.
- **Esecuzione.** Simulazione di ricerca indipendente dal motore di produzione. Segnale sulla chiusura precedente, esecuzione all’apertura successiva. Solo long o liquidità, nessuna leva, capitale interamente reinvestito, chiusura finale all’ultimo close. Passivo sempre long dalla prima apertura. Nessuno stop o obiettivo di prezzo.
- **Costi.** Ipotesi di 5 pb di commissioni più 1 pb di slippage per lato, senza tariffe personalizzate. Quantità = capitale / [apertura × (1 + costo)]. Capitale in uscita = quantità × prezzo × (1 − costo). CAGR = (capitale finale / iniziale) elevato a (365,25 / giorni) meno 1. Verificati il riferimento passivo contro il rapporto dei prezzi e l’effetto dei costi contro il fattore [(1 − costo)/(1 + costo)] elevato al numero di operazioni.
- **Limiti.** Mancano funding, profondità del book, latenza, arrotondamenti e minimi d’ordine. Il funding potrebbe incidere diversamente sul passivo e sulle strategie attive. Il drawdown intrabar può essere maggiore. Risultati storici esplorativi, senza validazione prospettica.
