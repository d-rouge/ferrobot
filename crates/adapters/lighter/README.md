# Lighter paper trading, account feeds and testnet order management

List active, unfrozen perpetual markets or print three timestamped best bids
and asks. Both networks use public read-only endpoints without credentials.

```sh
cargo run -p lighter --example quotes -- testnet
cargo run -p lighter --example quotes -- testnet BTC-PERP
cargo run -p lighter --example quotes -- mainnet BTC-PERP
```

`Network::markets()` reads `/api/v1/orderBookDetails`. Use the selected
`Perpetual` from that network to open `quotes()`. Market IDs vary by network.
The maximum leverage is rounded down to whole units. Native protection stays disabled in the paper provider. The optional
testnet library exposes individual transactions and a scoped execution client.

Call `next_quote().await` continuously to process heartbeats and book changes.
Each result contains the full displayed depth, best prices first, and the
venue message timestamp in milliseconds. Freshness refers to message time,
not the time each individual order last changed. Messages older than five
seconds or ahead of the local clock by more than the exchange port tolerance
are rejected. A broken nonce chain, invalid book or disconnect discards the
session. Each call allows ten seconds per attempt with up to three retries
after one, two and four seconds. Cancelling a read also drops its session.

## Paper session

Run the included BTC example from the workspace root. It opens a simulated
account, reads one closed candle, reviews the book and exits at EOF.

```sh
cargo run -p roboperp-bot -- --mode paper --provider lighter --listen 127.0.0.1:0 \
  < crates/adapters/lighter/examples/paper.ndjson
```

The regular paper `start` event selects `testnet` or `mainnet`. Both market
fields must use the same canonical symbol, such as `BTC-PERP`. The paper
account gets a `lighter:` prefix for state isolation. Use a separate state
file for each account and network. Match the instrument tick and size
precision. Paper leverage must fit the venue cap. Paper fees and minimum
notional must cover the public taker fee and exchange minimum. The adapter
uses the public schedule at startup. Account discounts are unavailable.
Only the runtime's simulator handles execution. Paper sessions never use the
private account feed. Paper operation never signs or submits exchange orders.

### Automatic paper operation

Run the included EMA/ATR testnet example with one startup event. The example
uses one-minute entry candles, a five-minute trend and 32 bars per window.
The settings exercise the integration and have no performance implication.

```sh
cargo run -p roboperp-bot -- --mode paper --provider lighter --auto \
  --listen 127.0.0.1:0 --state /tmp/lighter-example.json \
  < crates/adapters/lighter/examples/automatic.ndjson
```

The process stays active after EOF. Ctrl+C saves state and shuts down the
session. Reuse the same state file to resume. Keep the default monotonic
clock. Only `pause` and `next_wakeup` commands are accepted after startup.
A parent process can add `--stop-on-eof`, so closing standard input ends the
session, and `--start-paused`, so entries wait for `POST /start`. One process
at a time can use a state file.

- REST history fills the configured entry and trend windows, plus the 5m
  bars needed for protection and funding. Catch-up runs in chronological
  pages of up to 500 bars. Shared intervals are fetched once.
- Startup bars are context only. Each new entry close waits for all required
  intervals and a fresh post-close WebSocket quote. If several closes were
  missed, only the most recent eligible close is considered for entry.
- During exposure the loop reviews fresh book observations at roughly
  one-second intervals. Watchdogs continue while REST calls are pending.
  The paper model still checks protective fills against closed 5m candles.
- If the quote stream stays down, the session reports `lighter_book_unavailable`
  with the connection state and the latest failure cause, and keeps reconnecting, waiting 5 to 60 seconds between rounds. New entries
  and book reviews wait for a fresh book. An error that cannot be retried ends
  the session.
- The oldest missing settlement takes priority. Missing funding is reported
  and retried after a minute. It is never inferred as zero. A missing
  settlement can prevent accounting from becoming current on testnet.
- The state file includes candle history and a growing journal. Monitor disk
  usage during extended sessions.

### Request-driven paper operation

Without `--auto` the WebSocket runs continuously. The CLI dispatches market
events on request. Send one JSON object per line.

```json
{"event":"lighter_candle","timeframe":"5m"}
{"event":"lighter_book","event_id":"book-2"}
{"event":"lighter_funding"}
```

- A candle request reads the latest closed bar and a fresh quote for strategy
  evaluation. Request each required timeframe at its close. The example has
  no strategy. Use `--auto` for strategy warmup and catch-up.
- A book request reviews position risk using the current book. Supply a
  unique event ID for each new review.
- Funding reads the latest hourly settlement. An absent settlement (possible
  on testnet) fails explicitly. This supplies no forward funding forecast.
  Paper accounting uses the existing paper candle price model.
- Pause and wakeup queries are available. Injected prices, signals and
  funding rates are rejected for a Lighter session. Omit `--provider` for the
  existing offline event interface.

The Rust `LighterPaper` provider is bound to a single perpetual and implements
`Provider` and `MarketDataStream`. History accepts 1–500 contiguous bars for
`1m`, `5m`, `15m`, `30m`, `1h`, `4h` and `1d`. Candle subscriptions request
each closed bar over REST and close the channel on missing data. Quotes use
the WebSocket. The venue's funding percentages are converted to signed
fractions of notional, positive when longs pay.

## Private account feed

`Perpetual::account_feed(account_index, token)` creates an independent reader
for the selected network and instrument. Construct `account::ReadToken` with
a pre-generated token in a `secrecy::SecretString` and its actual expiration
as a Unix timestamp in milliseconds. Use a dedicated read-only credential.
The reader checks the supplied deadline and rejects lifetimes above eight
hours. The venue authorizes subscriptions. The reader cannot infer a token's
permissions or generate a replacement. See the [official read-only token
example](https://github.com/elliottech/lighter-python/tree/main/examples/read-only-auth).

Continuously await `next_view()`. The first view requires initial responses
from `user_stats`, `account_all_assets`, `account_all_positions`,
`account_all_orders` and `account_all_trades`. Stats and assets cover the
account. Positions, orders and executions cover the selected perpetual.
Channels update independently. A view is not an atomic exchange snapshot.

- An omitted position in a delta preserves the prior position. An explicit
  zero clears it. An empty initial positions map means flat.
- The order map includes known terminal orders. Filter with `status.active()`
  for working and pending orders. Duplicate trade IDs count once.
- `coverage(order_id)` compares observed fill quantity to the venue's
  cumulative filled amount. Missing fills and fills ahead of an order update
  are visible. A match does not establish full history or reconcile fees.
- A disconnect drops the cached view. Transport failures retry after one,
  two and four seconds. A new generation starts after each handshake.
  The new generation merges REST history with the new WebSocket snapshots.
  Never infer cancellation or resubmit an order solely from its absence.
- Protocol errors and conflicting fills invalidate the session. A collection
  above 16,384 records also ends the session rather than evicting trade IDs.
  Cancelling a read discards the socket. Use `replace_token` before expiry
  or after rejection and wait for fresh snapshots.

### Private history after a gap

The first connection defaults to WebSocket only. Call `request_history()`
before `next_view()` to explicitly request a fresh generation with REST
history, including on the first connection. Reconnects and token rotation
after a successful handshake do this automatically. Active orders come from
the WebSocket. The adapter requests `accountInactiveOrders` and unaggregated
`trades` for the bound account and market, passing the token in a sensitive
Authorization header. Redirects are disabled. The socket continues to process
heartbeats and changes during the reads.

Inspect `AccountView.history` after a generation change.

- `None` means a WebSocket-only view. Otherwise `order_pages` and
  `trade_pages` count the REST pages read for this generation.
- `orders_exhausted` and `trades_exhausted` indicate whether the venue
  stopped returning a cursor. Each series has a separate limit of ten
  pages of up to 100 records. A false flag means truncated history.
  Exhausting a cursor does not prove that the venue retained the entire gap.
- `unresolved_orders` contains previously working order IDs still absent
  from both sources. These IDs survive reconnects within this feed and are
  removed when later evidence arrives. The reader does not persist them
  across process restarts.
- A repeated cursor, malformed page, mismatched account or market, conflicting
  fill or failed page invalidates the entire attempt. The combined history
  read has a 60-second timeout. Order quantities and fills may still disagree
  temporarily. Check `coverage` for each order of interest.

The `account_testnet` example checks BTC-PERP snapshots and both REST cursors
on testnet. It returns an error if either series reaches the pagination cap
with another cursor pending. It requires a private pipe supplying one JSON object with numeric
`account_index`, numeric `expires_at_ms` and string `token`, followed by EOF.
Run `cargo run -p lighter --example account_testnet` with that pipe as stdin.
It refuses interactive token entry and prints only a success message. Keep
credentials out of arguments, shell history, files, trace logs and chat.
The example does not start the bot or place orders.

## Optional testnet execution client

With `testnet-signing`, `execution::TestnetExecution` implements
`exchange_port::ExecutionClient` for one testnet perpetual. Construct it with
the catalog market, signer, process-local key, read token, boxed
`SubmissionJournal`, slippage in basis points and trigger lifetime in
milliseconds. The bot's `lighter-testnet` feature supplies `TestnetJournal`.
The client serializes writes. Use one owner per account and key slot.

- Call `recover` before trading after a restart. Missing terminal evidence or
  missing costs on an IOC preserve the pending attempt. A pending attempt is
  released only when the venue `nextNonce` still equals the reserved nonce and
  complete, exhausted order and trade history shows neither the client order
  nor an orphan fill. A higher nonce proves nothing about execution. Reconcile
  positions, trade IDs and fees before recording settlement. A canceled order
  with zero executed size gives `None` on lookup. Missing orders are ambiguous.
- Use unique canonical decimal client IDs from 1 through 2^48 − 1.
  Supply a fresh quote and sufficient top-level depth. The port carries no
  quote timestamp. The runtime must enforce freshness. `prepare_market`
  requires the requested leverage to be configured already.
- Read account-wide perpetual exposure from the REST account snapshot. The
  adapter derives used margin from equity less available balance, floored
  at zero. Available balance is also the current withdrawable estimate.
  `net_transfers_between(start, end)` reads authenticated deposit, withdrawal
  and L2 transfer history for the bound account, validates USDC asset scope,
  paginates with cursor repetition checks and returns signed external flows.
  The bot's `reserve_entry_risk` checks the account identity before calling
  the common guard. Supply authoritative net transfers when required and
  check the decision and reservation before entry.
- Each protection leg requires its own client ID. Start `monitor_protection`
  with the confirmed pair and a separate account feed. It can submit a
  cancellation after a full exit, a fresh check of the untouched sibling
  and independent confirmation of a flat market. `supervise_protection`
  (`roboperp-bot` re-exports it on `TestnetRuntime`) rebuilds the feed with
  bounded restarts and returns explicit `Closed`, `PartialExit` or `Expired`
  outcomes so the caller replaces protection instead of waiting forever.
  `GuardedTestnet::supervise_checkpoint_protection` reconstructs the pair from
  the durable checkpoint after restart. A partial exit requires a new sizing
  decision. Reading protective fills never cancels orders.
- Account-wide cancellation is unsupported. `cancel_all_orders(Some(symbol))`
  affects all working orders on that market. Funding queries cover at most
  ten pages of 100 payments and invert signed collateral changes.

## Guarded testnet CLI

Build with `cargo build -p roboperp-bot --features lighter-testnet`.
The explicit route is `--mode exchange --provider lighter --testnet`.
Only use it with authorization for testnet writes. **Maintenance can place
or cancel protections and reduce exposure even with entries disabled.**
The default build rejects this route. There is no mainnet execution route.
If set, `BROKER`, `LIGHTER_NETWORK` and `BOT_ID` must match `lighter`,
`testnet` and the configured bot name respectively.

The CLI runs `GuardedTestnet` under a PostgreSQL lease. It starts with entries
paused, reconciles pending transactions and exposure, and waits five seconds
between maintenance cycles. Ctrl+C stops the loop between cycles. Shutdown
does not flatten the account. The [example](../../../bin/roboperp-bot/examples/lighter_testnet_guard.rs)
runs one paused cycle. Use a single owner and a dedicated testnet account.

Supply credentials through a private process environment. Keep secrets out
of command lines, config files, logs and chat. Set `ROBOPER_DATABASE_URL` and the
following variables with the `ROBOPER_LIGHTER_` prefix.

| Suffix | Value |
| --- | --- |
| `CONFIG` | Path to JSON with `bot_name`, `market`, positive `capital`, [`risk`](../../risk-engine/src/lib.rs) and [`portfolio_limits`](../../risk-engine/src/portfolio.rs) for entry |
| `ACCOUNT`, `API_KEY_INDEX` | Canonical decimal account index and testnet API key slot |
| `PUBLIC_KEY`, `PRIVATE_KEY` | Expected public key and process-local testnet API signing key |
| `READ_TOKEN`, `READ_TOKEN_EXPIRES_AT_MS` | Read token and actual expiry in Unix milliseconds |
| `JOURNAL` | Stable, exclusive local submission log path |
| `SLIPPAGE_BPS`, `PROTECTION_LIFETIME_MS` | Optional integer overrides, default 10 and 1800000 |
| `FORECAST` | Path to a trusted, continuously refreshed JSON observation for entries and open risk reviews |

To request one entry, append **both** `--arm --signal FILE`. Supply a fresh
serialized [RiskSignal](../../risk-engine/src/lib.rs) with a unique ID and
the configured market. The CLI checks readiness again, submits through
the shared risk and reservation path, disarms, and reconciles even on
uncertain delivery. A successful entry returns to paused monitoring.
There is no automatic signal replay or environment variable for arming.
On failure inspect the journal and venue before restarting in maintenance
mode. Renew credentials by restarting before token expiry.

The forecast producer must atomically replace the file with a single object
containing `network` (`testnet`), `market` (e.g. `BTC-PERP`), `mark_price`,
`funding_rate` (signed fraction, positive when longs pay), `observed_at_ms`
and `next_settlement_ms` (the next UTC hour). The observation must be at
most 30 seconds old and no later than the review timestamp. Missing, stale
or mismatched inputs fail the review. The CLI cannot authenticate the file's
source. Maintain file permissions and verify the upstream feed independently.

The loopback contract test in `execution::contract_tests` verifies the
`ExecutionClient` surface offline (account state, precision, IOC fill
lookup, protection lifecycle, scoped cancellation, position sync and
emergency stop) without credentials. This interface is experimental and
disabled by default. The matrix keeps `execution = false` pending authorized
end-to-end qualification.
See the [remaining work](../../../docs/LIGHTER-PLAN.md).

## Optional testnet signing and WebSocket submission

The `testnet-signing` feature exposes `signing::TestnetSigner` in the
adapter library. It is off by default. Only the explicitly enabled testnet route loads signing credentials in the bot. The tests use public vectors and an ephemeral key generated in memory.
No account credentials or exchange connection are required.

```sh
cargo test -p lighter --features testnet-signing
cargo clippy -p lighter --features testnet-signing --all-targets -- -D warnings
```

A signer binds the testnet account index, API key index and expected public
key. Verify that binding against the venue before use. The caller must own
the slot exclusively. `sync_nonce()` performs a read-only testnet request
to `nextNonce`. `sign_ioc()` works locally and accepts a process-local
`SecretString` containing the 40-byte API key in hex. It supports perpetual
limit IOC orders only, on chain 300. Supply a unique numeric client index,
positive exact market-grid quantity and price, and a transaction expiration
in Unix milliseconds within ten minutes. IOC order expiry is zero.

Each signing attempt reserves one nonce after validating the order and key.
The reservation survives a signing error. The same instance refuses further
signing until a successful refresh reports a higher counter. An advanced
counter alone proves neither acceptance nor execution. The guard is in
memory and does not coordinate processes.

`SignedTransaction::record()` exposes reconciliation metadata. The signed payload
stays private. Calling `submit(reserve)` consumes the transaction and opens a
dedicated testnet WebSocket. The caller supplies a synchronous callback
that must atomically persist the pending record and reject duplicate
account/key/nonce reservations across restarts. New orders must also reserve
a unique client index. Canceling an order references its existing ID. A callback
error prevents transmission. The adapter checks expiry again after the
callback. The bot library supplies this callback through `TestnetJournal`.

The adapter sends at most one `jsonapi/sendtx` frame. Acknowledgement
requires the matching request ID and transaction hash. A correlated coded
refusal returns `Submission::Rejected`. After a write attempt, timeout,
disconnect or an unrecognized reply yields `ExchangeError::Ambiguous`.
Reconcile pending records on cancellation, ambiguity and restart. Use the
account feed to establish fills even after acknowledgement. The tests use
a loopback WebSocket server and never submit to the venue.

The pinned [df-lighter-core 1.0.1](https://crates.io/crates/df-lighter-core/1.0.1)
dependency is MIT OR Apache-2.0. Only its Rust signing feature is enabled.
It provides transaction encoding, OS randomness and signature verification.
The alternative lighter-sdk 0.1.1 uses dynamic library loading. The selected
implementation has not undergone an independent security review here.
Check the pinned version and rerun interoperability tests on upgrades.
The reference test compares the IOC hash and verifies a public signature
from the crate's `lighter_go.json` vector generated by lighter-go 01933021.
It also checks that changing chain ID invalidates that signature. The
reference chain ID is confined to the test.

## Testnet protections and cancellations

These Rust library calls use the same testnet signer, nonce guard, private
payload and one-shot submission as IOC orders. The [official WebSocket example](https://github.com/elliottech/lighter-python/blob/main/examples/orders/create_modify_cancel_order_ws.py)
illustrates the cancellation transport. The local tests cover the pinned
Rust codec and simulated account messages. Live trigger states and scoped
cancellation still need confirmation on an authorized testnet account.

- `sign_protection` takes a fresh account view and a `Protection` with
  the current mark, trigger, worst execution price, unique client index
  and separate transaction and order expiries in Unix milliseconds.
  The caller supplies and checks freshness of the mark and view.
  The signer derives side and full size from the position, forces reduce-only
  and signs an IOC that fires on the trigger. Order expiry must outlast the
  transaction. No default slippage tolerance is inferred.
- Submit the stop first. Check `ManagementOutcome::Resting` in the account
  feed before adding an optional take profit with a separate nonce and ID.
  Keep both submission records. Call `verify_protection` with both records
  and the same fresh view after each change. Each requested leg must still
  be open, waiting for the mark, unexpired, unfilled and cover the full
  position at the requested prices. The decoder currently expects
  `trigger_status=mark-price`, `trigger_time=0` and `time_in_force=immediate-or-cancel`.
  Missing or pending evidence cannot establish coverage. These are separate
  orders without automatic sibling cancellation. Reconcile residual orders
  and exposure whenever a leg fires, expires or is rejected.
- `sign_cancel` resolves a unique active order using `CancelTarget::Venue`
  or `CancelTarget::Client`. A terminal cancellation may have partial fills.
  If execution wins the race, the journal reports `Filled` with trade IDs.
- `sign_cancel_market` signs a market-scoped cancel-all. This affects **all
  orders on that market**, including protections and orders added after
  the snapshot. It never signs an account-wide cancellation. The initial
  view must have working orders. `MarketTerminal` requires terminal evidence
  for each initial ID, matching trade quantities, no unresolved history IDs
  and no remaining active orders in the supplied view. Inspect every result
  for fills. A clear order book does not establish a flat position.

The journal reads earlier IOC records without an operation field as IOC.
Keep the updated reader when replaying files containing management events.

## Durable testnet recovery

Enable `roboperp-bot/lighter-testnet` to use
`roboperp_bot::lighter_testnet::TestnetJournal` from Rust. Keep a single private, stable log path per
testnet account across all API keys and restarts. Use an existing local
directory with file locking and directory sync support. Protect this
directory against deletion and modification. The file contains order
metadata, transaction hashes and trade IDs. It excludes tokens, signing keys
and signed payloads.

1. Open the journal before signing. Opening takes an exclusive lock and
   replays the file. On a lock, I/O, truncated record or replay error, stop
   and inspect the original file. Never rotate or replace it to clear a lock.
2. Check `pending()`. If clear, sign and pass the signed transaction to the journal's
   `submit` method. It syncs the reservation before sending, then records
   the sequencer reply. A refusal leaves the nonce and client ID reserved.
   If the venue did not consume that nonce, the client stops signing instead
   of reusing it. An internal server error (5xx, 29500) or an exhausted rate
   limit (429, 23000) is not a refusal: the attempt stays pending until step 3
   or 4 resolves it.
   An acknowledgement still requires reconciliation.
3. On restart or uncertain delivery, call `request_history()` on the same
   testnet account and market feed before requesting a fresh view. Pass
   each view to `reconcile` for IOC orders or `reconcile_management` for
   protections and cancellations. A unique terminal order matching the client
   index, side and reduce-only flag with complete quantity coverage records
   settlement. A canceled IOC may have partial fills.
4. If the order stays absent, fills disagree or history is incomplete,
   leave the attempt pending and investigate with the venue. `reconcile`
   never infers cancellation from absence. `release_unexecuted(view,
   next_nonce)` (and `recover`, which reads `nextNonce` itself) releases an
   attempt only when the venue counter still equals the reserved nonce and
   complete history contains neither the client order nor an orphan fill;
   the proof permits that nonce and client ID to be reserved again. A higher
   counter, incomplete history, an acknowledged attempt or any conflicting
   evidence preserves the reservation. Settlement here records order evidence
   only. Fee accounting, position reconciliation and ongoing protection
   monitoring remain separate requirements.

Run the recovery tests offline with
`cargo test -p roboperp-bot --features lighter-testnet --lib lighter_testnet`.
See [the implementation checklist](../../../docs/LIGHTER-PLAN.md).
