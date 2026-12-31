# Bot controller

`roboperp-controller` runs one `roboperp-bot` process per bot: paper bots on
public Lighter data, and bots that trade on Hyperliquid testnet. It is the only
component that starts or stops them. It has no mainnet mode, and refuses mainnet
accounts and bots. It also runs the [backtests](#backtests) of the panel.

The panel owns users and bot settings. The controller owns what each bot should
be doing (running, paused, stopped), its process and its results.

## Setup

It uses the [execution database](../README.md#execution-database), in its own
`controller` schema.

1. Create the schema with a role that may create objects. Repeat after each
   upgrade. `ROBOPER_DATABASE_MIGRATION_URL_FILE` is accepted too.

   ```bash
   ROBOPER_DATABASE_MIGRATION_URL='postgres://owner@127.0.0.1:5432/ferrobot' roboperp-controller migrate
   ```

   This also updates the schema of the bots.
2. Apply [the bots' roles](../deploy/postgres-roles.sql) and [the controller's
   role](../deploy/postgres-controller-role.sql) with the same role, and create a
   login in `roboperp_controller`. Never use the bots' login. Repeat after an
   upgrade that adds a table.
3. Create the token that the panel will present, 32 characters or more:
   `openssl rand -hex 32`.
4. Start it:

   ```bash
   ROBOPER_CONTROLLER_DATABASE_URL='postgres://controller@127.0.0.1:5432/ferrobot' \
   ROBOPER_CONTROLLER_TOKEN_FILE=/path/to/token \
     roboperp-controller --state-dir /var/lib/roboperp-controller
   ```

   Both secrets accept the plain or the `_FILE` form. Other options:
   `--listen` (default `127.0.0.1:8090`), `--bot` (default the `roboperp-bot`
   next to the controller), `--max-lighter-bots` (default 10), and for backtests
   `--backtest-jobs` (at once, 0 to 2, default 1), `--backtest-memory-mib` (for
   each, default 1024), `--backtest-dir` (default `STATE_DIR/backtests`).

With Docker, put `database-url` and `token` in `secrets/controller/`, readable
by UID 10001, and run `docker compose --profile controller up -d controller`.
Docker restarts the controller, and the controller brings the bots back.

### Exchange bots

Without these two secrets the controller runs paper bots only. Each accepts the
plain or the `_FILE` form, and one without the other is an error.

| Variable | Content |
| --- | --- |
| `ROBOPER_CONTROLLER_KEY` | Master key that encrypts the API keys: `openssl rand -hex 32` |
| `ROBOPER_BOT_DATABASE_URL` | Execution database, with a login in `roboperp_bot` |

**Keep a copy of the master key apart from the database backups.** Without it the
saved API keys are lost, and with both anyone can read them. The controller
refuses to start with a master key that did not encrypt the saved ones. There is
no tool to change it: remove the API keys, change it, add them again.

With Docker, put `key` and `bot-database-url` in `secrets/controller/` too and
add the second file:

```bash
docker compose -f compose.yaml -f compose.testnet.yaml --profile controller up -d controller
```

`--max-hyperliquid-bots` is 3 by default and 4 at most, see [below](#exchange-bots-1).
`--hyperliquid-testnet-url` points to another address of the testnet API. To try
everything without an account, run the simulated venue of the tests and pass
`--hyperliquid-testnet-url http://127.0.0.1:8091`:

```bash
cargo run -p roboperp-controller --example fake-hyperliquid
```

Traffic is plain HTTP with a bearer token. Keep it on the loopback interface or
a private network.

## Behaviour

- **Restart.** A bot that exits, or whose loop makes no progress for 30 seconds,
  is restarted alone from its saved state, after 5 seconds and then twice as
  long each time up to 5 minutes. After 8 failures in a row the bot becomes
  `failed` and stays stopped until the user starts it. Ten minutes without a
  failure clear the count.
- **Pause.** The bot opens no new position and still manages the open one. The
  choice is saved before it is applied and holds after every restart.
- **Stop.** The process ends. An open simulated position stays in the saved
  state and nobody watches it until the next start.
- **Controller restart.** Bots stop with the controller, also when it is killed.
  Those that were running or paused start again with it.
- **Lighter limits.** Lighter allows 50 WebSocket connections and 60 requests a
  minute [per IP address](https://docs.lighter.xyz/developers/reference/rate-limits.md).
  Each bot holds one connection, and launches are 6 seconds apart. A start over
  `--max-lighter-bots` is refused. Other programs behind the same address are
  not counted.
- **Files.** `STATE_DIR/BOT_ID/state.json` is the ledger of a paper bot and the
  source of its results. Back it up: it is not in the database. Exchange bots keep
  theirs in the database.

### Exchange bots

- **Accounts and keys.** A user saves the public address of a testnet account and
  the private key of an API wallet for each bot. The controller derives the
  wallet's address, asks Hyperliquid whether that account approved it, and refuses
  the key otherwise. It also refuses the key of the account itself, which could
  withdraw. No answer, log or error ever contains a key.
- **Where a key is.** Encrypted (XChaCha20-Poly1305, bound to its owner, account
  and wallet) in the `controller` schema, which the bots' role cannot read. At
  each launch the controller decrypts the one key of that bot and writes it to the
  standard input of its process: never in arguments, environment or files.
- **One bot per key, one per market.** The database refuses a second active bot
  with the same key, or on the same market of the same address, whoever owns it.
- **First start.** Always paused. The user resumes it after checking it.
- **After a restart** the bot first reads its orders and position on the exchange,
  and opens nothing until they agree with its ledger. A pause holds.
- **Never abandoned.** A position may be open, so the controller keeps restarting
  an exchange bot, at most a minute apart, and never marks it `failed`. An
  exchange that does not answer is not a reason to restart: the bot stays up and
  opens nothing. Only a loop without progress for 3 minutes is.
- **Stop.** The position stays open on the exchange with its stop and target.
  Nobody watches it until the next start. Pause to keep it watched.
- **Fixed after the first start.** Mode, account, market and capital. The key can
  be replaced by stopping the bot and starting it with another.
- **Request limit.** Hyperliquid allows [a weight of 1,200 a minute per IP
  address](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits).
  Controller and bots count together, in `STATE_DIR/hyperliquid-request-budget`.
  A bot spends about 150 a minute and an entry about 300 at once. When less is
  left the entry waits, as long as its candle is the last one. Other programs
  behind the same address are not counted.
- **Daily audit.** After 00:15 UTC the controller runs `roboperp-bot audit daily`
  for each bot that was active on the day just ended, one at a time, with up to 3
  attempts. If the controller is down for a whole day, that day is not audited:
  run the command by hand.

## HTTP API

Every request needs `Authorization: Bearer TOKEN`. The controller trusts the
panel for the identity of the user, and checks again that the bot belongs to the
owner in the path. IDs are 32 lowercase hexadecimal characters. Amounts and
prices are decimal strings, times are RFC 3339 in UTC, fields are camelCase.
Request bodies are at most 16 KiB and unknown fields are refused.

| Request, under `/v1/owners/{ownerId}/bots` | Answer |
| --- | --- |
| `GET` (no suffix) | `{"items": [Bot]}`, the bots started at least once |
| `GET /{botId}` | `Bot` |
| `POST /{botId}/start` | `Bot`. Starts it, also from `stopped` and `failed` |
| `POST /{botId}/pause`, `/resume`, `/stop` | `Bot`. No body |
| `GET /{botId}/results` | `Results` |
| `GET /{botId}/trades?limit=50&before=N` | `{"items": [Trade], "next": N or null}` |
| `GET /{botId}/trades/{tradeId}` | `Trade`, or `404 trade_not_found` |

`GET /v1/markets?mode=paper` returns the markets a bot can trade, read from
Lighter, or from Hyperliquid testnet with `mode=testnet`, at most a minute
earlier, or `502 venue_unavailable`. It never returns an older reading.

```json
{"readAt": "2026-12-31T19:50:00Z", "items": [{"market": "BTC", "maxLeverage": 50}]}
```

Commands return at once with the bot as it is at that moment. Read the bot again
to follow its `state`. Repeating a command is harmless. A bot that was never
started is unknown here: `404 not_found`.

### Accounts

| Request, under `/v1/owners/{ownerId}/accounts` | Answer |
| --- | --- |
| `GET` (no suffix) | `{"enabled": true, "items": [Account]}`. `enabled` is false when the controller runs paper bots only |
| `POST` (no suffix) | `Account`. Body `{"name", "venue": "hyperliquid", "network": "testnet", "address"}` |
| `DELETE /{accountId}` | `{}`. Not while a bot uses it, or has used it |
| `POST /{accountId}/keys` | `Key`. Body `{"label", "secret"}` |
| `DELETE /{accountId}/keys/{keyId}` | `{}`. Not while an active bot uses it |

`Account` has `accountId`, `name`, `venue`, `network`, `address`, `createdAt` and
`keys`. `Key` has `keyId`, `label`, `agentAddress` (public), `createdAt` and
`usedByBot` (the ID of the active bot, or `null`). A key can never be read back. A
user has at most 20 accounts and an account 50 keys.

`GET /v1/owners/{ownerId}/bots/{botId}/audit` returns the last daily audit,
`{"last": {"day", "verdict", "summary"}}`, or `{"last": null}`. Verdicts:
`conforme`, `conforme_con_rilievi`, `non_determinabile`, `non_conforme`.

### Start

`settings` is the panel's `BotSettings`. `revision` is the revision being
started. A paused bot is started again with `resume`, not `start`.

```json
{
  "revision": 3,
  "settings": {
    "name": "Trend BTC", "mode": "paper", "market": "BTC", "capitalUsd": "1000.00",
    "strategy": {"kind": "emaAtrPullback", "entryTimeframe": "5m", "trendTimeframe": "15m",
      "fastPeriod": 20, "slowPeriod": 50, "signalPeriod": 9, "atrPeriod": 14,
      "stopAtrMultiple": 1.2, "takeProfitR": 1.5},
    "risk": {"riskPerTrade": 0.005, "maxDailyLoss": 0.02, "maxDrawdown": 0.05,
      "maxDailyTrades": 4, "leverage": 1}
  }
}
```

An exchange bot has `"mode": "testnet"` and
`"exchange": {"accountId": "...", "keyId": "..."}`. Its first start is paused.

`riskPerTrade`, `maxDailyLoss` and `maxDrawdown` are fractions. The controller
sets no maximum of its own on them: fractions go up to 1, `riskPerTrade` cannot
exceed `maxDailyLoss`, and `leverage` goes up to what Lighter allows on that
market, or Hyperliquid for an exchange bot. It adds the rest: fee, precision and minimum order from Lighter's public
catalogue; 2 basis points of slippage; a cooldown of 2 candles; no entry while
the spread is above 10 basis points or the ATR above 5% of the price.

### Bot

| Field | Meaning |
| --- | --- |
| `botId`, `revision`, `settings` | As last started |
| `desired` | What the user asked for: `running`, `paused`, `stopped` |
| `state` | `starting`, `running`, `paused`, `restarting`, `stopping`, `stopped`, `failed` |
| `entriesAllowed`, `entriesBlockedBy` | Whether the bot could open a position now, and the reason code if not, for example `controller_stop` (paused by the user), `market_data_unavailable` (no fresh prices from Lighter), `daily_loss_limit`. `null` when not running |
| `startedAt` | Start of the current process |
| `lastSeenAt` | Last sign of activity, refreshed every 5 seconds. An older value in `running` or `paused` means that the bot does not answer |
| `restarts` | Automatic restarts since the last start by the user or the controller |
| `lastError` | Why the last process ended badly, in English, for display as detail |

The controller cannot report its own absence: when it does not answer, the panel
shows its bots as unreachable.

### Results

Computed from the ledger that the bot saves, so they are equal while the bot
runs, when it is stopped and after a restart.

| Field | Meaning |
| --- | --- |
| `asOf` | When the bot saved these values, `null` if it never did |
| `capitalUsd` | Starting capital |
| `balanceUsd` | `capitalUsd` + `realizedPnlUsd` |
| `equityUsd` | `balanceUsd` + `unrealizedPnlUsd` |
| `realizedPnlUsd` | Sum of `pnlUsd` over all trades, the open one included |
| `unrealizedPnlUsd` | Result of the open position at `markPrice`, before the exit fee |
| `feesUsd`, `fundingUsd` | Paid so far, already inside the results. Negative funding was received |
| `closedTrades`, `winningTrades` | Counts of closed trades |
| `fundingPending` | A funding payment may still be missing from the totals |
| `position` | `null`, or `tradeId`, `direction` (`long`, `short`), `quantity`, `entryPrice`, `stopPrice`, `targetPrice` (may be `null`), `openedAt`, `markPrice`, `markedAt`, `unrealizedPnlUsd` |

### Trade

Newest first. `number` counts from 1 and never changes. `limit` is between 1 and
200, 50 by default. For the next page pass `next` as `before`.

| Field | Meaning |
| --- | --- |
| `tradeId` | Unique within the bot and never changes, also after restarts. Store it as opaque text and percent-encode it in a path: it contains `:` |
| `number`, `direction` | Position in the history, side |
| `quantity`, `entryPrice`, `stopPrice`, `targetPrice`, `openedAt` | At the opening. `targetPrice` may be `null` |
| `closedAt`, `exitReason` | `null` while open. Reasons: `STOP`, `TARGET`, `STRATEGY`, `RISK`, `EMERGENCY`, `EXTERNAL`, `LIQUIDATION` |
| `exitPrice` | Average of the exits so far, `null` before the first |
| `feesUsd`, `fundingUsd`, `pnlUsd` | `pnlUsd` is net of both. An open trade has already paid its entry fee |
| `executions` | Oldest first: `id`, `kind` (`open`, `reduce`, `close`), `reason` (`SIGNAL` for the opening), `at`, `price`, `quantity`, `feeUsd` |

## Backtests

The panel adds a backtest to a queue in the database. The controller downloads
the history from Lighter, starts `roboperp-bot --mode backtest` on it, and saves
the result in the database. Only one runs at a time by default.

- **Same result as the command line.** `BACKTEST_DIR/studies/OWNER/ID/` keeps the
  job and its data. This repeats it, with the same `result_hash`:

  ```bash
  roboperp-bot --mode backtest --config STUDY/job.json --dataset STUDY
  ```

- **Bots first.** The process has the lowest CPU priority and a memory cap, on
  Linux. One that exceeds the cap fails alone. Downloads use a third of the
  requests that Lighter allows from one address.
- **Duration.** On one core, about 2 seconds for each simulated day of
  EMA/ATR with a 5 minute entry, and 45 MB of memory. The first backtest on a
  period also downloads it: about 3 minutes for 90 days. `BACKTEST_DIR/lighter/`
  keeps the days already downloaded, shared by all users.
- **Interruptions.** `cancel` ends the process and discards partial results. When
  the controller stops, the backtest returns to the queue and starts over, at
  most 3 times. A failed backtest stays failed: send a new one to try again.
- **Model.** 5 minute candles of Lighter, the real hourly funding rates, today's
  taker fee, a spread of 2 basis points with unlimited depth, 2 basis points of
  slippage. A stop and a target reached within the same candle count as a stop.
  The period is made of whole UTC days, at most 366, and ends by yesterday.
- **Strategies.** `emaAtrPullback` with the settings of a bot, and
  `{"kind": "regimeRouter", "stopScale": 1.0}`, which has no paper or live bot.
  Locked experiments with a hidden final period exist only on the
  [command line](../README.md#offline-backtest).

A second machine can take jobs from the same queue. This starts no bot, no API
and needs no token:

```bash
ROBOPER_CONTROLLER_DATABASE_URL='postgres://controller@db/ferrobot' \
  roboperp-controller backtests --backtest-dir /var/lib/roboperp-backtests
```

Each worker needs only its own directory. Set `--backtest-jobs 0` on the
controller to leave all jobs to the others.

| Request, under `/v1/owners/{ownerId}/backtests` | Answer |
| --- | --- |
| `GET ?limit=50&before=BACKTEST_ID` | `{"items": [Backtest], "next": ID or null}`, newest first |
| `PUT /{backtestId}` | `Backtest`. Adds it to the queue. The panel assigns the ID; repeating the same request is harmless |
| `GET /{backtestId}` | `Backtest` |
| `POST /{backtestId}/cancel` | `Backtest`. No body |
| `GET /{backtestId}/report` | `Report`, once `completed` |
| `GET /{backtestId}/trades?limit=50&before=N` | As the trades of a bot, once `completed` |

The body of `PUT` is `settings` of a bot without `mode`, with the period:

```json
{
  "name": "Trend BTC", "market": "BTC", "capitalUsd": "1000.00",
  "strategy": {"kind": "regimeRouter", "stopScale": 1.0},
  "risk": {"riskPerTrade": 0.005, "maxDailyLoss": 0.02, "maxDrawdown": 0.05,
    "maxDailyTrades": 4, "leverage": 1},
  "from": "2026-10-01", "to": "2026-12-30"
}
```

| Field of `Backtest` | Meaning |
| --- | --- |
| `backtestId`, `settings`, `createdAt`, `startedAt`, `finishedAt` | As sent, and its times |
| `state` | `queued`, `preparing` (downloading), `running`, `completed`, `failed`, `cancelled` |
| `progress` | From 0 to 1 within `preparing` or `running`, by simulated date. `null` otherwise |
| `error` | `null`, or `code` and `message` of a failed one: `no_history` (Lighter lacks part of the period), `venue_unavailable`, `data_unusable`, `out_of_memory`, `engine_failed`, `worker_lost` |
| `summary` | `null` until `completed` |

`summary`: `capitalUsd`, `finalEquityUsd`, `netPnlUsd`, `feesUsd` and `fundingUsd`
as amounts; `netReturn`, `marketReturn` (buy and hold), `maxDrawdown`, `exposure`
(share of time in a position) and `winRate` as fractions; `closedTrades`,
`winningTrades`; `profitFactor` and `expectancyR` (mean result of a trade in
multiples of its initial risk). A ratio that cannot be computed, for example
without trades, is `null`. `openAtEnd` says that a position was still open.

`Report`: `curve`, at most 500 points of `at`, `equityUsd`, `drawdown`;
`decisions`, the candles evaluated; `assumptions`; `engineVersion`; and the
hashes `datasetHash`, `experimentHash`, `resultHash`. Two backtests can be
compared fairly when period, capital and `assumptions` are equal.

## Errors

`{"code": "...", "message": "..."}`. Messages are in English.

| Status and code | Meaning |
| --- | --- |
| 400 `invalid_settings` | The message names the problem, for example an unknown market |
| 400 `leverage_above_venue_max` | The body also has `maxLeverage`, the current maximum for this market |
| 400 `invalid_page` | Wrong `limit` or `before` |
| 401 `unauthorized` | Missing or wrong token |
| 404 `not_found` | Unknown bot, another owner's bot, or unknown route |
| 404 `trade_not_found` | The bot has no trade with this ID |
| 409 `stale_revision` | A newer revision was already started |
| 409 `bot_active` | Stop the bot before starting it with other settings |
| 409 `bot_stopping` | Still stopping, try again in a few seconds |
| 409 `bot_stopped` | Pause and resume need an active bot |
| 409 `ledger_conflict` | Mode, account, market and capital cannot change after the first start. Create another bot |
| 409 `connection_limit` | The controller runs as many bots on that venue as it is allowed to |
| 400 `invalid_request` | The body is not what the route expects. It is never quoted |
| 400 `invalid_name`, `invalid_venue`, `invalid_network`, `invalid_address` | Wrong field of an account or key |
| 400 `invalid_key` | Not a private key |
| 400 `account_key_refused` | The key of the account itself. Use an API wallet |
| 400 `key_not_authorized` | The account has not approved this API wallet on testnet |
| 403 `mainnet_disabled` | Mainnet accounts and bots are refused |
| 404 `account_not_found`, `key_not_found` | Unknown, or of another owner |
| 409 `exchange_disabled` | The controller runs paper bots only |
| 409 `account_exists`, `key_exists` | Already saved |
| 409 `account_in_use`, `key_in_use` | A bot uses it |
| 409 `market_in_use` | Another bot trades this market on this account, or was stopped with an open position on it |
| 409 `limit_reached` | Too many accounts or keys |
| 409 `backtest_exists` | The ID already belongs to a backtest with other settings |
| 409 `queue_full` | The owner already has 20 backtests waiting or running |
| 409 `backtest_finished` | Only a waiting or running backtest can be cancelled |
| 409 `backtest_not_completed` | There is no report yet, or there will be none |
| 500 `ledger_unreadable` | The saved results cannot be read. Nothing is guessed |
| 502 `venue_unavailable` | The exchange cannot be read, or its request limit is reached. Try again |
| 503 `database_unavailable` | The controller's database does not answer |

## Not here yet

Mainnet, locked experiments from the panel, and notifications. A `failed` bot is
visible only through its `state`.
