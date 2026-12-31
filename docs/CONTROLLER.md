# Bot controller

`roboperp-controller` runs one `roboperp-bot` process per bot, for paper bots on
public Lighter data. It is the only component that starts or stops them. It
holds no exchange key and cannot place a real order.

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

2. Apply [the role](../deploy/postgres-controller-role.sql) with the same role,
   and create a login in `roboperp_controller`. Never use the bots' login.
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
   next to the controller), `--max-lighter-bots` (default 10).

With Docker, put `database-url` and `token` in `secrets/controller/`, readable
by UID 10001, and run `docker compose --profile controller up -d controller`.
Docker restarts the controller, and the controller brings the bots back.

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
- **Files.** `STATE_DIR/BOT_ID/state.json` is the bot's ledger and the source of
  its results. Back it up: it is not in the database.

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

`GET /v1/markets` returns the markets a bot can trade, read from Lighter at most
a minute earlier, or `502 venue_unavailable`. It never returns an older reading.

```json
{"readAt": "2026-12-31T19:50:00Z", "items": [{"market": "BTC", "maxLeverage": 50}]}
```

Commands return at once with the bot as it is at that moment. Read the bot again
to follow its `state`. Repeating a command is harmless. A bot that was never
started is unknown here: `404 not_found`.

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

`riskPerTrade`, `maxDailyLoss` and `maxDrawdown` are fractions. The controller
sets no maximum of its own on them: fractions go up to 1, `riskPerTrade` cannot
exceed `maxDailyLoss`, and `leverage` goes up to what Lighter allows on that
market. It adds the rest: fee, precision and minimum order from Lighter's public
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

### Errors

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
| 409 `ledger_conflict` | Market and capital cannot change after the first start. Create another bot |
| 409 `connection_limit` | The controller runs as many Lighter bots as it is allowed to |
| 500 `ledger_unreadable` | The saved results cannot be read. Nothing is guessed |
| 502 `venue_unavailable` | Lighter's catalogue cannot be read, try again |
| 503 `database_unavailable` | The controller's database does not answer |

## Not here yet

Exchange bots, backtest jobs and notifications. A `failed` bot is visible only
through its `state`.
