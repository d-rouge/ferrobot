# Provider connection review

Review of 2026-12-30 at `4ea83b1`. Scope: the [provider port](crates/exchange-port/src/provider.rs),
the [CLI routing](bin/roboperp-bot/src/providers.rs), the Hyperliquid
[provider](crates/adapters/hyperliquid/src/adapter/provider.rs),
[adapter](crates/adapters/hyperliquid/src/adapter.rs) and
[transport](crates/adapters/hyperliquid/src/transport.rs), and the Lighter
[paper provider](crates/adapters/lighter/src/provider.rs),
[quote stream](crates/adapters/lighter/src/stream.rs) and
[history](crates/adapters/lighter/src/history.rs). Lighter account streams and
signing were not reviewed.

Evidence is the code, plus credential-free reads of public endpoints for PC-01.
No order was sent. Each fix has a regression test that failed before the change.

| ID | Severity | Finding | Status |
| --- | --- | --- | --- |
| PC-01 | High | WebSocket HTTP failures are read as venue rejections | Fixed |
| PC-02 | High | Unclear order replies are reported as definitive or retryable | Fixed |
| PC-03 | High | A short Lighter outage permanently ends the quote stream | Fixed |
| PC-04 | Medium | Unfilled-order proof never succeeds for `BASE-PERP` symbols | Fixed |
| PC-05 | Medium | Funding charges are silently truncated at one page | Fixed |
| PC-06 | Medium | Ledger movements sharing a transaction hash are dropped | Fixed |
| PC-07 | Medium | A failed HTTP fallback loses its error class | Fixed |
| PC-08 | Medium | One failed request ends the Lighter candle stream | Fixed |
| PC-09 | Low | A reconnect requested during a rebuild rebuilds twice | Fixed |
| PC-10 | Low | Signed HTTP requests follow redirects | Fixed |
| PC-11 | Low | `Provider::trade` accepts impossible fill quantities | Fixed |
| PC-12 | Low | A malformed `--mode` silently starts the replay | Fixed |

## PC-01 · WebSocket HTTP failures are read as venue rejections

Hyperliquid reports a server failure on a socket `post` as a bare status line.
A testnet `l2Book` read for an unknown coin returned
`{"type":"error","payload":"500 Internal Server Error"}`. `parse_http_status`
only recognizes text containing `HTTP `, so the reply becomes a venue error:

- a signed action gets a fatal `Http4xx` instead of `Ambiguous`, although the
  venue may have processed it, and the audit records the order as `Rejected`;
- a read is neither retried nor sent to the HTTP fallback.

The bot still marks every failed submission as unknown and reconciles it, so
this did not cause a blind resubmission.

**Fix:** recognize a leading status line. After a signed action, treat only a
4xx other than 429 as definitive.

**Test:** `socket_status_lines_keep_writes_ambiguous_and_reads_recoverable` and `http_status_is_extracted_from_library_messages`.
A socket error to a signed action is now definitive only for a 4xx other than 429.

## PC-02 · Unclear order replies are reported as definitive or retryable

After a signed order is accepted by the transport:

- `execute_ioc` returns `InvalidOrder` for a resting or waiting order and for a
  missing status. The order may be live.
- An unexpected response type returns `MalformedInput`.
- `place_protection_orders` returns a retryable `Protocol` error for a wrong
  status count, a rejection when only one leg was refused, and a retryable
  transport error when the verification read fails.

The port requires `Ambiguous` when a write has no definitive outcome.

**Fix:** return `Ambiguous` in these cases. Keep a rejection when the venue
refused every order in the batch.

**Test:** `unclear_ioc_replies_require_reconciliation` and `partial_protection_responses_are_not_reported_as_success`.

## PC-03 · A short Lighter outage permanently ends the quote stream

The background task stops after four failed attempts (about seven seconds of
backoff), and immediately on a rate limit. The error is then returned forever.
In `--auto` mode `latest_quote()?` ends the session, including the watchdog for
an open paper position.

**Fix:** keep reconnecting with capped backoff while the error is retryable and
report the book as unavailable meanwhile. Stop only on a fatal error.

**Test:** `quotes_resume_after_a_retryable_failure_and_stop_on_a_fatal_one`.
The delay between reconnect rounds grows from 5 to 60 seconds. `quote()` still fails after ten seconds and reports the last cause.

## PC-04 · Unfilled-order proof never succeeds for `BASE-PERP` symbols

`order_definitively_unfilled` compares the venue coin (`BTC`) with
`symbol.market`. The provider's own symbols use `BTC-PERP`, and spot pairs use
`HYPE/USDC` for coins such as `@107`. The answer is then always `false` and an
unfilled intent stays unresolved. The current exchange loop passes `BTC`, so it
is not affected.

**Fix:** compare with the selected venue coin, after validating the symbol.

**Test:** `cancel_order_is_idempotent_and_verifies_the_venue`.
The test covers the perpetual symbol. The spot coin is not covered.

## PC-05 · Funding charges are silently truncated at one page

`funding_charges` sends one `userFunding` request. The venue returns at most
500 rows across all coins. After a long outage on an account with several
positions, later charges are missing, and reconciliation waits for payments
that already happened.

**Fix:** page by time, remove duplicates and fail when a full page cannot be
advanced.

**Test:** `funding_charges_cover_every_page_or_fail`.

## PC-06 · Ledger movements sharing a transaction hash are dropped

`net_transfers_between` removes duplicates by `hash` alone. Two different
movements in one transaction count once, which shifts the daily loss baseline.

**Fix:** use the complete entry as its identity.

**Test:** `net_transfers_sum_deposits_withdrawals_and_transfers_in_the_utc_window`.
Two entries identical in every field, including time and hash, still count once.

## PC-07 · A failed HTTP fallback loses its error class

When the socket and the fallback both fail, `info` returns `Network`. A 429
becomes a transport error rather than a rate limit, and a fatal 4xx becomes
retryable.

**Fix:** keep the HTTP status and add the socket cause to the message where the
body is not parsed.

**Test:** `socket_status_lines_keep_writes_ambiguous_and_reads_recoverable`.

## PC-08 · One failed request ends the Lighter candle stream

`subscribe_candles` asks for each bar one second after its close and stops on
the first error, including a bar that is not published yet. The automatic paper
session uses `history` and is not affected.

**Fix:** retry the same bar with bounded backoff. Stop on a fatal error or when
the budget is exhausted, without skipping a bar.

**Test:** `a_late_bar_is_retried_but_never_replaced`.
A bar is requested up to six times over about 31 seconds.

## PC-09 · A reconnect requested during a rebuild rebuilds twice

A forced reconnect that arrives while the supervisor is waiting to rebuild
stays pending and closes the next socket as soon as it is created.

**Fix:** acknowledge pending requests before publishing the new socket.

**Test:** `a_reconnect_requested_during_a_rebuild_is_not_repeated`.

## PC-10 · Signed HTTP requests follow redirects

The Hyperliquid client uses the default redirect policy, so a 307 or 308 would
send a signed action to another host. The Lighter client already refuses
redirects.

**Fix:** disable redirects.

**Test:** `requests_are_not_forwarded_by_redirects`.
The test uses an `/info` request on the same client.

## PC-11 · `Provider::trade` accepts impossible fill quantities

`trade` checks the execution price but not the quantity. A zero fill or a fill
larger than the order is returned as a normal report.

**Fix:** return `Ambiguous` so that the caller reconciles the order.

**Test:** `impossible_fill_quantities_require_reconciliation`.

## PC-12 · A malformed `--mode` silently starts the replay

`--mode=exchange` and `--mode` without a value fall back to the replay and exit
successfully. With a repeated flag the first value wins. `--provider` already
rejects these forms. `--mode exchange --provider hyperliquid` is refused even
though it names the default venue.

**Fix:** validate `--mode` in the same way and accept the explicit name.

**Test:** `provider_selection_never_falls_back_to_another_venue`.

## Second round

These changes make the first round's rules structural. The shared fault suite
and the new error type exposed PC-13 to PC-15.

### PC-13 · Closing the client turns an order in flight into a refusal

`close()` answered every pending request with `Shutdown`, which order
submission treats as "never sent". The order may already be on the venue.

**Fix:** pending requests fail as `Disconnected`, so the outcome is unknown.
`Shutdown` is reserved for requests refused locally.

**Test:** `closing_with_an_order_in_flight_leaves_its_outcome_unknown`.

### PC-14 · An order can be queued on a socket that is being replaced

After a failed action the Hyperliquid client requests a reconnect but reports
itself connected until the supervisor reacts. The next order could be queued on
the old socket, dropped unsent and reported as unknown.

**Fix:** mark the connection down before requesting the reconnect.

**Test:** the Hyperliquid `write_faults_are_never_reported_as_refusals_or_resent`.

### PC-15 · Lighter server errors and rate limits count as refusals

Any coded error reply released the submission, including an internal server
error (29500, 5xx), after which the sequencer may have accepted the order. A
rate limit reply (23000, 429) also released it. If the venue did not consume
that nonce, the client could not sign again.

**Fix:** keep these attempts pending and let recovery prove the outcome.

**Tests:** `lost_or_uncorrelated_reply_is_ambiguous` and the Lighter
`write_faults_are_never_reported_as_refusals_or_resent`.

### PC-16 · Exchange audit history loses funding coverage at 500 rows

`venue_history` read one funding page and reported no coverage when it was full.

**Fix:** one paging helper serves fills, funding and the ledger. A range that
cannot be covered is still reported as incomplete.

**Tests:** `venue_history_pages_funding_and_flags_an_uncovered_range` and the
unit tests in `adapter/paging.rs`.

### Structural changes

- Order writes return `WriteError::Refused` or `WriteError::Unknown`. A plain
  error does not convert into either, so adapters must decide at each failure.
- `run_write_fault_tests` is mandatory for adapters that submit orders. The
  `faults` entry in `contracts.toml` is enforced by `cargo xtask adapters`.
- `ConnectionDetails` reports `Connecting`, `Live` or `Degraded` with the latest
  failure cause, instead of `websocket_connected`.
- Hyperliquid messages are matched against a table based on its API
  documentation. Other messages are plain refusals and are listed in
  `ConnectionHealth::unrecognized_errors`.
- The Hyperliquid adapter and transport are split by area. The split only moved
  code: a token comparison found no loss and only `mod`, `use` and `impl`
  additions.
- `cargo xtask ci` runs off Linux without `roboperp-mcp` and ends with
  `PARTIAL`, naming the unchecked crate.

### Known limitation

After an ordinary Lighter refusal the client never reuses the nonce. If the
venue did not consume it, signing stops until the state is inspected. The local
fault venue assumes that a refused transaction consumes its nonce. This was not
verified on testnet.

## Reviewed without a finding

- Spot and perpetual catalogs: no duplicate or invalid active market on
  Hyperliquid or Lighter, mainnet and testnet, at the time of the review.
- Lighter candle and funding units match the live mainnet replies. Lighter
  testnet returned no funding rows, so funding stays pending there.
- The Hyperliquid candle stream closes on an unresolved gap by design. The
  exchange loop subscribes again.

## Verification

Run on macOS on 2026-12-30, without credentials or live orders:

- `cargo xtask ci` passed for everything it can run off Linux: 507 tests, the
  corpus and the parity comparison (`gap: 0`). It ends with `PARTIAL` because
  `roboperp-mcp` supports Linux only. That crate was not checked here.
- Clippy and tests with `testnet-signing` and `lighter-testnet` passed.
- PC-13 to PC-15 were reverted in a temporary copy and their tests failed.
- The ignored testnet tests were not run. The behaviour of a real signed
  action during a venue failure is covered only by the local fault venues.
