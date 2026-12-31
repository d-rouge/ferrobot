-- Execution-side state owned by the bots. The schema `bot` is created by the
-- migration command, so the future controller can add its own schema beside it.
--
-- Identifiers use the "C" collation: scope prefixes are read as byte ranges.
-- `now_ms` comes from the caller's clock unless a comment says otherwise.

-- One row per bot. bot_id is the value the operator passes as BOT_ID.
CREATE TABLE bot.bots (
    bot_id                     text COLLATE "C" PRIMARY KEY CHECK (bot_id <> ''),
    -- json, not jsonb: the configuration hash covers the original key order.
    settings                   json,
    description                jsonb,
    network                    text,
    execution_mode             text,
    runtime                    jsonb NOT NULL DEFAULT '{}',
    connection_health          jsonb,
    safety                     jsonb,
    strategy_enabled           boolean,
    allocation_pending_restart boolean,
    started_at                 timestamptz,
    last_seen_at               timestamptz,
    updated_at                 timestamptz
);

CREATE TABLE bot.bot_events (
    id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bot_id  text COLLATE "C" NOT NULL,
    network text NOT NULL,
    mode    text NOT NULL,
    at      timestamptz NOT NULL,
    level   text NOT NULL,
    event   text NOT NULL,
    payload jsonb NOT NULL
);
CREATE INDEX bot_events_by_bot ON bot.bot_events (bot_id, at DESC);

-- The lease and the exchange checkpoint share a row, so a takeover and a
-- checkpoint write can never interleave.
CREATE TABLE bot.execution_leases (
    lease_id              text COLLATE "C" PRIMARY KEY CHECK (lease_id <> ''),
    owner                 text NOT NULL CHECK (owner <> ''),
    epoch                 bigint NOT NULL CHECK (epoch > 0),
    expires_at            timestamptz NOT NULL,
    updated_at            timestamptz NOT NULL,
    checkpoint            jsonb,
    checkpoint_revision   bigint CHECK (checkpoint_revision > 0),
    checkpoint_updated_at timestamptz,
    audit_open_since      timestamptz,
    CHECK ((checkpoint IS NULL) = (checkpoint_revision IS NULL))
);

CREATE TABLE bot.bot_execution_scopes (
    bot_id     text COLLATE "C" PRIMARY KEY,
    scope_id   text COLLATE "C" NOT NULL,
    owner      text NOT NULL,
    epoch      bigint NOT NULL,
    expires_at timestamptz NOT NULL
);

CREATE TABLE bot.risk_states (
    scope_id      text COLLATE "C" PRIMARY KEY CHECK (scope_id <> ''),
    state         jsonb NOT NULL,
    revision      bigint,
    owner         text,
    fencing_epoch bigint,
    updated_at    timestamptz NOT NULL
);

CREATE TABLE bot.safety_states (
    scope_id   text COLLATE "C" PRIMARY KEY CHECK (scope_id <> ''),
    state      jsonb NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE TABLE bot.strategy_activations (
    scope_id      text COLLATE "C" NOT NULL,
    activation_id text COLLATE "C" NOT NULL,
    activation    jsonb NOT NULL,
    PRIMARY KEY (scope_id, activation_id)
);

CREATE TABLE bot.strategy_checkpoints (
    scope_id      text COLLATE "C" NOT NULL,
    activation_id text COLLATE "C" NOT NULL,
    candle_id     text COLLATE "C" NOT NULL,
    candle_open   timestamptz NOT NULL,
    checkpoint    jsonb NOT NULL,
    PRIMARY KEY (scope_id, activation_id, candle_id),
    FOREIGN KEY (scope_id, activation_id) REFERENCES bot.strategy_activations
);

-- Account-wide guard, shared by every bot trading the same exchange account.
CREATE TABLE bot.account_risk_mutex (
    account_key text COLLATE "C" PRIMARY KEY,
    token       text NOT NULL,
    expires_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);

CREATE TABLE bot.account_reservations (
    account_key    text COLLATE "C" NOT NULL,
    reservation_id text COLLATE "C" NOT NULL,
    scope_id       text COLLATE "C" NOT NULL,
    notional_usd   double precision NOT NULL CHECK (notional_usd >= 0),
    margin_usd     double precision NOT NULL CHECK (margin_usd >= 0),
    created_at     timestamptz NOT NULL,
    expires_at     timestamptz NOT NULL,
    PRIMARY KEY (account_key, reservation_id)
);

-- First verified equity of each UTC day. Never updated.
CREATE TABLE bot.account_risk_daily (
    account_key         text COLLATE "C" NOT NULL,
    utc_day             date NOT NULL,
    starting_equity_usd double precision NOT NULL CHECK (starting_equity_usd > 0),
    observed_at         timestamptz NOT NULL,
    verified_at         timestamptz NOT NULL,
    PRIMARY KEY (account_key, utc_day)
);

-- Immutable evidence. `late` marks records recovered after a takeover: they
-- keep their original sequence and stay out of the live sequence.
CREATE TABLE bot.audit_log (
    record_id   text COLLATE "C" PRIMARY KEY,
    late        boolean NOT NULL,
    bot_id      text COLLATE "C" NOT NULL,
    account_ref text COLLATE "C" NOT NULL,
    network     text COLLATE "C" NOT NULL,
    mode        text COLLATE "C" NOT NULL,
    market      text COLLATE "C" NOT NULL,
    seq         bigint NOT NULL CHECK (seq > 0),
    kind        text NOT NULL,
    recorded_at timestamptz NOT NULL,
    gap         jsonb,
    -- Exact validated wire line. It is compared byte for byte on a retry.
    record      text NOT NULL
);
CREATE UNIQUE INDEX audit_log_live_sequence
    ON bot.audit_log (bot_id, account_ref, network, mode, market, seq)
    WHERE NOT late;
CREATE INDEX audit_log_window
    ON bot.audit_log (bot_id, account_ref, network, mode, market, recorded_at);
CREATE INDEX audit_log_gaps ON bot.audit_log (bot_id) WHERE gap IS NOT NULL;

-- First observation of each closed candle. Never updated.
CREATE TABLE bot.audit_candles (
    network     text COLLATE "C" NOT NULL,
    product     text COLLATE "C" NOT NULL,
    market      text COLLATE "C" NOT NULL,
    source      text COLLATE "C" NOT NULL,
    timeframe   text COLLATE "C" NOT NULL,
    open_time   timestamptz NOT NULL,
    close_time  timestamptz NOT NULL,
    observed_at timestamptz NOT NULL,
    open        numeric NOT NULL,
    high        numeric NOT NULL,
    low         numeric NOT NULL,
    close       numeric NOT NULL,
    volume      numeric NOT NULL,
    PRIMARY KEY (network, product, market, source, timeframe, open_time)
);

CREATE TABLE bot.audit_venue_history (
    scope   text COLLATE "C" NOT NULL,
    end_at  timestamptz NOT NULL,
    history jsonb NOT NULL,
    PRIMARY KEY (scope, end_at)
);
