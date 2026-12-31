-- Queue and results of the backtests. Any number of workers can take jobs from
-- it, also from another container that shares the backtest directory.
CREATE TABLE controller.backtests (
    -- Assigned by the panel, so that repeating a request creates nothing.
    backtest_id  text COLLATE "C" PRIMARY KEY CHECK (backtest_id ~ '^[0-9a-f]{32}$'),
    owner_id     text COLLATE "C" NOT NULL CHECK (owner_id ~ '^[0-9a-f]{32}$'),
    settings     jsonb NOT NULL,
    -- Input of `roboperp-bot --mode backtest`. The worker adds the dataset
    -- identity. json keeps its text unchanged.
    job          json NOT NULL,
    state        text NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'preparing', 'running', 'completed', 'failed', 'cancelled')),
    progress     double precision NOT NULL DEFAULT 0 CHECK (progress BETWEEN 0 AND 1),
    created_at   timestamptz NOT NULL DEFAULT now(),
    started_at   timestamptz,
    finished_at  timestamptz,
    -- The worker that holds the job. Without a recent heartbeat it is lost and
    -- another one repeats the job from the start.
    worker       text,
    heartbeat_at timestamptz,
    attempts     integer NOT NULL DEFAULT 0,
    error_code   text,
    error        text,
    summary      json,
    report       json,
    -- Oldest first, as the API returns them.
    trades       json,
    CHECK ((state = 'completed') = (summary IS NOT NULL AND report IS NOT NULL AND trades IS NOT NULL)),
    CHECK ((state = 'failed') = (error_code IS NOT NULL))
);
CREATE INDEX backtests_by_owner ON controller.backtests (owner_id, created_at DESC, backtest_id DESC);
CREATE INDEX backtests_waiting ON controller.backtests (created_at, backtest_id)
    WHERE state IN ('queued', 'preparing', 'running');
