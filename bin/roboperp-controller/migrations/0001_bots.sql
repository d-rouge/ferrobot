-- Owned by the controller. The role of the bots has no access to this schema:
-- it will also hold the encrypted exchange keys.
CREATE TABLE controller.bots (
    -- Assigned by the panel and passed unchanged to the process as its bot name.
    bot_id     text COLLATE "C" PRIMARY KEY CHECK (bot_id ~ '^[0-9a-f]{32}$'),
    owner_id   text COLLATE "C" NOT NULL CHECK (owner_id ~ '^[0-9a-f]{32}$'),
    revision   bigint NOT NULL CHECK (revision > 0),
    settings   jsonb NOT NULL,
    -- Start event derived from the settings and the venue rules. A restart
    -- sends it again as it is. json keeps its text unchanged.
    launch     json NOT NULL,
    -- What the user asked for. The controller restores it when it restarts.
    desired    text NOT NULL CHECK (desired IN ('running', 'paused', 'stopped')),
    -- Set when the controller gave up. Only a new start or stop clears it.
    failure    text,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX bots_by_owner ON controller.bots (owner_id, bot_id);
