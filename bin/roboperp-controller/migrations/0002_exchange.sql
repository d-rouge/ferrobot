-- Exchange accounts and their encrypted API keys. A composite reference
-- carries the owner everywhere, so the database itself refuses a key, an
-- account or a bot of another user.
CREATE TABLE controller.exchange_accounts (
    account_id text COLLATE "C" PRIMARY KEY CHECK (account_id ~ '^[0-9a-f]{32}$'),
    owner_id   text COLLATE "C" NOT NULL CHECK (owner_id ~ '^[0-9a-f]{32}$'),
    venue      text NOT NULL CHECK (venue = 'hyperliquid'),
    -- Mainnet needs an explicit decision and its own migration.
    network    text NOT NULL CHECK (network = 'testnet'),
    address    text COLLATE "C" NOT NULL CHECK (address ~ '^0x[0-9a-f]{40}$'),
    name       text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 64),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (account_id, owner_id),
    UNIQUE (owner_id, venue, network, address)
);

CREATE TABLE controller.exchange_keys (
    key_id        text COLLATE "C" PRIMARY KEY CHECK (key_id ~ '^[0-9a-f]{32}$'),
    account_id    text COLLATE "C" NOT NULL,
    owner_id      text COLLATE "C" NOT NULL,
    label         text NOT NULL CHECK (char_length(label) BETWEEN 1 AND 64),
    -- Public address of the API wallet. One wallet is stored once: two bots
    -- signing with it would disturb each other's nonces.
    agent_address text COLLATE "C" NOT NULL UNIQUE,
    -- Identifies the master key, without revealing it.
    master_key    text NOT NULL,
    nonce         bytea NOT NULL,
    ciphertext    bytea NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (key_id, account_id, owner_id),
    FOREIGN KEY (account_id, owner_id)
        REFERENCES controller.exchange_accounts (account_id, owner_id)
);
CREATE INDEX exchange_keys_by_account ON controller.exchange_keys (account_id);

ALTER TABLE controller.bots
    ADD COLUMN created_at       timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN account_id       text COLLATE "C",
    ADD COLUMN key_id           text COLLATE "C",
    -- Copied from the account and the settings for the index below.
    ADD COLUMN exchange_address text COLLATE "C",
    ADD COLUMN exchange_market  text COLLATE "C",
    ADD CHECK ((account_id IS NULL) = (exchange_address IS NULL)),
    ADD CHECK ((account_id IS NULL) = (exchange_market IS NULL)),
    ADD CHECK (key_id IS NULL OR account_id IS NOT NULL),
    ADD FOREIGN KEY (account_id, owner_id)
        REFERENCES controller.exchange_accounts (account_id, owner_id),
    ADD FOREIGN KEY (key_id, account_id, owner_id)
        REFERENCES controller.exchange_keys (key_id, account_id, owner_id)
        ON DELETE SET NULL (key_id);

-- One active bot for each key, and for each market of an exchange account.
CREATE UNIQUE INDEX bots_active_key ON controller.bots (key_id) WHERE desired <> 'stopped';
CREATE UNIQUE INDEX bots_active_market ON controller.bots (exchange_address, exchange_market)
    WHERE desired <> 'stopped';
