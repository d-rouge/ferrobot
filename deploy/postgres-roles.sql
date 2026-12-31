-- Least-privilege roles for the execution database. Run it after
-- `roboperp-bot migrate`, with the same migration role, and again after any
-- migration that adds a table. Grant each role to a login user, for example:
--   CREATE USER ferrobot PASSWORD '...' IN ROLE roboperp_bot;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'roboperp_bot') THEN
        CREATE ROLE roboperp_bot NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'roboperp_auditor') THEN
        CREATE ROLE roboperp_auditor NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA bot TO roboperp_bot, roboperp_auditor;
GRANT SELECT ON ALL TABLES IN SCHEMA bot TO roboperp_bot, roboperp_auditor;

-- Append-only evidence.
GRANT INSERT ON
    bot.bot_events, bot.audit_log, bot.audit_candles, bot.audit_venue_history,
    bot.account_risk_daily, bot.strategy_activations
TO roboperp_bot;

GRANT INSERT, UPDATE ON
    bot.bots, bot.execution_leases, bot.bot_execution_scopes,
    bot.risk_states, bot.safety_states
TO roboperp_bot;

GRANT INSERT, UPDATE, DELETE ON
    bot.strategy_checkpoints, bot.account_risk_mutex, bot.account_reservations
TO roboperp_bot;
