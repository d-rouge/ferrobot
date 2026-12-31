-- Least-privilege role for the bot controller. Run it after
-- `roboperp-controller migrate`, with the same migration role, and again after
-- any migration that adds a table. Grant it to a login user, for example:
--   CREATE USER controller PASSWORD '...' IN ROLE roboperp_controller;
-- Never grant it to the user of the bots: they must not read this schema.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'roboperp_controller') THEN
        CREATE ROLE roboperp_controller NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA controller TO roboperp_controller;
GRANT SELECT ON ALL TABLES IN SCHEMA controller TO roboperp_controller;
GRANT INSERT, UPDATE ON controller.bots TO roboperp_controller;
GRANT INSERT, UPDATE ON controller.backtests TO roboperp_controller;
