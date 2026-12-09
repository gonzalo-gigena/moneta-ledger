-- Least-privilege group roles, one per process role (PLAN A16). NOLOGIN: deploy creates the login
-- users and grants them one of these, e.g.
--   CREATE ROLE moneta_processor_app LOGIN PASSWORD '…' IN ROLE moneta_processor;
-- `migrate` keeps running as the owner (CREATE EXTENSION needs it).
-- Roles are cluster-wide, so create them only if another database already did.
DO $$
DECLARE r text;
BEGIN
  FOREACH r IN ARRAY ARRAY['moneta_processor', 'moneta_dispersions', 'moneta_gateway'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
  END LOOP;
END $$;

-- processor: applies the log (PLAN §3.3). Grants on the partitioned parent cover its partitions.
GRANT SELECT, INSERT, UPDATE, DELETE ON processors TO moneta_processor;
GRANT SELECT, UPDATE ON partition_state TO moneta_processor;
GRANT SELECT, INSERT ON transactions, conflictos TO moneta_processor;
GRANT SELECT, INSERT, UPDATE ON dispersions, carries TO moneta_processor;
GRANT SELECT, INSERT ON payouts TO moneta_processor;
GRANT USAGE ON SCHEMA partman TO moneta_processor;                  -- future-partition gauge
GRANT SELECT ON ALL TABLES IN SCHEMA partman TO moneta_processor;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA partman TO moneta_processor;

-- dispersions: payout worker (PLAN §3.5); its cortes and resolutions go through Kafka.
GRANT SELECT ON dispersions, partition_state TO moneta_dispersions;
GRANT SELECT, UPDATE ON payouts TO moneta_dispersions;

-- gateway: reads only (replicas and the primary fallback).
GRANT SELECT ON transactions, dispersions, carries, payouts, partition_state TO moneta_gateway;
