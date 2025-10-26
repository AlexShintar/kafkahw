CREATE TABLE IF NOT EXISTS public.customers (
                                                id         SERIAL PRIMARY KEY,
                                                full_name  TEXT NOT NULL,
                                                email      TEXT UNIQUE,
                                                created_at TIMESTAMPTZ DEFAULT now()
);

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'debezium') THEN
    CREATE ROLE debezium LOGIN PASSWORD 'debezium' REPLICATION;
  END IF;
END$$;

GRANT CONNECT ON DATABASE testdb TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

DROP PUBLICATION IF EXISTS dbz_publication;
CREATE PUBLICATION dbz_publication FOR TABLE public.customers;
