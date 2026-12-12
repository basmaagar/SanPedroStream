#!/bin/bash
# Runs once, on the first start of an empty PostgreSQL volume.
# One role and one database per service (cahier des charges §9 and §10).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
  CREATE ROLE port_ref  LOGIN PASSWORD '${PORT_REF_PASSWORD}';
  CREATE ROLE metastore LOGIN PASSWORD '${METASTORE_PASSWORD}';
  CREATE ROLE airflow   LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE ROLE mlflow    LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
  CREATE ROLE superset  LOGIN PASSWORD '${SUPERSET_DB_PASSWORD}';
  CREATE ROLE ops       LOGIN PASSWORD '${OPS_PASSWORD}';
  CREATE ROLE idmap     LOGIN PASSWORD '${IDMAP_PASSWORD}';
  CREATE ROLE debezium  LOGIN REPLICATION PASSWORD '${DEBEZIUM_PASSWORD}';

  CREATE DATABASE port_ref  OWNER port_ref;
  CREATE DATABASE metastore OWNER metastore;
  CREATE DATABASE airflow   OWNER airflow;
  CREATE DATABASE mlflow    OWNER mlflow;
  CREATE DATABASE superset  OWNER superset;
  CREATE DATABASE ops       OWNER ops;
  CREATE DATABASE idmap     OWNER idmap;

  -- No database is open to PUBLIC
  REVOKE ALL ON DATABASE port_ref, metastore, airflow, mlflow, superset, ops, idmap FROM PUBLIC;
  GRANT CONNECT ON DATABASE port_ref TO debezium;
EOSQL

# --- Port reference data (source of the CDC stream) ---------------------------
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname port_ref <<-'EOSQL'
  SET ROLE port_ref;
  CREATE TABLE zones (
    zone_id      text PRIMARY KEY,
    zone_type    text NOT NULL CHECK (zone_type IN ('waiting_area', 'anchorage', 'berth')),
    name         text NOT NULL,
    terminal     text,
    port         text CHECK (port IN ('LA', 'LB')),
    capacity     integer NOT NULL CHECK (capacity > 0),
    berth_state  text NOT NULL DEFAULT 'open' CHECK (berth_state IN ('open', 'closed', 'reduced')),
    geometry_wkt text NOT NULL,          -- POLYGON((lon lat, ...)), WGS84
    updated_at   timestamptz NOT NULL DEFAULT now()
  );
  -- Full before-image in UPDATE/DELETE events
  ALTER TABLE zones REPLICA IDENTITY FULL;

  CREATE TABLE vessel_types (
    code        integer PRIMARY KEY,
    label       text NOT NULL,
    group_label text NOT NULL
  );
  INSERT INTO vessel_types (code, label, group_label)
  SELECT c, 'Cargo ' || c, 'cargo' FROM generate_series(70, 79) AS c
  UNION ALL
  SELECT c, 'Tanker ' || c, 'tanker' FROM generate_series(80, 89) AS c;

  CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
  BEGIN NEW.updated_at := now(); RETURN NEW; END $$ LANGUAGE plpgsql;
  CREATE TRIGGER zones_touch BEFORE UPDATE ON zones FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

  CREATE PUBLICATION dbz_zones FOR TABLE zones;
  GRANT USAGE ON SCHEMA public TO debezium;
  GRANT SELECT ON zones TO debezium;
EOSQL

# --- Ops: streaming progress (lag measured by Spark) and active jobs ----------
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname ops <<-'EOSQL'
  SET ROLE ops;
  CREATE TABLE stream_progress (
    job                text NOT NULL,
    space              text NOT NULL,
    version            text NOT NULL,
    query              text NOT NULL,
    batch_id           bigint NOT NULL,
    batch_time         timestamptz NOT NULL,
    input_rows_per_sec double precision,
    avg_offsets_behind double precision,
    max_offsets_behind double precision,
    recorded_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job, space, version, query, batch_id)
  );
  CREATE INDEX stream_progress_recent ON stream_progress (space, version, recorded_at DESC);

  -- A job with no progress for 2 minutes is considered dead
  CREATE VIEW active_jobs AS
  SELECT job, space, version, max(recorded_at) AS last_seen,
         max(recorded_at) > now() - interval '2 minutes' AS alive
  FROM stream_progress GROUP BY job, space, version;
EOSQL

# --- Id map: hash -> identifier, operator access only -------------------------
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname idmap <<-'EOSQL'
  SET ROLE idmap;
  CREATE TABLE vessel_idmap (
    id_hash    text PRIMARY KEY,
    id_kind    text NOT NULL CHECK (id_kind IN ('mmsi', 'imo', 'name', 'callsign')),
    id_value   text NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT now()
  );
EOSQL

echo "PostgreSQL init done."
