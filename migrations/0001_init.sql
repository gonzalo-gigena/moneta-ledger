-- Moneta ledger schema (PLAN §5).

CREATE TYPE tipo_tx    AS ENUM ('cargo','devolucion','contracargo','reserva_dispersion','reverso_dispersion');
CREATE TYPE estado_tx  AS ENUM ('aplicada','rechazada');
CREATE TYPE estado_dsp AS ENUM ('proyectada','cerrada','omitida','pagada','fallida');  -- 'enviada' is derived from payouts.fase
CREATE TYPE fase_po    AS ENUM ('pendiente','enviada');
CREATE TYPE resol_po   AS ENUM ('pagada','fallida');

CREATE TABLE processors (id uuid PRIMARY KEY, heartbeat_at timestamptz NOT NULL) WITH (fillfactor=70);

CREATE TABLE partition_state (
  partition         int PRIMARY KEY CHECK (partition BETWEEN 0 AND 63),
  next_offset       bigint NOT NULL CHECK (next_offset >= 0),
  cerrado_hasta     date   NOT NULL,
  last_procesada_en timestamptz NOT NULL DEFAULT '-infinity',
  owner             uuid,
  lease_until       timestamptz NOT NULL DEFAULT '-infinity'
) WITH (fillfactor=70, vacuum_truncate=false);

-- Today's 01:00 UTC cutoff has not run yet when the system is created.
INSERT INTO partition_state (partition, next_offset, cerrado_hasta)
SELECT p, 0, (now() AT TIME ZONE 'UTC')::date - 1 FROM generate_series(0, 63) p;

-- THE ledger: insert-only. Internal rows (reserve/restore) have estado='aplicada', fe NULL,
-- and monto up to 15 digits (a dispersion can exceed the 12-digit per-transaction limit).
CREATE TABLE transactions (
  company_id             text   NOT NULL CHECK (company_id ~ '^cmp_[A-Za-z0-9]{1,32}$'),
  seq                    bigint NOT NULL CHECK (seq >= 1),
  procesada_en           timestamptz NOT NULL,
  transaction_id         uuid   NOT NULL,
  tipo                   tipo_tx NOT NULL,
  monto_centavos         bigint NOT NULL CHECK (monto_centavos BETWEEN 1 AND 999999999999999),
  estado                 estado_tx NOT NULL,
  motivo                 text,
  saldo_total_resultante bigint NOT NULL,
  ultima_transaccion_id  uuid   NOT NULL,
  fecha_creacion         timestamptz,
  fecha_disponibilidad   date,
  fecha_efectiva         date,
  dispersion_ref         text,
  payload_hash           bytea,
  recibida_en            timestamptz,
  kafka_offset           bigint NOT NULL,
  PRIMARY KEY (company_id, seq, procesada_en),
  CHECK ((tipo IN ('cargo','devolucion','contracargo')) = (fecha_creacion IS NOT NULL)),
  CHECK ((estado = 'aplicada' AND tipo IN ('cargo','devolucion','contracargo')) = (fecha_efectiva IS NOT NULL))
) PARTITION BY RANGE (procesada_en);
CREATE INDEX ON transactions (company_id, fecha_efectiva, seq) WHERE fecha_efectiva IS NOT NULL;  -- report part B
CREATE INDEX ON transactions (transaction_id);                                                   -- dedup + lookup

-- Monthly partitions, 3 future months kept by pg_partman's background worker (PLAN §3.8).
-- No default partition: a missing month fails the insert loudly instead of piling into a catch-all.
CREATE SCHEMA partman;
CREATE EXTENSION pg_partman SCHEMA partman;
SELECT partman.create_parent(
  p_parent_table  => 'public.transactions',
  p_control       => 'procesada_en',
  p_interval      => '1 month',
  p_premake       => 3,
  p_default_table => false);
UPDATE partman.part_config SET infinite_time_partitions = true WHERE parent_table = 'public.transactions';

CREATE TABLE dispersions (
  dispersion_id            text PRIMARY KEY,
  company_id               text NOT NULL,
  partition                smallint NOT NULL,
  fecha                    date NOT NULL,
  estado                   estado_dsp NOT NULL,
  monto_centavos           bigint NOT NULL,
  transacciones            bigint NOT NULL CHECK (transacciones >= 0),
  cargos_en_fecha_centavos bigint NOT NULL DEFAULT 0,
  hasta_seq                bigint,
  prev_fecha               date   NOT NULL DEFAULT '1900-01-01',
  prev_hasta_seq           bigint NOT NULL DEFAULT 0,
  creada_en                timestamptz NOT NULL,
  cerrada_en               timestamptz,
  resuelta_en              timestamptz,
  payout_id                text,
  UNIQUE (company_id, fecha),
  CHECK (estado NOT IN ('cerrada','pagada') OR monto_centavos > 0),
  CHECK ((estado = 'proyectada') = (hasta_seq IS NULL))
) WITH (fillfactor=70, vacuum_truncate=false);
CREATE INDEX ON dispersions (partition, fecha) WHERE estado = 'proyectada';     -- corte loads idle companies
CREATE INDEX ON dispersions (dispersion_id) WHERE estado = 'cerrada';           -- payout claim join

CREATE TABLE carries (
  target text NOT NULL REFERENCES dispersions,
  source text PRIMARY KEY REFERENCES dispersions,   -- a dispersion is carried at most once (flattened)
  at_seq bigint NOT NULL
);
CREATE INDEX ON carries (target);

CREATE TABLE payouts (                  -- processor INSERTs at corte; only the dispersions role UPDATEs
  dispersion_id        text PRIMARY KEY REFERENCES dispersions,
  fase                 fase_po NOT NULL DEFAULT 'pendiente',
  intentos             int NOT NULL DEFAULT 0,      -- POST attempts
  reintentos           int NOT NULL DEFAULT 0,      -- backoff step of the current phase
  enviada_en           timestamptz,
  proximo_intento_en   timestamptz NOT NULL,
  lease_owner          uuid,
  lease_until          timestamptz NOT NULL DEFAULT '-infinity',
  request_body         text,
  ultimo_error         text CHECK (length(ultimo_error) <= 500),
  resolucion_publicada resol_po,
  payout_id            text,           -- latched with the resolution so a re-publish is identical
  resuelta_en          timestamptz
) WITH (fillfactor=70, vacuum_truncate=false);
CREATE INDEX ON payouts (proximo_intento_en);

CREATE TABLE conflictos (
  transaction_id uuid NOT NULL, company_id text NOT NULL, payload_hash bytea NOT NULL,
  recibida_en timestamptz NOT NULL, kafka_offset bigint NOT NULL
);
