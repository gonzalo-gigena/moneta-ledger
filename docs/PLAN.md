# Moneta Ledger — Implementation Plan

Companion to [`CONTRACTS.md`](./CONTRACTS.md) (wire formats, ranges, errors). This file is the *how*.
Revision 6. History: rev 2 first senior review (§13), rev 3–4 product decisions (§14), rev 5 Rust/Postgres review (§15), rev 6 implementation notes (§16).

## 1. Key decisions

| # | Decision | Why |
|---|---|---|
| D1 | **Kafka log is the source of order**; a company maps to one partition forever (`xxh3_64(company_id) % 64`); one processor owns a partition. | Arrival order + no lost confirmed txn → durable, ordered, replicated log. |
| D2 | Producer talks **HTTP to our gateway**, not to Kafka. | Refunds need a synchronous answer; validation at the trust boundary. |
| D3 | Gateway answers **202 only after Kafka `acks=all`** (`message.timeout.ms=500`). | The "confirmed" moment (RF 3, min ISR 2). 503 = outcome unknown, resend identical body. |
| D4 | Processor applies **batches of consecutive offsets in offset order** in one DB transaction that stores the next offset. | Order preserved, throughput from batching, effectively-once without 2PC. |
| D5 | **Every DB write transaction first locks the owning row** (`SELECT … FOR UPDATE`), verifies expected state, then writes. | Requested. Stale writers detect it and abort. |
| D6 | `core` is **pure**: decisions and every stored timestamp come from the log, never a clock. | Replay reproduces exactly what clients were told. |
| D7 | **One Postgres primary for all writes + 4 synchronous read replicas**, `synchronous_standby_names='ANY 3 (r1,r2,r3,r4)'`, `synchronous_commit=remote_apply`, Patroni `synchronous_mode: quorum`. **Every replica read is LSN-fenced** (§3.6). | Requested (one write DB, up-to-date replicas). The fence makes freshness exact regardless of Patroni timing; 4-of-ANY-3 absorbs one slow/dead replica without stalling commits. |
| D8 | Money = `i64` centavos; strict two-decimal parsing; `#![deny(clippy::float_arithmetic)]`. | Requested. |
| D9 | **Ledger is the only source of balance.** Rows carry `seq` + `saldo_total_resultante`; dispersion reserve/restore are ledger rows. **No `companies` table.** | Requested. |
| D10 | **Ledger rows are insert-only.** A row's dispersion is *derived* from `(fecha_efectiva, seq)` and dispersion bounds. | Requested. |
| D11 | A dispersion **pays the company's available balance at cutoff**, cut by a `corte` message in the partition. | Requested; cutoff ordered with transactions → exact row set. |
| D12 | Reserve at cutoff, restore on `fallida`, carry failed/non-positive dispersions forward. | A4 confirmed. |
| D13 | Payouts: **GET bank account first, then POST payout**. | Requested. |
| D14 | One binary, three roles: `http`, `processor`, `dispersions`. | Fewest deployables. |

## 2. Architecture

```
               Producer service
                     │ HTTPS JSON (POST /v1/transactions[/lote])
                     ▼
        ┌──────────────────────────┐   GET balance / dispersions / report
        │ moneta http (N stateless)│◄──────────────────────────────── clients
        │  validate → partition →  │
        │  produce(acks=all)       │─────────── LSN-fenced reads ─┐
        │  refund waiter           │◄──┐                          ▼
        └───────────┬──────────────┘   │   ┌──────────────────────────────────┐
                    │                  │   │ primary ── ANY 3 remote_apply ──► r1 r2 r3 r4 │
                    ▼                  │   │ (all writes)                      │
   Kafka  ledger.commands (64 parts) ──┼──►└──────────────▲───────────────────┘
          ledger.refund-decisions ─────┘                  │ lock partition row → insert ledger
                    │                                     │ rows → upsert buckets → offset
                    ▼                                     │
        ┌──────────────────────────┐                      │
        │ moneta processor (M)     │──────────────────────┘
        └──────────────────────────┘
                    ▲ corte / dispersion_resuelta
        ┌───────────┴──────────────┐ 1. GET bank-account  ┌──────────────────┐
        │ moneta dispersions (K)   │─────────────────────►│ Accounts API     │
        │  01:00 cutoff trigger    │ 2. POST/GET payouts  ├──────────────────┤
        │  payout worker           │─────────────────────►│ Payments API     │
        └──────────────────────────┘                      └──────────────────┘
```

## 3. Flows

### 3.1 Ingest (`cargo`, `contracargo`, batch)
1. Validate per CONTRACTS §1 (strict; failure → 4xx, nothing published).
2. `partition = xxh3_64(company_id) % 64`.
3. Produce `transaccion` (`recibida_en`, `monto_centavos`, canonical `payload_hash`) to that partition; await delivery report.
4. 202.

`payload_hash` = xxh3_128 over `(transaction_id bytes, company_id, tipo, monto_centavos, fecha_creacion µs, fecha_disponibilidad)`.
Gateway: idempotent producer; during a broker leader move in-flight timeouts produce short 503 bursts — expected, producer retries.

### 3.2 Refund (synchronous)
1. Register `transaction_id → oneshot::Sender` in a `Mutex<HashMap>`.
2. Steps 1–3 of §3.1.
3. Background task `assign()`s all partitions of `ledger.refund-decisions` from the end (no group) and completes matching senders.
4. Wait up to **950 ms**. Decision → compare `payload_hash` → 200 / 409. Timeout → one fenced read of the row (same hash check) → 200 / 409, else 202 `en_proceso` (A7).

### 3.3 Processor

**How Kafka keeps the order.** Each partition is an append-only log; every message gets the next offset in the order the broker received it. Same key (`company_id`) → same partition → a company's transactions have strictly increasing offsets in arrival order. A batch is offsets `[n, n+k)`; applying it front-to-back and storing `n+k` in the same commit = in-order, exactly-once.

**Identity & liveness.** Each process generates `me = Uuid::new_v4()` at start (never a host/pod name). Every 2 s:
```sql
BEGIN;
SELECT 1 FROM processors WHERE id=$me FOR UPDATE;                -- lock first (insert if absent)
UPDATE processors SET heartbeat_at=now() WHERE id=$me;
COMMIT;
```
`live = count(heartbeat_at > now()-'10s')`, `want = ceil(64 / live)`.

**Claim** (every 2 s, if owning < want):
```sql
BEGIN;
SELECT partition FROM partition_state
 WHERE owner IS NULL OR lease_until < now()
 ORDER BY (owner IS NULL) DESC, partition
 LIMIT $want - $owned FOR UPDATE SKIP LOCKED;
UPDATE partition_state SET owner=$me, lease_until=now()+'15s' WHERE partition = ANY($locked)
 RETURNING partition, next_offset, cerrado_hasta;
COMMIT;
```
**Release** (owning > want): after the in-flight batch, `SELECT … FOR UPDATE; UPDATE … SET owner=NULL, lease_until='-infinity'`.

**Kafka consumer**: one `StreamConsumer`, `assign()` with explicit `Offset::Offset(n)`, `split_partition_queue` per owned partition (main stream still polled for errors), `enable.auto.commit=false`, **`auto.offset.reset=error`** (an offset outside retention halts the partition — never skipped). Halt → `pause()`. After any failure re-`assign()` with the stored offset (no `seek()` — fails on not-yet-fetching partitions).

**Batch loop** (per owned partition):
1. Poll up to **2 000 msgs or 5 ms**.
2. Open the transaction and **lock first**:
   ```sql
   BEGIN;
   SELECT next_offset, owner, cerrado_hasta, last_procesada_en
     FROM partition_state WHERE partition=$p FOR UPDATE;
   -- owner ≠ $me OR next_offset ≠ $batch_start → ROLLBACK, drop partition + cache
   ```
3. Under the lock, on the **primary**:
   - Dedup: `SELECT transaction_id, company_id, payload_hash, estado, motivo, saldo_total_resultante FROM transactions WHERE transaction_id = ANY($ids) AND procesada_en >= now() - '35 days'` (runtime pruning → ≤ 2 partitions) + in-batch `HashSet`.
   - Load state for companies not yet cached: latest ledger row (PK backward scan), `proyectada` buckets, last closed dispersion bounds (default `('-infinity', 0)`), unresolved `cerrada`.
   - If the batch contains `corte(d…D)`: also load **every** company with `WHERE partition=$p AND estado='proyectada' AND fecha <= $D` (index `(partition, fecha)`), so idle companies are closed too.
4. `core::apply(&mut State, &Msg, log_ts) -> Vec<Effect>` in offset order, on clones. Companies iterated via `BTreeMap` (reproducible effect order).
   `procesada_en = GREATEST(msg log_append_ts, last_procesada_en + 1 µs)` — monotonic per partition, from the log.
5. Write:
   ```sql
   INSERT INTO transactions SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::bigint[], $4::tipo_tx[], …);
   INSERT INTO dispersions … ON CONFLICT (company_id, fecha) DO UPDATE
     SET monto_centavos = EXCLUDED.monto_centavos, transacciones = EXCLUDED.transacciones,
         cargos_en_fecha_centavos = EXCLUDED.cargos_en_fecha_centavos, estado = EXCLUDED.estado, …;
     -- ONE absolute row per touched (company, fecha): no "affect row a second time", replay-safe
   INSERT INTO carries …; INSERT INTO payouts …; INSERT INTO conflictos …;
   UPDATE partition_state SET next_offset=$batch_end, cerrado_hasta=$c,
          last_procesada_en=$t, lease_until=now()+'15s' WHERE partition=$p;
   COMMIT;   -- returns after 3 of 4 replicas applied
   ```
6. Swap clones in; publish refund decisions (new ones + stored ones for duplicate refunds).
7. **Any** error, including commit-uncertain ones (connection lost during COMMIT): drop the whole partition cache, re-read `partition_state`, re-`assign()`. Never reuse in-memory state whose commit outcome is unknown.
8. Poison (unparseable, unknown `v`, opposite resolution, `corte.fecha > date(log_append_ts)`, offset out of range) → halt + alert.
9. Idle partition: renew lease every 5 s (lock-then-update).

sqlx: runtime `query` (not `query!`) for UNNEST; enum arrays bound as `text[]` and cast in SQL.

### 3.4 Dispersions — derived membership, no row updates

- `N = cerrado_hasta + 1` — next open date of the partition.
- `fecha_efectiva` of an applied producer row: `cargo` → `fecha_disponibilidad`; `devolucion` (accepted), `contracargo` → `N` (A9). Rejected refunds and internal rows: `NULL`.
- Every closed dispersion `i` (any of `cerrada`, `omitida`, `pagada`, `fallida`) stores `fecha_i`, `hasta_seq_i`, and `prev_fecha`, `prev_hasta_seq` = bounds of the **immediately preceding dispersion of the company with `hasta_seq IS NOT NULL`, whatever its estado** (default `'-infinity'`, `0`; columns `NOT NULL`).

**Membership** of applied producer row `t` in closed dispersion `i`:
```
t.fe ≤ F_i AND t.seq ≤ H_i AND NOT (t.fe ≤ F_prev AND t.seq ≤ H_prev)
```
Proof sketch: `F` strictly increasing, `H` non-decreasing ⇒ sets `D_i = {fe ≤ F_i, seq ≤ H_i}` form a chain; `R_i = D_i \ D_{i−1}` partitions them. Bucketing by `max(fe, N)` equals "first `D_i` covering the row" because every later corte has `F ≥ N`. Carries are safe: `R_o ⊆ D_{j−1}` for any later `j`, so carried rows are never also in `R_j`.

Query shape (index-friendly, used by the report): `R_i = A ∪ B`
- **A** (rows since the previous cut): `company_id=$c AND seq > H_prev AND seq ≤ H_i AND fe ≤ F_i` — PK range scan on `(company_id, seq)`.
- **B** (future-dated rows that came due): for each date `x ∈ (F_prev, F_i]` that has a bucket: `company_id=$c AND fe=$x AND seq ≤ H_prev` — index `(company_id, fecha_efectiva, seq)`.
- Open bucket `fecha = N`: A/B with `H_i = hwm`, `F_i = N`. Open bucket `fecha > N`: B only with `x = fecha`, `H = hwm`.

**Projected aggregates.** One `dispersions` row per `(company, fecha)` in `proyectada`: `monto_centavos`, `transacciones`, `cargos_en_fecha_centavos` (Σ cargos with `fe = fecha`). Bucket = `max(fe, N)`. O(1) reads.

**`corte(D)`** (`D > cerrado_hasta`; dates `d = cerrado_hasta+1 … D` ascending; idempotent):
- For each company with a `proyectada` bucket at `d` (all loaded, §3.3 step 3):
  - `monto > 0` → `cerrada`, `hasta_seq` = company's last seq **before** the reserve row, prev bounds, `cerrada_en = corte.emitido_en`; insert ledger row `reserva_dispersion`; insert `payouts(fase='pendiente')`.
  - `monto ≤ 0` → `omitida` (same bounds); carry into bucket `d+1`.
- `cerrado_hasta = D`.

**Carries** — table `carries(target, source, at_seq)`; `at_seq` = target company's last seq when carried. Carries are **flattened**: carrying `o` into `t` also re-points `o`'s own carries to `t` (one level, chains never grow). API fields `arrastres` / `arrastrada_a` are derived from it.

**Resolutions** (`resuelta_en` from the message):
- `pagada` on `cerrada` → `pagada`, `payout_id`.
- `fallida` on `cerrada` → `fallida`; ledger row `reverso_dispersion`; carry into bucket `N`.
- Same value again → no-op; opposite → poison.

**Refund rule (A1):** `aceptada` iff `saldo_total − monto ≥ 0`.

**Invariants (S4 proptest, with a pure-Rust membership oracle):**
- `saldo_total == Σ monto(proyectada buckets, incl. carries)` always.
- At close: dispersion `monto` == company available balance for `D`.
- Each applied row is in exactly one closed dispersion once its date is closed; oracle(rows) == SQL predicate (S8).
- Σ signed rows of `R_i` + carried chain == dispersion `monto`.

### 3.5 Dispersions role

**Cutoff trigger** (every instance; idempotent): `sleep_until(next 01:00:00.000Z)` → `corte(today)` to all 64 partitions; catch-up every 60 s for partitions whose `cerrado_hasta` is behind. A bad clock cannot close a future date: the processor rejects `corte.fecha > date(log_append_ts)` (`ledger.commands` uses `message.timestamp.type=LogAppendTime`).

**Payout worker** — bank account first, then payment. Each DB step is a short lock-first transaction; no lock across HTTP; backoff = set `proximo_intento_en` and **release the lease** (never sleep while holding it).
```
claim:  BEGIN;
        SELECT p.* FROM payouts p JOIN dispersions d USING (dispersion_id)
         WHERE d.estado='cerrada' AND p.proximo_intento_en<=now() AND p.lease_until<now()
         ORDER BY p.proximo_intento_en LIMIT 32 FOR UPDATE OF p SKIP LOCKED;
        UPDATE payouts SET lease_owner=$me, lease_until=now()+'60s' WHERE dispersion_id = ANY(…);
        COMMIT;
every later step: BEGIN; SELECT … FOR UPDATE; verify lease_owner=$me AND expected fase; UPDATE; COMMIT;

resolucion_publicada IS NOT NULL → re-publish that same value; proximo_intento_en=now()+60s. (Crash after latch.)
fase=pendiente:
  1. GET bank-account → 404/invalid: resolve(fallida) | unavailable: backoff (after 23:00 UTC of fecha → fallida)
  2. build body from that account
  3. lock-first: fase='enviada', request_body, intentos+=1, enviada_en      ← committed before POST
  4. POST → ok: resolve(pagada) | error: resolve(fallida) | unknown: backoff
fase=enviada:
  GET /payouts/{key}: ok→pagada | error→fallida | en_proceso→backoff (alert 6 h)
                      no_encontrado → re-POST stored body byte-for-byte (intentos+=1)
                                      → 400/422 → stays reserved for manual review + page (A12)
resolve(r): lock-first UPDATE resolucion_publicada=r WHERE IS NULL; COMMIT; produce (acks=all).
```

### 3.6 Reads — LSN fence (exact freshness)
Per read request:
1. `SELECT pg_current_wal_lsn()` on the primary (~0.2 ms, no table access).
2. Pick a replica round-robin, run the query wrapped as `… WHERE pg_last_wal_replay_lsn() >= $lsn` (or a preceding check in the same statement). No row/false → next replica → primary.
3. Retry once on SQLSTATE `40001`, `57P01`, `57P04` (replay-conflict cancels), then primary.

With remote_apply ANY 3 of 4, at least 3 replicas pass the fence for every committed batch; the 4th may lag without ever serving stale data. No `pg_stat_replication` polling.

Balance (one round-trip):
```sql
SELECT t.saldo_total_resultante, t.procesada_en, t.ultima_transaccion_id,
       COALESCE((SELECT SUM(cargos_en_fecha_centavos) FROM dispersions d
                 WHERE d.company_id=$1 AND d.estado='proyectada' AND d.fecha > CURRENT_DATE),0)
FROM transactions t WHERE t.company_id=$1 ORDER BY t.seq DESC LIMIT 1;   -- PK backward scan, Merge Append
```
Read role: `plan_cache_mode = force_custom_plan`.

### 3.7 Report (replicas, keyset pages)
1. Snapshot statement: dispersion bounds, `monto`, `transacciones`, `estado`; carried sources with `at_seq ≤ hwm`; `hwm` = `hasta_seq` (closed) or company's latest seq (proyectada).
2. Headers `X-Monto-Total`, `X-Transacciones`, `X-Estado`, `X-Snapshot-Seq`.
3. For each dispersion in the chain (carried first, oldest first): **B pages** (by `fe`, then `seq`), then **A pages** (by `seq`), 10 000 rows each, every page its own short query.
4. Spawned task owns the connection → CSV chunks → `mpsc(4)` → `Body::from_stream`.
5. Resume cursor `<hwm>:<dispersion_id>:<fe|->:<seq>`; headers recomputed from carries with `at_seq ≤ hwm` so totals match on resume.

### 3.8 Postgres operations
- Ledger partitions monthly on `procesada_en`, kept by **`pg_partman`** (`premake=3`, background worker `pg_partman_bgw`, no default partition). Processor exports `moneta_ledger_future_partitions`; alert under 2.
- `vacuum_truncate=false` on `dispersions`, `partition_state`, `payouts` (no AccessExclusive replay on replicas). Ledger partitions are insert-only, so trailing-page truncation does not arise.
- `fillfactor=70` on `dispersions`, `partition_state`, `payouts`, `processors` (HOT updates).
- Primary: `wal_compression=lz4`, `wal_sender_timeout=3s`, TCP keepalives. Patroni: `synchronous_mode: quorum`, `synchronous_node_count: 3`, `loop_wait: 2`, `maximum_lag_on_syncnode: 64MB`.
- Replicas: `hot_standby_feedback=on`, `max_standby_streaming_delay=0`, `recovery_prefetch=try`, RAM sized for hot indexes.

## 4. Capacity

| Item | Value |
|---|---|
| Kafka partitions | 64, fixed; company → partition immutable |
| Postgres | 1 primary (all writes) + 4 synchronous replicas (reads, ANY 3) |
| Processors | ≥ 4, scale to 16 (auto-rebalanced, §3.3) |
| Partition consumer target | ≥ 20 000 tx/s, lag < 200 ms during a single-company 5× burst |
| Postgres connections | Each node allows 300 (`max_connections`). Primary: Σ processors × pool + Σ gateways × pool + dispersions × pool; each replica: Σ gateways × pool. Defaults (`DB_POOL_MAX` overrides): processor 80, gateway 32, dispersions 16. A processor holds about one connection per owned partition, so size it `ceil(64 / processors) + 8` (16 processors → 12; 4 → 24). Example: 4 processors × 24 + 4 gateways × 32 + 2 × 16 = 256 on the primary. |
| Alerts | partition lag > 300 ms; p95 commit per partition > 40 ms; refund 202 rate > 0.1 %; payout `en_proceso` > 6 h; halted partition (and > 3 days); < 2 future ledger partitions |

## 5. Schema

```sql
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
) WITH (fillfactor=70);

-- THE ledger: insert-only. Internal rows (reserve/restore) have estado='aplicada', fe NULL,
-- and monto up to 15 digits (a dispersion can exceed the 12-digit per-transaction limit).
CREATE TABLE transactions (
  company_id             text   NOT NULL CHECK (company_id ~ '^cmp_[A-Za-z0-9]{1,32}$'),
  seq                    bigint NOT NULL CHECK (seq >= 1),
  procesada_en           timestamptz NOT NULL,
  transaction_id         uuid   NOT NULL,      -- producer UUID; internal: uuid v5(dispersion_id || kind)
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
  prev_fecha               date   NOT NULL DEFAULT '-infinity',
  prev_hasta_seq           bigint NOT NULL DEFAULT 0,
  creada_en                timestamptz NOT NULL,
  cerrada_en               timestamptz,
  resuelta_en              timestamptz,
  payout_id                text,
  UNIQUE (company_id, fecha),
  CHECK (estado NOT IN ('cerrada','pagada') OR monto_centavos > 0),
  CHECK ((estado = 'proyectada') = (hasta_seq IS NULL))
) WITH (fillfactor=70);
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
  fase                 fase_po NOT NULL,
  intentos             int NOT NULL DEFAULT 0,
  enviada_en           timestamptz,
  proximo_intento_en   timestamptz NOT NULL,
  lease_owner          uuid,
  lease_until          timestamptz NOT NULL DEFAULT '-infinity',
  request_body         text,
  ultimo_error         text CHECK (length(ultimo_error) <= 500),
  resolucion_publicada resol_po
) WITH (fillfactor=70);
CREATE INDEX ON payouts (proximo_intento_en);

CREATE TABLE conflictos (
  transaction_id uuid NOT NULL, company_id text NOT NULL, payload_hash bytea NOT NULL,
  recibida_en timestamptz NOT NULL, kafka_offset bigint NOT NULL
);
```

No `companies`, no `transaction_ids`, no `pendientes` table. The PK also catches a double-applied `seq` within a partition.

## 6. Latency budget

| Hop | p95 | p99 |
|---|---|---|
| HTTP + validate + produce (`acks=all`, `linger.ms=1`) | 10 ms | 30 ms |
| Consumer fetch + batch window | 5 ms | 10 ms |
| **Queueing behind the in-flight commit of the same partition** | 35 ms | 110 ms |
| Lock + dedup + insert + COMMIT (`remote_apply`, 3rd-fastest of 4) | 30 ms | 90 ms |
| Fenced read on a replica (+ primary LSN probe) | 3 ms | 10 ms |
| **Balance / projected dispersion visible** (req 100 / 500; disp p99 1 000) | **~83 ms** | **~250 ms** |
| **Refund** (+ publish/consume ≈ 15 ms; req ≤ 1 000) | ~100 ms | ~270 ms; cap 950 ms → 202 |

p95 margin is thin; kept by M2 settings and the 40 ms commit alert. S11 records real numbers.

## 7. Failure matrix

| Failure | Behaviour |
|---|---|
| Producer retry / 503 | Dedup by UUID → never applied twice. |
| Processor crash / commit outcome unknown | Cache dropped; new owner (≤ 15 s) resumes at stored offset; deterministic replay. |
| Zombie processor | Locks partition row, sees `owner ≠ me` (per-process UUID) or moved offset → rollback. |
| Stored offset outside Kafka retention | `auto.offset.reset=error` → halt + alert; never skipped. |
| Primary down | Patroni promotes an in-quorum replica (has every commit). Processors pause ~10–30 s; reads continue, fenced at the last WAL position the gateway saw (the primary is asked with a 250 ms bound, `moneta_read_lsn_fallback_total`). |
| One replica dead or slow | ANY 3 of 4 → commits unaffected; fence keeps it from serving stale reads. |
| Two replicas down | Commits stall ≤ `wal_sender_timeout` + `loop_wait` (~5 s) until Patroni shrinks the quorum (A10). |
| Replay-conflict cancel | Read retried once, then primary. |
| Refund decision publish lost | Fenced lookup at 950 ms; else 202. |
| Dispersions down at 01:00 | Any instance sends `corte`; catch-up covers all down. |
| Dispersions bad clock | Future `corte` rejected (log timestamp). |
| Crash after latching a resolution | Claim re-publishes the latched value. |
| Payments timeout / 5xx | `enviada` → GET reconcile; re-POST stored body only after `no_encontrado`. |

## 8. Assumptions

| # | Assumption | Status |
|---|---|---|
| A1 | Refund accepted iff `saldo_total − monto ≥ 0`. | Confirmed |
| A2 | Dispersion pays the available balance at cutoff; membership derived. | Confirmed |
| A3 | `transaction_id` is a UUID unique across services and companies. Dedup window 35 days. | Confirmed |
| A4 | Reserve at cutoff, restore on payout failure. | Confirmed |
| A5 | Arrival (offset) order, in batches. | Confirmed |
| A6 | No company table. | Confirmed |
| A7 | Refund undecided at 950 ms → 202 `en_proceso`. | Confirmed |
| A8 | Producer stops retrying after 7 days. | Confirmed |
| A9 | Debits reduce the next payout immediately. | Confirmed |
| A10 | Losing 2 of 4 replicas at once can stall writes ~5 s until Patroni shrinks the quorum. Accepted: a short write stall beats an async commit. | Assumed (2026-12-08) |
| A11 | **Payments API contract.** Idempotency keys (`dispersion_id`) are honoured for at least 35 days. `GET /payouts/{key}` may lag a POST that is in flight, so `no_encontrado` is not proof the key was never paid. | Assumed (2026-12-08), to confirm with the provider |
| A12 | Because of A11, a stored-body re-POST rejected with 400/422 after `no_encontrado` is **not** resolved `fallida` and carried forward (that could pay twice). The money stays reserved, the payout stays `enviada` on a slow GET loop (5 min → 6 h), and `PayoutManualReview` pages. An operator settles it against the Payments API. A *first* POST rejected with 400/422 still reconciles with GET, as before. | Assumed (2026-12-08) |
| A13 | **All dates are UTC.** "Available on day D" means the UTC date D. The cutoff for D runs at D 01:00 UTC every calendar day: no bank-holiday or SPEI calendar (a holiday payout is left to the Payments API to queue). The processor ignores a `corte` whose log time is before `fecha 01:00Z`, so a fast-clocked dispersions instance cannot close a day early. | Assumed (2026-12-08) |
| A14 | **Recovery targets.** RPO = 0 for acknowledged writes while Kafka still holds them (7-day retention): Postgres can be rebuilt by replaying from the stored offsets. RTO ≤ 1 h. Backups: WAL-G in the Patroni image archives every WAL segment (`archive_timeout` 60 s) and a `backup` job takes a daily base backup of the primary over the replication protocol, keeping 7 full backups; PITR covers that window. Storage is any WAL-G backend (S3/GCS/Azure in production, a shared volume locally); `restore-drill.sh` restores the latest backup + WAL into a scratch directory. A restore older than Kafka retention loses what is not in the backups. After a restore, payouts already sent are reconciled by GET (A11, A12), never re-sent blindly. | Built (2026-12-08); RPO/RTO assumed |
| A16 | **Database roles.** Migration 0002 creates `moneta_processor`, `moneta_dispersions` and `moneta_gateway` (NOLOGIN) with only the grants each role needs; deploy creates one login user per process role in the matching group. `migrate` runs as the owner. `fake-apis` is a cargo feature left out of the production image. | Built (2026-12-08) |
| A15 | **No authentication for now.** The gateway, Kafka and Postgres are reachable only from a trusted private network. Anyone on that network can post transactions, read every company, and write internal `corte`/`dispersion_resuelta` messages to Kafka. Revisit before any untrusted client or shared network. | Assumed (2026-12-08) |

## 9. Code layout (single crate)

```
Cargo.toml
docker-compose.yml        # KRaft ×3; Postgres primary + 4 replicas; Patroni+etcd (needed to test quorum changes)
migrations/0001_init.sql
src/main.rs               # clap: http | processor | dispersions
src/money.rs
src/model.rs              # UUID/ids, enums, flat wire DTOs, validation, Kafka msgs, routing, payload_hash
src/core.rs               # PURE ledger + dispersion state machine; membership oracle
src/db.rs                 # pools, LSN-fenced reads, all SQL (each write fn starts with its FOR UPDATE)
src/processor.rs          # incl. partition maintenance job
src/http.rs
src/dispersions.rs
tests/e2e.rs
```

Also `src/report.rs` (CSV report), `examples/loadgen.rs`, `deploy/` (Patroni image, HAProxy, alert rules). Extra subcommands: `migrate`, `fake-apis`.

Crates: `tokio`, `tokio-stream`, `tokio-util`, `axum`, `tower-http` (request-id), `rdkafka` (bundled librdkafka), `sqlx` (postgres, runtime-tokio, chrono, uuid, migrate), `uuid` (v4, v5), `serde`, `serde_json` (`raw_value`), `chrono`, `reqwest` (json), `xxhash-rust`, `clap`, `tracing`, `tracing-subscriber`, `anyhow`, `metrics` + `metrics-exporter-prometheus`, `mimalloc`. Dev: `proptest`, `wiremock`.

## 10. Steps — model & effort per step

Rule: **Haiku** mechanical, **Sonnet** well-specified features/infra, **Opus** wherever a bug loses money, double-pays, serves stale data, or breaks ordering/replay.

| Step | What | Depends | Model | Effort | Done when |
|---|---|---|---|---|---|
| S1 | Scaffold crate, deps, subcommands, compose (KRaft, Patroni+etcd, primary + 4 replicas) | — | Sonnet 5.5 | medium | `cargo build` green; `pg_stat_replication` shows 4 replicas `quorum` |
| S2 | `money.rs` + validation (UUID, dates, windows, CLABE, `payload_hash`) | S1 | Sonnet 5.5 | high | every forbidden literal tested; proptest round-trip |
| S3 | Migration, routing, Kafka msgs, **frozen `db.rs`/`model.rs` signatures** | S1 | **Opus 5.5** | high | migration applies; signatures reviewed |
| S4 | `core.rs` + membership oracle: apply, refund, dedup, `fe`, buckets, ascending `corte`, prev bounds, reserve/restore rows, flattened carries, resolutions, poison | S2, S3 | **Opus 5.5** | high | §3.4 rules table-tested; invariants proptested (incl. company first seen after several closed dates); replay ⇒ identical state + effects |
| S5 | `processor.rs`: heartbeat, claim/release, partition queues, lock-first batch txn, corte loading, commit-uncertain handling, partition maintenance | S4 | **Opus 5.5** | high | kill -9 → no lost/double rows; zombie aborts; 4→16 instances rebalance; out-of-retention offset halts |
| S6 | `db.rs` reads: LSN fence, retry/fallback, balance, transaction, dispersions | S3 | **Opus 5.5** | high | fence test with a paused replica never returns stale data; `total = disponible + pendiente` |
| S7 | `http.rs` ingest + batch + refund waiter + reads + error extractor | S3, S6 | Sonnet 5.5 | high | 202 only after ack; refund 200/202/409; all error codes |
| S8 | Report: A/B keyset pages, carries by `at_seq`, streaming, resume | S4, S6 | **Opus 5.5** | high | SQL rows == oracle rows; `Σ csv == X-Monto-Total` incl. late rows, future-dated rows, carries, resume of `proyectada`; `EXPLAIN` shows index range scans |
| S9 | `dispersions.rs`: cutoff trigger; payout worker (bank account → payment), leases with owner, latch re-publish | S4 | **Opus 5.5** | high | fakes cover CONTRACTS §8/§9; no POST without prior account fetch; crash after POST / after latch both resolve exactly once |
| S10 | Race & determinism suite | S5, S9 | **Opus 5.5** | high | worker vs lagging processor, opposite resolutions, failover replay, multi-date catch-up, zombie, idle-company corte — all green |
| S11 | e2e + load generator (one company at 5 000 tx/s + 999 background) | S5–S9 | Sonnet 5.5 | medium | functional green; numbers recorded (local hardware is not the SLO) |
| S12 | Ops: Patroni/Postgres parameters (§3.8), alert rules, runbook | S11 | Sonnet 5.5 | medium | parameters in compose/config; alerts defined |
| S13 | README | S12 | Haiku 5.5 | low | runnable from README alone |
| S14 | Final review (Rust + Postgres + architecture) | S13 | Opus 5.5 | high | no open blocker/major |

Parallelism: S2 ∥ S3 → S4 → S5 ∥ S6 ∥ S9; S7 after S6; S8 after S4+S6; S10 after S5+S9.

## 11. Known ceilings (not built)

- One company = one partition consumer (≥ 20 k/s); refunds' ordering forbids splitting.
- One write primary; past its capacity, shard by partition (every write txn already stays inside one partition).
- Balance top-1 merges one row per monthly partition; archive beyond ~36 months.
- No authN/Z: trusted private network assumed (A15).

## 13. Review 1 log (rev 2)
All 24 findings accepted (payouts latch, debits to earliest open, no clock rules, sync replica, lag metric, A7, immutable partitioning, keyset report, dedup retention, no consumer groups, 01:00 trigger, stored POST body, canonical hash, short producer timeout, ascending catch-up, invariants, step models).

## 14. Product decisions (rev 3–4)
A1–A9 confirmed; UUID ids; lock before every write; arrival order in batches; no companies table; derived dispersion membership without row updates; bank account before payment; one write primary + up-to-date read replicas.

## 15. Review 2 log (rev 5) — all accepted
| # | Change |
|---|---|
| B1 | prev bounds `NOT NULL` default `(-infinity, 0)` |
| B2 | `dispersions.partition` + index; corte loads every company with an open bucket |
| B3 | Report as A ∪ B index range scans; partial index predicate literal; `force_custom_plan` |
| B4 | Payout claim keyed on `dispersions.estado='cerrada'`; latched resolutions re-published |
| M1 | Per-read LSN fence; Patroni `quorum` mode; no `pg_stat_replication` polling |
| M2 | 4 replicas, ANY 3; fast failure detection parameters; A10 |
| M3 | State/dedup loaded under the lock from the primary; drop cache on any uncertain error; per-process UUID owner |
| M4 | `processors` heartbeat table; `want = ceil(64/live)`; release surplus |
| M5 | PK `(company_id, seq, procesada_en)`; separate seq index dropped |
| M6 | prev = previous dispersion with `hasta_seq`, any estado (incl. omitida) |
| M7 | Absolute bucket upserts, one row per (company, fecha) per batch |
| M8 | `auto.offset.reset=error` |
| M9 | Replica read retry; `vacuum_truncate=false`; fillfactor; ATTACH PARTITION job |
| M10 | Queueing row in latency budget; commit alert |
| m1 | `transaction_ids` table removed; dedup on ledger 35-day window |
| m2 | Monotonic `procesada_en` from log time; message timestamps in core; `BTreeMap` |
| m3 | `LogAppendTime`; future `corte` is poison |
| m4 | `lease_owner`; backoff releases lease; `intentos` on re-POST |
| m5 | `carries(target, source, at_seq)`, flattened |
| m6 | `/readyz` depends on Kafka only |
| m7 | rdkafka partition queues; re-assign instead of seek |
| m8 | Step models/deps updated; S12 ops step |
| n1/n2 | Contract wording aligned; redundant structures removed |

## 16. Implementation notes (rev 6)
| # | Change from rev 5 | Why |
|---|---|---|
| I1 | One `StreamConsumer` **per owned partition** (`assign` at the stored offset) instead of one consumer + `split_partition_queue`. | Failure handling is "drop the consumer, re-create at the stored offset": no shared-assignment bookkeeping. ≤ 16 consumers per process. |
| I2 | `pg_partman` replaces the hand-written ATTACH job (§3.8). | Existing, maintained tool for exactly this. |
| I3 | "No previous dispersion" bound is `1900-01-01`, not `-infinity` (`prev_fecha` default). | Fits `chrono::NaiveDate`; no row can be dated before it. |
| I4 | `payouts` gains `reintentos` (backoff step), `payout_id`, `resuelta_en` (latched with the resolution). | Exponential backoff per phase; a re-publish is byte-identical. |
| I5 | Replica fence is `pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= $lsn`. | A replica promoted by Patroni is skipped (it is reached through the primary pool). |
| I6 | Carry `at_seq`: omitida → company seq + 1; fallida → seq of the reverse row. Report totals for `proyectada` are summed from the rows ≤ snapshot (one A + one B aggregate per chain member); closed dispersions use the stored amount. Resuming a closed dispersion with a snapshot ≠ `hasta_seq` (it closed since) → 422 `cursor_invalido`. | `Σ csv == X-Monto-Total` holds for every snapshot, including a resume after a corte carried something in. |
| I7 | `/readyz` = Kafka metadata only. | librdkafka reports no position before the first message; a decision missed during start-up is still answered by the fenced lookup. |
| I8 | Poison mid-batch commits the prefix and halts **at** the poison offset; operator skips by moving `next_offset` (README "Runbook"). | Smallest halted window; no message silently skipped. |
