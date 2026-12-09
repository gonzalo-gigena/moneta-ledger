# Moneta Ledger

Tracks each company's balance from its transactions (`cargo`, `devolucion`, `contracargo`) and pays out a daily dispersion at 01:00 UTC.

**About the name.** Romans minted their coins in the temple of Juno *Moneta*, which is where the words *money* and *mint* come from. A *ledger* is the book of record where every movement of money is written down. The core of this system is an insert-only ledger, and every balance and dispersion is derived from it.

Full design: [`docs/PLAN.md`](docs/PLAN.md) (how it works), [`docs/CONTRACTS.md`](docs/CONTRACTS.md) (every wire format and error), [`docs/TESTING.md`](docs/TESTING.md) (test plan and results).

## How it works

![Architecture: producers → http → Kafka → processors → Postgres primary + 4 sync replicas; dispersions → Accounts/Payments APIs](docs/architecture.svg)

One binary that runs in different roles:

| Role | Job |
|---|---|
| `http` | Validates producer requests, writes them to Kafka, answers refunds synchronously, serves reads. |
| `processor` | Applies the ordered Kafka log to Postgres in batches. Run 2 or more; partitions rebalance automatically. |
| `dispersions` | Sends the 01:00 UTC cutoff and runs the payout worker. |
| `migrate` | Applies `migrations/`. |
| `fake-apis` | Local stand-ins for the Accounts and Payments APIs (`--latency-ms N` adds random delay). |

## Run it

Needs Rust ≥ 1.88 and Docker (about 5 GB of RAM for the stack).

```sh
docker compose up -d --build        # Postgres (Patroni, 1 primary + 4 replicas) + HAProxy + Kafka ×3
cargo build --release
set -a; . deploy/local.env; set +a    # connection settings for the compose stack
B=target/release/moneta
$B migrate
$B fake-apis &                                  # :9100
$B processor --metrics-addr 127.0.0.1:9201 &
$B processor --metrics-addr 127.0.0.1:9202 &
$B http      --metrics-addr 127.0.0.1:9200 &    # :8080
$B dispersions --metrics-addr 127.0.0.1:9203 &
curl -s localhost:8080/readyz -o /dev/null -w '%{http_code}\n'   # 200 when ready
```

Connection settings have no defaults, so a deploy missing one fails at start instead of reaching a local stack. Every flag is also an env var (see `--help`); `deploy/local.env` holds the compose values, and the chaos tests expect it loaded too.

**Database users.** In production each role logs in as its own user in the group role from `migrations/0002_roles.sql` (`moneta_processor`, `moneta_dispersions`, `moneta_gateway`); only `migrate` uses the owner. Size pools with `DB_POOL_MAX` (PLAN §4).

**TLS.** Postgres: add `?sslmode=verify-full` (and `sslrootcert=…`) to `DATABASE_URL` / `REPLICA_URLS`. Kafka: any `RDKAFKA_*` env var is passed to librdkafka as a property, e.g. `RDKAFKA_SECURITY_PROTOCOL=SASL_SSL`, `RDKAFKA_SASL_MECHANISM=SCRAM-SHA-512`, `RDKAFKA_SASL_USERNAME`, `RDKAFKA_SASL_PASSWORD`.

Try it:

```sh
NOW=$(date -u +%Y-%m-%dT%H:%M:%S.000Z); D=$(date -u +%Y-%m-%d)
tx() { curl -s -H 'content-type: application/json' localhost:8080/v1/transactions -d "{\"transaction_id\":\"$(uuidgen | tr A-Z a-z)\",\"company_id\":\"cmp_demo\",\"tipo\":\"$1\",\"monto\":\"$2\",\"fecha_creacion\":\"$NOW\",\"fecha_disponibilidad\":\"$D\"}"; echo; }
tx cargo 100.00          # 202 recibida
tx devolucion 30.00      # 200 aceptada, balance 70.00
tx devolucion 500.00     # 200 rechazada, saldo_insuficiente
curl -s localhost:8080/v1/companies/cmp_demo/balance
```

## Test it

```sh
cargo test                                        # unit + property tests, no infrastructure needed
cargo test --test db -- --ignored                 # needs Postgres from the compose stack
scripts/stack.sh                                  # full stack + every role (or the manual steps above); `scripts/stack.sh down` stops it
cargo test --release --test e2e -- --ignored      # needs the full stack running
cargo build --release --examples && \
  cargo test --release --test chaos -- --ignored --test-threads=1   # kills and pauses parts of the stack
cargo run --release --example loadgen -- 1000 30  # 1000 tx/s for 30 s, then checks the ledger
```

CI runs unit, property and database tests on every PR to `main`, and the end-to-end, Kafka-dependent database and chaos suites nightly against the full stack (`.github/workflows/nightly.yml`).

The load generator writes latency samples to `loadgen-out/latency.csv` and a p50/p95/p99 chart to `loadgen-out/latency.svg`.

On one laptop running the whole stack, 1 000 tx/s gave a balance-visible p95 of 74 ms and p99 of 81 ms, with zero lost transactions. That held when a processor was killed mid-run. At the 5 000 tx/s peak, the shared laptop saturates (p99 729 ms). The capacity plan in `docs/PLAN.md` §4 assumes dedicated hosts.

## Key decisions

- **Kafka is the source of order.** Each company always maps to the same partition, and only one processor owns a partition at a time. This keeps each company's transactions in arrival order and replicates them before anyone is told they were accepted.
- **The producer talks HTTP to our gateway, not to Kafka.** Refunds need a synchronous yes/no, and input is validated at this boundary. The gateway answers `202` only after Kafka confirms with `acks=all`. A `503` means the outcome is unknown and the producer should resend the identical body; it is deduplicated by `transaction_id`.
- **Batches are applied in a single DB transaction that also stores the next offset.** That gives effectively-once processing without two-phase commit, and every write transaction locks its owning row first, so a stale processor detects it and aborts.
- **The ledger is insert-only and is the only source of balance.** There is no mutable balance column. Each row's dispersion is derived from its date and position, and dispersion reserves and restores are ledger rows too.
- **The decision logic (`src/core.rs`) is pure.** Every decision and timestamp comes from the log, never from a clock. Replaying the log reproduces exactly what clients were told, and a property test checks this on random histories.
- **Money is `i64` centavos.** Amounts are parsed strictly with two decimals, and float arithmetic is denied at compile time.
- **One Postgres primary for all writes, with 4 synchronous replicas for reads** (any 3 must apply each commit). Every replica read waits for the replica to reach the needed log position, so reads are never stale.
- **Payouts fetch the bank account first, then create the payout.** The idempotency key is tied to the dispersion, so it can never pay twice. A failed payout restores the money, and a payout still `en_proceso` keeps being polled instead of being guessed.

Known limits (single primary, one consumer per company, no auth) are listed in `docs/PLAN.md` §11.

## Runbook

Alerts live in `deploy/alerts.yml`. `psql` below means the primary (`$DATABASE_URL`).

**PartitionHalted** (poison message). The partition stopped at the bad offset; everything before it is committed and nothing after it is applied. Its companies' refunds answer `en_proceso`.
1. Find it: the processor logs `PARTITION HALTED` with `partition`, `offset` and the reason.
2. Read the message: `kafka-console-consumer.sh --topic ledger.commands --partition P --offset O --max-messages 1`.
3. Fix the cause (deploy a fix and restart the owner) if the message is valid. Only if it can never be applied, skip it: the producer already got a 202 for it, so record it first (ticket with the payload), then `UPDATE partition_state SET next_offset = O + 1 WHERE partition = P;` The owner's next lease renewal fails, it lets go, and a processor resumes at `O + 1`.
4. Kafka keeps messages 7 days; `PartitionHaltedNearRetention` pages at 3.

**PartitionBacklogStuck / PartitionUnowned / NoProcessors.** Messages are waiting and the stored offset is not moving.
1. `SELECT partition, next_offset, owner, lease_until, now() FROM partition_state WHERE partition = P;`
2. No live lease: check that processors are running and can reach Postgres and Kafka. A new owner claims an expired lease within about 15 s.
3. Live lease but no progress: the owner's logs show `batch failed; dropping cache and re-assigning` in a loop. A constraint or missing-partition error repeats forever; fix it (for example `SELECT partman.run_maintenance();` if a monthly ledger partition is missing) or treat it as poison above.

**PayoutManualReview** (PLAN A12). A payout was not found at the Payments API and the identical re-send was rejected. The money stays reserved; the worker keeps asking the Payments API (every 5 min up to 6 h).
1. `SELECT * FROM payouts WHERE dispersion_id = '…';` and look the idempotency key up with the Payments provider.
2. Paid: nothing to do, the next check resolves it `pagada`. Not paid and never will be: tell the provider's support, then resolve it `fallida` by hand only after confirming no money left.

**PayoutStuckEnProceso / PayoutFailures.** Check the Payments API status for the key; failures restore the money and carry it to the next dispersion automatically.

**WalArchiveFailing / BackupStale / backup job.** `SELECT * FROM pg_stat_archiver;` on the primary shows the failing segment; the archive retries on its own, so fix storage access (credentials, bucket, disk). The `backup` job logs `backup ok` once a day and `BACKUP FAILED` (retried in 10 min) otherwise; after each success it writes `moneta_backup_last_success_timestamp_seconds` to `BACKUP_METRICS_FILE` (point it at node_exporter's textfile directory). `BackupStale` pages when that is older than 26 h or missing: read the job's log for the WAL-G error, then `wal-g backup-list` to see the last good backup.

**Enabling archiving on an existing cluster.** `archive_mode` needs a restart; a cluster bootstrapped before WAL-G was added has it off.
1. Install WAL-G and its storage env (`WALG_*`, credentials) on every node (the `moneta-patroni` image has both).
2. `patronictl -c /etc/patroni.yml edit-config` and add under `postgresql.parameters`: `archive_mode: "on"`, `archive_command: "wal-g wal-push %p"`, `archive_timeout: 60`.
3. `patronictl -c /etc/patroni.yml restart <cluster>` (rolling; `patronictl list` shows `Pending restart` until done).
4. Check: `SHOW archive_mode;` is `on` and `pg_stat_archiver.archived_count` rises within a minute. Then take a first base backup (`backup.sh`, or `wal-g backup-push` once) so point-in-time recovery has a starting point.

**Restore.** Drill monthly: `docker compose run --rm --no-deps --entrypoint restore-drill.sh backup` prints the restored row count and latest `procesada_en`. A real restore runs the same steps into the new cluster's data directory, with `recovery_target_time` set if needed. Then processors resume from the restored `partition_state.next_offset` and replay the rest from Kafka (7 days), and payouts in flight are reconciled by GET.

**Primary failover.** Patroni promotes a replica; processors pause 10–30 s. Reads keep answering, fenced at the last WAL position the gateway saw (`moneta_read_lsn_fallback_total` rises during the window).
