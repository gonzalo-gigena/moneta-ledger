# Moneta Ledger

Tracks each company's balance from its transactions (`cargo`, `devolucion`, `contracargo`) and pays out a daily dispersion at 01:00 UTC.

**About the name.** Romans minted their coins in the temple of Juno *Moneta*, which is where the words *money* and *mint* come from. A *ledger* is the book of record where every movement of money is written down. The core of this system is an insert-only ledger, and every balance and dispersion is derived from it.

Full design: [`docs/PLAN.md`](docs/PLAN.md) (how it works), [`docs/CONTRACTS.md`](docs/CONTRACTS.md) (every wire format and error), [`docs/TESTING.md`](docs/TESTING.md) (test plan and results).

## How it works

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
cargo test --release --test e2e -- --ignored      # needs the full stack running (see above)
cargo build --release --examples && \
  cargo test --release --test chaos -- --ignored --test-threads=1   # kills and pauses parts of the stack
cargo run --release --example loadgen -- 1000 30  # 1000 tx/s for 30 s, then checks the ledger
```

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
