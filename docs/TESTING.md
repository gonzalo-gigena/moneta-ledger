# Moneta Ledger — Test Plan

Companion to [`PLAN.md`](./PLAN.md) §10 ("Done when") and [`CONTRACTS.md`](./CONTRACTS.md).
Revision 3: implemented 2026-12-08; status and findings in §12 (rev 2 review log in §11).
Priority rule (same as PLAN §10): test first whatever can **lose money, double-pay, serve stale data, or break ordering/replay**.

## 0. Where we are (2026-12-07)

| Layer | Exists | Gap |
|---|---|---|
| `money.rs`, `model.rs` | literals, validation, canonical hash, ids, Kafka round-trip | — |
| `core.rs` | 6 table tests + 300-case invariant proptest + pure replay | corte amount == available balance never checked; reverse/late duplicate resolutions; see §2 |
| `dispersions.rs` | CLABE, cutoff target, HTTP outcome mapping (wiremock) | payout **state machine** untested (needs DB) |
| `report.rs` | cursor parse | SQL A∪B never compared with the oracle (S8) |
| `db.rs`, `processor.rs`, `http.rs` | — | no tests outside e2e; **state reload from SQL never tested** |
| `tests/e2e.rs` | 4 happy-path flows | **reports `ok` when skipped** (false green) |
| Manual runs (README "Measured") | load numbers, kill -9 (0 gaps), SIGSTOP zombie, 32/32 rebalance | not automated |

PLAN §10 "Done when" with no automated test: S5, S6 (paused-replica fence), S8 (SQL == oracle, `EXPLAIN`), S9 (crash after POST / after latch), S10.

## 1. Prerequisites

1. **False green.** Mark each e2e test `#[ignore = "needs stack"]`; run with `cargo test -- --ignored`.
2. **Library seam.** The crate is binary-only, so `tests/*.rs` can't import anything.
   - Add `src/lib.rs` (modules move there; `main.rs` = CLI only).
   - Move `member`, `own_rows`, `chain_total` out of `core.rs`'s `cfg(test)` into `#[doc(hidden)] pub mod oracle`.
   - Split `processor::process_batch` into decode + `apply_batch(pool, me, p, &mut next, &mut cache, Vec<Decoded>)`, so batches run without Kafka.
   - Split `dispersions::claim_and_work` into `claim()` + `work()`.
   - Export the report SQL strings as `pub const` (used by D2).
3. **Per-test database.** The stack's processors and payout worker share `partition_state` and claim every `cerrada` payout, so a random `company_id` doesn't isolate a test. L1 creates `t_<rand>` from a migrated template DB (`CREATE DATABASE … TEMPLATE moneta_tpl`) and drops it at the end. L1 then needs Postgres only, no roles running.

## 2. L0: pure core (`cargo test`, < 5 s)

| # | Case |
|---|---|
| C1 | Refund at the boundary: `saldo_total − monto == 0` → aceptada; `== −1` → rechazada (A1) |
| C2 | Duplicate resolutions: pagada→fallida = poison (only fallida→pagada exists today); duplicate `fallida` arriving **after a later corte closed the carry target** = no-op |
| C3 | Resolution for an unknown / `omitida` / `proyectada` dispersion → poison |
| C4 | `add` overflow → poison (3-line table test; unreachable via validated input) |
| C5 | Table test: company's first tx after two cortes → prev bounds `(1900-01-01, 0)`, amount correct |
| C7 | `corte` with `monto` exactly 0 and < 0 → `omitida` + carry |
| C8 | Generator: `Op::CorteSkip(k)` closes k dates at once (multi-date catch-up); 8 companies |
| C9 | **Proptest invariant:** before each `corte(D)`, `avail = saldo − Σ cargos_en_fecha(buckets with fecha > D)`; every `cerrada` has `monto == avail`, every `omitida` has `avail ≤ 0` (PLAN §3.4 invariant 2, unchecked today) |
| C10 | **Proptest invariant:** every `LedgerRow.saldo_total_resultante` == running Σ of signed rows incl. reserve/restore (the balance endpoint reads this field) |
| C11 | Future `corte` is ignored (offset consumed, no effects, `moneta_corte_future_ignored_total`); decided in §10.1 (b) |

## 3. L1: database (Postgres only, per-test DB)

`tests/db.rs`, `#[ignore]`d.

| # | Case | Done-when |
|---|---|---|
| D1 | **SQL == oracle**: generated history → `apply_batch` + `write_effects` → report A∪B row sets and totals == `oracle::own_rows` / `chain_total`; carries flattened in SQL (depth ≤ 1). ~30 proptest cases | S8 |
| D11 | **Reload fidelity**: run the same history twice: A keeps the cache, B drops it after every k messages (forces `load_companies`/`load_known`). Assert identical `transactions`, `dispersions`, `carries`, `payouts`, and `Company` equal after reload. ~20 cases | S5, S10 failover |
| D2 | `EXPLAIN` of the exported report SQL, with `enable_seqscan=off`, `plan_cache_mode=force_custom_plan`, 50k rows, `ANALYZE` → index range scans only | S8 |
| D3 | `apply_batch` with a different `owner` / moved `next_offset` → `BatchError::Lost`, zero rows (deterministic zombie) | S5 |
| D4 | `write_effects` twice with the same effects → second fails on PK; `next_offset` and row count unchanged | double-apply net |
| D5 | Duplicate inside the window: same payload → dedup; different hash → 409 for refunds, `conflictos` row for cargos | A3 |
| D6 | Payout state machine (wiremock + DB): every §3.5 branch. 23:00 rule via past vs far-future `fecha` (no clock seam). Test producer with short timeout | S9 |
| D7 | No POST without a prior successful account GET (`expect(0)`) | S9 |
| D8 | Two `claim()` calls concurrently → disjoint sets; expired lease reclaimed; backoff releases lease | §3.5 |
| D9 | Crash after POST = seed `fase='enviada'` + `request_body`, expire lease, GET=ok → `pagada`, POST `expect(1)` total. Plus: POST slower than the lease → still one payment (client timeout < lease) | S9 |
| D10 | Crash after latch = producer to a dead broker (latch commits, publish fails) → second worker re-publishes. Assert same `company_id`, `dispersion_id`, `resultado`, `payout_id`, `resuelta_en` (µs) — **not** bytes, unless `at` is truncated to µs and `motivo` to 500 before the first publish. Include a 600-char error | S9 |
| D12 | Balance under a non-UTC session (`ALTER ROLE … SET timezone='America/Mexico_City'`): cargo dated today vs tomorrow → correct pending/available split around midnight (`CURRENT_DATE` in http.rs) | correctness |

## 4. L2: replicas (Patroni stack, chaos suite)

| # | Case |
|---|---|
| R1 | `pg_wal_replay_pause()` on one replica; assert it really lags. Loop 1 000×: write a row straight to the primary, then read via `Db::read_at` → always the new row; paused replica skipped; fallback metric moves (S6) |
| R2 | `docker stop` two replicas → measure commit stall and recovery as Patroni shrinks the quorum (A10; records the number) |
| R3 | `pg_sleep` query on a replica + short `LOCK TABLE dispersions IN ACCESS EXCLUSIVE MODE` on the primary → replica cancels (`max_standby_streaming_delay=0`); request still succeeds via retry; conflict metric moves |
| R4 | `docker kill` primary under loadgen → promotion, processors resume; loadgen ledger check 0 gaps, 0 dups (commit-uncertain path) |

## 5. L3: processor + Kafka (chaos suite)

Oracle: `examples/loadgen.rs` ledger check, which exits non-zero on mismatch. No new harness.

| # | Case |
|---|---|
| P1 | `kill -9` a processor at random points ×20 under loadgen → 0 gaps / 0 dups |
| P2 | SIGSTOP / SIGCONT zombie (D3 is the deterministic version) |
| P3 | Rebalance 1→2→1 processors (README already shows 32/32 manually) |
| P4 | Offset outside retention: set `next_offset` above the high watermark (or `kafka-delete-records.sh`) → halt + alert, nothing skipped |
| P5 | Poison mid-batch → prefix committed, halt at poison offset, runbook skip works (via `apply_batch` in L1 where possible) |
| P8 | Idle-company `corte` + multi-date catch-up after the dispersions role was down 3 days (via `apply_batch`) |

## 6. L4: HTTP / end-to-end

| # | Case |
|---|---|
| H1 | Second gateway with a dead bootstrap address → 503 within ~500 ms, nothing applied |
| H2 | Refund `en_proceso`: SIGSTOP processors > 950 ms → 202; resume → resend gives 200 with the same decision. Also "decision publish lost": row committed, no decision delivered → 200 via `lookup_decision` |
| H3 | HTTP-layer codes only: 400, 404, 409, 413, 415, 503 (validation codes are in `model.rs`) |
| H4 | Report: 200k rows with a slow client → fast first byte, bounded server buffer; resume across a corte → 422 `cursor_invalido` |
| H6 | **Order:** `lote` of N cargos → `seq == index + 1`; sequential singles cargo 10 / refund 10 (aceptada) / refund 10 (rechazada) |

## 7. L5: load

README already records numbers. Keep only loadgen during a primary failover (= R4). Re-run the README table on dedicated hosts before claiming the 5× peak SLO.

## 8. How it runs

| Command | Layers | When |
|---|---|---|
| `cargo test` | L0 + wiremock | every change; CI |
| `cargo test --test db -- --ignored` | L1 | every change touching db/processor/dispersions/report (compose primary + Kafka for D10) |
| `cargo test --release --test e2e -- --ignored` | L4 | before merge (stack + roles up) |
| `cargo build --release --examples && cargo test --release --test chaos -- --ignored --test-threads=1` | L2, L3, H1, H2 | nightly / on demand (~10 min). `Undo` guards unpause, restart containers and processors on drop |

## 9. Order of work

1. §1.1 false green.
2. L0 C1–C3, C5, C9, C10 (minutes each; money rules A1/A2).
3. §1.2 library seam + §1.3 per-test DB.
4. D1, D11, then D6, D9, D10, D3, D4, D12.
5. R1, R4, R3, R2.
6. P1–P5, P8 automated with loadgen's exit code.
7. H-cases, C4/C7/C8, D2, D5, D7, D8.

## 10. Open decisions

**1. Clock-ahead dispersions instance.** A future `corte` is poison, and poison halts the partition. One instance with a clock a few hours fast (at 23:00 it targets tomorrow) would halt **all 64 partitions**. PLAN §7 says "rejected". Options:
- (a) keep it, document it as halt + runbook skip;
- (b) the processor skips a future `corte` and raises an alert (recommended).

**Decided: (b).** `core::corte` ignores it and bumps `moneta_corte_future_ignored_total`; C11 pins this.

**2. Report of an open bucket right after an omitida carry.** Carries from `omitida` get `at_seq = seq + 1` (PLAN I6), so until the company's next ledger row the open bucket's report excludes the carried amount: `/dispersions` says −0.01, the report says 0 rows / 0.00. `seq + 1` exists to keep a resumed download consistent, because a `corte` writes no ledger row and `hwm` does not move. Fixing it needs a snapshot marker that moves at a `corte` (e.g. `cerrado_hasta` in the cursor: a CONTRACTS §5 change).

**Decided: fresh report includes every carry.** A fresh report of a `proyectada` dispersion includes every carried-in dispersion, whatever its `at_seq`. A resumed download that meets a carry with `at_seq` past its cursor's `snapshot_seq` gets 422 `cursor_invalido` and restarts; no cursor change.

**3. Reports of `omitida` / `fallida` dispersions.** Flattening re-points their carried-in members to the final target, so their CSV holds only their own rows while `X-Monto-Total` is the stored `monto` (which includes what was carried through them). No money is paid on these, but the report contradicts its header. Options: header = own rows for unpaid estados, or stop flattening.

**Decided: header = own rows.** For `omitida` / `fallida`, `X-Monto-Total` and `X-Transacciones` are the sums of the rows the report lists; `pagada` / `cerrada` keep the stored `monto`. `d1_open_issues_report_total_equals_monto` pins 2 and 3.

**4. A frozen replica costs reads 2 s** (R1). The fence never serves stale data, but each read round-robined onto a frozen replica waits the pool's 2 s `acquire_timeout` before moving on: p95/p99 = 2 s with 1 of 4 replicas frozen (budget: 500 ms). **Fixed:** `Db::read_at` bounds acquire + fence per replica (150 ms) and skips a replica that timed out for 5 s (`moneta_replica_skipped_total`). Re-measure R1.

**5. 503 takes ~1 s, not 500 ms** (H1). librdkafka scans message timeouts about once per second, so `message.timeout.ms=500` answers at 975–1 009 ms. A refund while Kafka is unavailable can exceed the 1 000 ms limit. **Fixed:** `delivered()` is capped at 500 ms with `tokio::time::timeout`; refunds also carry one 990 ms deadline and answer `en_proceso` if the fallback lookup can't finish in it.

## 11. Review log (rev 2)

Accepted: lib.rs/`apply_batch` seam; per-test DB; D11 reload fidelity; corte == available invariant (C9) and `saldo_total_resultante` (C10) replace the tautological `total == disponible + pendiente`; R2 via stopped replicas (paused replay blocks `remote_apply` indefinitely); R1 oracle via direct primary writes; R3 via lock (`hot_standby_feedback=on` stops vacuum conflicts); D9/D10 via seeded state and a dead producer; D10 semantic equality (ns→µs, `left(…,500)`); D12 `CURRENT_DATE` timezone; separate serial chaos suite; H6 order; loadgen as the oracle.
Dropped: P6 (a resolution can't precede its corte, so C2 covers it); P7 (D11 + pure replay cover it); H5 (duplicate); 10-min L5; constant-RSS multi-million report; D4 as a Postgres-atomicity test; the 35-day edge of D5.

## 12. Status (rev 3, 2026-12-08)

Code changes to make the plan testable: `src/lib.rs` (main.rs is the CLI only); `core::oracle` (membership oracle + `history` generator, out of `cfg(test)`); `processor::apply_batch` (the batch transaction without Kafka); `dispersions::Worker::{new, claim, work}` + a configurable topic; `http::App::new`; `BALANCE_SQL`, `report::{A,B}_PAGE_SQL` constants; loadgen waits ≤ 60 s for the ledger before checking.

**Bugs found and fixed**

| Found by | Bug | Fix |
|---|---|---|
| D1 | Report CSV: after a part-B page, `a_pos` was set to the B row's `seq`, so part A re-streamed rows of earlier dispersions. Any dispersion with due future-dated rows and a previous cut listed extra rows; `Σ csv ≠ X-Monto-Total`. | Each part advances only its own keyset position (`report.rs`). |
| D12 | Balance `saldo_pendiente` used `CURRENT_DATE` (session time zone). | `(now() AT TIME ZONE 'UTC')::date`. |
| D10 | A latched resolution was published with ns time and the untruncated motivo, but re-published from the latch (µs, `left(…, 500)`): not byte-identical. | Truncate both before latching. |
| core | Decisions of a committed prefix before a poison message were not published (gateway fell back to its lookup). | `process_batch` publishes after every commit. |

**Results**

| Layer | Tests | Result |
|---|---|---|
| L0 | C1–C5, C7–C10 (+ C9/C10 invariants in the 300-case proptest, 8 companies, multi-date cortes, late duplicate resolutions) | all pass |
| L1 | D1, D2, D3, D4, D5, D6+D7+D9, D8, D10, D11, D12, P5/C11, P8 | all pass (`d1_open_issues…` since §10.2, §10.3 were decided). Mutation-checked: D10 (motivo), D11 (prev bounds) fail when the code is broken back |
| L4 | 4 existing + H6 order, H4 resume-across-corte 422, H4 200k-row stream | all pass |
| L2 | R1 frozen replica: never stale, **p99 2 s** (§10.4) · R2: worst commit stall 326 ms with 2 of 4 replicas stopped (A10's ~5 s did not materialise) · R3 conflict retried · R4 primary killed under 500 tx/s: 18 112/18 112, 0 gaps | R1 fails on latency |
| L3 | P1 20× kill -9 under 1 000 tx/s: 45 121/45 121, 0 gaps · P2 zombie · P3 1→2→1 (≤ 10 s) · P4 halt + resume | all pass |
| L4 chaos | H1: **503 at ~1 s** (§10.5) · H2 202 en_proceso → 200 | H1 fails |

**Changed from rev 2 while implementing**
- R1 uses `docker pause`: Patroni resumes `pg_wal_replay_pause()` and resets `recovery_min_apply_delay` within its 2 s loop, so neither can make a replica lag here.
- H3 dropped: the HTTP-layer codes are already covered by `ingest_validation_and_errors` (400/404/413/415/422) and the refund test (409); 503 is H1.
- H2's "decision publish lost → 200 via lookup" sub-case not automated: it needs the decision to arrive after 950 ms but the row to be committed before the lookup, which no hook makes deterministic.
- D9's "POST slower than the lease" is covered by reading the code (POST timeout 30 s < lease 60 s), not a 35 s test.
- D10's µs half only fails on Linux (macOS clocks tick in µs).
- A failed L1 test leaks its `t_*` database; the next template build drops them.

