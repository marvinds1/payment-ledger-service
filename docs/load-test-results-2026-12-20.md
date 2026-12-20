# Load test results — 2026-12-20

Local k6 run of `load-test/transfers.js`. Indicative only, not production numbers.

## Environment

| Item | Value |
|---|---|
| Machine | Mac14,7, 8 logical CPUs, 8 GiB RAM (hw.memsize 8589934592) |
| Container runtime | OrbStack, Docker 29.8.2 (VM: 8 CPUs, 3.9 GiB RAM) |
| Git | branch `integrate/ledger-features`, HEAD `9f22fcd8b5c165ae7b290249ef61ec2378c50a28` |
| App | `mvn -o spring-boot:run` on host, Java 17.0.20.1 (openjdk@17), port 8080 |
| Infra (compose) | postgres:16-alpine, apache/kafka:3.8.0, redis:7.4-alpine |
| k6 | grafana/k6:latest (image id 3d8e5c7f1d53), k6 v2.4.0, linux/arm64 |
| Network | `--network host`, `BASE_URL=http://localhost:8080` (worked on OrbStack, no fallback needed) |

Postgres container was reused with existing data (see invariants: 20 accounts and 104 ledger entries before the first run).

## Scenario (from the script)

- Executor `constant-arrival-rate`: 200 iterations/s for 60 s, 50 pre-allocated VUs, max 200 VUs.
- `setup()`: creates 20 IDR accounts, deposits 1,000,000,000 each.
- Each iteration: one `POST /api/v1/transfers` of 1000 IDR between two random accounts, unique `Idempotency-Key`, spread over 50 `X-Client-Id` values (rate limiter exercised).
- Thresholds: `http_req_failed rate<0.01`, `http_req_duration p(95)<200`.
- Command: README command; runs 1 and 2 added `--summary-trend-stats="avg,min,med,max,p(90),p(95),p(99)"` only to print p99.

## Results

| Metric | Run 1 | Run 2 |
|---|---|---|
| http_reqs/s | 200.10 | 200.27 |
| Total http_reqs (incl. 40 setup calls) | 12041 | 12041 |
| p50 (med) | 3.23 ms | 3.23 ms |
| p90 | 4.56 ms | 4.17 ms |
| p95 | 6.73 ms | 5.15 ms |
| p99 | 24.45 ms | 13.05 ms |
| avg / max | 4.09 ms / 118.71 ms | 3.95 ms / 147 ms |
| Error rate (http_req_failed) | 0.00% (0/12041) | 0.00% (0/12041) |
| Checks (transfer created = 201) | 100% (12001/12001) | 100% (12001/12001) |
| Threshold p95<200ms | pass | pass |
| Threshold error rate<1% | pass | pass |
| Max VUs used | 2 | 3 |

An earlier run with the exact README command (no p99 flag) gave 199.15 req/s, p50 3.4 ms, p90 4.67 ms, p95 5.92 ms, max 232 ms, 0% errors, both thresholds pass. Max VUs used was 4, far below the 50 allocated. Raw output: `k6-run0-readme-exact.txt`, `k6-run1.txt`, `k6-run2.txt` (session scratchpad, not in repo).

The offered load (200/s) was fixed by the executor, so req/s reflects the target rate, not maximum capacity. The test did not find the saturation point.

## Invariant check (read-only SELECT after 3 runs)

| Check | Result |
|---|---|
| Sum of all account balances | 0 (80 accounts) |
| Sum DEBIT vs sum CREDIT in ledger_entries | 60,036,226,000 = 60,036,226,000 |
| Accounts whose balance differs from the sum of their entries | 0 |
| COMPLETED transfers without exactly 2 entries | 0 |
| CUSTOMER accounts with negative balance | 0 |
| Transfers | 36115 COMPLETED, 1 REJECTED (the REJECTED row and the 52 early transfers predate these runs, from earlier local use) |
| Outbox events | 36116 total, 0 unpublished (all delivered to Kafka) |

## Limitations

- Laptop, single machine: app, Postgres, Kafka, Redis and k6 all compete for the same 8 CPUs and the OrbStack VM has only 3.9 GiB RAM.
- Loopback network, no real network latency, no TLS, no proxy.
- Postgres reused an existing data directory, so table sizes were not from an empty start.
- Only one scenario, one fixed rate, 60 s per run, 2 measured runs (plus one earlier). No warm-up separation (JIT warm-up probably explains the larger p99/max in run 1).
- Not production numbers.
