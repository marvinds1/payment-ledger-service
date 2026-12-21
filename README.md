# payment-ledger-service

A double-entry ledger and money-transfer service built with Java 17 and Spring Boot.
It focuses on the problems a payment backend actually has to get right:
**money is never created or lost, retries never charge twice, concurrent
requests never overdraw an account, and every state change is reliably
published as an event.**

![CI](https://github.com/marvinds1/payment-ledger-service/actions/workflows/ci.yml/badge.svg)

## Highlights

| Concern | How it is handled |
|---|---|
| Correct balances | Double-entry bookkeeping. Every transfer writes one `DEBIT` and one `CREDIT` entry. The sum of all balances is always zero, and each balance equals the sum of its entries (both checked in tests). |
| Safe retries | `Idempotency-Key` header with a unique constraint. A retry with the same key returns the original result (`Idempotent-Replayed: true`). Reusing a key with a different payload is rejected. |
| Concurrency | Pessimistic row locks (`SELECT … FOR UPDATE`) taken in a deterministic order (by account id), so opposing transfers (A→B and B→A) cannot deadlock. |
| No overdraft | Balance is checked under the lock, backed by a database `CHECK` constraint. |
| Reliable events | Transactional outbox: the event row is written in the same DB transaction as the transfer and relayed to Kafka by a poller using `FOR UPDATE SKIP LOCKED` (safe with multiple instances, at-least-once delivery). |
| Auditability | Rejected transfers (e.g. insufficient funds) are persisted too, so a retry gets the same answer and there is a full trail. |
| Schema | Versioned migrations with Flyway. Money is stored as `BIGINT` minor units, never floating point. |
| Observability | Micrometer metrics exposed for Prometheus: transfer outcomes and latency, money moved, outbox backlog and publish failures. A provisioned Grafana dashboard ships with the repo. |
| Abuse protection | Per-client rate limiting on write endpoints with a Redis token bucket (atomic Lua script). Over the limit → `429` with `Retry-After`. Fails open if Redis is down, so the limiter can never take payments offline. |

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|REST + Idempotency-Key| api[Spring Boot API]
    api --> svc[TransferService<br/>idempotency]
    svc --> exec[TransferExecutor<br/>@Transactional]
    exec -->|lock accounts, write transfer,<br/>entries, outbox| db[(PostgreSQL)]
    relay[OutboxRelay<br/>scheduled] -->|SKIP LOCKED batch| db
    relay -->|ledger.transfer-events| kafka[(Kafka)]
```

Flow of `POST /api/v1/transfers`:

1. Look up the `Idempotency-Key`. If it exists, compare the request hash and replay the stored result.
2. Otherwise, in one transaction: lock both accounts in id order, validate currency, check funds,
   insert the transfer, update balances, insert two ledger entries, and append an outbox event.
3. If two requests with the same key race, the unique constraint lets exactly one win; the loser
   reads the winner's result and replays it.
4. The outbox relay publishes pending events to Kafka (keyed by transfer id, so events for one
   transfer stay ordered within a partition) and marks them as published.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/accounts` | Open an account (`ownerName`, `currency`) |
| `GET` | `/api/v1/accounts/{id}` | Account with current balance |
| `GET` | `/api/v1/accounts/{id}/entries?beforeId=&limit=` | Ledger entries, keyset pagination |
| `POST` | `/api/v1/accounts/{id}/deposits` | Fund an account from the settlement account (requires `Idempotency-Key`) |
| `POST` | `/api/v1/transfers` | Transfer between customer accounts (requires `Idempotency-Key`) |
| `GET` | `/api/v1/transfers/{id}` | Transfer status |

Errors use RFC 7807 `application/problem+json` with a machine-readable `code`
(`INSUFFICIENT_FUNDS`, `CURRENCY_MISMATCH`, `IDEMPOTENCY_KEY_REUSED`, …).
OpenAPI UI is available at `/swagger-ui.html`.

```bash
curl -s -X POST localhost:8080/api/v1/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 3f1c9a52-7d1e-4a43-9c55-0b1f6f2c8a10' \
  -d '{"sourceAccountId":"<alice>","targetAccountId":"<bob>","amount":250000,"currency":"IDR"}'
```

| Outcome | HTTP status |
|---|---|
| Completed | `201 Created` |
| Replayed (same key, same payload) | `200 OK` + `Idempotent-Replayed: true` |
| Rejected (insufficient funds) | `422` with the persisted transfer (`status: REJECTED`) |
| Same key, different payload | `422` problem with `code: IDEMPOTENCY_KEY_REUSED` |

## Running locally

Requirements: Java 17, Maven, Docker.

```bash
docker compose up -d postgres kafka redis   # infrastructure only
mvn spring-boot:run                     # app on :8080

# or everything in containers
docker compose --profile app up --build
```

## Tests

```bash
mvn verify
```

Integration tests run against real PostgreSQL, Kafka and Redis via Testcontainers and cover:

- happy-path transfer with balanced ledger entries
- idempotent replay, and key reuse with a different payload
- insufficient funds recorded as `REJECTED` without touching balances
- 30 concurrent transfers draining one account → exactly 10 succeed, balance never negative
- 40 opposing concurrent transfers (A→B / B→A) → no deadlock, money conserved
- 10 concurrent requests with the same key → exactly one transfer
- global invariants: sum of balances is zero, every balance matches its entries
- outbox event delivered to the Kafka topic
- rate limiting: `429` + `Retry-After` beyond capacity, separate buckets per client, reads not limited,
  remote-address fallback, token refill over time, and fail-open when Redis is unreachable

## Load test

A [k6](https://k6.io) script lives in [`load-test/transfers.js`](load-test/transfers.js):

```bash
docker run --rm -i --network host -e BASE_URL=http://localhost:8080 grafana/k6 run - < load-test/transfers.js
```

Local result (2026-12-20, laptop, app + Postgres + Kafka + Redis + k6 on one machine), fixed load of
200 transfers/s for 60 s:

| Metric | Run 1 | Run 2 |
|---|---|---|
| Throughput | 200.1 req/s | 200.3 req/s |
| p95 latency | 6.7 ms | 5.2 ms |
| p99 latency | 24.5 ms | 13.1 ms |
| Errors | 0% | 0% |

After the runs, read-only checks confirmed the ledger invariants: total debits equal total credits,
every account balance equals the sum of its entries, and no customer balance is negative. The rate
was fixed, so these numbers are not a capacity limit. Details and limitations:
[`docs/load-test-results-2026-12-20.md`](docs/load-test-results-2026-12-20.md).

## Observability

Metrics are exposed at `/actuator/prometheus`. A local Prometheus + Grafana stack is included:

```bash
docker compose up -d postgres kafka redis
docker compose --profile observability up -d   # Prometheus :9090, Grafana :3000
mvn spring-boot:run
```

Open <http://localhost:3000>. The **Payment Ledger Service** dashboard is provisioned automatically
(anonymous read-only access, local use only). Prometheus scrapes `host.docker.internal:8080`, so it
works whether the app runs on the host or with `--profile app`.

| Metric | Type | Tags | What it tells you |
|---|---|---|---|
| `ledger_transfers_total` | counter | `operation` (transfer, deposit), `outcome` (completed, rejected, replayed, failed), `reason` | Request mix; `reason` is a bounded business code such as `INSUFFICIENT_FUNDS` or `SAME_ACCOUNT` |
| `ledger_transfer_duration_seconds` | histogram | `operation`, `outcome` | End-to-end service latency (p50/p95/p99 in the dashboard) |
| `ledger_transfer_volume_total` | counter | `operation`, `currency` | Money moved by completed transfers, in minor units |
| `ledger_outbox_pending_events` | gauge | – | Events written but not yet acknowledged by Kafka |
| `ledger_outbox_oldest_pending_age_seconds` | gauge | – | How far event delivery is lagging behind; `0` when nothing is pending |
| `ledger_outbox_published_events_total` | counter | – | Events relayed to Kafka |
| `ledger_outbox_publish_failures_total` | counter | – | Failed relay batches (they are retried on the next poll) |
| `ledger_ratelimit_decisions_total` | counter | `result` (allowed, limited, unavailable) | Rate limiter outcomes; `unavailable` means Redis was unreachable and the request was let through |

Standard Spring Boot metrics (`http_server_requests_seconds`, HikariCP, JVM) are exported too.

Notes:

- The outbox gauges are refreshed by a background query every `ledger.outbox.metrics-refresh-ms`
  (default 5 s), not on every scrape, so a scrape never adds load to the database. If the query
  fails, the gauges report `NaN` rather than a stale value.
- Tag values are bounded on purpose (no account ids, idempotency keys or free text) to keep
  Prometheus cardinality low.
- Suggested alerts: `ledger_outbox_oldest_pending_age_seconds > 60` (Kafka delivery stuck) and
  `increase(ledger_outbox_publish_failures_total[5m]) > 0`.

## Rate limiting

Every `POST` under `/api/**` (create account, deposit, transfer) goes through a per-client token bucket
stored in Redis. Reads are never limited.

| Property | Default | Meaning |
|---|---|---|
| `ledger.rate-limit.enabled` | `true` | Turn the limiter on or off |
| `ledger.rate-limit.capacity` | `50` | Burst size: requests a client can make at once |
| `ledger.rate-limit.refill-per-second` | `20` | Sustained rate per client |
| `ledger.rate-limit.client-id-header` | `X-Client-Id` | Header that identifies the client |

- **Client identity**: the `X-Client-Id` header (`[A-Za-z0-9._:-]{1,64}`), otherwise the remote address.
  The service has no authentication, so this header is trusted as-is. In production it would come from
  the authenticated principal or API key at the gateway, otherwise a caller could rotate ids to bypass
  the limit.
- **Responses**: allowed requests carry `RateLimit-Limit` and `RateLimit-Remaining`. Rejected requests
  get `429 Too Many Requests` as a problem detail with `"code": "RATE_LIMITED"` and a `Retry-After`
  header in seconds.
- **Atomicity**: refill, check and consume happen in one Lua script using Redis `TIME`, so concurrent
  requests and multiple app instances share one consistent bucket without app clock skew. Buckets
  expire once they would be full again, so idle clients cost no memory.
- **Fail-open**: Redis calls time out after 200 ms. On any Redis error the request is allowed, a warning
  is logged (at most every 30 s) and `ledger.ratelimit.decisions{result="unavailable"}` is incremented.
  For a payment API, losing abuse protection briefly is better than rejecting legitimate payments.
  For the same reason Redis is left out of `/actuator/health`.
- **Retries count too**: an idempotent retry still consumes a token, since it still costs a request.

## Design notes

- **Why pessimistic locking instead of optimistic versioning?** Transfers on a hot account would
  otherwise fail and retry constantly. Short row locks in a fixed order give predictable latency and
  no deadlocks.
- **Why a settlement account?** Deposits must also be double-entry. Money enters the system by
  debiting a settlement account (allowed to go negative), so the global sum stays zero.
- **Why persist rejected transfers?** Idempotency must cover failures too; otherwise a retry after a
  top-up could succeed where the original request failed, which surprises the client.
- **Why an outbox instead of publishing to Kafka inside the request?** Writing to the database and
  Kafka are two systems with no shared transaction. The outbox makes the event part of the same
  commit, so an event exists exactly when the transfer does.

## Roadmap

- Multi-currency transfers with FX quotes
- Consumer example (notification / fraud scoring service) reading `ledger.transfer-events`

## Tech stack

Java 17 · Spring Boot 3.4 · Spring JDBC (`JdbcClient`) · PostgreSQL 16 · Flyway · Apache Kafka · Redis ·
Testcontainers · springdoc-openapi · Micrometer · Prometheus · Grafana · Docker Compose · GitHub Actions · k6
