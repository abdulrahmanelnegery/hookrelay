# hookrelay

A small webhook delivery service: accept an event once, fan it out to every
subscriber, and keep retrying each delivery until it succeeds or runs out of
attempts.

![One event, three receivers: delivered on the first try, delivered on the third, dead-lettered](docs/screenshots/timeline.png)

## Documentation

- [Architecture](docs/ARCHITECTURE.md): components, package boundaries, data model (ER), delivery state machine, patterns, configuration
- [Flows](docs/FLOWS.md): publish, deliver with retries, worker loop, graceful shutdown, crash recovery, retry schedule chart
- [User stories](docs/USER_STORIES.md): seven stories with acceptance criteria, each mapped to the tests that check it

## Why this exists

I built this to learn Go and Gin properly, end to end: the standard library
HTTP server and `log/slog`, `context` for cancellation and timeouts, goroutine
pools and graceful shutdown, `pgx` against real Postgres, the transactional
outbox pattern, and `SELECT ... FOR UPDATE SKIP LOCKED` for safe concurrent job
claiming. The scope is deliberately narrow so the code stays readable. It is not
a product and it borrows no code from anywhere; it is a from-scratch practice
project with a real quality bar (tests, CI, linting, one-command run).

## What it does

1. You register subscriptions: a target URL, a list of event types to receive,
   and a secret used to sign requests sent to that target.
2. You post events (a type plus a JSON payload). For every subscription whose
   filter matches, hookrelay writes one delivery row into an outbox table, in
   the same database transaction as the event insert.
3. A pool of worker goroutines drains the outbox. Each worker claims a batch of
   due deliveries with `FOR UPDATE SKIP LOCKED`, POSTs the payload to the target
   with an `X-Hookrelay-Signature: sha256=<hmac>` header, and records the result.
4. A failed delivery is retried on an exponential backoff schedule. After the
   last attempt it is marked `dead`.
5. A `dead` or `delivered` delivery can be replayed, which requeues it.

## Architecture

```
                 POST /events                        POST /subscriptions
                      |                                     |
                      v                                     v
        +-----------------------------+        +---------------------------+
        |         Gin HTTP API        |        |   subscriptions table     |
        |  (internal/api)             |        +---------------------------+
        +--------------+--------------+                     ^
                       |  one transaction                  | filter match
                       v                                   |
        +---------------------------------------------------+-----------+
        |  events (raw)  +  deliveries (outbox, one row per subscriber) |
        |                        Postgres                               |
        +------------------------------+-------------------------------- +
                                       ^  SELECT ... FOR UPDATE SKIP LOCKED
                                       |  UPDATE status, attempts, next_retry_at
                       +---------------+----------------+
                       |     worker pool (internal/worker)|
                       |  N goroutines, poll -> POST ->    |
                       |  sign -> record result / backoff  |
                       +---------------+------------------+
                                       |  POST body + HMAC-SHA256 signature
                                       v
                              subscriber target URLs
```

### The transactional outbox

The write path for `POST /events` is a single transaction:

```
BEGIN;
  INSERT INTO events (...) RETURNING id;
  INSERT INTO deliveries (event_id, subscription_id, max_attempts)
    SELECT :event_id, id, :max_attempts
    FROM subscriptions
    WHERE :type = ANY(event_types) OR '*' = ANY(event_types);
COMMIT;
```

Either the event and its full set of delivery rows are all committed, or none of
them are. There is no window where an event is accepted but its deliveries are
missing, and no second system (a queue broker) that could disagree with the
database about what was accepted. The outbox table is the queue.

### The worker pool

Each worker runs the same loop: claim, attempt, record, repeat; sleep briefly
when there is nothing due. Claiming is one short transaction:

```
BEGIN;
  SELECT d.id, d.attempts, ..., s.target_url, s.secret, e.type, e.payload
  FROM deliveries d
  JOIN subscriptions s ON s.id = d.subscription_id
  JOIN events e ON e.id = d.event_id
  WHERE d.status = 'pending' AND d.next_retry_at <= now()
  ORDER BY d.next_retry_at
  FOR UPDATE OF d SKIP LOCKED
  LIMIT :batch;
  UPDATE deliveries SET status = 'processing' WHERE id = ANY(:claimed);
COMMIT;
```

`SKIP LOCKED` means a row another worker has already locked is passed over
instead of blocked on, so two workers polling at the same moment always get
disjoint sets of rows. The claim query joins in everything an attempt needs, so
a worker never issues a second read before making the HTTP call.

After the attempt:

- 2xx response: status `delivered`, `delivered_at` stamped.
- anything else (non-2xx, timeout, connection error): the attempt counter is
  incremented and the error text stored. If attempts are left, status goes back
  to `pending` with `next_retry_at = now() + backoff(attempt)`. If not, status
  becomes `dead`.

### Backoff schedule

`internal/backoff` computes `base * factor^(n-1)`, clamped to a ceiling. With the
defaults (`BACKOFF_BASE=10s`, `BACKOFF_FACTOR=4`, `BACKOFF_CAP=1h`,
`MAX_ATTEMPTS=5`) the 4 waits between the 5 attempts are:

```
10s, 40s, 2m40s, 10m40s
```

After the fifth failure the delivery is `dead`, about 14 minutes after the first
attempt. The startup log prints the same schedule (`retry_plan`).

All four knobs are environment variables, so you can set a schedule like
`10s, 30s, 2m, 10m, 1h` by tuning base, factor, and cap.

### Signing

`X-Hookrelay-Signature` is `sha256=` followed by the hex HMAC-SHA256 of the exact
request body under the subscription's secret. Receivers should recompute it over
the raw bytes they receive and compare in constant time. Note that payloads are
stored as Postgres `jsonb`, so key order and whitespace are normalised; the
signature always matches the bytes hookrelay actually sends, which is what a
receiver verifies against.

## Running it

```
cp .env.example .env        # set DB_PASSWORD, e.g. openssl rand -hex 16
docker compose up --build
```

That starts Postgres and the service. The service runs migrations on boot and
listens on `localhost:8080`. `.env` is git-ignored and compose refuses to start
without `DB_PASSWORD`; no credential is committed. Configuration is all
environment variables with defaults (table in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#configuration)); the only required
one is `DATABASE_URL`, which `docker-compose.yml` builds for you.

Run locally without Docker for the app itself:

```
export DATABASE_URL="postgres://hookrelay:${DB_PASSWORD}@localhost:5432/hookrelay?sslmode=disable"
go run ./cmd/hookrelay
```

On SIGTERM the service stops taking HTTP requests, lets every attempt already
sent finish and record its result, and hands claims it had not started back to
the queue. If the process dies hard instead, a reaper returns rows stuck in
`processing` to the queue after `STALE_AFTER` (default 5m).

## Endpoints

| Method | Path                        | Body                                  | Success | Notes |
|--------|-----------------------------|---------------------------------------|---------|-------|
| GET    | `/healthz`                  | none                                  | 200     | Pings the database. |
| POST   | `/subscriptions`            | `{target_url, event_types[], secret}` | 201     | `target_url` must be http/https; `secret` at least 8 chars; use `"*"` in `event_types` to match everything. The secret is write-only: it is never returned. |
| GET    | `/subscriptions`            | none                                  | 200     | Newest first, without secrets. |
| POST   | `/events`                   | `{type, payload}`                     | 202     | `payload` is any JSON value. Returns the event and `deliveries_created`. |
| GET    | `/deliveries`               | none                                  | 200     | Query: `status` (`pending`/`processing`/`delivered`/`dead`), `limit` (default 100, max 500). Each row carries `attempts`, `last_status_code`, `last_error`. |
| POST   | `/deliveries/{id}/replay`   | none                                  | 200     | Requeues a `dead` or `delivered` delivery. 409 if it is still pending/processing, 404 if unknown. |

Example:

```
SIGNING_SECRET=$(openssl rand -hex 16)   # keep it: the receiver verifies with it

curl -X POST localhost:8080/subscriptions \
  -H 'content-type: application/json' \
  -d "{\"target_url\":\"https://example.com/hook\",\"event_types\":[\"order.created\"],\"secret\":\"$SIGNING_SECRET\"}"

curl -X POST localhost:8080/events \
  -H 'content-type: application/json' \
  -d '{"type":"order.created","payload":{"order_id":42}}'

curl 'localhost:8080/deliveries?status=dead'
```

## Tests

```
go test ./...
```

- Pure-logic tests always run: HMAC signing against known digests
  (`internal/signing`), the backoff schedule shape and cap
  (`internal/backoff`), config parsing and defaults (`internal/config`), and the
  worker's single HTTP attempt against an `httptest` server, including the
  signature header, timeout, and non-2xx handling (`internal/worker`).
- DB-backed tests (`internal/store`, `internal/api`, the worker shutdown test) use
  `testcontainers-go` to run a real Postgres in Docker. They skip automatically
  under `go test -short` or when no Docker daemon is reachable, so
  `go test ./...` still passes without Docker.
- The outbox concurrency test starts two workers claiming the same set of
  due deliveries at once and asserts every row is handed to exactly one worker
  (the `SKIP LOCKED` guarantee).
- The shutdown test cancels the pool while a receiver is answering the first
  of three claimed deliveries, and asserts the first is recorded as delivered,
  the other two are back in `pending` with no attempt counted, and nothing is
  left in `processing`. Store tests cover `Release` and the stale reaper.
- The `e2e` workflow builds the binary, runs it against Postgres with a short
  retry schedule, and drives it with `tools/screenshots/run.mjs`: three real
  receivers (healthy, failing twice, down), 18 checks on statuses, attempt
  counts, signatures, secrets and error codes, then the screenshots below.

## Screenshots

Captured by the `e2e` workflow from a real run; secrets are generated per run
and masked.

| | |
|---|---|
| ![Three subscriptions, no secret in the responses](docs/screenshots/subscriptions.png) | ![One event fanned out to three deliveries](docs/screenshots/events.png) |
| ![Delivered and dead-lettered rows with attempts and last error](docs/screenshots/deliveries.png) | ![Replay and the 409, 422 and 404 answers](docs/screenshots/replay.png) |

## Layout

```
cmd/hookrelay/        process entrypoint: wires config, store, worker pool, HTTP server, graceful shutdown
internal/config/      environment configuration with defaults
internal/signing/     HMAC-SHA256 request signing and verification
internal/backoff/     exponential retry schedule
internal/store/       pgx pool, goose migrations, all SQL (subscriptions, events+outbox, deliveries)
internal/worker/      worker pool: claim, POST, sign, record result, schedule retry; release on shutdown; stale reaper
internal/api/         Gin router and handlers
internal/pgtest/      testcontainers Postgres helper for the DB-backed tests
docs/                 architecture, flows, user stories, screenshots
tools/screenshots/    end-to-end check against the running binary, draws docs/screenshots
```

## Scope and delivery guarantees

Deliberately out of scope for a learning project: authentication on the admin
API, per-subscription rate limiting, a dead-letter inspection UI, payload size
limits beyond what Postgres accepts, and horizontal scaling of the worker beyond
one process (the `SKIP LOCKED` claim already makes multi-process safe, but it is
not deployed or tested that way here). Delivery is at least once: receivers
should dedupe on `X-Hookrelay-Delivery`.
