# Architecture

hookrelay is one Go process with two halves that share one Postgres pool: an
HTTP API that accepts work, and a worker pool that does it. They never call each
other. The only thing between them is the `deliveries` table, which is the queue.

## Components

```mermaid
flowchart LR
    client([API client]) -->|POST /subscriptions<br/>POST /events<br/>GET /deliveries<br/>POST /deliveries/:id/replay| api

    subgraph proc[hookrelay process]
        api[internal/api<br/>Gin handlers]
        pool[internal/worker<br/>worker pool + reaper]
        signing[internal/signing<br/>HMAC-SHA256]
        backoff[internal/backoff<br/>retry schedule]
        store[internal/store<br/>all SQL, pgx pool]
        cfg[internal/config<br/>env with defaults]
    end

    api --> store
    pool --> store
    pool --> signing
    pool --> backoff
    store --> pg[(Postgres<br/>subscriptions, events,<br/>deliveries = outbox)]
    pool -->|POST payload<br/>X-Hookrelay-Signature| rcv([subscriber URLs])
    cfg -.-> api
    cfg -.-> pool
```

| Package | Owns | Depends on |
|---|---|---|
| `cmd/hookrelay` | wiring, signal handling, graceful shutdown | everything below |
| `internal/api` | HTTP contract: routing, input validation, status codes | `store`, `config` |
| `internal/worker` | claim, attempt, record, retry; release on shutdown; stale reaper | `store`, `signing`, `backoff`, `config` |
| `internal/store` | every SQL statement, migrations, the domain types | `pgx`, `goose` |
| `internal/signing` | `Sign` and `Verify` for the signature header | stdlib only |
| `internal/backoff` | `Delay(n)` and `Schedule(count)` | stdlib only |
| `internal/config` | environment parsing, defaults, validation | stdlib only |

The rule the layout enforces: SQL lives only in `store`, HTTP only in `api`,
and outgoing requests only in `worker`. `signing` and `backoff` are pure
functions with no I/O, so they are tested without a database.

## Data model

```mermaid
erDiagram
    SUBSCRIPTIONS ||--o{ DELIVERIES : "receives"
    EVENTS ||--o{ DELIVERIES : "fans out to"
    SUBSCRIPTIONS {
        uuid id PK
        text target_url
        text_array event_types "GIN index; * matches all"
        text secret "write-only, never returned by the API"
        timestamptz created_at
        timestamptz updated_at
    }
    EVENTS {
        uuid id PK
        text type
        jsonb payload
        timestamptz created_at
    }
    DELIVERIES {
        uuid id PK
        uuid event_id FK
        uuid subscription_id FK
        text status "pending, processing, delivered, dead"
        int attempts
        int max_attempts
        int last_status_code
        text last_error
        timestamptz next_retry_at "partial index WHERE status = pending"
        timestamptz delivered_at
        timestamptz updated_at "used by the stale reaper"
    }
```

## Delivery lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: POST /events (same transaction as the event)
    pending --> processing: ClaimDue (FOR UPDATE SKIP LOCKED)
    processing --> delivered: 2xx
    processing --> pending: failure, attempts left (next_retry_at = now + backoff)
    processing --> dead: failure, attempt budget used
    processing --> pending: shutdown before the attempt started (Release, no attempt counted)
    processing --> pending: stuck longer than STALE_AFTER (reaper, no attempt counted)
    dead --> pending: POST /deliveries/:id/replay
    delivered --> pending: POST /deliveries/:id/replay
```

Two transitions were added in this revision: **Release** and the **reaper**.
Before them, a delivery claimed by a worker that was shut down or crashed stayed
in `processing` for good, because nothing ever selects `processing` rows again.

## Patterns used, and why

| Pattern | Where | Why it fits here |
|---|---|---|
| Transactional outbox | `store.CreateEventWithDeliveries` | The event and its delivery rows commit together, so an accepted event can never be missing deliveries, and no broker can disagree with the database. |
| Competing consumers | `store.ClaimDue` with `FOR UPDATE ... SKIP LOCKED` | Many workers (or processes) poll the same table and always get disjoint rows, without a lock manager. |
| Worker pool | `worker.Pool.Run` | A fixed number of goroutines bounds concurrent outgoing requests and database connections. |
| Exponential backoff with a cap | `backoff.Delay` | Spreads retries out so a struggling receiver gets time to recover, without unbounded waits. |
| Dead-letter state + replay | `status = dead`, `store.Replay` | Failures stay inspectable and can be retried by hand once the receiver is fixed. |
| HMAC message signing | `signing.Sign` / `Verify` | Receivers can prove the request came from hookrelay and was not changed in transit. |
| Repository | `internal/store` | One place owns persistence; handlers and workers call methods, not SQL. |
| Lease recovery (reaper) | `worker.reap` + `store.ReleaseStale` | A claim is a lease that expires after `STALE_AFTER`; a crashed worker cannot hold rows forever. |

## Delivery guarantee

At least once. A receiver can get the same delivery twice when an attempt
succeeded but the process died before recording it, or when the reaper releases
a row whose attempt was in fact still running past `STALE_AFTER` (prevented by
requiring `STALE_AFTER > HTTP_TIMEOUT`). Every request carries
`X-Hookrelay-Delivery: <delivery id>` so receivers can drop duplicates.

## Configuration

All settings are environment variables; only `DATABASE_URL` is required.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | (required) | Postgres connection string |
| `HTTP_ADDR` | `:8080` | API listen address |
| `WORKERS` | `4` | worker goroutines |
| `CLAIM_BATCH` | `10` | rows claimed per round trip |
| `POLL_INTERVAL` | `1s` | wait after an empty poll |
| `MAX_ATTEMPTS` | `5` | attempts before `dead` |
| `BACKOFF_BASE` / `BACKOFF_FACTOR` / `BACKOFF_CAP` | `10s` / `4` / `1h` | retry schedule |
| `HTTP_TIMEOUT` | `10s` | one outgoing request |
| `MAX_RESPONSE_BYTES` | `65536` | response body read limit |
| `SHUTDOWN_GRACE` | `25s` | HTTP server drain time |
| `STALE_AFTER` | `5m` | age after which a `processing` row is released; must exceed `HTTP_TIMEOUT` |
| `REAP_INTERVAL` | `1m` | how often the reaper runs |

## Known limits

- No authentication on the API; anyone who can reach it can register receivers.
- No per-receiver rate limiting or payload size limit beyond Postgres.
- `GET /deliveries` is a flat list with a status filter and a limit; no paging cursor.
- Multi-process deployment is safe by construction (`SKIP LOCKED`, reaper) but
  is not exercised by the tests.
