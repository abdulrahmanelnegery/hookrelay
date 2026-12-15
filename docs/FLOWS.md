# Flows

## Publish an event (the outbox write)

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant A as API (internal/api)
    participant S as Store (internal/store)
    participant DB as Postgres
    P->>A: POST /events {type, payload}
    A->>A: validate type and JSON payload
    A->>S: CreateEventWithDeliveries(type, payload, MAX_ATTEMPTS)
    S->>DB: BEGIN
    S->>DB: INSERT INTO events ... RETURNING id
    S->>DB: INSERT INTO deliveries SELECT ... FROM subscriptions WHERE type matches or "*"
    S->>DB: COMMIT
    S-->>A: event, deliveries_created
    A-->>P: 202 {event, deliveries_created}
```

## Deliver with retries

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker goroutine
    participant DB as Postgres
    participant R as Receiver
    loop every POLL_INTERVAL while idle
        W->>DB: ClaimDue: SELECT ... FOR UPDATE OF d SKIP LOCKED LIMIT CLAIM_BATCH
        W->>DB: UPDATE status = processing
    end
    W->>R: POST payload + X-Hookrelay-Signature, -Event, -Delivery
    alt 2xx
        R-->>W: 200
        W->>DB: MarkDelivered (attempts + 1, delivered_at)
    else non-2xx, timeout or connection error
        R-->>W: 5xx / no answer
        alt attempts left
            W->>DB: RecordFailure: pending, next_retry_at = now + backoff(n)
        else budget used
            W->>DB: RecordFailure: dead
        end
    end
```

## One worker iteration

```mermaid
flowchart TD
    A[claim up to CLAIM_BATCH due rows] -->|error| B[log, sleep POLL_INTERVAL] --> A
    A -->|none due| B
    A -->|rows| C{shutting down?}
    C -->|yes| D[Release the unstarted claims<br/>back to pending] --> E([stop])
    C -->|no| F[attempt next claim<br/>not cancelled by shutdown,<br/>bounded by HTTP_TIMEOUT]
    F --> G[record delivered / retry / dead]
    G --> H{more claims in batch?}
    H -->|yes| C
    H -->|no| A
```

## Graceful shutdown

```mermaid
sequenceDiagram
    autonumber
    participant OS
    participant M as main
    participant H as HTTP server
    participant W as Worker pool
    participant DB as Postgres
    OS->>M: SIGTERM
    M->>H: Shutdown(SHUTDOWN_GRACE)
    M->>W: cancel context
    W->>W: finish the attempt in flight and record it
    W->>DB: Release(unstarted claim ids)
    W-->>M: all goroutines done (reaper too)
    M->>DB: close pool
```

## Crash recovery (reaper)

```mermaid
flowchart LR
    A[every REAP_INTERVAL] --> B["UPDATE deliveries SET status = pending<br/>WHERE status = processing<br/>AND updated_at older than STALE_AFTER"]
    B --> C{rows moved?}
    C -->|yes| D[log a warning with the count]
    C -->|no| A
    D --> A
```

## Retry schedule with the defaults

Computed by `backoff.Schedule(10s, 4, 1h, MAX_ATTEMPTS - 1)`, the same call
`main` logs at startup. Five attempts have four waits between them; after the
fifth failure the delivery is `dead`.

```mermaid
xychart-beta
    title "Wait before each retry, default config (seconds)"
    x-axis ["retry 1", "retry 2", "retry 3", "retry 4"]
    y-axis "seconds" 0 --> 700
    bar [10, 40, 160, 640]
```

| Retry | Wait | Elapsed since the first attempt (waits only) |
|---|---|---|
| 1 | 10s | 10s |
| 2 | 40s | 50s |
| 3 | 2m40s | 3m30s |
| 4 | 10m40s | 14m10s |

The measured run in `docs/screenshots/timeline.png` uses a short schedule
(`BACKOFF_BASE=1s`, `BACKOFF_FACTOR=2`, `MAX_ATTEMPTS=3`, so waits of 1s and 2s)
so the whole retry path fits in a CI job.
