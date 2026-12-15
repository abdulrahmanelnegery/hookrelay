# User stories

Each story lists its acceptance criteria and the test that checks it.
"e2e" means `tools/screenshots/run.mjs`, which runs against the real binary and
Postgres in the `e2e` workflow.

## US-1 Register a receiver
As a service owner, I register a URL, the event types it wants, and a secret, so
that hookrelay sends it those events signed with my secret.

- `target_url` must be an absolute http or https URL; `event_types` must be
  non-empty with no empty strings; `secret` must be at least 8 characters.
  Otherwise 422 with an `error` message.
- `"*"` in `event_types` matches every event; duplicate types are dropped.
- The response is 201 with the subscription **without** its secret.

Tests: `TestSubscriptionCreateAndList`, `TestSubscriptionValidationRejectsBadInput`, e2e.

## US-2 Keep signing secrets private
As a service owner, I can list subscriptions without exposing anyone's secret,
so that read access to the API does not let someone forge signed requests.

- `GET /subscriptions` and `POST /subscriptions` never include `secret`.

Tests: `TestSubscriptionCreateAndList`, e2e ("exposes no secret").

## US-3 Publish an event once
As a producer, I post an event once and hookrelay takes care of every receiver.

- 202 with the stored event and `deliveries_created`.
- One delivery row per matching subscription, committed in the same
  transaction as the event; none for non-matching ones.
- Missing `type` or invalid `payload` is 422.

Tests: `TestCreateEventWithDeliveriesFansOutToMatchingSubscriptions`,
`TestCreateEventWithNoMatchCreatesNoDeliveries`, `TestEventFansOutAndDeliveriesListed`,
`TestEventRejectsMissingFields`, e2e.

## US-4 Receive verified requests
As a receiver, every request I get proves it came from hookrelay.

- Body is the event payload; `X-Hookrelay-Signature: sha256=<hex HMAC of the body>`;
  `X-Hookrelay-Event` and `X-Hookrelay-Delivery` headers are set.

Tests: `TestDeliverSuccess`, `internal/signing` tests, e2e ("valid HMAC signature").

## US-5 Survive a receiver outage
As a receiver owner, a short outage on my side does not lose events.

- A non-2xx, timeout or connection error schedules a retry after
  `backoff(attempt)`; the attempt count, last status and error are stored.
- After `MAX_ATTEMPTS` failures the delivery becomes `dead`.

Tests: `TestRecordFailureSchedulesRetryThenMarksDead`, `TestDeliverNon2xxIsError`,
`internal/backoff` tests, e2e (flaky receiver delivered on attempt 3, down receiver dead after 3).

## US-6 Inspect and replay failures
As an operator, I can see failed deliveries and send them again once the receiver is fixed.

- `GET /deliveries?status=dead` lists them with `last_status_code` and `last_error`.
- `POST /deliveries/{id}/replay` requeues a `dead` or `delivered` delivery with
  a fresh attempt budget (200), answers 409 while it is pending or processing,
  404 for an unknown id and 400 for a malformed id.

Tests: `TestReplayRequeuesDeadDeliveryAndRejectsPending`, `TestReplayUnknownIDIsNotFound`,
`TestReplayUnknownAndMalformedID`, `TestListDeliveriesRejectsUnknownStatus`, e2e.

## US-7 Deploy without losing work
As an operator, restarting or redeploying hookrelay never strands deliveries.

- On SIGTERM, an attempt already sent runs to completion and its result is recorded.
- Claims the worker had not started go back to `pending` with no attempt counted.
- If the process dies without a clean shutdown, rows left in `processing` go
  back to `pending` after `STALE_AFTER`.

Tests: `TestShutdownFinishesTheInFlightAttemptAndReleasesTheRest`,
`TestReleaseReturnsClaimsWithoutCountingAnAttempt`,
`TestReleaseStaleOnlyMovesRowsOlderThanTheThreshold`,
`TestLoadRejectsStaleAfterNotLongerThanHTTPTimeout`.
