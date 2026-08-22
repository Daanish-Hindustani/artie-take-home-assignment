# Queuemaxxing — Technical Specification

## 1. Product Summary

Queuemaxxing is a self-contained HTTP work queue that combines:

- FIFO or LIFO ordering
- Optional numeric priority
- Delayed message delivery
- At-least-once processing through visibility leases
- Retained-history replay by enqueue offset
- A built-in, queue-local dead-letter set

The service owns its storage. It must not use Redis, SQLite, PostgreSQL, Kafka,
RabbitMQ, Amazon SQS, an embedded database, or another queue. Durable state is
stored in append-only write-ahead logs (WALs) managed directly by the service.

The MVP is a concurrent, single-node, single-process service. It includes a
browser dashboard and CLI worker that demonstrate all supported behavior.

## 2. Goals and Non-Goals

The MVP must:

1. Expose all queue operations through an HTTP JSON API.
2. Support immutable per-queue FIFO or LIFO ordering.
3. Optionally select by priority before applying FIFO/LIFO tie-breaking.
4. Hide messages until their delay expires.
5. Persist acknowledged mutations before returning success.
6. Recover queues and messages after graceful or unexpected restarts.
7. Support concurrent producers and consumers without double-leasing.
8. Redeliver messages that are not acknowledged before lease expiration.
9. Move repeatedly failed messages into a built-in dead-letter set.
10. Retain completed and dead messages for configurable historical replay.
11. Deduplicate retried publish requests using durable idempotency keys.
12. Include automated tests, a dashboard, a CLI worker, and documentation.

The MVP does not provide:

- Multiple server nodes, replication, failover, or distributed consensus
- Multiple Uvicorn workers sharing one data directory
- Kafka-style partitions, consumer groups, or committed consumer offsets
- Exactly-once processing
- Authentication or authorization
- Cross-queue dead-letter routing
- Snapshots, WAL compaction, or bounded WAL growth
- Enterprise observability or multi-region deployment

These limitations must be stated plainly in the README.

## 3. Technology and Runtime

- Python 3.12
- FastAPI and Uvicorn, with exactly one Uvicorn worker
- `asyncio` for request concurrency and long polling
- Python standard-library file, checksum, heap, JSON, and locking primitives
- `pytest`, `pytest-asyncio`, and HTTPX for tests
- Plain HTML, CSS, and JavaScript for the dashboard

The process must obtain an exclusive OS file lock on `<data-dir>/server.lock`
before loading queue data. Startup fails with a clear error if another process
holds the lock. Supported production targets are Linux and macOS; Windows file
locking is outside the MVP.

Runtime configuration is provided through environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUEUEMAXXING_DATA_DIR` | `./data` | Root directory for durable state. |
| `QUEUEMAXXING_MAX_MESSAGE_BYTES` | `262144` | Maximum UTF-8 JSON payload size. |
| `QUEUEMAXXING_LOG_LEVEL` | `INFO` | Application log level. |

## 4. Queue Configuration

Example:

```json
{
  "name": "image-jobs",
  "order": "fifo",
  "priority_enabled": true,
  "default_delay_seconds": 0,
  "default_visibility_timeout_seconds": 30,
  "max_delivery_attempts": 5,
  "message_retention_seconds": 604800
}
```

| Field | Validation and behavior |
| --- | --- |
| `name` | Required; 1–64 characters; must match `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`. |
| `order` | Required; `fifo` or `lifo`. |
| `priority_enabled` | Required boolean. |
| `default_delay_seconds` | Integer from 0 through 604800; default 0. |
| `default_visibility_timeout_seconds` | Integer from 1 through 43200; default 30. |
| `max_delivery_attempts` | Integer from 1 through 100; default 5. |
| `message_retention_seconds` | Integer from 60 through 2592000; default 604800. |

All queue configuration is immutable. Repeating queue creation with identical
configuration returns the existing queue with `200 OK`. A conflicting creation
returns `409 Conflict`.

Queue names are validated before being used as directory names. Percent-decoded
path separators, `.` and `..` are invalid.

## 5. Message Model and State

```json
{
  "id": "msg_01JABC123",
  "queue": "image-jobs",
  "payload": {"image_id": "img-42", "operation": "resize"},
  "priority": 10,
  "offset": 42,
  "replayed_from_offset": null,
  "redriven_from_message_id": null,
  "created_at": "2026-08-21T20:00:00Z",
  "available_at": "2026-08-21T20:01:00Z",
  "state": "delayed",
  "delivery_count": 0,
  "terminal_at": null
}
```

The payload may be any valid JSON value. Its canonical compact JSON encoding
must not exceed `QUEUEMAXXING_MAX_MESSAGE_BYTES`. Priority is a signed 32-bit
integer. When priority is disabled, supplied priority is accepted and stored but
does not affect delivery order. Its default is 0.

Each enqueue receives a monotonically increasing queue-local `offset`; offsets
start at 1 and are never reused. Replay and redrive create new messages with new
IDs and offsets. IDs and receipt handles must contain at least 128 bits of
cryptographically random entropy; prefixes are for readability only.

Message states are:

- `delayed`: active, with `available_at` in the future
- `available`: active and eligible for selection
- `in_flight`: leased and temporarily hidden
- `completed`: acknowledged successfully
- `dead`: exhausted its delivery attempts

`delayed` and `available` are derived from `available_at` for active, unleased
messages; delayed promotion does not require a WAL event. Active messages never
expire due to retention. `terminal_at` is set only on transition to `completed`
or `dead`, and the retention clock begins at that time.

## 6. Ordering Semantics

Selection is atomic and follows this order:

1. Exclude terminal, in-flight, and not-yet-available messages.
2. If priority is enabled, choose the highest numeric priority.
3. Break ties by queue order:
   - FIFO chooses the lowest offset.
   - LIFO chooses the highest offset.
4. Durably lease the chosen message before returning it.

If priority is disabled, all active messages are treated as equal priority. A
delayed older message does not block a newer eligible message. When it becomes
eligible, it participates in the normal selection rules; it does not jump ahead
except where its priority and FIFO/LIFO offset require it.

## 7. Delivery, Retries, and Dead Letters

Delivery is at least once. Receiving a message creates a lease containing the
message ID, a random receipt handle, lease expiration, and delivery attempt.
`delivery_count` increments when the lease is durably created.

Only the current, unexpired receipt handle may ACK, NACK, or extend a lease. A
stale, mismatched, or expired handle returns `409 Conflict` with
`invalid_receipt_handle`. An unknown message returns `404 Not Found`.

- ACK moves the message to `completed` and records `terminal_at`.
- NACK invalidates the lease. Before the attempt limit, it makes the message
  immediately available or delayed by `retry_delay_seconds`.
- Lease expiry has the same retry/dead-letter decision as NACK with zero delay.
- Lease extension replaces the expiration deadline but does not increment the
  delivery count.

`max_delivery_attempts` is the exact number of leases permitted. With a limit of
5, the message may be delivered five times. NACK or expiry of the fifth delivery
moves it to `dead`; there is no sixth delivery.

The built-in dead-letter set is the collection of `dead` messages in the same
queue and WAL. Redrive creates a new active message with the dead message's
payload and priority, no inherited delay, a new ID and offset, and
`redriven_from_message_id` pointing to the dead source. The source remains dead
until its retention expires. Redriving an active or completed message returns
`409 Conflict`.

Receipt handles are persisted as part of lease events. After restart, an
unexpired lease remains valid and invisible; an expired lease is resolved before
the server accepts traffic.

Consumers must make processing idempotent. The service does not promise
exactly-once execution.

## 8. Retention, Replay, and Idempotency

### Historical replay

Only retained original publishes are replayable. A message is an original when
both `replayed_from_offset` and `redriven_from_message_id` are null. Replayed and
redriven copies cannot themselves be selected as historical replay sources.

Replay selects retained originals whose offsets fall in the inclusive requested
range. Each copy receives a new ID and offset, preserves payload and priority,
uses no delay, and records `replayed_from_offset`. A single replay request is one
atomic WAL event: recovery produces all copies or none.

`from_offset` must be at least 1 and no greater than `to_offset`; a range may span
at most 10,000 offsets and may create at most 1,000 messages. Invalid ranges
return `422 Unprocessable Entity`. If the range includes an original offset whose
history expired, return `410 Gone` without creating any copies. A valid range
with no replayable originals returns `201 Created` with a count of zero.

### Retention cleanup

Completed and dead messages remain available for listing and, for originals,
replay until `terminal_at + message_retention_seconds`. Cleanup removes the
payload, metadata, and associated idempotency mapping from live indexes and is
recorded durably. WAL bytes are not compacted in the MVP, so startup replay must
honor retention-expiration events rather than resurrecting removed history.

Cleanup runs periodically and may also occur lazily while holding the queue lock.
Expiration does not alter an already active replayed or redriven copy.

### Producer idempotency

`Idempotency-Key` is optional, 1–128 visible ASCII characters, and scoped to one
queue. The stored fingerprint covers canonical payload JSON, priority, and the
effective delay.

- First request: create durably and return `201 Created`.
- Same key and fingerprint: return the original message with `200 OK` and
  `Idempotent-Replayed: true`.
- Same key and different fingerprint: return `409 Conflict` with
  `idempotency_conflict`.

The key remains reserved while its message is active and throughout completed or
dead retention. It may be reused only after durable retention cleanup.

## 9. HTTP API

All non-empty request and response bodies use JSON. Timestamps are UTC RFC 3339
strings. Unknown JSON fields are rejected. Errors use:

```json
{
  "error": {
    "code": "queue_not_found",
    "message": "Queue image-jobs does not exist"
  }
}
```

Validation errors use the same envelope with code `validation_error`; internal
errors do not expose stack traces or filesystem details.

### 9.1 Create queue

`POST /v1/queues`

Accepts the queue configuration in Section 4. Returns `201 Created` for a new
queue, `200 OK` for an identical existing queue, or `409 Conflict` for different
configuration.

### 9.2 List queues

`GET /v1/queues`

Returns an array of queue configurations and counts for `delayed`, `available`,
`in_flight`, `completed`, and `dead`. Counts reflect expired delays and leases at
the time the queue lock is acquired.

### 9.3 Get queue

`GET /v1/queues/{queue_name}`

Returns configuration and current counts, or `404 Not Found`.

### 9.4 Publish

`POST /v1/queues/{queue_name}/messages`

Optional header: `Idempotency-Key`.

```json
{
  "payload": {"image_id": "img-42", "operation": "resize"},
  "priority": 10,
  "delay_seconds": 60
}
```

`priority` and `delay_seconds` are optional. Delay is an integer from 0 through
604800 and defaults to the queue setting. Success returns the public message.

### 9.5 List messages

`GET /v1/queues/{queue_name}/messages?state=dead&after_offset=40&limit=50`

`state` is optional and may be any state in Section 5. `after_offset` defaults to
0. `limit` defaults to 50 and must be 1–100. Results are ordered by ascending
offset regardless of delivery policy and include messages with offset greater
than `after_offset`. The response contains `messages` and `next_after_offset`;
the cursor is null when no further matching result exists. Receipt handles are
never returned by this administrative endpoint.

### 9.6 Receive

`POST /v1/queues/{queue_name}/messages/receive`

```json
{
  "visibility_timeout_seconds": 30,
  "wait_timeout_seconds": 10
}
```

Visibility timeout is optional, defaults to the queue setting, and must be 1–
43200. Wait timeout is optional, defaults to 0, and must be 0–30. A successful
response is `200 OK` with `message`, `receipt_handle`, and `lease_expires_at`.
Timeout with no eligible message returns `204 No Content` with no body.

Long polling waits on an `asyncio.Condition`. It wakes for publishes, NACKs,
expired leases, and the nearest delayed availability time, and always rechecks
eligibility under the queue lock to tolerate spurious or lost notifications.

### 9.7 Acknowledge

`POST /v1/queues/{queue_name}/messages/{message_id}/ack`

Body: `{"receipt_handle": "rcpt_..."}`. Success returns `200 OK` with the updated
public message.

### 9.8 Reject

`POST /v1/queues/{queue_name}/messages/{message_id}/nack`

```json
{
  "receipt_handle": "rcpt_...",
  "retry_delay_seconds": 10
}
```

Retry delay defaults to 0 and must be 0–604800. Success returns `200 OK` with the
updated public message, whose state is `available`, `delayed`, or `dead`.

### 9.9 Extend lease

`POST /v1/queues/{queue_name}/messages/{message_id}/lease`

```json
{
  "receipt_handle": "rcpt_...",
  "visibility_timeout_seconds": 60
}
```

The new timeout is measured from the successful extension time. Success returns
`200 OK` with `lease_expires_at`.

### 9.10 Replay originals

`POST /v1/queues/{queue_name}/replays`

Body: `{"from_offset": 100, "to_offset": 200}`. Success is `201 Created` with
`replayed_count`, `first_new_offset`, and `last_new_offset`; offset fields are
null when the count is zero.

### 9.11 Redrive a dead message

`POST /v1/queues/{queue_name}/messages/{message_id}/redrive`

The request has no body. Success returns `201 Created` with the new public
message.

### 9.12 Health

`GET /health/live` returns `200 OK` once the process is running.
`GET /health/ready` returns `200 OK` only after lock acquisition and recovery.

## 10. Internal Architecture and Concurrency

The service contains:

1. HTTP API and validation
2. Queue manager and per-queue state machines
3. WAL codec, writer, and recovery loader
4. Scheduler for lease expiry and retention cleanup
5. Static dashboard host

Each queue maintains in-memory indexes for active ordering, delayed eligibility,
in-flight leases, all non-expired messages by ID and offset, retained originals,
and idempotency keys. The WAL is authoritative; indexes are rebuilt at startup.

Each queue owns one `asyncio.Lock` and a condition associated with that lock.
Every state read that needs a consistent view and every state mutation acquires
it. Independent queues can progress concurrently. Queue creation is protected by
a manager lock.

A mutation performs validation, event construction, WAL append, flush and
`fsync`, then in-memory application while retaining the queue lock. File I/O may
run through `asyncio.to_thread`; the lock remains held so same-queue operations
cannot overtake the durable write. No code may acquire two queue locks at once.

The scheduler acquires the same queue lock. Delay eligibility is time-derived.
Each expired lease is persisted as `LEASE_EXPIRED` or `MESSAGE_DEAD` before the
new state becomes visible. On startup, recovery writes equivalent events for
expired leases before readiness.

Wall-clock UTC timestamps determine delay, lease, and retention deadlines.
Tests inject a clock; production tolerates ordinary clock adjustments but does
not claim correctness under extreme backward wall-clock jumps.

## 11. Persistence and Recovery

### Files

```text
data/
  server.lock
  queues/
    image-jobs/
      queue.wal
```

Queue-directory creation and initial WAL creation must `fsync` the relevant
parent directory. Generated data is excluded from Git.

### WAL frame

Every frame is:

```text
4-byte big-endian body length
1-byte format version
UTF-8 canonical JSON event payload
4-byte big-endian CRC32 of version byte plus payload
```

Version 1 is the only supported version. Body length includes the version byte
and payload but not the length or checksum fields. Recovery rejects a body larger
than the configured safe frame limit before allocating memory. Event payloads
contain a monotonically increasing event sequence, event type, UTC timestamp,
and complete data needed to apply the transition deterministically.

Required event types are:

- `QUEUE_CREATED`
- `MESSAGE_ENQUEUED`
- `MESSAGE_LEASED`
- `MESSAGE_ACKED`
- `MESSAGE_NACKED`
- `LEASE_EXTENDED`
- `LEASE_EXPIRED`
- `MESSAGE_DEAD`
- `MESSAGES_REPLAYED`
- `MESSAGE_REDRIVEN`
- `MESSAGE_RETENTION_EXPIRED`

Queue creation is not visible until its directory, initial event, WAL contents,
and directory entries are durable.

### Recovery

Before accepting traffic:

1. Acquire `server.lock`.
2. Discover and validate queue directories.
3. Decode each WAL from offset zero and apply events in sequence.
4. Verify frame versions, checksums, event schemas, and contiguous sequences.
5. If EOF contains an incomplete final frame, truncate to the last valid byte and
   `fsync` the file.
6. Fail startup on checksum, schema, sequence, or decoding corruption before EOF.
7. Durably resolve expired leases and retention before reporting ready.

The service must never silently skip a complete corrupt frame. WAL-only storage
is mandatory for the MVP. Snapshots and compaction are future optimizations.

## 12. Demo Application

The server hosts a responsive dashboard at `/` that can:

- Create FIFO/LIFO queues and enable priority
- Publish JSON payloads with priority and delay
- Show state counts and paginated messages
- Run configurable simulated producers and consumers concurrently
- Show which browser consumer leased each message
- ACK, NACK, and extend active leases
- Observe lease expiry and redelivery
- Select an original offset range for replay
- Inspect dead messages and redrive them
- Explain how to stop/restart the server and verify recovery

The repository also includes a CLI worker that receives repeatedly, simulates a
configurable processing duration and failure rate, and ACKs or NACKs. Multiple
worker processes demonstrate client concurrency; they do not create additional
server workers.

## 13. Repository Structure

```text
app/
  main.py
  api/
  queue/
  storage/
  scheduler/
worker/
web/
tests/
pyproject.toml
Makefile
Dockerfile
README.md
DESIGN.md
QUEUEMAXXING_SPEC.md
```

`DESIGN.md` must exist before production code and remain synchronized with the
implementation. It documents component boundaries, state machine, ordering,
WAL framing, indexes, locking, failure recovery, API decisions, complexity, and
the path toward Pub/Sub and replication.

## 14. Milestones and Required Tests

### Milestone 1 — In-memory engine

- Queue configuration, messages, offsets, history, FIFO/LIFO, priority, delay
- Unit tests for all ordering combinations, ties, delayed eligibility, validation,
  offset monotonicity, and payload limits

### Milestone 2 — Delivery lifecycle

- Receive, leases, ACK, NACK, extension, expiry, attempt limit, dead set, redrive
- Tests for stale handles, exact attempt boundary, lineage, lease races, and clock
  boundaries

### Milestone 3 — Durable storage

- Framed WAL, durable append, event application, process lock, full recovery
- Tests for restart state, unexpired/expired leases, idempotency, retention, atomic
  replay, partial tail frames, middle corruption, and monotonic sequences

### Milestone 4 — HTTP and concurrency

- REST API, errors, pagination, conditions, scheduler, health endpoints
- Async tests for concurrent producers/consumers, no double leasing, ACK/expiry
  races, unrelated-queue progress, validation, conflicts, and empty long polls

### Milestone 5 — Demo and documentation

- Dashboard, CLI worker, Dockerfile, Makefile, README, and final DESIGN audit
- Smoke tests for static assets and CLI; documented restart demonstration
- Full test suite, deterministic stress runs, lint, and type checking

## 15. Acceptance Criteria

The MVP is complete only when:

1. FIFO, LIFO, priority, and delay behave exactly as specified.
2. Concurrent consumers never hold overlapping valid leases for one message.
3. All successful mutations survive a forced process restart.
4. Unacknowledged work is retried and acknowledged work does not reappear.
5. Attempt exhaustion, dead inspection, and redrive work across restart.
6. Idempotency, retention, and original-only offset replay survive restart.
7. Corrupt middle WAL data fails loudly and incomplete tail data recovers safely.
8. Dashboard and CLI visibly exercise the major behavior.
9. Tests, stress tests, lint, and type checks pass.
10. README, DESIGN, tests, and runtime behavior agree.

## 16. Pub/Sub Refactor

To evolve into Pub/Sub, producers append once to a durable topic log and named
subscriptions own independent cursors, leases, retries, and acknowledgment state.
Consumers sharing a subscription compete for each topic message; different
subscriptions receive it independently. Payloads remain in the topic log rather
than being copied per subscription. Topic retention must account for every
subscription cursor or an explicit retention ceiling.

Priority and LIFO complicate cursor advancement because completion is no longer
contiguous. A subscription using those modes needs per-message completion state;
a strict FIFO subscription can use a contiguous cursor plus sparse outstanding
leases. Moving to multiple nodes additionally requires leader election,
replication, fencing, and an atomic metadata protocol.

## 17. Future Features and Positioning

Future work includes snapshots and WAL compaction, cross-queue DLQs, batch APIs,
per-message expiration, quotas and backpressure, metrics and tracing, auth,
encryption, webhooks, backup/restore, replication, partitioning, and consumer
groups.

Queuemaxxing should not claim to replace mature brokers. Its value proposition is
a small, self-contained service combining delay, priority, FIFO, and LIFO without
an external database or broker. It fits local-first software, edge deployments,
development environments, and small systems where operational simplicity matters
more than horizontal scale or ecosystem maturity. Workloads requiring massive
throughput, multi-region availability, mature integrations, or enterprise support
should choose SQS, RabbitMQ, Kafka, or Pulsar.

## 18. Git Delivery Workflow

Create `dev` from `main`. Perform this specification revision on
`codex/specification`, squash-merge it into `dev`, and stop for specification
review before application implementation.

After approval, create each milestone branch from the latest `dev` using
`codex/milestone-N-description`. Run that milestone's required tests, commit the
work, and squash-merge it into `dev`, leaving one commit per milestone. Do not
push, open a pull request, merge `dev` into `main`, or send submission email
without separate authorization.
