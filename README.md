# Queuemaxxing 💪

Queuemaxxing is a self-contained HTTP work queue that combines FIFO or LIFO
ordering, numeric priority, delayed delivery, visibility leases, historical
replay, and a built-in dead-letter set. It persists directly to checksummed,
`fsync`-backed append-only files—no database, Redis, or external broker.

This is deliberately a single-node system. It is a take-home implementation,
not a claim to replace a mature distributed broker.

## Quick start

Requirements: Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
make install
make check
make run
```

Open [http://localhost:8000](http://localhost:8000). The dashboard can create a
queue, publish delayed/priority work, run concurrent producer and consumer
simulations, ACK/NACK/extend leases, inspect states, replay retained offsets, and
redrive dead messages.

Run several standalone workers in separate terminals:

```bash
uv run python -m worker.worker jobs --work-seconds 1
uv run python -m worker.worker jobs --work-seconds 0.2 --failure-rate 0.15 --retry-delay 2
```

Or run with Docker while keeping durable data on a named volume:

```bash
docker build -t queuemaxxing .
docker run --rm -p 8000:8000 -v queuemaxxing-data:/data queuemaxxing
```

Never run more than one Uvicorn worker. The in-memory indexes belong to one
process, and the data-directory file lock rejects a second server process.

## What it guarantees

- A successful mutation has been appended, flushed, and `fsync`ed before the
  response is returned.
- Concurrent consumers cannot hold two valid leases for the same message.
- Delivery is at least once. An unacknowledged delivery returns after its lease
  expires; consumers must make side effects idempotent.
- Priority selects the highest numeric value first. Equal priorities use the
  queue's immutable FIFO (lowest offset) or LIFO (highest offset) policy.
- A delayed message does not block eligible work. It joins normal ordering when
  its `available_at` time arrives.
- Exactly `max_delivery_attempts` leases are allowed. Failure of the last one
  moves the message to the queue-local dead-letter set.

The full contract is in [QUEUEMAXXING_SPEC.md](QUEUEMAXXING_SPEC.md), and the
implementation rationale is in [DESIGN.md](DESIGN.md). See [TESTING.md](TESTING.md)
for automated and manual verification of every component.

## API tour

Create a priority FIFO queue:

```bash
curl -sS http://localhost:8000/v1/queues \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"jobs",
    "order":"fifo",
    "priority_enabled":true,
    "default_delay_seconds":0,
    "default_visibility_timeout_seconds":30,
    "max_delivery_attempts":5,
    "message_retention_seconds":604800
  }'
```

Publish idempotently, then receive:

```bash
curl -sS http://localhost:8000/v1/queues/jobs/messages \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: resize-img-42' \
  -d '{"payload":{"image_id":"img-42"},"priority":10,"delay_seconds":0}'

curl -sS http://localhost:8000/v1/queues/jobs/messages/receive \
  -H 'Content-Type: application/json' \
  -d '{"visibility_timeout_seconds":30,"wait_timeout_seconds":10}'
```

Use the returned `message.id` and `receipt_handle` to ACK:

```bash
curl -sS http://localhost:8000/v1/queues/jobs/messages/MESSAGE_ID/ack \
  -H 'Content-Type: application/json' \
  -d '{"receipt_handle":"RECEIPT_HANDLE"}'
```

Interactive OpenAPI docs are available at `/docs`. Health endpoints are
`/health/live` and `/health/ready`.

## Persistence and restart demonstration

Data defaults to `./data` and can be changed with `QUEUEMAXXING_DATA_DIR`.
Each queue has a versioned binary WAL. Frames contain a length, version byte,
canonical JSON delta event, and CRC32 checksum. The process writes through
`fsync` before exposing a mutation in memory.

To demonstrate recovery:

1. Start the server and create a queue in the dashboard.
2. Publish available and delayed messages; lease one without ACKing it.
3. Stop the server with `Ctrl-C` and run `make run` again.
4. The queue and messages reappear. An unexpired lease stays hidden with its
   receipt; an expired lease is durably returned or dead-lettered before ready.

Recovery truncates only an incomplete final frame. A bad checksum or malformed
complete frame in the middle of a WAL aborts startup instead of silently losing
data. Snapshots and compaction are intentionally not implemented, so WAL growth
and longer startup replay are known MVP costs.

## How replay messages are handled

There are four distinct replay cases:

1. **Storage replay:** startup applies WAL events to reconstruct state.
2. **Delivery retry:** lease expiry or NACK makes unfinished work eligible again.
3. **Producer retry:** an `Idempotency-Key` returns the original publish for the
   same canonical input and rejects conflicting input.
4. **Historical replay:** an inclusive offset range copies retained *original*
   messages into new active messages with new IDs/offsets and
   `replayed_from_offset` lineage. Replayed/redriven copies are not recursively
   replayable.

Offsets identify enqueue history; they are not shared consumer commits. Priority,
delay, and LIFO allow offset 100 to finish before offset 20, so acknowledging by a
single high-water offset would incorrectly skip work. ACKs therefore fence one
leased message through its current receipt handle.

## How this becomes Pub/Sub

Add durable topic logs and subscription metadata. Producers append a payload once
to a topic. Each subscription owns independent cursor/completion state, leases,
retries, and acknowledgments. Consumers sharing a subscription compete for a
message; different subscriptions receive it independently. Payload bytes stay in
the topic log rather than being copied per subscription.

Strict FIFO subscriptions can advance a contiguous cursor around sparse active
leases. Priority and LIFO subscriptions need per-message completion state because
their ACKs are not contiguous. Multi-node Pub/Sub additionally requires a
replicated log, leader election, fencing epochs, quorum commits, and membership
management—not merely another HTTP route.

## Why use this instead of SQS, RabbitMQ, or Pulsar?

Use Queuemaxxing when the useful combination is delay + priority + FIFO/LIFO and
the operational requirement is one embeddable service with no database, broker,
or cloud account. It is suitable for local-first software, edge deployments,
development environments, demos, and small systems where inspectable local files
and low operational overhead matter.

Do **not** choose it for horizontal scale, multi-region availability, replication,
large integration ecosystems, enterprise auth, or vendor support. SQS,
RabbitMQ, and Pulsar are the honest choices for those workloads.

## If there were more time

- Crash-safe snapshots, WAL generations, and compaction
- Storage quotas, disk-watermark backpressure, and per-message expiration
- Batch publish/receive/ACK/NACK and dedicated cross-queue DLQ routing
- Metrics, tracing, structured audit logs, and administrative backups
- Authentication, per-queue authorization, and encryption at rest
- Replication, leader election, partitioning, and subscription-based Pub/Sub

## Development

```bash
make test       # pytest
make lint       # Ruff
make typecheck  # strict mypy
make check      # all of the above
```

Milestone work is developed on `codex/milestone-*` branches and squash-merged
into `dev`. Generated queue data, virtual environments, and test caches are not
tracked.

## Known limitations

- One node, one process, one Uvicorn worker
- POSIX file locking (Linux/macOS); Windows is not supported
- No replication, failover, authentication, authorization, or encryption
- No snapshots or WAL compaction; disk usage grows until those are added
- Wall-clock deadlines tolerate normal adjustments but not extreme backward jumps
- CRC32 detects accidental corruption; it is not a cryptographic integrity proof
