# Queuemaxxing Design

This document describes the implemented architecture. `QUEUEMAXXING_SPEC.md` is
the product contract; this document explains how the code satisfies it.

## System context

One Uvicorn process hosts a FastAPI application, a `QueueManager`, a scheduler,
and static dashboard files. Producers and consumers use the JSON HTTP API. The
manager owns queue objects; each queue owns its in-memory indexes, lock, condition,
and WAL. No database or external broker is used.

```text
browser / worker / HTTP client
            |
         FastAPI
            |
       QueueManager
       /     |     \
   Queue A Queue B Queue C       (one lock and WAL per queue)
            |
      background scheduler
```

The data directory has one process lock and one framed `queue.wal` per queue.
The server becomes ready only after the process lock is held and every WAL has
been recovered.

## State machine

```text
publish -> delayed --time--> available -> in_flight -> completed
                            ^       |          |
                            |       |          +-- NACK/expiry before limit
                            |       +------------- delayed retry
                            +--------------------- immediate retry
                                               |
                                               +-- NACK/expiry at limit -> dead
dead --redrive--> new available message
retained original --replay--> new available message(s)
```

`delayed` and `available` are derived operational states. Terminal messages start
their retention clock on ACK or dead-lettering. Active messages do not expire.

## Ordering and indexes

Each queue has a ready heap and a delayed min-heap. Ready keys are
`(-priority, offset)` for priority FIFO, `(-priority, -offset)` for priority LIFO,
and the same keys with priority fixed to zero when priority is disabled. The
delayed heap is `(available_at, offset, message_id)`. Due entries are promoted
before selection. State changes use lazy invalidation: a heap entry is discarded
when the authoritative message state no longer matches it.

Messages are also indexed by ID and offset. This makes lookup O(1), ordered
administrative listing O(n log n), enqueue and promotion O(log n), and receive
amortized O(log n). Retained originals and idempotency keys have dedicated maps.

## Delivery and concurrency

Every queue mutation holds that queue's `asyncio.Lock`. Selection, durable lease
append, and state application are one critical section, so two consumers cannot
receive the same active delivery. A condition tied to the lock supports long
polls. Waiters re-check state in a loop and bound their wait by the request
deadline and nearest delayed/lease deadline.

The manager lock protects queue creation and registry updates. Code never holds
two queue locks, preventing cross-queue deadlocks. Disk append and `fsync` run in
a worker thread while the queue lock remains held. Other queues continue, but
same-queue mutations cannot overtake a durable write.

Receipt handles are single-lease fencing tokens. ACK, NACK, and extension require
the current unexpired handle. Attempt exhaustion is checked after the permitted
delivery fails; a limit of five allows exactly five leases.

## WAL and durability

Each frame is a 4-byte big-endian body length, 1-byte version, canonical UTF-8
JSON event, and a 4-byte CRC32 of version plus payload. Events include a contiguous
sequence number, type, timestamp, and the complete changed message records plus
offset/idempotency metadata needed to apply that transition. Batch replay carries
all new copies in one frame, making it atomic without rewriting unrelated state.

For a mutation the queue validates, constructs the event, appends it, flushes and
`fsync`s, and only then applies it to memory. Batch replay is a single event so it
recovers all copies or none. Queue creation also synchronizes parent directory
entries.

Recovery scans from byte zero. A partial final frame is truncated to the last
valid boundary. Invalid versions, checksums, JSON, schemas, or sequence numbers in
a complete frame abort startup. Recovery applies events without generating new
IDs or timestamps. Expired leases and retention are durably resolved before the
ready endpoint succeeds.

Snapshots are intentionally absent. WAL growth and replay time are accepted MVP
tradeoffs. Safe compaction would require an atomic snapshot/WAL generation
protocol and crash tests at every rename and synchronization boundary.

## Replay, retention, and idempotency

Offsets identify queue-local enqueue history; they are not consumer commits.
Historical replay copies only original messages and writes new messages with new
offsets plus `replayed_from_offset`. Redriving a dead message similarly creates a
new offset and records `redriven_from_message_id`.

Idempotency fingerprints canonical payload, priority, and effective delay. The
mapping survives while its message is active and through terminal retention.
Cleanup is a WAL event, so recovery cannot resurrect expired history or keys.

## Failure handling

- Crash before an append is durable: the API did not promise success.
- Crash after `fsync` but before response: retrying with the same idempotency key
  returns the original publish.
- Partial tail write: truncate it during recovery.
- Complete corrupted frame: fail loudly; do not guess past corruption.
- Consumer crash: the durable lease expires and is retried or dead-lettered.
- Server crash with an unexpired lease: restore the lease and receipt handle.
- Second server process: reject it through the exclusive data-directory lock.
- Disk write or `fsync` error: leave memory unchanged and return a service error.

## API decisions

Receipt-based acknowledgments are required because priority, delays, and LIFO let
higher offsets complete before lower ones. A shared committed offset would falsely
acknowledge gaps. Offset pagination remains appropriate for administrative
listing and replay selection.

The dead-letter set stays inside its source queue and WAL. Cross-queue routing was
rejected because two independent WAL appends cannot provide atomic transfer
without a transaction/recovery protocol.

## Pub/Sub and replication path

Pub/Sub introduces append-only topic logs and subscription-owned cursors, leases,
and completion state. Consumers on one subscription compete; different
subscriptions independently observe the same topic message. Strict FIFO can use
a contiguous cursor plus sparse leases. Priority and LIFO require per-message
completion state because acknowledgments are not contiguous.

Multi-node operation additionally needs a replicated log, leader election,
fencing epochs, quorum commits, membership changes, and replicated metadata. It
is not a safe incremental switch on the single-process storage engine.
