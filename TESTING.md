# Queuemaxxing Testing Guide

This guide explains how to verify every major component of Queuemaxxing. The
automated suites are authoritative; the manual scenarios are useful for demos and
end-to-end validation.

## 1. Test setup

Requirements:

- Python 3.12
- [`uv`](https://docs.astral.sh/uv/)
- `curl` for manual API checks
- `jq` for extracting values from manual API responses
- Docker Desktop or Docker Engine for container checks

Install the project and development dependencies:

```bash
make install
```

Run the complete acceptance suite:

```bash
make check
node --check web/app.js
```

Expected result: all pytest tests pass, Ruff reports no violations, mypy reports
no issues, and Node reports no JavaScript syntax errors.

Run an individual component suite with:

```bash
uv run python -m pytest tests/test_ordering.py
uv run python -m pytest tests/test_lifecycle.py
uv run python -m pytest tests/test_wal.py
uv run python -m pytest tests/test_recovery.py
uv run python -m pytest tests/test_api.py
uv run python -m pytest tests/test_demo.py
```

For manual testing, use an isolated data directory so existing durable queues are
not modified:

```bash
export QUEUEMAXXING_DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/queuemaxxing-test.XXXXXX")"
echo "$QUEUEMAXXING_DATA_DIR"
make run
```

Keep that server running in Terminal A. Run the remaining commands from Terminal
B. The examples use `http://127.0.0.1:8000`.

## 2. In-memory ordering engine

Automated coverage: `tests/test_ordering.py`.

It verifies:

- FIFO and LIFO selection
- Priority before FIFO/LIFO tie-breaking
- Ignoring priority when it is disabled
- Delayed-message eligibility
- Monotonic offsets and offset-ordered listing
- Canonical JSON idempotency fingerprints
- Strict JSON and payload-size validation
- Safe queue-name validation

### Manual priority FIFO check

Create a priority FIFO queue:

```bash
curl -sS http://127.0.0.1:8000/v1/queues \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"priority-fifo",
    "order":"fifo",
    "priority_enabled":true,
    "default_delay_seconds":0,
    "default_visibility_timeout_seconds":30,
    "max_delivery_attempts":5,
    "message_retention_seconds":604800
  }' | jq

curl -sS http://127.0.0.1:8000/v1/queues/priority-fifo/messages \
  -H 'Content-Type: application/json' \
  -d '{"payload":{"name":"low"},"priority":1,"delay_seconds":0}' | jq

curl -sS http://127.0.0.1:8000/v1/queues/priority-fifo/messages \
  -H 'Content-Type: application/json' \
  -d '{"payload":{"name":"high"},"priority":10,"delay_seconds":0}' | jq

curl -sS http://127.0.0.1:8000/v1/queues/priority-fifo/messages/receive \
  -H 'Content-Type: application/json' \
  -d '{"visibility_timeout_seconds":30,"wait_timeout_seconds":0}' | jq
```

Expected result: the first received payload is `{"name":"high"}` even though it
was published second.

### Manual LIFO check

Create a queue with `"order":"lifo"` and `"priority_enabled":false`, publish
payloads `{"sequence":1}` and `{"sequence":2}`, then receive once. Expected
result: sequence 2 is returned first.

### Manual delay check

Publish a message with `"delay_seconds":3`. An immediate receive returns `204 No
Content`. A receive after three seconds returns the message.

## 3. Delivery lifecycle and DLQ

Automated coverage: `tests/test_lifecycle.py`.

It verifies current and stale receipt handles, ACK, delayed NACK, lease extension,
lease expiration, exact attempt limits, dead-letter transitions, redrive lineage,
historical replay, retention, long polling, concurrent leasing, ACK/expiry races,
and isolation between queues during slow storage writes.

### Manual ACK check

Receive a message and save its response:

```bash
curl -sS http://127.0.0.1:8000/v1/queues/priority-fifo/messages/receive \
  -H 'Content-Type: application/json' \
  -d '{"visibility_timeout_seconds":30,"wait_timeout_seconds":0}' \
  > /tmp/queuemaxxing-delivery.json

MESSAGE_ID="$(jq -r '.message.id' /tmp/queuemaxxing-delivery.json)"
RECEIPT="$(jq -r '.receipt_handle' /tmp/queuemaxxing-delivery.json)"

curl -sS "http://127.0.0.1:8000/v1/queues/priority-fifo/messages/${MESSAGE_ID}/ack" \
  -H 'Content-Type: application/json' \
  -d "{\"receipt_handle\":\"${RECEIPT}\"}" | jq
```

Expected result: the returned state is `completed`. Reusing the same receipt
returns `409 Conflict` with `invalid_receipt_handle`.

### Manual retry and dead-letter check

Create a queue with `max_delivery_attempts` set to 2 and visibility timeout set to
1. Publish one message, receive it, and NACK it. Receive it a second time and NACK
again. Expected result: the second NACK returns state `dead`; a third receive does
not return that message.

List and redrive it:

```bash
curl -sS 'http://127.0.0.1:8000/v1/queues/QUEUE/messages?state=dead' | jq

curl -sS -X POST \
  'http://127.0.0.1:8000/v1/queues/QUEUE/messages/MESSAGE_ID/redrive' | jq
```

Expected result: redrive returns a new message ID and offset, with
`redriven_from_message_id` pointing to the dead source.

## 4. WAL framing and corruption handling

Automated coverage: `tests/test_wal.py`.

It verifies:

- Versioned frame encoding and decoding
- CRC32 checksum validation
- Safe truncation of an incomplete final frame
- Startup failure for complete corrupt frames
- Contiguous event-sequence enforcement
- Oversized-frame rejection before allocation
- Append-only file behavior

Run the corruption tests verbosely:

```bash
uv run python -m pytest tests/test_wal.py -vv
```

Expected result: partial-tail tests recover earlier events, while checksum and
sequence-corruption tests raise `WalCorruption`. Manual WAL modification is not
recommended because it intentionally makes the selected queue unavailable.

## 5. Restart durability and recovery

Automated coverage: `tests/test_recovery.py` and the restart case in
`tests/test_api.py`.

It verifies enqueues, ACKs, active leases, expired leases, receipt handles,
idempotency mappings, offsets, replay, redrive, retention cleanup, process locking,
constant-size enqueue deltas, and rollback after a failed durable write.

### Manual restart check

1. Start the server with an isolated `QUEUEMAXXING_DATA_DIR`.
2. Create a queue and publish available and delayed messages.
3. Stop the server with `Ctrl-C`.
4. Run `make run` again with the same environment variable.
5. List the queues and messages:

```bash
curl -sS http://127.0.0.1:8000/v1/queues | jq
curl -sS http://127.0.0.1:8000/v1/queues/priority-fifo/messages | jq
```

Expected result: queue configuration, messages, offsets, and states are restored.
An expired lease becomes available or dead before `/health/ready` succeeds; an
unexpired lease remains hidden.

### Process-lock check

While one server is using the data directory, try starting another with the same
`QUEUEMAXXING_DATA_DIR`. Expected result: the second process exits with a clear
"data directory is already in use" error.

## 6. HTTP API

Automated coverage: `tests/test_api.py`.

It verifies every endpoint, status codes, queue conflicts, bodyless empty receives,
idempotent publishing, pagination, replay, redrive, validation envelopes, payload
limits, health endpoints, restart behavior, and concurrent HTTP clients.

### Health check

```bash
curl -i http://127.0.0.1:8000/health/live
curl -i http://127.0.0.1:8000/health/ready
```

Expected result: both return `200 OK`; readiness returns `{"status":"ready"}`.

### Validation check

```bash
curl -sS http://127.0.0.1:8000/v1/queues \
  -H 'Content-Type: application/json' \
  -d '{"name":"../unsafe","order":"fifo","priority_enabled":true}' | jq
```

Expected result: `422 Unprocessable Entity` with the standard
`error.code = "validation_error"` envelope.

### Idempotency check

Send the same publish twice with `Idempotency-Key: manual-test`. Expected result:
the first response is `201 Created`; the second is `200 OK` with
`Idempotent-Replayed: true` and the same message ID. Changing the payload while
reusing the key returns `409 Conflict`.

## 7. Concurrency

The automated concurrency tests are:

```bash
uv run python -m pytest \
  tests/test_lifecycle.py::test_concurrent_consumers_never_share_a_lease \
  tests/test_lifecycle.py::test_ack_at_or_after_expiry_deterministically_loses_to_expiration \
  tests/test_lifecycle.py::test_slow_disk_write_does_not_block_an_unrelated_queue \
  tests/test_api.py::test_concurrent_http_producers_and_consumers_have_no_loss_or_overlap \
  -vv
```

Expected result: all tests pass. The HTTP stress test publishes and receives 50
messages concurrently and asserts that every active lease has a unique message ID.

For a visual concurrency demonstration, open the dashboard, run a producer burst,
then start multiple simulated consumers. Available counts should fall, in-flight
counts should change during processing, and activity entries should show different
consumer numbers without duplicate active deliveries.

## 8. Dashboard

Automated static-asset coverage: `tests/test_demo.py`.

Open [http://127.0.0.1:8000](http://127.0.0.1:8000) and verify:

1. Create FIFO and LIFO queues and switch between them.
2. Publish valid JSON with priority, delay, and an optional idempotency key.
3. Use the state filter and confirm the table remains ordered by offset.
4. Consume a message and exercise Extend lease, ACK, and NACK.
5. Run a producer burst and a multi-consumer pool.
6. Replay a retained original offset range.
7. Filter for dead messages and use Redrive.
8. Resize the browser to a mobile width; panels should stack without page-level
   horizontal overflow. Counters and wide tables may scroll inside their panels.

Expected result: operations update counts, table rows, flow indicators, and the
activity log without a page reload. The browser console should contain no errors.

## 9. CLI worker

Automated coverage: the worker tests in `tests/test_demo.py`.

With a `jobs` queue already created and populated, run:

```bash
uv run python -m worker.worker jobs --max-messages 2 --work-seconds 0.2
```

Expected result: the worker leases two messages, prints their offsets and payloads,
ACKs them, and exits successfully.

Test retries with:

```bash
uv run python -m worker.worker jobs \
  --max-messages 5 \
  --failure-rate 0.5 \
  --retry-delay 2
```

Expected result: some deliveries are ACKed and some are NACKed according to the
configured probability. NACKed messages become delayed before redelivery.

## 10. Docker image

Build and start the production-style single-worker image:

```bash
docker build -t queuemaxxing:test .
docker run --rm --name queuemaxxing-test \
  -p 8001:8000 \
  -v queuemaxxing-test-data:/data \
  queuemaxxing:test
```

From another terminal:

```bash
curl -sS http://127.0.0.1:8001/health/ready | jq
curl -sS http://127.0.0.1:8001/ | head
```

Expected result: readiness returns `200 OK`, and the dashboard is served. Stop the
container with `Ctrl-C`, start it again with the same named volume, and confirm the
queues still exist.

## 11. Final acceptance checklist

- [ ] `make check` passes.
- [ ] `node --check web/app.js` passes.
- [ ] FIFO, LIFO, priority, and delay return the expected order.
- [ ] ACK, NACK, lease expiry, extension, DLQ, and redrive work.
- [ ] Idempotent retries return the original message and reject conflicting input.
- [ ] Concurrent consumers never receive overlapping valid leases.
- [ ] Queues and messages survive restart.
- [ ] Partial WAL tails recover; complete corruption fails loudly.
- [ ] Historical replay creates new IDs/offsets and retains source lineage.
- [ ] Dashboard and CLI worker complete their primary workflows.
- [ ] Docker build and readiness smoke test pass.
- [ ] `README.md`, `DESIGN.md`, `QUEUEMAXXING_SPEC.md`, tests, and runtime behavior agree.
