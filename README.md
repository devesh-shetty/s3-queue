# s3-queue

A distributed message queue built on S3 using conditional writes. ~200 lines of Go.

Built as a companion to the blog post: [Object Storage as a Queue: When the Wrong Tool Is Right](https://deveshshetty.com/blog/object-storage-queue/)

## How It Works

Messages flow through three S3 key prefixes: `pending/`, `claimed/`, and `done/`.

- **Enqueue** writes a fixed-width, timestamp-prefixed key under `pending/`. Lexicographic order by timestamp prefix gives best-effort chronological ordering (not strict FIFO if clocks skew).
- **Claim** uses `If-None-Match: *` (a conditional PUT) to write a `claimed/{id}` marker. S3 guarantees that exactly one writer succeeds; everyone else gets a `412 Precondition Failed`. No locks, no leases, no coordination service.
- **Ack** deletes the `pending/` key and writes a `done/` marker. The `claimed/` marker is left as a tombstone so a message can’t be re-claimed.

```
Producer                          Consumer
--------                          --------
PUT pending/{ts}-{id}             LIST pending/
                                  PUT claimed/{id} (If-None-Match: *)
                                    -> 200 OK or 412 Precondition Failed
                                  GET pending/{ts}-{id}
                                  DELETE pending/{ts}-{id}
                                  PUT done/{id}
```

## Prerequisites

- Go 1.23+
- Docker or Podman (for running MinIO locally)

## Quick Start

```bash
# Start MinIO
docker run -p 9000:9000 -p 9001:9001 minio/minio server /data --console-address ":9001"

# In another terminal
git clone https://github.com/devesh-shetty/s3-queue.git
cd s3-queue
go run ./cmd/demo
```

You should see something like:

```
=== S3 Queue Demo ===

Enqueued: job-001 (payload: "index document batch 1")
Enqueued: job-002 (payload: "index document batch 2")
Enqueued: job-003 (payload: "index document batch 3")
Enqueued: job-004 (payload: "resize images for catalog")
Enqueued: job-005 (payload: "send notification emails")

Starting 3 consumers...

[consumer-3] Claimed job-001 (payload: "index document batch 1")
[consumer-1] Claimed job-002 (payload: "index document batch 2")
[consumer-2] Claimed job-003 (payload: "index document batch 3")
[consumer-3] Acked  job-001
[consumer-1] Acked  job-002
[consumer-1] Claimed job-004 (payload: "resize images for catalog")
[consumer-2] Acked  job-003
[consumer-2] Claimed job-005 (payload: "send notification emails")
[consumer-1] Acked  job-004
[consumer-2] Acked  job-005

All 5 messages processed.
Done: [job-001, job-002, job-003, job-004, job-005]
```

The exact ordering of consumer claims will vary between runs since three goroutines are racing.

## Running Tests

Start MinIO (same as above), then:

```bash
S3_ENDPOINT=http://localhost:9000 go test -v ./...
```

```
=== RUN   TestEnqueueAndList
--- PASS: TestEnqueueAndList (0.05s)
=== RUN   TestClaimPreventsDoubleClaim
--- PASS: TestClaimPreventsDoubleClaim (0.01s)
=== RUN   TestDequeue
--- PASS: TestDequeue (0.06s)
=== RUN   TestAck
--- PASS: TestAck (0.01s)
PASS
```

## API

```go
q := s3queue.New(client, bucket, prefix)
```

| Method | Description |
|--------|-------------|
| `Enqueue(ctx, id, payload)` | Adds a message to the queue under `pending/` |
| `List(ctx)` | Returns pending messages in best-effort chronological order (lexicographic by timestamp prefix) |
| `Claim(ctx, messageKey, workerID)` | Takes exclusive ownership via conditional write. Returns `ErrAlreadyClaimed` if another consumer won the race. |
| `Ack(ctx, messageKey)` | Marks a message as done. Deletes `pending/` and `claimed/`, writes `done/`. |
| `Dequeue(ctx, workerID)` | Convenience: calls List, tries to Claim the first available message, and fetches its payload. Returns `(nil, nil)` when the queue is empty. |

## How Conditional Writes Work

S3 added [conditional writes](https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes/) in November 2024. The key mechanism is the `If-None-Match: *` header on a PUT request, which tells S3 to only write the object if no object already exists at that key.

When two consumers try to claim the same message simultaneously:

1. Consumer A sends `PUT claimed/job-001` with `If-None-Match: *`. S3 returns `200 OK`.
2. Consumer B sends `PUT claimed/job-001` with `If-None-Match: *`. The object already exists, so S3 returns `412 Precondition Failed`.

This gives us mutual exclusion from a single API call. No external locking service required.

## Limitations

- No heartbeats or lease expiry (if a consumer crashes after claiming, the message is stuck)
- No batch enqueue (one S3 PUT per message)
- No pagination (single `ListObjectsV2` call returns at most 1,000 keys)
- No dead letter queue
- No visibility timeout
- No exactly-once delivery (at-least-once only)
- Claim markers are never garbage-collected (tombstones without TTL)
- Ack is not atomic (two separate S3 API calls)

## License

MIT
