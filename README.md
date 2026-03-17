# LightMQ

Lightweight, REST-based message queue built with Node.js. Any HTTP client can publish and consume messages — no special client libraries, no binary protocols, no complex setup.

```bash
npm install && node index.js
# LightMQ listening on port 9834
```

```bash
# Create a queue
curl -X POST localhost:9834/queues -H 'Content-Type: application/json' \
  -d '{"name": "emails"}'

# Publish a message
curl -X POST localhost:9834/queues/emails/messages -H 'Content-Type: application/json' \
  -d '{"data": {"to": "user@example.com", "subject": "Hello"}}'

# Consume a message
curl localhost:9834/queues/emails/messages
```

## Features

- **REST API** — Standard HTTP verbs. Works with curl, fetch, any language.
- **Priority queues** — Higher priority messages are consumed first. FIFO within same priority.
- **Delayed messages** — Schedule messages for future delivery.
- **TTL** — Messages auto-expire after a configurable time-to-live.
- **Long-polling** — Hold connections open until a message arrives. No empty polling.
- **Visibility timeout** — Acquired messages auto-return to the queue if not ACK'd in time.
- **Dead Letter Queue** — Failed messages (exceeded retries) land in a per-queue DLQ. Inspect and requeue.
- **Batch operations** — Publish or consume up to 1000 messages in a single request.
- **Topics & fan-out** — Pub/sub: publish once, deliver to many queues via subscriptions with filters.
- **Webhooks** — Push-based HTTP delivery with HMAC signatures, auto-ACK, retries with exponential backoff.
- **Rate limiting** — Token-bucket rate limiter per queue.
- **Pause/resume** — Temporarily stop consumption without losing messages.
- **Compression** — Large payloads are gzip-compressed transparently.
- **Multiple backends** — In-memory (with optional snapshots), Redis, PostgreSQL, SQLite.
- **Basic Auth** — Optional HTTP Basic Auth for all endpoints.
- **API docs** — Built-in OpenAPI 3.1 spec with Scalar UI at `/docs`.

## Table of Contents

- [Quick Start](#quick-start)
- [API Reference](#api-reference)
  - [Queues](#queues)
  - [Messages](#messages)
  - [Batch Operations](#batch-operations)
  - [Acknowledgment](#acknowledgment)
  - [Dead Letter Queue](#dead-letter-queue)
  - [Topics](#topics)
  - [Webhooks](#webhooks)
- [Message Lifecycle](#message-lifecycle)
- [Configuration](#configuration)
- [Architecture](#architecture)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [License](#license)

## Quick Start

```bash
git clone https://github.com/taha-kanar/LightMQ.git
cd LightMQ
npm install
node index.js
```

Open `http://localhost:9834/docs` for the interactive API docs.

### With Docker (example)

```bash
PORT=9834 node index.js
```

### With Redis

```bash
CACHE=redis REDIS_HOST=localhost node index.js
```

### With persistence (in-memory snapshots)

```bash
SNAPSHOT_PATH=./lightmq.snapshot node index.js
```

## API Reference

### Queues

```
POST   /queues                        Create a queue
GET    /queues                        List all queues
DELETE /queues/:name                  Delete a queue (and all its data)
GET    /queues/:name/stats            Get queue statistics
POST   /queues/:name/pause            Pause consumption
POST   /queues/:name/resume           Resume consumption
POST   /queues/:name/rate-limit       Set rate limit
```

#### Create a queue

```bash
curl -X POST localhost:9834/queues -H 'Content-Type: application/json' \
  -d '{"name": "tasks", "maxRetries": 5, "visibilityTimeout": 60000}'
```

Response `201`:
```json
{
  "name": "tasks",
  "createdAt": "2026-03-17T10:00:00.000Z",
  "defaultTTL": null,
  "maxRetries": 5,
  "visibilityTimeout": 60000,
  "paused": false,
  "rateLimit": null
}
```

#### Queue statistics

```bash
curl localhost:9834/queues/tasks/stats
```

```json
{
  "pending": 12,
  "delayed": 3,
  "acquired": 2,
  "completed": 150,
  "dlq": 1,
  "total": 168
}
```

#### Rate limiting

```bash
# Allow max 10 messages/second
curl -X POST localhost:9834/queues/tasks/rate-limit \
  -H 'Content-Type: application/json' -d '{"rate": 10}'

# Remove limit
curl -X POST localhost:9834/queues/tasks/rate-limit \
  -H 'Content-Type: application/json' -d '{"rate": 0}'
```

### Messages

```
POST   /queues/:name/messages         Publish a message
GET    /queues/:name/messages         Consume next message
GET    /queues/:name/messages/peek    Peek without acquiring
```

#### Publish

Two body formats are supported:

```bash
# Simple — entire body is the payload
curl -X POST localhost:9834/queues/emails/messages \
  -H 'Content-Type: application/json' \
  -d '{"to": "user@example.com", "subject": "Hello"}'

# Structured — data + options
curl -X POST localhost:9834/queues/emails/messages \
  -H 'Content-Type: application/json' \
  -d '{"data": {"to": "user@example.com"}, "priority": 10, "delay": 5000, "ttl": 60000}'
```

| Option | Type | Description |
|--------|------|-------------|
| `priority` | integer | Higher = consumed first. Default `0`. |
| `delay` | integer | Delay in ms before the message becomes available. |
| `ttl` | integer | Time-to-live in ms. Overrides queue's `defaultTTL`. |

#### Consume

```bash
# Immediate — returns 204 if empty
curl localhost:9834/queues/emails/messages

# Long-poll — waits up to 10 seconds for a message
curl "localhost:9834/queues/emails/messages?wait=10000"

# Custom visibility timeout
curl "localhost:9834/queues/emails/messages?visibilityTimeout=60000"
```

Returns the highest-priority pending message with `status: "acquired"`. You must ACK or NACK it within the visibility timeout.

#### Peek

```bash
# Look at next message without acquiring it
curl "localhost:9834/queues/emails/messages/peek?count=5"
```

### Batch Operations

```
POST   /queues/:name/messages/batch   Batch publish (up to 1000)
GET    /queues/:name/messages/batch   Batch consume
```

```bash
# Batch publish
curl -X POST localhost:9834/queues/tasks/messages/batch \
  -H 'Content-Type: application/json' \
  -d '{"messages": [
    {"data": "task-1", "priority": 10},
    {"data": "task-2", "delay": 5000},
    {"data": "task-3"}
  ]}'

# Batch consume (up to 5 messages, wait 10s)
curl "localhost:9834/queues/tasks/messages/batch?count=5&wait=10000"
```

### Acknowledgment

```
POST   /queues/:name/messages/:id/ack     Acknowledge (complete)
POST   /queues/:name/messages/:id/nack    Negative acknowledge (retry/DLQ)
```

```bash
# After consuming a message with id "019cf766-d351..."
curl -X POST localhost:9834/queues/emails/messages/019cf766-d351-74d5-b1b3-48bd1c4f40c4/ack

# Or reject it (returns to pending, or DLQ if maxRetries exceeded)
curl -X POST localhost:9834/queues/emails/messages/019cf766-d351-74d5-b1b3-48bd1c4f40c4/nack
```

### Dead Letter Queue

```
GET    /queues/:name/dlq/messages                List DLQ messages
POST   /queues/:name/dlq/messages/:id/requeue    Requeue a DLQ message
```

```bash
# List dead-lettered messages
curl localhost:9834/queues/emails/dlq/messages?count=20

# Requeue for reprocessing (resets retryCount to 0)
curl -X POST localhost:9834/queues/emails/dlq/messages/019cf766-e3a1.../requeue
```

### Topics

Topics provide publish/subscribe fan-out. A message published to a topic is delivered to all matching subscriptions.

```
POST   /topics                                   Create a topic
GET    /topics                                   List all topics
DELETE /topics/:name                             Delete a topic
POST   /topics/:name/subscriptions               Add subscription
GET    /topics/:name/subscriptions               List subscriptions
DELETE /topics/:name/subscriptions/:sub          Remove subscription
POST   /topics/:name/messages                    Publish to topic
```

#### Create topic and subscriptions

```bash
# Create topic
curl -X POST localhost:9834/topics -H 'Content-Type: application/json' \
  -d '{"name": "order-events"}'

# Create target queues
curl -X POST localhost:9834/queues -H 'Content-Type: application/json' \
  -d '{"name": "order-processing"}'
curl -X POST localhost:9834/queues -H 'Content-Type: application/json' \
  -d '{"name": "analytics"}'

# Subscribe queues to topic
curl -X POST localhost:9834/topics/order-events/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"name": "process-sub", "queue": "order-processing"}'

curl -X POST localhost:9834/topics/order-events/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"name": "analytics-sub", "queue": "analytics", "filter": {"type": "purchase"}}'
```

#### Publish to topic

```bash
curl -X POST localhost:9834/topics/order-events/messages \
  -H 'Content-Type: application/json' \
  -d '{"data": {"type": "purchase", "orderId": 123, "total": 99.99}}'
```

Response `201`:
```json
{
  "delivered": ["order-processing", "analytics"],
  "filtered": [],
  "errors": []
}
```

#### Filters

Subscription filters use exact key-value matching (AND logic):

```json
{"name": "urgent-only", "queue": "urgent", "filter": {"priority": "high", "region": "eu"}}
```

This subscription only receives messages where `data.priority === "high"` AND `data.region === "eu"`.

### Webhooks

Webhooks provide push-based HTTP delivery. Attach them to queues or topic subscriptions.

```
PUT    /queues/:name/webhook                     Set queue webhook
GET    /queues/:name/webhook                     Get webhook config
DELETE /queues/:name/webhook                     Remove webhook
GET    /webhooks/deliveries                      List delivery logs
GET    /webhooks/deliveries/:id                  Get delivery detail
POST   /webhooks/deliveries/:id/retry            Retry failed delivery
```

#### Queue webhook

Every message published to the queue triggers an HTTP POST to the configured URL:

```bash
# Attach webhook
curl -X PUT localhost:9834/queues/orders/webhook \
  -H 'Content-Type: application/json' \
  -d '{
    "url": "https://example.com/webhook",
    "secret": "whsec_abc123",
    "autoAck": true,
    "headers": {"X-Api-Key": "my-key"}
  }'

# Publish — webhook fires automatically in the background
curl -X POST localhost:9834/queues/orders/messages \
  -H 'Content-Type: application/json' \
  -d '{"data": {"orderId": 1}}'
```

#### Topic webhook subscription

```bash
curl -X POST localhost:9834/topics/order-events/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "slack-notify",
    "type": "webhook",
    "url": "https://hooks.slack.com/services/...",
    "secret": "whsec_xyz",
    "filter": {"type": "purchase"}
  }'
```

#### Webhook payload

Your endpoint receives:

```json
{
  "event": "message.delivered",
  "queue": "orders",
  "topic": null,
  "messageId": "019cf766-d351-74d5-b1b3-48bd1c4f40c4",
  "data": {"orderId": 1},
  "timestamp": "2026-03-17T10:00:01.500Z"
}
```

**Headers included:**

| Header | Description |
|--------|-------------|
| `X-LightMQ-Timestamp` | ISO 8601 delivery timestamp |
| `X-LightMQ-Delivery-Id` | Unique delivery UUID |
| `X-LightMQ-Signature` | `sha256=<hmac>` (only when `secret` is set) |

#### HMAC signature verification

```javascript
const crypto = require('crypto');

function verifySignature(secret, req) {
    const timestamp = req.headers['x-lightmq-timestamp'];
    const signature = req.headers['x-lightmq-signature'];
    const expected = 'sha256=' + crypto
        .createHmac('sha256', secret)
        .update(timestamp + '.' + JSON.stringify(req.body))
        .digest('hex');
    return signature === expected;
}
```

#### Delivery features

- **Retries** — Failed deliveries (non-2xx or network error) are retried with exponential backoff: `min(2^attempt * 1000ms, WEBHOOK_MAX_RETRY_DELAY)`.
- **autoAck** — When `autoAck: true` and the webhook returns 2xx, the source message is automatically completed. Consumers won't see it.
- **Delivery log** — Every delivery is tracked. Query by status, queue, or topic.

```bash
# List recent deliveries
curl "localhost:9834/webhooks/deliveries?queue=orders&status=failed&limit=10"

# Retry a failed delivery
curl -X POST localhost:9834/webhooks/deliveries/019cf770-a1b2.../retry
```

## Message Lifecycle

```
publish ──> pending ──> acquired ──> completed (ACK)
              ^            |
              |         NACK / visibility timeout
              |            |
              ^            v
              +-- retryCount <= maxRetries
                           |
                           v retryCount > maxRetries
                      dead-lettered (DLQ)
                           |
                        requeue
                           |
                           v
                        pending
```

| Status | Description |
|--------|-------------|
| `pending` | Waiting for a consumer. Delayed messages become pending after their delay expires. |
| `acquired` | Being processed. Must be ACK'd or NACK'd within the visibility timeout. |
| `completed` | Successfully processed (ACK'd). Deleted if `DELETE_ON_FINISH=true`. |
| `dead-lettered` | Exceeded `maxRetries`. Sitting in the DLQ until manually requeued. |

## Configuration

All configuration is via environment variables. Create a `.env` file in the project root:

### Server

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `9834` | Server listen port |
| `CORS` | `*` | Comma-separated allowed origins |
| `FRONTEND` | `true` | Serve static dashboard at `/` |

### Storage

| Variable | Default | Description |
|----------|---------|-------------|
| `CACHE` | *(empty)* | `redis` for Redis, empty for in-memory |
| `SNAPSHOT_PATH` | *(empty)* | File path for in-memory snapshots |
| `REDIS_HOST` | `127.0.0.1` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |
| `REDIS_PASSWORD` | *(empty)* | Redis password |
| `DRIVER` | *(empty)* | `postgresql` or `sqlite` for persistence |

### Authentication

| Variable | Default | Description |
|----------|---------|-------------|
| `API_KEY` | *(empty)* | Basic Auth username (disabled if empty) |
| `API_SECRET` | *(empty)* | Basic Auth password (disabled if empty) |

### Queue behavior

| Variable | Default | Description |
|----------|---------|-------------|
| `DELETE_ON_FINISH` | `false` | Delete jobs after ACK |
| `DEFAULT_VISIBILITY_TIMEOUT` | `30000` | Default visibility timeout (ms) |
| `DEFAULT_MAX_RETRIES` | `3` | Default max retries before DLQ |
| `LONG_POLL_MAX_WAIT` | `30000` | Max long-poll wait (ms) |
| `MAX_BATCH_SIZE` | `1000` | Max messages per batch publish |
| `COMPRESS_THRESHOLD` | `1024` | Gzip threshold (bytes) |
| `VISIBILITY_CHECK_INTERVAL` | `10000` | Background sweep interval (ms) |
| `COMPLETED_JOB_TTL` | `86400000` | Completed job retention (ms, 24h) |

### Webhooks

| Variable | Default | Description |
|----------|---------|-------------|
| `WEBHOOK_MAX_ATTEMPTS` | `5` | Max delivery attempts |
| `WEBHOOK_MAX_RETRY_DELAY` | `300000` | Max backoff delay (ms, 5min) |
| `WEBHOOK_TIMEOUT` | `10000` | HTTP request timeout (ms) |
| `WEBHOOK_CONCURRENCY` | `5` | Parallel deliveries |
| `WEBHOOK_POLL_INTERVAL` | `1000` | Worker poll interval (ms) |
| `WEBHOOK_LOG_TTL` | `86400000` | Delivery log retention (ms, 24h) |

## Architecture

```
Client ──> Express.js ──> Routes ──> Controllers ──> Services ──> Cache (Memory/Redis)
                 |
                 +──> /docs (Scalar OpenAPI UI)
```

### Project structure

```
LightMQ/
  index.js                    # Entry point, mounts routes, starts workers
  middlewares/
    auth.js                   # HTTP Basic Auth middleware
  routes/
    queue.js                  # Queue + message routes
    topic.js                  # Topic routes
    webhook.js                # Webhook delivery routes
  controllers/
    queue.js                  # Queue request handling
    topic.js                  # Topic request handling
    webhook.js                # Webhook request handling
  services/
    queue/index.js            # Core queue logic (priority heap, locks, ACK/NACK)
    topic.js                  # Topic pub/sub fan-out
    webhook.js                # Webhook CRUD, delivery, HMAC, background worker
    cache.js                  # Storage abstraction (in-memory / Redis)
    connections.js            # Redis/PostgreSQL/SQLite connections
    persist-worker.js         # Off-thread JSON snapshot worker
  public/
    docs/
      openapi.json            # OpenAPI 3.1 specification
      index.html              # Scalar API docs UI
  test/
    helpers.js                # Test server bootstrap
    queue.test.js             # Queue & message tests
    topic.test.js             # Topic & subscription tests
    webhook.test.js           # Webhook delivery tests
```

### Key internals

- **Priority heap** — Pending messages are indexed in a max-heap sorted by priority DESC, createdAt ASC. O(log n) insert and extract.
- **Visibility timeout sweep** — Background interval checks acquired jobs and auto-NACKs expired ones.
- **Promise-based lock** — Serializes concurrent operations on the same queue without blocking other queues.
- **Lazy deletion** — Expired jobs and stale index entries are cleaned up during consume, not eagerly.
- **Webhook worker** — Background loop polls the internal `__lightmq_webhooks` queue and delivers in parallel.
- **Snapshot persistence** — Worker thread serializes and writes JSON snapshots off the main thread.

## Testing

```bash
npm test
```

Runs 143 tests using Node.js built-in test runner (`node --test`):

- **Queue tests** — CRUD, publish/consume, priority, TTL, delay, ACK/NACK, DLQ, batch, long-poll, rate limiting
- **Topic tests** — CRUD, subscriptions, fan-out, filters, partial failure, isolation
- **Webhook tests** — CRUD, delivery, HMAC signatures, autoAck, retry/backoff, topic webhooks, delivery log

Tests use a local HTTP server on a random port — no external dependencies.

## API Documentation

Start the server and open:

```
http://localhost:9834/docs
```

The interactive API docs are powered by [Scalar](https://scalar.com) and the OpenAPI 3.1 spec at `/docs/openapi.json`.

## Benchmarks

All benchmarks run on a single Node.js process (v24.12.0, linux x64) with in-memory cache, 10 concurrent connections, 3 seconds per test. Each backlog level starts with a freshly filled queue.

### Publish & Consume Throughput

![Throughput](public/docs/chart-throughput.svg)

Publish and consume remain stable at **~6K req/s** regardless of backlog size — the priority heap gives O(log n) insert/extract.

| Backlog | Publish/s | Consume/s | Lifecycle (pub+con+ack)/s |
|---------|-----------|-----------|---------------------------|
| 10K | 5,336 | 5,423 | 515 |
| 100K | 6,470 | 6,371 | 710 |
| 500K | 5,902 | 6,074 | 706 |
| 1M | 6,093 | 6,174 | 737 |
| 5M | 6,510 | 6,555 | 716 |

### Batch Consume (effective msg/s)

![Batch](public/docs/chart-batch.svg)

Batch operations multiply throughput. Batch 1000 delivers **7.4M msg/s** at small backlogs, settling to ~170K msg/s at 1M+.

| Backlog | Batch 10 msg/s | Batch 100 msg/s | Batch 1000 msg/s |
|---------|----------------|-----------------|------------------|
| 10K | 66,560 | 716,000 | 7,449,000 |
| 100K | 64,915 | 732,175 | 7,558,750 |
| 500K | 43,382 | 205,575 | 2,113,250 |
| 1M | 40,545 | 129,767 | 174,000 |
| 5M | 46,900 | 149,025 | 172,340 |

### Memory Usage

![Memory](public/docs/chart-memory.svg)

| Backlog | After Fill | Under Load | Per 1K messages |
|---------|------------|------------|-----------------|
| 10K | 85 MB | 115 MB | ~2.1 MB |
| 100K | 895 MB | 892 MB | ~8.3 MB |
| 1M | 1,772 MB | 1,768 MB | ~1.7 MB |
| 5M | 2,799 MB | 2,799 MB | ~0.55 MB |

### Lifecycle & ACK

![Lifecycle](public/docs/chart-lifecycle.svg)

Full lifecycle (publish + consume + ack, serial) holds steady at **~700 ops/s**. ACK throughput: **~3K ops/s**.

### Stats & Peek

![Stats & Peek](public/docs/chart-stats-peek.svg)

Peek stays fast (~3K/s) at all backlog sizes. Stats degrades with backlog because it counts delayed jobs by scanning the heap — from 2K/s at 10K to 12/s at 5M.

### CPU Usage

![CPU](public/docs/chart-cpu.svg)

Consume typically uses 100-200% CPU (1-2 cores). Fill peaks at 400-500% for large backlogs due to heap insertion pressure.

### Operations

| Backlog | Fill Time | Delete Time |
|---------|-----------|-------------|
| 10K | 0.2s | 7ms |
| 100K | 0.9s | 58ms |
| 1M | 15.5s | 790ms |
| 5M | 71.2s | 4,098ms |

> Full benchmark data is in `test/benchmark-results.json` and `test/benchmark-results.xlsx`.

## License

ISC
