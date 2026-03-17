const { describe, it, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const { startServer, stopServer, resetCache, api } = require('./helpers');

before(async () => { await startServer(); });
after(async () => { await stopServer(); });
beforeEach(async () => { await resetCache(); });

// ─── Step 1: Queue CRUD & Job-Queue Association ───

describe('Queue CRUD', () => {
    it('should create a queue', async () => {
        const { status, json } = await api.post('/queues', { name: 'q1' });
        assert.equal(status, 201);
        assert.equal(json.name, 'q1');
        assert.ok(json.createdAt);
    });

    it('should reject duplicate queue', async () => {
        await api.post('/queues', { name: 'q1' });
        const { status } = await api.post('/queues', { name: 'q1' });
        assert.equal(status, 409);
    });

    it('should require name', async () => {
        const { status } = await api.post('/queues', {});
        assert.equal(status, 400);
    });

    it('should list only queue names (not job sub-keys)', async () => {
        await api.post('/queues', { name: 'a' });
        await api.post('/queues', { name: 'b' });
        await api.post('/queues/a/messages', { hello: 'world' });
        const { json } = await api.get('/queues');
        assert.deepEqual(json.queues.sort(), ['a', 'b']);
    });

    it('should delete queue and all its jobs', async () => {
        await api.post('/queues', { name: 'del' });
        await api.post('/queues/del/messages', { x: 1 });
        await api.post('/queues/del/messages', { x: 2 });
        const { status } = await api.del('/queues/del');
        assert.equal(status, 200);
        const { status: s2 } = await api.get('/queues/del/messages');
        assert.equal(s2, 404); // queue not found
    });

    it('should return 404 deleting non-existent queue', async () => {
        const { status } = await api.del('/queues/nope');
        assert.equal(status, 404);
    });
});

// ─── Step 1: Job-Queue Isolation ───

describe('Job-Queue Isolation', () => {
    it('should not leak jobs between queues', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/queues/q1/messages', { from: 'q1' });

        const { status } = await api.get('/queues/q2/messages');
        assert.equal(status, 204); // q2 has no jobs
    });
});

// ─── Basic Publish & Consume ───

describe('Publish & Consume', () => {
    it('should publish and consume a message', async () => {
        await api.post('/queues', { name: 'q' });
        const pub = await api.post('/queues/q/messages', { msg: 'hi' });
        assert.equal(pub.status, 201);
        assert.equal(pub.json.status, 'pending');
        assert.equal(pub.json.queueName, 'q');

        const con = await api.get('/queues/q/messages');
        assert.equal(con.status, 200);
        assert.equal(con.json.status, 'acquired');
        assert.equal(con.json.data.msg, 'hi');
    });

    it('should return 204 on empty queue', async () => {
        await api.post('/queues', { name: 'empty' });
        const { status } = await api.get('/queues/empty/messages');
        assert.equal(status, 204);
    });

    it('should return 404 publishing to non-existent queue', async () => {
        const { status } = await api.post('/queues/nope/messages', { x: 1 });
        assert.equal(status, 404);
    });

    it('should reject empty payload', async () => {
        await api.post('/queues', { name: 'q' });
        const { status } = await api.post('/queues/q/messages', {});
        assert.equal(status, 400);
    });
});

// ─── Step 2: TTL ───

describe('TTL', () => {
    it('should expire a job after TTL', async () => {
        await api.post('/queues', { name: 'ttl' });
        await api.post('/queues/ttl/messages', { data: { x: 1 }, ttl: 200 });

        // Should be available immediately
        const before = await api.get('/queues/ttl/messages');
        // The job was consumed, add another with short TTL
        await api.post('/queues/ttl/messages', { data: { x: 2 }, ttl: 200 });
        await new Promise(r => setTimeout(r, 300));
        const after = await api.get('/queues/ttl/messages');
        assert.equal(after.status, 204);
    });

    it('should use queue defaultTTL as fallback', async () => {
        await api.post('/queues', { name: 'dttl', defaultTTL: 200 });
        await api.post('/queues/dttl/messages', { data: 'short-lived' });
        await new Promise(r => setTimeout(r, 300));
        const { status } = await api.get('/queues/dttl/messages');
        assert.equal(status, 204);
    });
});

// ─── Step 2: Delayed Messages ───

describe('Delayed Messages', () => {
    it('should not be consumable before delay expires', async () => {
        await api.post('/queues', { name: 'dl' });
        await api.post('/queues/dl/messages', { data: 'later', delay: 500 });
        const { status } = await api.get('/queues/dl/messages');
        assert.equal(status, 204);
    });

    it('should be consumable after delay expires', async () => {
        await api.post('/queues', { name: 'dl2' });
        await api.post('/queues/dl2/messages', { data: 'later', delay: 200 });
        await new Promise(r => setTimeout(r, 300));
        const { status, json } = await api.get('/queues/dl2/messages');
        assert.equal(status, 200);
        assert.equal(json.data, 'later');
    });
});

// ─── Step 3: Priority ───

describe('Priority', () => {
    it('should consume highest priority first', async () => {
        await api.post('/queues', { name: 'pq' });
        await api.post('/queues/pq/messages', { data: 'low', priority: 1 });
        await api.post('/queues/pq/messages', { data: 'high', priority: 10 });
        await api.post('/queues/pq/messages', { data: 'mid', priority: 5 });

        const first = await api.get('/queues/pq/messages');
        assert.equal(first.json.data, 'high');
        assert.equal(first.json.priority, 10);

        const second = await api.get('/queues/pq/messages');
        assert.equal(second.json.data, 'mid');

        const third = await api.get('/queues/pq/messages');
        assert.equal(third.json.data, 'low');
    });

    it('should use FIFO for equal priority', async () => {
        await api.post('/queues', { name: 'fifo' });
        await api.post('/queues/fifo/messages', { data: 'first', priority: 0 });
        // Small delay to ensure different createdAt
        await new Promise(r => setTimeout(r, 10));
        await api.post('/queues/fifo/messages', { data: 'second', priority: 0 });

        const a = await api.get('/queues/fifo/messages');
        const b = await api.get('/queues/fifo/messages');
        assert.equal(a.json.data, 'first');
        assert.equal(b.json.data, 'second');
    });
});

// ─── Step 4: ACK / NACK ───

describe('ACK / NACK', () => {
    it('should ACK an acquired job', async () => {
        await api.post('/queues', { name: 'ack' });
        await api.post('/queues/ack/messages', { data: 'ok' });
        const { json: job } = await api.get('/queues/ack/messages');

        const { status, json } = await api.post(`/queues/ack/messages/${job.id}/ack`);
        assert.equal(status, 200);
        assert.equal(json.status, 'completed');
        assert.ok(json.finishedAt);
    });

    it('should reject ACK on non-acquired job', async () => {
        await api.post('/queues', { name: 'ack2' });
        await api.post('/queues/ack2/messages', { data: 'x' });
        const { json: job } = await api.get('/queues/ack2/messages');
        await api.post(`/queues/ack2/messages/${job.id}/ack`); // first ACK ok

        const { status } = await api.post(`/queues/ack2/messages/${job.id}/ack`); // double ACK
        assert.equal(status, 409);
    });

    it('should NACK and return job to pending', async () => {
        await api.post('/queues', { name: 'nk' });
        await api.post('/queues/nk/messages', { data: 'retry' });
        const { json: job } = await api.get('/queues/nk/messages');

        const nack = await api.post(`/queues/nk/messages/${job.id}/nack`);
        assert.equal(nack.json.status, 'pending');
        assert.equal(nack.json.retryCount, 1);

        // Should be consumable again
        const retry = await api.get('/queues/nk/messages');
        assert.equal(retry.status, 200);
        assert.equal(retry.json.id, job.id);
    });

    it('should return 404 for non-existent job', async () => {
        await api.post('/queues', { name: 'nf' });
        const { status } = await api.post('/queues/nf/messages/fake-id/ack');
        assert.equal(status, 404);
    });
});

// ─── Step 4: Dead Letter Queue ───

describe('Dead Letter Queue', () => {
    it('should move to DLQ after maxRetries exceeded', async () => {
        await api.post('/queues', { name: 'dlq', maxRetries: 2 });
        await api.post('/queues/dlq/messages', { data: 'fail' });

        // NACK 1
        let job = (await api.get('/queues/dlq/messages')).json;
        await api.post(`/queues/dlq/messages/${job.id}/nack`);

        // NACK 2
        job = (await api.get('/queues/dlq/messages')).json;
        await api.post(`/queues/dlq/messages/${job.id}/nack`);

        // NACK 3 → exceeds maxRetries of 2, should go to DLQ
        job = (await api.get('/queues/dlq/messages')).json;
        const nack3 = await api.post(`/queues/dlq/messages/${job.id}/nack`);
        assert.equal(nack3.json.status, 'dead-lettered');

        // Queue should be empty now
        const { status } = await api.get('/queues/dlq/messages');
        assert.equal(status, 204);

        // DLQ should have the message
        const dlq = await api.get('/queues/dlq/dlq/messages');
        assert.equal(dlq.json.messages.length, 1);
        assert.equal(dlq.json.messages[0].data, 'fail');
    });

    it('should requeue from DLQ', async () => {
        await api.post('/queues', { name: 'rq', maxRetries: 0 });
        await api.post('/queues/rq/messages', { data: 'revive' });

        // Consume + NACK → immediate DLQ (maxRetries=0, retryCount becomes 1 > 0)
        const job = (await api.get('/queues/rq/messages')).json;
        await api.post(`/queues/rq/messages/${job.id}/nack`);

        // Requeue from DLQ
        const rq = await api.post(`/queues/rq/dlq/messages/${job.id}/requeue`);
        assert.equal(rq.status, 200);
        assert.equal(rq.json.status, 'pending');
        assert.equal(rq.json.retryCount, 0);

        // Should be consumable again
        const retry = await api.get('/queues/rq/messages');
        assert.equal(retry.status, 200);
        assert.equal(retry.json.data, 'revive');
    });
});

// ─── Step 5: Batch Operations ───

describe('Batch Publish', () => {
    it('should publish multiple messages at once', async () => {
        await api.post('/queues', { name: 'bp' });
        const { status, json } = await api.post('/queues/bp/messages/batch', {
            messages: [{ data: 'a' }, { data: 'b' }, { data: 'c' }],
        });
        assert.equal(status, 201);
        assert.equal(json.jobs.length, 3);
    });

    it('should reject empty messages array', async () => {
        await api.post('/queues', { name: 'bp2' });
        const { status } = await api.post('/queues/bp2/messages/batch', { messages: [] });
        assert.equal(status, 400);
    });

    it('should support per-message options', async () => {
        await api.post('/queues', { name: 'bp3' });
        const { json } = await api.post('/queues/bp3/messages/batch', {
            messages: [
                { data: 'low', priority: 1 },
                { data: 'high', priority: 10 },
            ],
        });
        assert.equal(json.jobs[0].priority, 1);
        assert.equal(json.jobs[1].priority, 10);
    });
});

describe('Batch Consume', () => {
    it('should consume multiple messages at once', async () => {
        await api.post('/queues', { name: 'bc' });
        await api.post('/queues/bc/messages/batch', {
            messages: [{ data: 'a' }, { data: 'b' }, { data: 'c' }],
        });
        const { status, json } = await api.get('/queues/bc/messages/batch?count=2');
        assert.equal(status, 200);
        assert.equal(json.jobs.length, 2);
        // All should be acquired
        assert.ok(json.jobs.every(j => j.status === 'acquired'));
    });

    it('should return 204 when no messages available', async () => {
        await api.post('/queues', { name: 'bc2' });
        const { status } = await api.get('/queues/bc2/messages/batch?count=5');
        assert.equal(status, 204);
    });

    it('should respect priority in batch consume', async () => {
        await api.post('/queues', { name: 'bc3' });
        await api.post('/queues/bc3/messages/batch', {
            messages: [
                { data: 'low', priority: 1 },
                { data: 'high', priority: 10 },
                { data: 'mid', priority: 5 },
            ],
        });
        const { json } = await api.get('/queues/bc3/messages/batch?count=3');
        assert.equal(json.jobs[0].data, 'high');
        assert.equal(json.jobs[1].data, 'mid');
        assert.equal(json.jobs[2].data, 'low');
    });
});

// ─── Backward Compatibility ───

describe('Backward Compatibility', () => {
    it('should accept plain body as payload (no data wrapper)', async () => {
        await api.post('/queues', { name: 'compat' });
        const { json } = await api.post('/queues/compat/messages', { foo: 'bar' });
        assert.deepEqual(json.data, { foo: 'bar' });
        assert.equal(json.priority, 0);
    });

    it('should use data field when structured format is used', async () => {
        await api.post('/queues', { name: 'compat2' });
        const { json } = await api.post('/queues/compat2/messages', {
            data: { foo: 'bar' },
            priority: 5,
            ttl: 60000,
        });
        assert.deepEqual(json.data, { foo: 'bar' });
        assert.equal(json.priority, 5);
        assert.ok(json.expiresAt);
    });
});
