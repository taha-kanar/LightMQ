const { describe, it, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const { startServer, stopServer, resetCache, api } = require('./helpers');

before(async () => { await startServer(); });
after(async () => { await stopServer(); });
beforeEach(async () => { await resetCache(); });

// ─── Topic CRUD ───

describe('Topic CRUD', () => {
    it('should create a topic', async () => {
        const { status, json } = await api.post('/topics', { name: 'orders' });
        assert.equal(status, 201);
        assert.equal(json.name, 'orders');
        assert.ok(json.createdAt);
        assert.deepEqual(json.subscriptions, {});
    });

    it('should reject duplicate topic', async () => {
        await api.post('/topics', { name: 'orders' });
        const { status, json } = await api.post('/topics', { name: 'orders' });
        assert.equal(status, 409);
        assert.ok(json.error.includes('already exists'));
    });

    it('should reject invalid topic name with colons', async () => {
        const { status } = await api.post('/topics', { name: 'bad:name' });
        assert.equal(status, 400);
    });

    it('should reject invalid topic name with spaces', async () => {
        const { status } = await api.post('/topics', { name: 'bad name' });
        assert.equal(status, 400);
    });

    it('should reject invalid topic name with slashes', async () => {
        const { status } = await api.post('/topics', { name: 'a/b' });
        assert.equal(status, 400);
    });

    it('should reject empty name', async () => {
        const { status } = await api.post('/topics', { name: '' });
        assert.equal(status, 400);
    });

    it('should require name field', async () => {
        const { status } = await api.post('/topics', {});
        assert.equal(status, 400);
    });

    it('should accept valid names with dots, dashes, underscores', async () => {
        const { status: s1 } = await api.post('/topics', { name: 'order.created' });
        const { status: s2 } = await api.post('/topics', { name: 'user-signup' });
        const { status: s3 } = await api.post('/topics', { name: 'event_v2' });
        assert.equal(s1, 201);
        assert.equal(s2, 201);
        assert.equal(s3, 201);
    });

    it('should list topics', async () => {
        await api.post('/topics', { name: 'a' });
        await api.post('/topics', { name: 'b' });
        const { json } = await api.get('/topics');
        assert.deepEqual(json.topics.sort(), ['a', 'b']);
    });

    it('should return empty list when no topics exist', async () => {
        const { status, json } = await api.get('/topics');
        assert.equal(status, 200);
        assert.deepEqual(json.topics, []);
    });

    it('should not list deleted topics', async () => {
        await api.post('/topics', { name: 'a' });
        await api.post('/topics', { name: 'b' });
        await api.del('/topics/a');
        const { json } = await api.get('/topics');
        assert.deepEqual(json.topics, ['b']);
    });

    it('should delete a topic', async () => {
        await api.post('/topics', { name: 'del' });
        const { status, json } = await api.del('/topics/del');
        assert.equal(status, 200);
        assert.ok(json.message.includes('del'));
    });

    it('should return 404 deleting non-existent topic', async () => {
        const { status } = await api.del('/topics/nope');
        assert.equal(status, 404);
    });

    it('should allow re-creating a topic after deletion', async () => {
        await api.post('/topics', { name: 'reuse' });
        await api.del('/topics/reuse');
        const { status } = await api.post('/topics', { name: 'reuse' });
        assert.equal(status, 201);
    });

    it('should not delete target queues when deleting a topic', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 's', queue: 'q1' });
        await api.del('/topics/t1');

        // Queue should still exist and be functional
        const pub = await api.post('/queues/q1/messages', { data: 'still here' });
        assert.equal(pub.status, 201);
    });

    it('should not delete jobs in target queues when deleting a topic', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 's', queue: 'q1' });
        await api.post('/topics/t1/messages', { data: 'before-delete' });
        await api.del('/topics/t1');

        // Job should still be consumable
        const { status, json } = await api.get('/queues/q1/messages');
        assert.equal(status, 200);
        assert.equal(json.data, 'before-delete');
    });
});

// ─── Subscriptions ───

describe('Subscriptions', () => {
    it('should add a subscription without filter', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { status, json } = await api.post('/topics/t1/subscriptions', {
            name: 'sub1', queue: 'q1',
        });
        assert.equal(status, 201);
        assert.equal(json.name, 'sub1');
        assert.equal(json.queue, 'q1');
        assert.equal(json.filter, null);
        assert.ok(json.createdAt);
    });

    it('should add a subscription with filter', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { status, json } = await api.post('/topics/t1/subscriptions', {
            name: 'sub1', queue: 'q1', filter: { type: 'paid' },
        });
        assert.equal(status, 201);
        assert.deepEqual(json.filter, { type: 'paid' });
    });

    it('should reject duplicate subscription name', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 'sub1', queue: 'q1' });
        const { status } = await api.post('/topics/t1/subscriptions', { name: 'sub1', queue: 'q1' });
        assert.equal(status, 409);
    });

    it('should allow same queue in multiple subscriptions with different names', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const r1 = await api.post('/topics/t1/subscriptions', { name: 'all', queue: 'q1' });
        const r2 = await api.post('/topics/t1/subscriptions', {
            name: 'paid', queue: 'q1', filter: { type: 'paid' },
        });
        assert.equal(r1.status, 201);
        assert.equal(r2.status, 201);
    });

    it('should reject subscription to non-existent queue', async () => {
        await api.post('/topics', { name: 't1' });
        const { status, json } = await api.post('/topics/t1/subscriptions', { name: 's', queue: 'nope' });
        assert.equal(status, 404);
        assert.ok(json.error.includes('queue'));
    });

    it('should reject subscription to non-existent topic', async () => {
        await api.post('/queues', { name: 'q1' });
        const { status } = await api.post('/topics/nope/subscriptions', { name: 's', queue: 'q1' });
        assert.equal(status, 404);
    });

    it('should reject subscription with invalid name', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { status } = await api.post('/topics/t1/subscriptions', { name: 'bad:name', queue: 'q1' });
        assert.equal(status, 400);
    });

    it('should require name field', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { status } = await api.post('/topics/t1/subscriptions', { queue: 'q1' });
        assert.equal(status, 400);
    });

    it('should require queue field', async () => {
        await api.post('/topics', { name: 't1' });
        const { status } = await api.post('/topics/t1/subscriptions', { name: 's' });
        assert.equal(status, 400);
    });

    it('should list subscriptions', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 'a', queue: 'q1' });
        await api.post('/topics/t1/subscriptions', { name: 'b', queue: 'q2' });
        const { status, json } = await api.get('/topics/t1/subscriptions');
        assert.equal(status, 200);
        assert.equal(json.subscriptions.length, 2);
        const names = json.subscriptions.map(s => s.name).sort();
        assert.deepEqual(names, ['a', 'b']);
    });

    it('should return empty subscriptions list for topic with none', async () => {
        await api.post('/topics', { name: 't1' });
        const { json } = await api.get('/topics/t1/subscriptions');
        assert.equal(json.subscriptions.length, 0);
    });

    it('should return 404 listing subscriptions for non-existent topic', async () => {
        const { status } = await api.get('/topics/nope/subscriptions');
        assert.equal(status, 404);
    });

    it('should remove a subscription', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 'sub1', queue: 'q1' });
        const { status, json } = await api.del('/topics/t1/subscriptions/sub1');
        assert.equal(status, 200);
        assert.ok(json.message.includes('sub1'));
    });

    it('should not affect other subscriptions when removing one', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/topics', { name: 't1' });
        await api.post('/topics/t1/subscriptions', { name: 'a', queue: 'q1' });
        await api.post('/topics/t1/subscriptions', { name: 'b', queue: 'q2' });
        await api.del('/topics/t1/subscriptions/a');
        const { json } = await api.get('/topics/t1/subscriptions');
        assert.equal(json.subscriptions.length, 1);
        assert.equal(json.subscriptions[0].name, 'b');
    });

    it('should return 404 removing non-existent subscription', async () => {
        await api.post('/topics', { name: 't1' });
        const { status } = await api.del('/topics/t1/subscriptions/nope');
        assert.equal(status, 404);
    });

    it('should return 404 removing subscription from non-existent topic', async () => {
        const { status } = await api.del('/topics/nope/subscriptions/sub');
        assert.equal(status, 404);
    });
});

// ─── Publish & Fan-Out ───

describe('Publish & Fan-Out', () => {
    it('should deliver to all subscribed queues', async () => {
        await api.post('/queues', { name: 'billing' });
        await api.post('/queues', { name: 'stock' });
        await api.post('/topics', { name: 'order' });
        await api.post('/topics/order/subscriptions', { name: 'b', queue: 'billing' });
        await api.post('/topics/order/subscriptions', { name: 's', queue: 'stock' });

        const pub = await api.post('/topics/order/messages', { data: { orderId: 1 } });
        assert.equal(pub.status, 201);
        assert.deepEqual(pub.json.delivered.sort(), ['billing', 'stock']);
        assert.deepEqual(pub.json.filtered, []);
        assert.deepEqual(pub.json.errors, []);
    });

    it('should allow independent consumption from each subscriber queue', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'q1' });
        await api.post('/topics/t/subscriptions', { name: 'b', queue: 'q2' });
        await api.post('/topics/t/messages', { data: { val: 42 } });

        const c1 = await api.get('/queues/q1/messages');
        const c2 = await api.get('/queues/q2/messages');
        assert.equal(c1.status, 200);
        assert.equal(c2.status, 200);
        assert.equal(c1.json.data.val, 42);
        assert.equal(c2.json.data.val, 42);
        // Independent job IDs
        assert.notEqual(c1.json.id, c2.json.id);
    });

    it('should create real queue jobs that can be ACKed', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });
        await api.post('/topics/t/messages', { data: 'ackme' });

        const { json: job } = await api.get('/queues/q/messages');
        assert.equal(job.status, 'acquired');
        assert.equal(job.queueName, 'q');

        const ack = await api.post(`/queues/q/messages/${job.id}/ack`);
        assert.equal(ack.status, 200);
        assert.equal(ack.json.status, 'completed');
    });

    it('should create real queue jobs that can be NACKed', async () => {
        await api.post('/queues', { name: 'q', maxRetries: 3 });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });
        await api.post('/topics/t/messages', { data: 'nackme' });

        const { json: job } = await api.get('/queues/q/messages');
        const nack = await api.post(`/queues/q/messages/${job.id}/nack`);
        assert.equal(nack.status, 200);
        assert.equal(nack.json.status, 'pending');
        assert.equal(nack.json.retryCount, 1);
    });

    it('should return empty arrays for topic with no subscriptions', async () => {
        await api.post('/topics', { name: 'empty' });
        const { status, json } = await api.post('/topics/empty/messages', { data: 'hi' });
        assert.equal(status, 201);
        assert.deepEqual(json.delivered, []);
        assert.deepEqual(json.filtered, []);
        assert.deepEqual(json.errors, []);
    });

    it('should return 404 publishing to non-existent topic', async () => {
        const { status } = await api.post('/topics/nope/messages', { data: 'x' });
        assert.equal(status, 404);
    });

    it('should require data field', async () => {
        await api.post('/topics', { name: 't' });
        const { status } = await api.post('/topics/t/messages', { priority: 1 });
        assert.equal(status, 400);
    });

    it('should reject empty body', async () => {
        await api.post('/topics', { name: 't' });
        const { status } = await api.post('/topics/t/messages', {});
        assert.equal(status, 400);
    });

    it('should pass priority through to addJob', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        await api.post('/topics/t/messages', { data: 'hi', priority: 7 });
        const { json } = await api.get('/queues/q/messages');
        assert.equal(json.priority, 7);
    });

    it('should pass delay through to addJob', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        await api.post('/topics/t/messages', { data: 'delayed', delay: 500 });
        // Should not be consumable yet
        const { status } = await api.get('/queues/q/messages');
        assert.equal(status, 204);
    });

    it('should pass ttl through to addJob', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        await api.post('/topics/t/messages', { data: 'short', ttl: 200 });
        await new Promise(r => setTimeout(r, 300));
        // Should have expired
        const { status } = await api.get('/queues/q/messages');
        assert.equal(status, 204);
    });

    it('should pass all options simultaneously', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        const pub = await api.post('/topics/t/messages', {
            data: 'combo', priority: 3, delay: 0, ttl: 60000,
        });
        assert.equal(pub.status, 201);
        const { json } = await api.get('/queues/q/messages');
        assert.equal(json.priority, 3);
        assert.ok(json.expiresAt);
    });

    it('should handle multiple publishes to same topic', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        await api.post('/topics/t/messages', { data: 'first' });
        await api.post('/topics/t/messages', { data: 'second' });
        await api.post('/topics/t/messages', { data: 'third' });

        const r1 = await api.get('/queues/q/messages');
        const r2 = await api.get('/queues/q/messages');
        const r3 = await api.get('/queues/q/messages');
        assert.equal(r1.json.data, 'first');
        assert.equal(r2.json.data, 'second');
        assert.equal(r3.json.data, 'third');
    });

    it('should not deliver to removed subscriptions', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'q1' });
        await api.post('/topics/t/subscriptions', { name: 'b', queue: 'q2' });

        // Remove one subscription
        await api.del('/topics/t/subscriptions/a');

        const pub = await api.post('/topics/t/messages', { data: 'after-remove' });
        assert.deepEqual(pub.json.delivered, ['q2']);

        // q1 should be empty
        const { status } = await api.get('/queues/q1/messages');
        assert.equal(status, 204);

        // q2 should have the message
        const r2 = await api.get('/queues/q2/messages');
        assert.equal(r2.json.data, 'after-remove');
    });

    it('should handle large fan-out (5 subscriptions)', async () => {
        const queues = ['q1', 'q2', 'q3', 'q4', 'q5'];
        for (const q of queues) await api.post('/queues', { name: q });
        await api.post('/topics', { name: 't' });
        for (let i = 0; i < queues.length; i++) {
            await api.post('/topics/t/subscriptions', { name: `s${i}`, queue: queues[i] });
        }

        const pub = await api.post('/topics/t/messages', { data: 'broadcast' });
        assert.equal(pub.json.delivered.length, 5);

        for (const q of queues) {
            const r = await api.get(`/queues/${q}/messages`);
            assert.equal(r.status, 200);
            assert.equal(r.json.data, 'broadcast');
        }
    });

    it('should not interfere with direct queue publishing', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        // Publish directly to queue
        await api.post('/queues/q/messages', { data: 'direct' });
        // Publish via topic
        await api.post('/topics/t/messages', { data: 'via-topic' });

        // Both messages should be consumable (direct first — FIFO)
        const r1 = await api.get('/queues/q/messages');
        const r2 = await api.get('/queues/q/messages');
        assert.equal(r1.json.data, 'direct');
        assert.equal(r2.json.data, 'via-topic');
    });

    it('should deliver duplicate messages when same queue subscribed twice', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'all', queue: 'q' });
        await api.post('/topics/t/subscriptions', {
            name: 'filtered', queue: 'q', filter: { type: 'x' },
        });

        // Both subscriptions match — queue gets 2 copies
        await api.post('/topics/t/messages', { data: { type: 'x' } });
        const r1 = await api.get('/queues/q/messages');
        const r2 = await api.get('/queues/q/messages');
        assert.equal(r1.status, 200);
        assert.equal(r2.status, 200);

        // No more
        const r3 = await api.get('/queues/q/messages');
        assert.equal(r3.status, 204);
    });
});

// ─── Filter Logic ───

describe('Filter Logic', () => {
    it('should deliver when filter matches single key', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'order.paid' },
        });

        const { json } = await api.post('/topics/t/messages', {
            data: { type: 'order.paid', orderId: 1 },
        });
        assert.deepEqual(json.delivered, ['q']);
        assert.deepEqual(json.filtered, []);
    });

    it('should filter when value does not match', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'order.paid' },
        });

        const { json } = await api.post('/topics/t/messages', {
            data: { type: 'order.created', orderId: 1 },
        });
        assert.deepEqual(json.delivered, []);
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should require all filter keys to match (multi-key AND)', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'paid', region: 'US' },
        });

        // Only one key matches — should be filtered
        const r1 = await api.post('/topics/t/messages', {
            data: { type: 'paid', region: 'EU' },
        });
        assert.deepEqual(r1.json.filtered, ['q']);

        // Both keys match — should be delivered
        const r2 = await api.post('/topics/t/messages', {
            data: { type: 'paid', region: 'US' },
        });
        assert.deepEqual(r2.json.delivered, ['q']);
    });

    it('should match when data has extra keys beyond filter', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'paid' },
        });

        const { json } = await api.post('/topics/t/messages', {
            data: { type: 'paid', orderId: 99, customer: 'alice', extra: true },
        });
        assert.deepEqual(json.delivered, ['q']);
    });

    it('should filter when filter key is missing from data', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'paid' },
        });

        const { json } = await api.post('/topics/t/messages', {
            data: { orderId: 1 },
        });
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should filter non-object data (string) when filter is set', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { type: 'x' },
        });

        const { json } = await api.post('/topics/t/messages', { data: 'plain string' });
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should filter non-object data (number) when filter is set', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { x: 1 },
        });

        const { json } = await api.post('/topics/t/messages', { data: 42 });
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should filter null data when filter is set', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { x: 1 },
        });

        const { json } = await api.post('/topics/t/messages', { data: null });
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should deliver to null-filter subscription regardless of data type', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        // String data
        const r1 = await api.post('/topics/t/messages', { data: 'hi' });
        assert.deepEqual(r1.json.delivered, ['q']);

        // Number data
        const r2 = await api.post('/topics/t/messages', { data: 123 });
        assert.deepEqual(r2.json.delivered, ['q']);

        // Null data
        const r3 = await api.post('/topics/t/messages', { data: null });
        assert.deepEqual(r3.json.delivered, ['q']);

        // Boolean data
        const r4 = await api.post('/topics/t/messages', { data: false });
        assert.deepEqual(r4.json.delivered, ['q']);

        // Array data
        const r5 = await api.post('/topics/t/messages', { data: [1, 2, 3] });
        assert.deepEqual(r5.json.delivered, ['q']);
    });

    it('should handle filter with numeric values', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { level: 5 },
        });

        const match = await api.post('/topics/t/messages', { data: { level: 5 } });
        assert.deepEqual(match.json.delivered, ['q']);

        const miss = await api.post('/topics/t/messages', { data: { level: 3 } });
        assert.deepEqual(miss.json.filtered, ['q']);
    });

    it('should handle filter with boolean values', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { active: true },
        });

        const match = await api.post('/topics/t/messages', { data: { active: true } });
        assert.deepEqual(match.json.delivered, ['q']);

        const miss = await api.post('/topics/t/messages', { data: { active: false } });
        assert.deepEqual(miss.json.filtered, ['q']);
    });

    it('should use strict equality (no type coercion)', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: { code: '200' },
        });

        // Number 200 !== String '200'
        const { json } = await api.post('/topics/t/messages', { data: { code: 200 } });
        assert.deepEqual(json.filtered, ['q']);
    });

    it('should mix filtered and delivered across multiple subscriptions', async () => {
        await api.post('/queues', { name: 'all' });
        await api.post('/queues', { name: 'paid' });
        await api.post('/queues', { name: 'us' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'all-sub', queue: 'all' });
        await api.post('/topics/t/subscriptions', {
            name: 'paid-sub', queue: 'paid', filter: { type: 'paid' },
        });
        await api.post('/topics/t/subscriptions', {
            name: 'us-sub', queue: 'us', filter: { region: 'US' },
        });

        const { json } = await api.post('/topics/t/messages', {
            data: { type: 'created', region: 'US' },
        });
        // all (no filter) and us (region matches) delivered; paid (type mismatch) filtered
        assert.deepEqual(json.delivered.sort(), ['all', 'us']);
        assert.deepEqual(json.filtered, ['paid']);
    });

    it('should treat empty filter object as matching everything', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', {
            name: 's', queue: 'q', filter: {},
        });

        const { json } = await api.post('/topics/t/messages', { data: { any: 'thing' } });
        assert.deepEqual(json.delivered, ['q']);
    });
});

// ─── Partial Failure ───

describe('Partial Failure', () => {
    it('should report errors for deleted target queues and still deliver to others', async () => {
        await api.post('/queues', { name: 'alive' });
        await api.post('/queues', { name: 'doomed' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'alive' });
        await api.post('/topics/t/subscriptions', { name: 'd', queue: 'doomed' });

        await api.del('/queues/doomed');

        const { status, json } = await api.post('/topics/t/messages', { data: { x: 1 } });
        assert.equal(status, 201);
        assert.deepEqual(json.delivered, ['alive']);
        assert.equal(json.errors.length, 1);
        assert.equal(json.errors[0].queue, 'doomed');
        assert.ok(json.errors[0].error);
    });

    it('should report all errors when every target queue is deleted', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/queues', { name: 'q2' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'q1' });
        await api.post('/topics/t/subscriptions', { name: 'b', queue: 'q2' });

        await api.del('/queues/q1');
        await api.del('/queues/q2');

        const { status, json } = await api.post('/topics/t/messages', { data: 'fail' });
        assert.equal(status, 201);
        assert.deepEqual(json.delivered, []);
        assert.equal(json.errors.length, 2);
    });

    it('should still deliver to alive queues despite errors in earlier subscriptions', async () => {
        await api.post('/queues', { name: 'dead1' });
        await api.post('/queues', { name: 'alive' });
        await api.post('/queues', { name: 'dead2' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'dead1' });
        await api.post('/topics/t/subscriptions', { name: 'b', queue: 'alive' });
        await api.post('/topics/t/subscriptions', { name: 'c', queue: 'dead2' });

        await api.del('/queues/dead1');
        await api.del('/queues/dead2');

        const { json } = await api.post('/topics/t/messages', { data: 'survive' });
        assert.deepEqual(json.delivered, ['alive']);
        assert.equal(json.errors.length, 2);
        assert.deepEqual(json.filtered, []);

        const msg = await api.get('/queues/alive/messages');
        assert.equal(msg.json.data, 'survive');
    });

    it('should combine filters and errors correctly', async () => {
        await api.post('/queues', { name: 'ok' });
        await api.post('/queues', { name: 'gone' });
        await api.post('/queues', { name: 'skip' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 'a', queue: 'ok' });
        await api.post('/topics/t/subscriptions', { name: 'b', queue: 'gone' });
        await api.post('/topics/t/subscriptions', {
            name: 'c', queue: 'skip', filter: { type: 'nope' },
        });

        await api.del('/queues/gone');

        const { json } = await api.post('/topics/t/messages', { data: { type: 'yes' } });
        assert.deepEqual(json.delivered, ['ok']);
        assert.equal(json.errors.length, 1);
        assert.equal(json.errors[0].queue, 'gone');
        assert.deepEqual(json.filtered, ['skip']);
    });
});

// ─── Topic-Queue Isolation ───

describe('Topic-Queue Isolation', () => {
    it('should not list topics in queue listing', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { json } = await api.get('/queues');
        assert.deepEqual(json.queues, ['q1']);
    });

    it('should not list queues in topic listing', async () => {
        await api.post('/queues', { name: 'q1' });
        await api.post('/topics', { name: 't1' });
        const { json } = await api.get('/topics');
        assert.deepEqual(json.topics, ['t1']);
    });

    it('should allow same name for a queue and a topic', async () => {
        const q = await api.post('/queues', { name: 'shared' });
        const t = await api.post('/topics', { name: 'shared' });
        assert.equal(q.status, 201);
        assert.equal(t.status, 201);
    });

    it('should keep topic and queue with same name fully independent', async () => {
        await api.post('/queues', { name: 'shared' });
        await api.post('/topics', { name: 'shared' });

        // Delete the topic — queue should survive
        await api.del('/topics/shared');
        const pub = await api.post('/queues/shared/messages', { data: 'works' });
        assert.equal(pub.status, 201);

        // Topic is gone
        const { status } = await api.del('/topics/shared');
        assert.equal(status, 404);
    });

    it('should handle stats correctly for queues that receive topic messages', async () => {
        await api.post('/queues', { name: 'q' });
        await api.post('/topics', { name: 't' });
        await api.post('/topics/t/subscriptions', { name: 's', queue: 'q' });

        await api.post('/topics/t/messages', { data: 'a' });
        await api.post('/topics/t/messages', { data: 'b' });

        const { json } = await api.get('/queues/q/stats');
        assert.equal(json.pending, 2);
        assert.equal(json.total, 2);
    });
});
