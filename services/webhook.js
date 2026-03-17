const crypto = require('crypto');
const cache = require('@services/cache');

// --- Config ---
const WEBHOOK_MAX_ATTEMPTS = parseInt(process.env.WEBHOOK_MAX_ATTEMPTS || '5', 10);
const WEBHOOK_MAX_RETRY_DELAY = parseInt(process.env.WEBHOOK_MAX_RETRY_DELAY || '300000', 10);
function getWebhookTimeout() {
    return parseInt(process.env.WEBHOOK_TIMEOUT || '10000', 10);
}
const WEBHOOK_CONCURRENCY = parseInt(process.env.WEBHOOK_CONCURRENCY || '5', 10);
const WEBHOOK_POLL_INTERVAL = parseInt(process.env.WEBHOOK_POLL_INTERVAL || '1000', 10);
const WEBHOOK_LOG_TTL = parseInt(process.env.WEBHOOK_LOG_TTL || '86400000', 10);

const INTERNAL_QUEUE = '__lightmq_webhooks';

// --- Delivery Index (in-memory, sorted by createdAt ASC) ---
const deliveryIndex = [];

// --- Worker State ---
let running = false;
let workerPromise = null;
let inflightPromises = [];

// --- Queue-level Webhook CRUD ---

async function setQueueWebhook(queueName, { url, secret, autoAck, headers }) {
    if (!url) throw new Error('url is required');
    try {
        const parsed = new URL(url);
        if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
            throw new Error('Invalid URL scheme');
        }
    } catch (err) {
        if (err.message === 'url is required') throw err;
        throw new Error('Invalid URL: must use http:// or https://');
    }

    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    queue.webhook = {
        url,
        secret: secret || null,
        autoAck: !!autoAck,
        headers: headers || {},
        createdAt: new Date().toISOString(),
    };

    await cache.set(`lightmq:queue:${queueName}`, queue);
    return queue.webhook;
}

async function getQueueWebhook(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    if (!queue.webhook) return null;

    return {
        ...queue.webhook,
        secret: queue.webhook.secret ? '(set)' : null,
    };
}

async function removeQueueWebhook(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    delete queue.webhook;
    await cache.set(`lightmq:queue:${queueName}`, queue);
}

// --- Ensure internal queue exists ---

async function ensureWebhookQueue() {
    const existing = await cache.get(`lightmq:queue:${INTERNAL_QUEUE}`);
    if (existing) return;
    const { CreateNewQueue } = require('@services/queue');
    try {
        await CreateNewQueue(INTERNAL_QUEUE, {
            maxRetries: WEBHOOK_MAX_ATTEMPTS,
            visibilityTimeout: getWebhookTimeout() + 5000,
        });
    } catch (err) {
        if (err.message !== 'Queue already exists') throw err;
    }
}

// --- Webhook Delivery Enqueueing ---

async function enqueueWebhookDelivery({ targetUrl, secret, autoAck, headers, sourceQueue, sourceJobId, sourceTopic, payload }) {
    await ensureWebhookQueue();

    const { addJob } = require('@services/queue');
    const { v7 } = require('uuid');

    const deliveryId = v7();
    const deliveryData = {
        deliveryId,
        targetUrl,
        secret,
        autoAck,
        headers: headers || {},
        sourceQueue,
        sourceJobId,
        sourceTopic,
        payload,
        attempt: 1,
        maxAttempts: WEBHOOK_MAX_ATTEMPTS,
    };

    await addJob(INTERNAL_QUEUE, deliveryData);

    // Create initial delivery log
    const log = {
        id: deliveryId,
        targetUrl,
        sourceQueue,
        sourceTopic,
        sourceJobId,
        payload,
        status: 'pending',
        attempt: 0,
        lastStatusCode: null,
        lastError: null,
        createdAt: Date.now(),
        deliveredAt: null,
    };

    await cache.set(`lightmq:webhook:delivery:${deliveryId}`, log);
    deliveryIndex.push({
        id: deliveryId,
        targetUrl,
        sourceQueue,
        sourceTopic,
        sourceJobId,
        status: 'pending',
        createdAt: log.createdAt,
    });

    return deliveryId;
}

// --- HMAC Signature ---

function computeSignature(secret, timestamp, body) {
    const data = timestamp + '.' + JSON.stringify(body);
    return 'sha256=' + crypto.createHmac('sha256', secret).update(data).digest('hex');
}

// --- HTTP Delivery ---

async function deliverWebhook(deliveryData) {
    const timestamp = new Date().toISOString();
    const body = {
        event: 'message.delivered',
        queue: deliveryData.sourceQueue,
        topic: deliveryData.sourceTopic,
        messageId: deliveryData.sourceJobId,
        data: deliveryData.payload,
        timestamp,
    };

    const headers = {
        'Content-Type': 'application/json',
        'X-LightMQ-Timestamp': timestamp,
        'X-LightMQ-Delivery-Id': deliveryData.deliveryId,
        ...(deliveryData.headers || {}),
    };

    if (deliveryData.secret) {
        headers['X-LightMQ-Signature'] = computeSignature(deliveryData.secret, timestamp, body);
    }

    try {
        const res = await fetch(deliveryData.targetUrl, {
            method: 'POST',
            headers,
            body: JSON.stringify(body),
            signal: AbortSignal.timeout(getWebhookTimeout()),
        });

        return {
            success: res.status >= 200 && res.status < 300,
            statusCode: res.status,
            error: null,
        };
    } catch (err) {
        return {
            success: false,
            statusCode: null,
            error: err.message,
        };
    }
}

// --- Process a single delivery job ---

async function processDelivery(job) {
    const { ackJob, nackJob, addJob } = require('@services/queue');
    const deliveryData = job.data;
    const result = await deliverWebhook(deliveryData);

    if (result.success) {
        await ackJob(INTERNAL_QUEUE, job.id);
        await updateDeliveryLog(deliveryData.deliveryId, {
            status: 'completed',
            lastStatusCode: result.statusCode,
            attempt: deliveryData.attempt,
            deliveredAt: Date.now(),
        });

        // autoAck — mark source job as completed
        if (deliveryData.autoAck && deliveryData.sourceQueue) {
            try {
                const { forceCompleteJob } = require('@services/queue');
                await forceCompleteJob(deliveryData.sourceQueue, deliveryData.sourceJobId);
            } catch (err) {
                // Silently ignore — source job may already be acquired/completed
            }
        }
    } else if (deliveryData.attempt < deliveryData.maxAttempts) {
        // Retry with backoff
        await ackJob(INTERNAL_QUEUE, job.id);
        const delay = Math.min(Math.pow(2, deliveryData.attempt) * 1000, WEBHOOK_MAX_RETRY_DELAY);
        await addJob(INTERNAL_QUEUE, {
            ...deliveryData,
            attempt: deliveryData.attempt + 1,
        }, { delay });
        await updateDeliveryLog(deliveryData.deliveryId, {
            lastStatusCode: result.statusCode,
            lastError: result.error,
            attempt: deliveryData.attempt,
        });
    } else {
        // All attempts exhausted
        await nackJob(INTERNAL_QUEUE, job.id);
        await updateDeliveryLog(deliveryData.deliveryId, {
            status: 'failed',
            lastStatusCode: result.statusCode,
            lastError: result.error,
            attempt: deliveryData.attempt,
        });
    }
}

// --- Background Worker ---

async function workerLoop() {
    const { acquireJobs } = require('@services/queue');

    while (running) {
        try {
            const jobs = await acquireJobs(INTERNAL_QUEUE, WEBHOOK_CONCURRENCY);
            if (!jobs || jobs.length === 0) {
                await new Promise(r => setTimeout(r, WEBHOOK_POLL_INTERVAL));
                continue;
            }

            const promises = jobs.map(job => processDelivery(job));
            inflightPromises = promises;
            await Promise.allSettled(promises);
            inflightPromises = [];
        } catch (err) {
            // Queue might not exist yet, or transient error
            await new Promise(r => setTimeout(r, WEBHOOK_POLL_INTERVAL));
        }
    }
}

async function startWebhookWorker() {
    running = true;
    await ensureWebhookQueue();
    workerPromise = workerLoop();
}

async function stopWebhookWorker() {
    running = false;
    // Wait for in-flight deliveries (up to 10s grace)
    if (inflightPromises.length > 0) {
        await Promise.race([
            Promise.allSettled(inflightPromises),
            new Promise(r => setTimeout(r, 10000)),
        ]);
    }
    if (workerPromise) {
        await Promise.race([
            workerPromise,
            new Promise(r => setTimeout(r, 1000)),
        ]);
    }
    workerPromise = null;
}

// --- Drain (for tests — synchronous processing without long-poll) ---

async function drainDeliveries() {
    const { acquireJobs } = require('@services/queue');
    await ensureWebhookQueue();

    let processed = 0;
    while (true) {
        const jobs = await acquireJobs(INTERNAL_QUEUE, 10);
        if (!jobs || jobs.length === 0) break;
        for (const job of jobs) {
            await processDelivery(job);
            processed++;
        }
    }
    return processed;
}

// --- Delivery Log ---

async function updateDeliveryLog(deliveryId, updates) {
    const log = await cache.get(`lightmq:webhook:delivery:${deliveryId}`);
    if (!log) return;

    Object.assign(log, updates);
    await cache.set(`lightmq:webhook:delivery:${deliveryId}`, log);

    // Update index entry status
    const idx = deliveryIndex.find(e => e.id === deliveryId);
    if (idx && updates.status) {
        idx.status = updates.status;
    }
}

async function getDelivery(id) {
    return cache.get(`lightmq:webhook:delivery:${id}`);
}

async function getDeliveries({ status, queue, topic, limit } = {}) {
    let filtered = deliveryIndex;

    if (status) filtered = filtered.filter(e => e.status === status);
    if (queue) filtered = filtered.filter(e => e.sourceQueue === queue);
    if (topic) filtered = filtered.filter(e => e.sourceTopic === topic);

    const maxLimit = limit ? parseInt(limit, 10) : 100;
    const slice = filtered.slice(-maxLimit).reverse();

    const results = [];
    for (const entry of slice) {
        const log = await cache.get(`lightmq:webhook:delivery:${entry.id}`);
        if (log) results.push(log);
    }

    return results;
}

async function retryDelivery(id) {
    const log = await cache.get(`lightmq:webhook:delivery:${id}`);
    if (!log) throw new Error('Delivery not found');
    if (log.status !== 'failed') throw new Error('Only failed deliveries can be retried');

    // Re-enqueue with attempt=1
    log.status = 'pending';
    log.deliveredAt = null;
    await cache.set(`lightmq:webhook:delivery:${id}`, log);

    // Update index
    const idx = deliveryIndex.find(e => e.id === id);
    if (idx) idx.status = 'pending';

    await ensureWebhookQueue();
    const { addJob } = require('@services/queue');
    await addJob(INTERNAL_QUEUE, {
        deliveryId: id,
        targetUrl: log.targetUrl,
        secret: null, // secret not stored in log for safety
        autoAck: false,
        headers: {},
        sourceQueue: log.sourceQueue,
        sourceJobId: log.sourceJobId,
        sourceTopic: log.sourceTopic,
        payload: log.payload,
        attempt: 1,
        maxAttempts: WEBHOOK_MAX_ATTEMPTS,
    });

    return log;
}

// --- Sweep expired delivery logs ---

async function sweepDeliveryLogs() {
    if (WEBHOOK_LOG_TTL <= 0) return;
    const cutoff = Date.now() - WEBHOOK_LOG_TTL;
    let consumed = 0;

    for (let i = 0; i < deliveryIndex.length; i++) {
        if (deliveryIndex[i].createdAt >= cutoff) break;
        consumed++;
        await cache.del(`lightmq:webhook:delivery:${deliveryIndex[i].id}`);
    }

    if (consumed > 0) deliveryIndex.splice(0, consumed);
}

// --- Reset & Rebuild ---

function resetWebhookState() {
    running = false;
    deliveryIndex.length = 0;
    inflightPromises = [];
    workerPromise = null;
}

async function rebuildDeliveryIndex() {
    deliveryIndex.length = 0;
    const keys = await cache.keys('lightmq:webhook:delivery:*');
    for (const key of keys) {
        const log = await cache.get(key);
        if (log) {
            deliveryIndex.push({
                id: log.id,
                targetUrl: log.targetUrl,
                sourceQueue: log.sourceQueue,
                sourceTopic: log.sourceTopic,
                sourceJobId: log.sourceJobId,
                status: log.status,
                createdAt: log.createdAt,
            });
        }
    }
    deliveryIndex.sort((a, b) => a.createdAt - b.createdAt);
}

module.exports = {
    INTERNAL_QUEUE,
    setQueueWebhook,
    getQueueWebhook,
    removeQueueWebhook,
    enqueueWebhookDelivery,
    deliverWebhook,
    computeSignature,
    startWebhookWorker,
    stopWebhookWorker,
    drainDeliveries,
    processDelivery,
    getDelivery,
    getDeliveries,
    retryDelivery,
    sweepDeliveryLogs,
    resetWebhookState,
    rebuildDeliveryIndex,
    ensureWebhookQueue,
};
