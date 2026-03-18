const {v7} = require('uuid');
const { EventEmitter } = require('events');
const zlib = require('zlib');
const cache = require('@services/cache');

// --- Config (#22 — cache env vars at module level) ---
const COMPRESS_THRESHOLD = parseInt(process.env.COMPRESS_THRESHOLD || '1024', 10);
const DELETE_ON_FINISH = process.env.DELETE_ON_FINISH === 'true';
const COMPLETED_JOB_TTL = parseInt(process.env.COMPLETED_JOB_TTL || '86400000', 10);
const MAX_DELAYED_SCAN = 1000;
const MAX_PEEK_SCAN = 1000;
const QUEUE_NAME_RE = /^[a-zA-Z0-9_\-\.]{1,255}$/;

// --- Compression (#20 — gzipSync accepts strings directly) ---

function compressData(data) {
    const json = JSON.stringify(data);
    if (json.length < COMPRESS_THRESHOLD) return data;
    const buf = zlib.gzipSync(json);
    return { __compressed: true, payload: buf.toString('base64') };
}

function decompressData(data) {
    if (data && data.__compressed) {
        const buf = zlib.gunzipSync(Buffer.from(data.payload, 'base64'));
        return JSON.parse(buf.toString('utf-8'));
    }
    return data;
}

// --- Events (kept for external extensibility) ---
const queueEvents = new EventEmitter();
queueEvents.setMaxListeners(0);

// --- Queue Names Set ---
const queueNames = new Set();

// --- Stats Counters ---
const statsCounters = {};

function counters(queueName) {
    if (!statsCounters[queueName]) {
        statsCounters[queueName] = { pending: 0, acquired: 0, completed: 0, dlq: 0 };
    }
    return statsCounters[queueName];
}

// --- Priority Heap — max-heap by priority DESC, createdAt ASC ---

class PriorityHeap {
    constructor() {
        this.heap = [];
    }

    insert(entry) {
        this.heap.push(entry);
        this._bubbleUp(this.heap.length - 1);
    }

    peek() {
        return this.heap[0] || null;
    }

    extract() {
        if (this.heap.length === 0) return null;
        const top = this.heap[0];
        const last = this.heap.pop();
        if (this.heap.length > 0) {
            this.heap[0] = last;
            this._siftDown(0);
        }
        return top;
    }

    get size() {
        return this.heap.length;
    }

    _higher(a, b) {
        if (a.priority !== b.priority) return a.priority > b.priority;
        return a.createdAt < b.createdAt;
    }

    _bubbleUp(i) {
        while (i > 0) {
            const parent = (i - 1) >> 1;
            if (this._higher(this.heap[i], this.heap[parent])) {
                [this.heap[i], this.heap[parent]] = [this.heap[parent], this.heap[i]];
                i = parent;
            } else {
                break;
            }
        }
    }

    _siftDown(i) {
        const n = this.heap.length;
        while (true) {
            let best = i;
            const left = 2 * i + 1;
            const right = 2 * i + 2;
            if (left < n && this._higher(this.heap[left], this.heap[best])) best = left;
            if (right < n && this._higher(this.heap[right], this.heap[best])) best = right;
            if (best === i) break;
            [this.heap[i], this.heap[best]] = [this.heap[best], this.heap[i]];
            i = best;
        }
    }
}

const pendingIndex = {};

function indexInsert(queueName, entry) {
    if (!pendingIndex[queueName]) pendingIndex[queueName] = new PriorityHeap();
    pendingIndex[queueName].insert(entry);
}

// --- Acquired Index (#9, #10 — lazy deletion for O(1) remove) ---
const acquiredIndex = {};

function acquiredIndexInsert(queueName, entry) {
    if (!acquiredIndex[queueName]) acquiredIndex[queueName] = { entries: [], deleted: new Set() };
    const { entries } = acquiredIndex[queueName];
    let lo = 0, hi = entries.length;
    while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (entries[mid].visibilityDeadline < entry.visibilityDeadline) lo = mid + 1;
        else hi = mid;
    }
    entries.splice(lo, 0, entry);
}

function acquiredIndexRemove(queueName, jobId) {
    const idx = acquiredIndex[queueName];
    if (!idx) return;
    idx.deleted.add(jobId);
}

// --- Waiting Consumers (#14 — FIFO replaces EventEmitter thundering herd) ---
const waitingConsumers = {};

function notifyConsumers(queueName, count = 1) {
    const arr = waitingConsumers[queueName];
    if (!arr || arr.length === 0) return;
    const toNotify = Math.min(count, arr.length);
    for (let i = 0; i < toNotify; i++) {
        const cb = arr.shift();
        cb();
    }
}

// --- Completed Index (#18 — for TTL sweep) ---
const completedIndex = {};

function completedIndexPush(queueName, id, finishedAt) {
    if (!completedIndex[queueName]) completedIndex[queueName] = [];
    completedIndex[queueName].push({ id, finishedAt });
}

// --- Lock ---
const lockQueues = {};

function withLock(queueName, fn) {
    if (!lockQueues[queueName]) lockQueues[queueName] = Promise.resolve();
    const prev = lockQueues[queueName];
    let release;
    lockQueues[queueName] = new Promise(r => { release = r; });
    return prev.then(fn).finally(release);
}

// --- Rate Limiting (Token Bucket) ---
const rateLimiters = {};

function consumeToken(queueName) {
    const rl = rateLimiters[queueName];
    if (!rl) return true;

    const now = Date.now();
    const elapsed = (now - rl.lastRefill) / 1000;
    rl.tokens = Math.min(rl.maxTokens, rl.tokens + elapsed * rl.refillRate);
    rl.lastRefill = now;

    if (rl.tokens < 1) return false;
    rl.tokens--;
    return true;
}

async function setRateLimit(queueName, ratePerSecond) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    if (ratePerSecond === null || ratePerSecond === 0) {
        delete rateLimiters[queueName];
        queue.rateLimit = null;
    } else {
        rateLimiters[queueName] = {
            tokens: ratePerSecond,
            maxTokens: ratePerSecond,
            refillRate: ratePerSecond,
            lastRefill: Date.now(),
        };
        queue.rateLimit = ratePerSecond;
    }
    await cache.set(`lightmq:queue:${queueName}`, queue);
    return queue;
}

// --- Cleanup (#17 — clean all maps on delete) ---

function indexClear(queueName) {
    delete pendingIndex[queueName];
    delete acquiredIndex[queueName];
    delete statsCounters[queueName];
    delete lockQueues[queueName];
    delete rateLimiters[queueName];
    delete waitingConsumers[queueName];
    delete completedIndex[queueName];
    queueNames.delete(queueName);
}

// #0 — Reset all in-memory state (for tests)
function resetAll() {
    for (const k of Object.keys(pendingIndex)) delete pendingIndex[k];
    for (const k of Object.keys(acquiredIndex)) delete acquiredIndex[k];
    for (const k of Object.keys(statsCounters)) delete statsCounters[k];
    for (const k of Object.keys(lockQueues)) delete lockQueues[k];
    for (const k of Object.keys(rateLimiters)) delete rateLimiters[k];
    for (const k of Object.keys(waitingConsumers)) delete waitingConsumers[k];
    for (const k of Object.keys(completedIndex)) delete completedIndex[k];
    queueNames.clear();
    // Clear topic state (lazy require to avoid circular dependency)
    const { resetTopics } = require('@services/topic');
    resetTopics();
    // Clear webhook state
    const { resetWebhookState } = require('@services/webhook');
    resetWebhookState();
}

// --- Force-complete a job (for webhook autoAck) ---

async function forceCompleteJob(queueName, jobId) {
    const key = `lightmq:queue:${queueName}:job:${jobId}`;
    const job = await cache.get(key);
    if (!job || job.status !== 'pending') return false;

    job.status = 'completed';
    job.finishedAt = Date.now();

    if (job.deleteOnFinish || DELETE_ON_FINISH) {
        await cache.del(key);
    } else {
        await cache.set(key, job);
        completedIndexPush(queueName, jobId, job.finishedAt);
    }

    const c = counters(queueName);
    c.pending--;
    c.completed++;

    return true;
}

// --- Queue Management (#6 — name validation) ---

async function CreateNewQueue(name, config = {}) {
    try {
        if (!QUEUE_NAME_RE.test(name)) throw new Error('Invalid queue name');

        const existing = await cache.get(`lightmq:queue:${name}`);
        if (existing) throw new Error('Queue already exists');

        const queue = {
            createdAt: new Date().toISOString(),
            defaultTTL: config.defaultTTL || null,
            maxRetries: config.maxRetries ?? parseInt(process.env.DEFAULT_MAX_RETRIES || '3', 10),
            visibilityTimeout: config.visibilityTimeout ?? parseInt(process.env.DEFAULT_VISIBILITY_TIMEOUT || '30000', 10),
            paused: false,
            rateLimit: null,
        };

        await cache.set(`lightmq:queue:${name}`, queue);
        queueNames.add(name);
        counters(name);

        return queue;
    } catch (error) {
        console.error('Error creating queue:', error);
        throw error;
    }
}

// --- Job Creation ---

async function addJob(queueName, payload, options = {}) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    const now = Date.now();
    const ttl = options.ttl || queue.defaultTTL || null;

    const job = {
        id: options.id || v7(),
        queueName,
        createdAt: now,
        acquiredAt: null,
        finishedAt: null,
        status: 'pending',
        deleteOnFinish: DELETE_ON_FINISH,
        retryCount: 0,
        priority: options.priority || 0,
        availableAt: now + (options.delay || 0),
        expiresAt: ttl ? now + ttl : null,
        visibilityDeadline: null,
        data: compressData(payload),
    };

    await cache.set(`lightmq:queue:${queueName}:job:${job.id}`, job);
    indexInsert(queueName, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });
    counters(queueName).pending++;

    queueEvents.emit(`job:${queueName}`);
    notifyConsumers(queueName, 1);

    // Webhook trigger — fire-and-forget
    if (!queueName.startsWith('__lightmq_') && queue.webhook) {
        const { enqueueWebhookDelivery } = require('@services/webhook');
        enqueueWebhookDelivery({
            targetUrl: queue.webhook.url,
            secret: queue.webhook.secret,
            autoAck: queue.webhook.autoAck,
            headers: queue.webhook.headers,
            sourceQueue: queueName,
            sourceJobId: job.id,
            sourceTopic: null,
            payload,
        }).catch(err => console.error('Webhook enqueue failed:', err));
    }

    return { ...job, data: decompressData(job.data) };
}

async function addJobs(queueName, messages) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    const jobs = [];
    const pairs = [];
    const c = counters(queueName);

    for (const msg of messages) {
        const payload = msg.data !== undefined ? msg.data : msg;
        const options = {};
        // #7 — use !== undefined so explicit 0 values are preserved
        if (msg.delay !== undefined) options.delay = msg.delay;
        if (msg.ttl !== undefined) options.ttl = msg.ttl;
        if (msg.priority !== undefined) options.priority = msg.priority;

        const now = Date.now();
        const ttl = options.ttl || queue.defaultTTL || null;

        const job = {
            id: v7(),
            queueName,
            createdAt: now,
            acquiredAt: null,
            finishedAt: null,
            status: 'pending',
            deleteOnFinish: DELETE_ON_FINISH,
            retryCount: 0,
            priority: options.priority || 0,
            availableAt: now + (options.delay || 0),
            expiresAt: ttl ? now + ttl : null,
            visibilityDeadline: null,
            data: compressData(payload),
        };

        pairs.push([`lightmq:queue:${queueName}:job:${job.id}`, job]);
        indexInsert(queueName, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });
        c.pending++;
        jobs.push({ ...job, data: decompressData(job.data) });
    }

    await cache.setMany(pairs);
    queueEvents.emit(`job:${queueName}`);
    notifyConsumers(queueName, messages.length);

    // Webhook trigger — fire-and-forget, one delivery per job
    if (!queueName.startsWith('__lightmq_') && queue.webhook) {
        const { enqueueWebhookDelivery } = require('@services/webhook');
        for (const job of jobs) {
            enqueueWebhookDelivery({
                targetUrl: queue.webhook.url,
                secret: queue.webhook.secret,
                autoAck: queue.webhook.autoAck,
                headers: queue.webhook.headers,
                sourceQueue: queueName,
                sourceJobId: job.id,
                sourceTopic: null,
                payload: job.data,
            }).catch(err => console.error('Webhook enqueue failed:', err));
        }
    }

    return jobs;
}

// --- Pause / Resume ---

async function pauseQueue(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');
    queue.paused = true;
    await cache.set(`lightmq:queue:${queueName}`, queue);
    return queue;
}

async function resumeQueue(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');
    queue.paused = false;
    await cache.set(`lightmq:queue:${queueName}`, queue);
    return queue;
}

// --- Job Acquisition (#1 — cap delayed scan) ---

async function acquireJobs(queueName, count = 1, options = {}) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');
    if (queue.paused) return [];

    if (queue.rateLimit && !rateLimiters[queueName]) {
        rateLimiters[queueName] = {
            tokens: queue.rateLimit,
            maxTokens: queue.rateLimit,
            refillRate: queue.rateLimit,
            lastRefill: Date.now(),
        };
    }

    return withLock(queueName, async () => {
        const heap = pendingIndex[queueName];
        if (!heap || heap.size === 0) return [];

        const now = Date.now();
        const visibilityTimeout = options.visibilityTimeout || queue.visibilityTimeout || 30000;
        const acquired = [];
        const reinsert = [];
        const useSync = !cache.isRedis();
        const c = counters(queueName);
        let delayedCount = 0;

        while (acquired.length < count) {
            const entry = heap.extract();
            if (!entry) break;

            // Lazy-delete expired
            if (entry.expiresAt && now > entry.expiresAt) {
                const key = `lightmq:queue:${queueName}:job:${entry.id}`;
                if (useSync) cache.delSync(key);
                else await cache.del(key);
                c.pending--;
                continue;
            }

            // Delayed — re-insert after loop (#1 — cap to prevent O(n) scan)
            if (entry.availableAt && now < entry.availableAt) {
                reinsert.push(entry);
                if (++delayedCount >= MAX_DELAYED_SCAN) break;
                continue;
            }

            // Rate limit
            if (!consumeToken(queueName)) {
                reinsert.push(entry);
                break;
            }

            const key = `lightmq:queue:${queueName}:job:${entry.id}`;
            const job = useSync ? cache.getSync(key) : await cache.get(key);
            if (!job || job.status !== 'pending') continue;

            job.status = 'acquired';
            job.acquiredAt = now;
            job.visibilityDeadline = now + visibilityTimeout;
            if (useSync) cache.setSync(key, job);
            else await cache.set(key, job);

            acquiredIndexInsert(queueName, { id: job.id, visibilityDeadline: job.visibilityDeadline });
            c.pending--;
            c.acquired++;

            acquired.push({ ...job, data: decompressData(job.data) });
        }

        for (const e of reinsert) heap.insert(e);
        return acquired;
    });
}

async function acquireJob(queueName, options = {}) {
    const results = await acquireJobs(queueName, 1, options);
    return results[0] || null;
}

// --- Long-Polling (#14 — waiter FIFO, #19 — abort on disconnect) ---

async function waitForJob(queueName, timeout, options = {}) {
    const job = await acquireJob(queueName, options);
    if (job) return job;

    return new Promise((resolve, reject) => {
        let settled = false;
        const signal = options.signal;

        if (!waitingConsumers[queueName]) waitingConsumers[queueName] = [];

        const timer = setTimeout(() => {
            if (settled) return;
            settled = true;
            removeWaiter();
            resolve(null);
        }, timeout);

        function onNotify() {
            if (settled) return;
            acquireJob(queueName, options).then(job => {
                if (settled) return;
                if (job) {
                    settled = true;
                    clearTimeout(timer);
                    resolve(job);
                } else {
                    // Failed to acquire (race), re-add to waiter queue
                    if (!settled) {
                        waitingConsumers[queueName].push(onNotify);
                    }
                }
            }).catch(err => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                removeWaiter();
                reject(err);
            });
        }

        function removeWaiter() {
            const arr = waitingConsumers[queueName];
            if (arr) {
                const idx = arr.indexOf(onNotify);
                if (idx !== -1) arr.splice(idx, 1);
            }
        }

        // #19 — abort signal for immediate cleanup on client disconnect
        if (signal) {
            if (signal.aborted) {
                settled = true;
                clearTimeout(timer);
                resolve(null);
                return;
            }
            signal.addEventListener('abort', () => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                removeWaiter();
                resolve(null);
            }, { once: true });
        }

        waitingConsumers[queueName].push(onNotify);
    });
}

async function waitForJobs(queueName, count, timeout, options = {}) {
    const initial = await acquireJobs(queueName, count, options);
    if (initial.length >= count) return initial;

    const collected = [...initial];
    let remaining = count - collected.length;

    return new Promise((resolve, reject) => {
        let settled = false;
        const signal = options.signal;

        if (!waitingConsumers[queueName]) waitingConsumers[queueName] = [];

        const timer = setTimeout(() => {
            if (settled) return;
            settled = true;
            removeWaiter();
            resolve(collected);
        }, timeout);

        function onNotify() {
            if (settled) return;
            acquireJobs(queueName, remaining, options).then(batch => {
                if (settled) return;
                collected.push(...batch);
                remaining -= batch.length;
                if (remaining <= 0) {
                    settled = true;
                    clearTimeout(timer);
                    resolve(collected);
                } else {
                    if (!settled) {
                        waitingConsumers[queueName].push(onNotify);
                    }
                }
            }).catch(err => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                removeWaiter();
                reject(err);
            });
        }

        function removeWaiter() {
            const arr = waitingConsumers[queueName];
            if (arr) {
                const idx = arr.indexOf(onNotify);
                if (idx !== -1) arr.splice(idx, 1);
            }
        }

        if (signal) {
            if (signal.aborted) {
                settled = true;
                clearTimeout(timer);
                resolve(collected);
                return;
            }
            signal.addEventListener('abort', () => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                removeWaiter();
                resolve(collected);
            }, { once: true });
        }

        waitingConsumers[queueName].push(onNotify);
    });
}

// --- ACK / NACK ---

async function ackJob(queueName, jobId) {
    const key = `lightmq:queue:${queueName}:job:${jobId}`;
    const job = await cache.get(key);
    if (!job) throw new Error('Job not found');
    if (job.status !== 'acquired') throw new Error('Job is not in acquired state');

    acquiredIndexRemove(queueName, jobId);

    job.status = 'completed';
    job.finishedAt = Date.now();

    if (job.deleteOnFinish) {
        await cache.del(key);
    } else {
        await cache.set(key, job);
        // #18 — track for TTL sweep
        completedIndexPush(queueName, jobId, job.finishedAt);
    }

    const c = counters(queueName);
    c.acquired--;
    c.completed++;

    return { ...job, data: decompressData(job.data) };
}

async function nackJob(queueName, jobId) {
    const key = `lightmq:queue:${queueName}:job:${jobId}`;
    const job = await cache.get(key);
    if (!job) throw new Error('Job not found');
    if (job.status !== 'acquired') throw new Error('Job is not in acquired state');

    acquiredIndexRemove(queueName, jobId);

    const queue = await cache.get(`lightmq:queue:${queueName}`);
    const maxRetries = queue ? queue.maxRetries : 3;

    job.retryCount++;
    const c = counters(queueName);

    if (job.retryCount > maxRetries) {
        c.acquired--;
        c.dlq++;
        return await moveToDLQ(queueName, job);
    }

    job.status = 'pending';
    job.acquiredAt = null;
    job.visibilityDeadline = null;
    await cache.set(key, job);
    indexInsert(queueName, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });

    c.acquired--;
    c.pending++;

    queueEvents.emit(`job:${queueName}`);
    notifyConsumers(queueName, 1);
    return { ...job, data: decompressData(job.data) };
}

// --- Dead Letter Queue (#5 — clone before mutation) ---

async function moveToDLQ(queueName, job) {
    await cache.del(`lightmq:queue:${queueName}:job:${job.id}`);
    const dlqJob = { ...job, status: 'dead-lettered' };
    await cache.set(`lightmq:queue:${queueName}:dlq:${job.id}`, dlqJob);
    return { ...dlqJob, data: decompressData(dlqJob.data) };
}

async function getDLQMessages(queueName, count = 10) {
    const dlqKeys = await cache.keys(`lightmq:queue:${queueName}:dlq:*`);
    const messages = [];
    for (const key of dlqKeys) {
        if (messages.length >= count) break;
        const job = await cache.get(key);
        if (job) {
            messages.push({ ...job, data: decompressData(job.data) });
        }
    }
    return messages;
}

async function requeueDLQMessage(queueName, jobId) {
    const dlqKey = `lightmq:queue:${queueName}:dlq:${jobId}`;
    const job = await cache.get(dlqKey);
    if (!job) throw new Error('DLQ message not found');

    await cache.del(dlqKey);

    job.status = 'pending';
    job.retryCount = 0;
    job.acquiredAt = null;
    job.finishedAt = null;
    job.visibilityDeadline = null;

    await cache.set(`lightmq:queue:${queueName}:job:${job.id}`, job);
    indexInsert(queueName, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });

    const c = counters(queueName);
    c.dlq--;
    c.pending++;

    queueEvents.emit(`job:${queueName}`);
    notifyConsumers(queueName, 1);
    return { ...job, data: decompressData(job.data) };
}

// --- Health Stats (aggregate across all queues) ---

function getHealthStats() {
    const totals = { pending: 0, acquired: 0, completed: 0, deadLettered: 0 };
    for (const name of queueNames) {
        if (name.startsWith('__lightmq_')) continue;
        const c = counters(name);
        totals.pending += c.pending;
        totals.acquired += c.acquired;
        totals.completed += c.completed;
        totals.deadLettered += c.dlq;
    }
    totals.total = totals.pending + totals.acquired + totals.completed + totals.deadLettered;
    return {
        queues: {
            count: Array.from(queueNames).filter(n => !n.startsWith('__lightmq_')).length,
            names: Array.from(queueNames).filter(n => !n.startsWith('__lightmq_')),
        },
        jobs: totals,
    };
}

// --- Stats & Peek (#12 — cap peek iteration) ---

async function getQueueStats(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    const c = counters(queueName);
    const now = Date.now();
    let delayed = 0;
    const heap = pendingIndex[queueName];
    if (heap) {
        for (const e of heap.heap) {
            if (e.availableAt > now) delayed++;
        }
    }

    return {
        pending: c.pending - delayed,
        delayed,
        acquired: c.acquired,
        completed: c.completed,
        dlq: c.dlq,
        total: c.pending + c.acquired + c.completed + c.dlq,
    };
}

async function peekJobs(queueName, count = 1) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    const heap = pendingIndex[queueName];
    if (!heap) return [];

    const now = Date.now();
    const candidates = [];
    const useSync = !cache.isRedis();
    let scanned = 0;

    for (const entry of heap.heap) {
        if (candidates.length >= count) break;
        if (++scanned > MAX_PEEK_SCAN) break;
        if (entry.expiresAt && now > entry.expiresAt) continue;
        if (entry.availableAt && now < entry.availableAt) continue;

        const key = `lightmq:queue:${queueName}:job:${entry.id}`;
        const job = useSync ? cache.getSync(key) : await cache.get(key);
        if (!job || job.status !== 'pending') continue;
        candidates.push({ ...job, data: decompressData(job.data) });
    }

    candidates.sort((a, b) => {
        if (b.priority !== a.priority) return b.priority - a.priority;
        return a.createdAt - b.createdAt;
    });

    return candidates.slice(0, count);
}

// --- Visibility Timeout Sweep (#9 — lazy-delete sweep, #11 — hoisted queue fetch) ---

let sweepInterval = null;

async function checkVisibilityTimeouts() {
    const now = Date.now();

    // Sweep acquired jobs with expired visibility deadlines
    for (const queueName of Object.keys(acquiredIndex)) {
        const idx = acquiredIndex[queueName];
        if (!idx) continue;
        const { entries, deleted } = idx;

        // #11 — fetch queue metadata once per queue, not per expired entry
        const queue = await cache.get(`lightmq:queue:${queueName}`);
        const maxRetries = queue ? queue.maxRetries : 3;
        const c = counters(queueName);

        let consumed = 0;
        for (let i = 0; i < entries.length; i++) {
            const entry = entries[i];

            // Skip lazy-deleted entries (#9, #10)
            if (deleted.has(entry.id)) {
                deleted.delete(entry.id);
                consumed++;
                continue;
            }

            if (entry.visibilityDeadline > now) break;
            consumed++;

            const key = `lightmq:queue:${queueName}:job:${entry.id}`;
            const job = await cache.get(key);
            if (!job || job.status !== 'acquired') continue;

            job.retryCount++;

            if (job.retryCount > maxRetries) {
                c.acquired--;
                c.dlq++;
                await moveToDLQ(queueName, job);
            } else {
                job.status = 'pending';
                job.acquiredAt = null;
                job.visibilityDeadline = null;
                await cache.set(key, job);
                indexInsert(queueName, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });
                c.acquired--;
                c.pending++;
                queueEvents.emit(`job:${queueName}`);
                notifyConsumers(queueName, 1);
            }
        }
        // Single splice instead of N shifts (#9)
        if (consumed > 0) entries.splice(0, consumed);
    }

    // #18 — Completed job TTL sweep
    if (COMPLETED_JOB_TTL > 0) {
        const cutoff = now - COMPLETED_JOB_TTL;
        for (const queueName of Object.keys(completedIndex)) {
            const arr = completedIndex[queueName];
            if (!arr) continue;
            let consumed = 0;
            for (let i = 0; i < arr.length; i++) {
                if (arr[i].finishedAt > cutoff) break;
                consumed++;
                const key = `lightmq:queue:${queueName}:job:${arr[i].id}`;
                await cache.del(key);
                counters(queueName).completed--;
            }
            if (consumed > 0) arr.splice(0, consumed);
        }
    }

    // Sweep expired delivery logs
    const { sweepDeliveryLogs } = require('@services/webhook');
    await sweepDeliveryLogs();
}

function startTimers() {
    const interval = parseInt(process.env.VISIBILITY_CHECK_INTERVAL || '10000', 10);
    sweepInterval = setInterval(checkVisibilityTimeouts, interval);
    if (sweepInterval.unref) sweepInterval.unref();
}

function stopTimers() {
    if (sweepInterval) {
        clearInterval(sweepInterval);
        sweepInterval = null;
    }
}

// --- Rebuild Indexes (after snapshot load) ---

async function rebuildIndexes() {
    const allKeys = await cache.keys('lightmq:queue:*');

    for (const key of allKeys) {
        const suffix = key.slice('lightmq:queue:'.length);
        if (!suffix.includes(':')) {
            queueNames.add(suffix);
            counters(suffix);
        }
    }

    for (const name of queueNames) {
        const c = counters(name);

        const jobKeys = await cache.keys(`lightmq:queue:${name}:job:*`);
        for (const key of jobKeys) {
            const job = await cache.get(key);
            if (!job) continue;

            if (job.status === 'pending') {
                indexInsert(name, { id: job.id, priority: job.priority, createdAt: job.createdAt, availableAt: job.availableAt, expiresAt: job.expiresAt });
                c.pending++;
            } else if (job.status === 'acquired') {
                acquiredIndexInsert(name, { id: job.id, visibilityDeadline: job.visibilityDeadline });
                c.acquired++;
            } else if (job.status === 'completed') {
                c.completed++;
                if (job.finishedAt) {
                    completedIndexPush(name, job.id, job.finishedAt);
                }
            }
        }

        // Sort completedIndex by finishedAt (cache.keys order is arbitrary)
        if (completedIndex[name]) {
            completedIndex[name].sort((a, b) => a.finishedAt - b.finishedAt);
        }

        const dlqKeys = await cache.keys(`lightmq:queue:${name}:dlq:*`);
        c.dlq = dlqKeys.length;
    }
}

module.exports = {
    CreateNewQueue,
    indexClear,
    addJob,
    addJobs,
    pauseQueue,
    resumeQueue,
    setRateLimit,
    acquireJob,
    acquireJobs,
    waitForJob,
    waitForJobs,
    ackJob,
    nackJob,
    moveToDLQ,
    getDLQMessages,
    requeueDLQMessage,
    getHealthStats,
    getQueueStats,
    peekJobs,
    forceCompleteJob,
    queueEvents,
    queueNames,
    withLock,
    resetAll,
    checkVisibilityTimeouts,
    rebuildIndexes,
    startTimers,
    stopTimers,
};
