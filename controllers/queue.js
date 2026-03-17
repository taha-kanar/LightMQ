const {
    CreateNewQueue, indexClear, addJob, addJobs,
    acquireJob, acquireJobs,
    waitForJob, waitForJobs,
    ackJob, nackJob,
    getDLQMessages, requeueDLQMessage,
    getQueueStats, peekJobs,
    pauseQueue: pauseQueueService,
    resumeQueue: resumeQueueService,
    setRateLimit: setRateLimitService,
    queueNames,
    withLock,
} = require('@services/queue');
const cache = require('@services/cache');

const LONG_POLL_MAX_WAIT = parseInt(process.env.LONG_POLL_MAX_WAIT || '30000', 10);
const MAX_BATCH_SIZE = parseInt(process.env.MAX_BATCH_SIZE || '1000', 10);

async function createQueue(req, res) {
    try {
        const { name, defaultTTL, maxRetries, visibilityTimeout } = req.body;
        if (!name) return res.status(400).json({ error: 'name is required' });
        const config = {};
        if (defaultTTL !== undefined) config.defaultTTL = defaultTTL;
        if (maxRetries !== undefined) config.maxRetries = maxRetries;
        if (visibilityTimeout !== undefined) config.visibilityTimeout = visibilityTimeout;
        const queue = await CreateNewQueue(name, config);
        res.status(201).json({ name, ...queue });
    } catch (error) {
        // #6 — handle Invalid queue name as 400
        const status = error.message === 'Queue already exists' ? 409
            : error.message === 'Invalid queue name' ? 400 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listQueues(req, res) {
    try {
        res.json({ queues: Array.from(queueNames).filter(n => !n.startsWith('__lightmq_')) });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

// #4 — Wrap in withLock to prevent race with concurrent addJob/acquireJob
async function deleteQueue(req, res) {
    try {
        const { name } = req.params;
        await withLock(name, async () => {
            const existing = await cache.get(`lightmq:queue:${name}`);
            if (!existing) throw new Error('Queue not found');

            await cache.delPattern(`lightmq:queue:${name}:job:*`);
            await cache.delPattern(`lightmq:queue:${name}:dlq:*`);
            await cache.del(`lightmq:queue:${name}`);
            indexClear(name);
        });
        res.json({ message: `Queue '${name}' deleted` });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function publishMessage(req, res) {
    try {
        const { name } = req.params;
        const body = req.body;
        if (!body || Object.keys(body).length === 0)
            return res.status(400).json({ error: 'payload is required' });

        let payload, options = {};
        if (body.data !== undefined) {
            payload = body.data;
            // #7 — use !== undefined so explicit 0 values are preserved
            if (body.delay !== undefined) options.delay = body.delay;
            if (body.ttl !== undefined) options.ttl = body.ttl;
            if (body.priority !== undefined) options.priority = body.priority;
        } else {
            payload = body;
        }

        const job = await addJob(name, payload, options);
        res.status(201).json(job);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

// #19 — AbortController for immediate cleanup on client disconnect
async function consumeMessage(req, res) {
    try {
        const { name } = req.params;
        const options = {};
        if (req.query.visibilityTimeout) {
            options.visibilityTimeout = parseInt(req.query.visibilityTimeout, 10);
        }

        const waitMs = req.query.wait
            ? Math.min(parseInt(req.query.wait, 10), LONG_POLL_MAX_WAIT)
            : 0;

        if (waitMs > 0) {
            const ac = new AbortController();
            req.on('close', () => ac.abort());
            options.signal = ac.signal;

            const job = await waitForJob(name, waitMs, options);
            if (ac.signal.aborted) return;
            if (!job) return res.status(204).send();
            return res.json(job);
        }

        const job = await acquireJob(name, options);
        if (!job) return res.status(204).send();
        res.json(job);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function acknowledgeMessage(req, res) {
    try {
        const { name, id } = req.params;
        const job = await ackJob(name, id);
        res.json(job);
    } catch (error) {
        const status = error.message === 'Job not found' ? 404
            : error.message === 'Job is not in acquired state' ? 409 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function negativeAcknowledge(req, res) {
    try {
        const { name, id } = req.params;
        const job = await nackJob(name, id);
        res.json(job);
    } catch (error) {
        const status = error.message === 'Job not found' ? 404
            : error.message === 'Job is not in acquired state' ? 409 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listDLQMessages(req, res) {
    try {
        const { name } = req.params;
        const count = parseInt(req.query.count || '10', 10);
        const messages = await getDLQMessages(name, count);
        res.json({ messages });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function requeueDLQ(req, res) {
    try {
        const { name, id } = req.params;
        const job = await requeueDLQMessage(name, id);
        res.json(job);
    } catch (error) {
        const status = error.message === 'DLQ message not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

// #16 — Enforce batch size limit
async function batchPublish(req, res) {
    try {
        const { name } = req.params;
        const { messages } = req.body;
        if (!messages || !Array.isArray(messages) || messages.length === 0)
            return res.status(400).json({ error: 'messages array is required' });
        if (messages.length > MAX_BATCH_SIZE)
            return res.status(400).json({ error: `Batch size exceeds limit of ${MAX_BATCH_SIZE}` });
        const jobs = await addJobs(name, messages);
        res.status(201).json({ jobs });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

// #19 — AbortController for batch long-poll
async function batchConsume(req, res) {
    try {
        const { name } = req.params;
        const count = parseInt(req.query.count || '10', 10);
        const options = {};
        if (req.query.visibilityTimeout) {
            options.visibilityTimeout = parseInt(req.query.visibilityTimeout, 10);
        }

        const waitMs = req.query.wait
            ? Math.min(parseInt(req.query.wait, 10), LONG_POLL_MAX_WAIT)
            : 0;

        if (waitMs > 0) {
            const ac = new AbortController();
            req.on('close', () => ac.abort());
            options.signal = ac.signal;

            const jobs = await waitForJobs(name, count, waitMs, options);
            if (ac.signal.aborted) return;
            if (jobs.length === 0) return res.status(204).send();
            return res.json({ jobs });
        }

        const jobs = await acquireJobs(name, count, options);
        if (jobs.length === 0) return res.status(204).send();
        res.json({ jobs });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function queueStats(req, res) {
    try {
        const { name } = req.params;
        const stats = await getQueueStats(name);
        res.json(stats);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function peekMessages(req, res) {
    try {
        const { name } = req.params;
        const count = parseInt(req.query.count || '1', 10);
        const jobs = await peekJobs(name, count);
        if (jobs.length === 0) return res.status(204).send();
        res.json(count === 1 ? jobs[0] : { jobs });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function pauseQueueCtrl(req, res) {
    try {
        const { name } = req.params;
        const queue = await pauseQueueService(name);
        res.json({ name, ...queue });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function resumeQueueCtrl(req, res) {
    try {
        const { name } = req.params;
        const queue = await resumeQueueService(name);
        res.json({ name, ...queue });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function rateLimitCtrl(req, res) {
    try {
        const { name } = req.params;
        const { rate } = req.body;
        if (rate === undefined) return res.status(400).json({ error: 'rate is required' });
        const queue = await setRateLimitService(name, rate);
        res.json({ name, ...queue });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

module.exports = {
    createQueue, listQueues, deleteQueue,
    publishMessage, consumeMessage,
    acknowledgeMessage, negativeAcknowledge,
    listDLQMessages, requeueDLQ,
    batchPublish, batchConsume,
    queueStats, peekMessages,
    pauseQueue: pauseQueueCtrl,
    resumeQueue: resumeQueueCtrl,
    rateLimit: rateLimitCtrl,
};
