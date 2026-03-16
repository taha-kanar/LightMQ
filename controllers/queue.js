const { CreateNewQueue, addJob, acquireJob } = require('@services/queue');
const cache = require('@services/cache');

async function createQueue(req, res) {
    try {
        const { name } = req.body;
        if (!name) return res.status(400).json({ error: 'name is required' });
        const queue = await CreateNewQueue(name);
        res.status(201).json({ name, ...queue });
    } catch (error) {
        const status = error.message === 'Queue already exists' ? 409 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listQueues(req, res) {
    try {
        const queueKeys = await cache.keys('lightmq:queue:*');
        const queues = queueKeys.map(k => k.replace('lightmq:queue:', ''));
        res.json({ queues });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function deleteQueue(req, res) {
    try {
        const { name } = req.params;
        const existing = await cache.get(`lightmq:queue:${name}`);
        if (!existing) return res.status(404).json({ error: 'Queue not found' });
        await cache.del(`lightmq:queue:${name}`);
        res.json({ message: `Queue '${name}' deleted` });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function publishMessage(req, res) {
    try {
        const { name } = req.params;
        const payload = req.body;
        if (!payload || Object.keys(payload).length === 0)
            return res.status(400).json({ error: 'payload is required' });
        const job = await addJob(name, payload);
        res.status(201).json(job);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function consumeMessage(req, res) {
    try {
        const { name } = req.params;
        const job = await acquireJob(name);
        if (!job) return res.status(204).send();
        res.json(job);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

module.exports = { createQueue, listQueues, deleteQueue, publishMessage, consumeMessage };