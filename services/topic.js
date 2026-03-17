const cache = require('@services/cache');
const { addJob } = require('@services/queue');

const TOPIC_NAME_RE = /^[a-zA-Z0-9_\-\.]{1,255}$/;

const topicNames = new Set();

// --- Filter Logic ---

function matchesFilter(filter, data) {
    if (!filter) return true;
    if (typeof data !== 'object' || data === null) return false;
    for (const [key, value] of Object.entries(filter)) {
        if (data[key] !== value) return false;
    }
    return true;
}

// --- Topic CRUD ---

async function createTopic(name) {
    if (!TOPIC_NAME_RE.test(name)) throw new Error('Invalid topic name');

    const existing = await cache.get(`lightmq:topic:${name}`);
    if (existing) throw new Error('Topic already exists');

    const topic = {
        createdAt: new Date().toISOString(),
        subscriptions: {},
    };

    await cache.set(`lightmq:topic:${name}`, topic);
    topicNames.add(name);
    return topic;
}

async function deleteTopic(name) {
    const existing = await cache.get(`lightmq:topic:${name}`);
    if (!existing) throw new Error('Topic not found');

    await cache.del(`lightmq:topic:${name}`);
    topicNames.delete(name);
}

function listTopics() {
    return Array.from(topicNames);
}

// --- Subscriptions ---

async function addSubscription(topicName, subName, queueName, filter = null, options = {}) {
    if (!TOPIC_NAME_RE.test(subName)) throw new Error('Invalid subscription name');

    const topic = await cache.get(`lightmq:topic:${topicName}`);
    if (!topic) throw new Error('Topic not found');

    if (topic.subscriptions[subName]) throw new Error('Subscription already exists');

    // Auto-detect type: url present → webhook, queue present → queue
    const type = options.type || (options.url ? 'webhook' : 'queue');

    if (type === 'webhook') {
        if (!options.url) throw new Error('url is required for webhook subscriptions');
        try {
            const parsed = new URL(options.url);
            if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
                throw new Error('Invalid URL scheme');
            }
        } catch (err) {
            if (err.message === 'url is required for webhook subscriptions') throw err;
            throw new Error('Invalid URL: must use http:// or https://');
        }

        const subscription = {
            name: subName,
            type: 'webhook',
            url: options.url,
            secret: options.secret || null,
            autoAck: !!options.autoAck,
            headers: options.headers || {},
            filter: filter || null,
            createdAt: new Date().toISOString(),
        };

        topic.subscriptions[subName] = subscription;
        await cache.set(`lightmq:topic:${topicName}`, topic);
        return subscription;
    }

    // Default: queue subscription
    if (!queueName) throw new Error('queue is required');
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Target queue not found');

    const subscription = {
        name: subName,
        type: 'queue',
        queue: queueName,
        filter: filter || null,
        createdAt: new Date().toISOString(),
    };

    topic.subscriptions[subName] = subscription;
    await cache.set(`lightmq:topic:${topicName}`, topic);
    return subscription;
}

async function removeSubscription(topicName, subName) {
    const topic = await cache.get(`lightmq:topic:${topicName}`);
    if (!topic) throw new Error('Topic not found');

    if (!topic.subscriptions[subName]) throw new Error('Subscription not found');

    delete topic.subscriptions[subName];
    await cache.set(`lightmq:topic:${topicName}`, topic);
}

async function getSubscriptions(topicName) {
    const topic = await cache.get(`lightmq:topic:${topicName}`);
    if (!topic) throw new Error('Topic not found');

    return Object.values(topic.subscriptions);
}

// --- Publish (Fan-Out) ---

async function publishToTopic(topicName, data, options = {}) {
    const topic = await cache.get(`lightmq:topic:${topicName}`);
    if (!topic) throw new Error('Topic not found');

    const delivered = [];
    const filtered = [];
    const errors = [];

    for (const [, sub] of Object.entries(topic.subscriptions)) {
        const subType = sub.type || 'queue';

        if (!matchesFilter(sub.filter, data)) {
            filtered.push(subType === 'webhook' ? sub.url : sub.queue);
            continue;
        }

        if (subType === 'webhook') {
            try {
                const { enqueueWebhookDelivery } = require('@services/webhook');
                await enqueueWebhookDelivery({
                    targetUrl: sub.url,
                    secret: sub.secret,
                    autoAck: false,
                    headers: sub.headers || {},
                    sourceQueue: null,
                    sourceJobId: null,
                    sourceTopic: topicName,
                    payload: data,
                });
                delivered.push(sub.url);
            } catch (err) {
                errors.push({ url: sub.url, error: err.message });
            }
        } else {
            try {
                await addJob(sub.queue, data, options);
                delivered.push(sub.queue);
            } catch (err) {
                errors.push({ queue: sub.queue, error: err.message });
            }
        }
    }

    return { delivered, filtered, errors };
}

// --- Rebuild & Reset ---

async function rebuildTopicNames() {
    topicNames.clear();
    const allKeys = await cache.keys('lightmq:topic:*');
    for (const key of allKeys) {
        topicNames.add(key.slice('lightmq:topic:'.length));
    }
}

function resetTopics() {
    topicNames.clear();
}

module.exports = {
    createTopic,
    deleteTopic,
    listTopics,
    addSubscription,
    removeSubscription,
    getSubscriptions,
    publishToTopic,
    topicNames,
    rebuildTopicNames,
    resetTopics,
};
