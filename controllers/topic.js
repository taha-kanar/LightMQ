const {
    createTopic: createTopicService,
    deleteTopic: deleteTopicService,
    listTopics: listTopicsService,
    addSubscription: addSubscriptionService,
    removeSubscription: removeSubscriptionService,
    getSubscriptions: getSubscriptionsService,
    publishToTopic: publishToTopicService,
} = require('@services/topic');

async function createTopic(req, res) {
    try {
        const { name } = req.body;
        if (!name) return res.status(400).json({ error: 'name is required' });
        const topic = await createTopicService(name);
        res.status(201).json({ name, ...topic });
    } catch (error) {
        const status = error.message === 'Topic already exists' ? 409
            : error.message === 'Invalid topic name' ? 400 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listTopics(req, res) {
    try {
        res.json({ topics: listTopicsService() });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function deleteTopic(req, res) {
    try {
        const { name } = req.params;
        await deleteTopicService(name);
        res.json({ message: `Topic '${name}' deleted` });
    } catch (error) {
        const status = error.message === 'Topic not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function addSubscription(req, res) {
    try {
        const { name: topicName } = req.params;
        const { name, queue, filter, type, url, secret, autoAck, headers } = req.body;
        if (!name) return res.status(400).json({ error: 'name is required' });

        // Auto-detect type — require queue or url based on type
        const subType = type || (url ? 'webhook' : 'queue');
        if (subType === 'queue' && !queue) return res.status(400).json({ error: 'queue is required' });
        if (subType === 'webhook' && !url) return res.status(400).json({ error: 'url is required' });

        const subscription = await addSubscriptionService(topicName, name, queue, filter, { type: subType, url, secret, autoAck, headers });
        res.status(201).json(subscription);
    } catch (error) {
        const status = error.message === 'Topic not found' ? 404
            : error.message === 'Target queue not found' ? 404
            : error.message === 'Subscription already exists' ? 409
            : error.message === 'Invalid subscription name' ? 400
            : error.message.startsWith('Invalid URL') ? 400 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function removeSubscription(req, res) {
    try {
        const { name: topicName, sub } = req.params;
        await removeSubscriptionService(topicName, sub);
        res.json({ message: `Subscription '${sub}' removed` });
    } catch (error) {
        const status = error.message === 'Topic not found' ? 404
            : error.message === 'Subscription not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listSubscriptions(req, res) {
    try {
        const { name } = req.params;
        const subscriptions = await getSubscriptionsService(name);
        res.json({ subscriptions });
    } catch (error) {
        const status = error.message === 'Topic not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function publishToTopic(req, res) {
    try {
        const { name } = req.params;
        const body = req.body;
        if (!body || body.data === undefined)
            return res.status(400).json({ error: 'data is required' });

        const options = {};
        if (body.delay !== undefined) options.delay = body.delay;
        if (body.ttl !== undefined) options.ttl = body.ttl;
        if (body.priority !== undefined) options.priority = body.priority;

        const result = await publishToTopicService(name, body.data, options);
        res.status(201).json(result);
    } catch (error) {
        const status = error.message === 'Topic not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

module.exports = {
    createTopic,
    listTopics,
    deleteTopic,
    addSubscription,
    removeSubscription,
    listSubscriptions,
    publishToTopic,
};
