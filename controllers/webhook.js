const {
    setQueueWebhook: setQueueWebhookService,
    getQueueWebhook: getQueueWebhookService,
    removeQueueWebhook: removeQueueWebhookService,
    getDeliveries,
    getDelivery,
    retryDelivery: retryDeliveryService,
} = require('@services/webhook');

async function setQueueWebhook(req, res) {
    try {
        const { name } = req.params;
        const { url, secret, autoAck, headers } = req.body;
        const webhook = await setQueueWebhookService(name, { url, secret, autoAck, headers });
        res.json({ ...webhook, secret: webhook.secret ? '(set)' : null });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404
            : error.message.startsWith('Invalid URL') ? 400
            : error.message === 'url is required' ? 400 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function getQueueWebhook(req, res) {
    try {
        const { name } = req.params;
        const webhook = await getQueueWebhookService(name);
        if (!webhook) return res.status(204).send();
        res.json(webhook);
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function removeQueueWebhook(req, res) {
    try {
        const { name } = req.params;
        await removeQueueWebhookService(name);
        res.json({ message: `Webhook removed from queue '${name}'` });
    } catch (error) {
        const status = error.message === 'Queue not found' ? 404 : 500;
        res.status(status).json({ error: error.message });
    }
}

async function listDeliveries(req, res) {
    try {
        const { status, queue, topic, limit } = req.query;
        const deliveries = await getDeliveries({ status, queue, topic, limit });
        res.json({ deliveries });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function getDeliveryById(req, res) {
    try {
        const { id } = req.params;
        const delivery = await getDelivery(id);
        if (!delivery) return res.status(404).json({ error: 'Delivery not found' });
        res.json(delivery);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
}

async function retryDelivery(req, res) {
    try {
        const { id } = req.params;
        const delivery = await retryDeliveryService(id);
        res.json(delivery);
    } catch (error) {
        const status = error.message === 'Delivery not found' ? 404
            : error.message === 'Only failed deliveries can be retried' ? 409 : 500;
        res.status(status).json({ error: error.message });
    }
}

module.exports = {
    setQueueWebhook,
    getQueueWebhook,
    removeQueueWebhook,
    listDeliveries,
    getDeliveryById,
    retryDelivery,
};
