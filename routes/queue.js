const { Router } = require('express');
const ctrl = require('@controllers/queue');
const webhookCtrl = require('@controllers/webhook');

const router = Router();

router.post('/', ctrl.createQueue);
router.get('/', ctrl.listQueues);
router.delete('/:name', ctrl.deleteQueue);
router.get('/:name/stats', ctrl.queueStats);
router.post('/:name/pause', ctrl.pauseQueue);
router.post('/:name/resume', ctrl.resumeQueue);
router.post('/:name/rate-limit', ctrl.rateLimit);

// Webhook CRUD
router.put('/:name/webhook', webhookCtrl.setQueueWebhook);
router.get('/:name/webhook', webhookCtrl.getQueueWebhook);
router.delete('/:name/webhook', webhookCtrl.removeQueueWebhook);

// Batch and peek routes must come before generic /:name/messages routes
router.post('/:name/messages/batch', ctrl.batchPublish);
router.get('/:name/messages/batch', ctrl.batchConsume);
router.get('/:name/messages/peek', ctrl.peekMessages);

router.post('/:name/messages', ctrl.publishMessage);
router.get('/:name/messages', ctrl.consumeMessage);

// ACK / NACK
router.post('/:name/messages/:id/ack', ctrl.acknowledgeMessage);
router.post('/:name/messages/:id/nack', ctrl.negativeAcknowledge);

// Dead Letter Queue
router.get('/:name/dlq/messages', ctrl.listDLQMessages);
router.post('/:name/dlq/messages/:id/requeue', ctrl.requeueDLQ);

module.exports = router;
