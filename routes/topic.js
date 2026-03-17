const { Router } = require('express');
const ctrl = require('@controllers/topic');

const router = Router();

router.post('/', ctrl.createTopic);
router.get('/', ctrl.listTopics);
router.delete('/:name', ctrl.deleteTopic);

router.post('/:name/subscriptions', ctrl.addSubscription);
router.delete('/:name/subscriptions/:sub', ctrl.removeSubscription);
router.get('/:name/subscriptions', ctrl.listSubscriptions);

router.post('/:name/messages', ctrl.publishToTopic);

module.exports = router;
