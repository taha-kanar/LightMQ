const { Router } = require('express');
const ctrl = require('@controllers/queue');

const router = Router();

router.post('/', ctrl.createQueue);
router.get('/', ctrl.listQueues);
router.delete('/:name', ctrl.deleteQueue);
router.post('/:name/messages', ctrl.publishMessage);
router.get('/:name/messages', ctrl.consumeMessage);

module.exports = router;
