const { Router } = require('express');
const ctrl = require('@controllers/webhook');

const router = Router();

router.get('/deliveries', ctrl.listDeliveries);
router.get('/deliveries/:id', ctrl.getDeliveryById);
router.post('/deliveries/:id/retry', ctrl.retryDelivery);

module.exports = router;
