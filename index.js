const fs = require('fs');
const path = require('path');

const envPath = path.join(__dirname, '.env');
if (fs.existsSync(envPath)) {
  fs.readFileSync(envPath, 'utf-8').split('\n').forEach(line => {
    line = line.trim();
    if (!line || line.startsWith('#')) return;
    const [key, ...rest] = line.split('=');
    const value = rest.join('=');
    if (!process.env[key]) process.env[key] = value;
  });
}

require('module-alias/register');
const express = require('express');
const cors = require('cors');
const app = express();

const PORT = process.env.PORT || 9834;
const CORS_ORIGIN = process.env.CORS ? process.env.CORS.split(',') : '*';
const startedAt = new Date();

app.use(cors({ origin: CORS_ORIGIN }));
app.use(express.json());

// Health endpoint (no auth required)
app.get('/health', (req, res) => {
    const { getHealthStats } = require('@services/queue');
    const stats = getHealthStats();
    res.json({
        status: 'ok',
        uptime: Math.floor((Date.now() - startedAt.getTime()) / 1000),
        startedAt: startedAt.toISOString(),
        ...stats,
    });
});

// Static files & API docs (no auth required)
app.use(express.static(path.join(__dirname, 'public')));

app.use(require('@middlewares/auth'));
app.use('/queues', require('@routes/queue'));
app.use('/topics', require('@routes/topic'));
app.use('/webhooks', require('@routes/webhook'));

const cache = require('@services/cache');
cache.load();

// #3 — Catch rebuild rejection (start server in degraded mode)
const { rebuildIndexes, startTimers, stopTimers } = require('@services/queue');
const { rebuildTopicNames } = require('@services/topic');
const { startWebhookWorker, stopWebhookWorker, rebuildDeliveryIndex } = require('@services/webhook');

Promise.all([
  rebuildIndexes(),
  rebuildTopicNames(),
  rebuildDeliveryIndex(),
]).catch(err => {
  console.error('Failed to rebuild:', err);
}).then(() => {
  app.listen(PORT, () => {
    console.log(`LightMQ listening on port ${PORT}`);
    startTimers();
    startWebhookWorker();
  });
});

// Graceful shutdown
function gracefulShutdown() {
  console.log('Shutting down...');
  stopWebhookWorker().catch(err => {
    console.error('Error stopping webhook worker:', err);
  }).finally(() => {
    stopTimers();
    process.exit(0);
  });
}

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
