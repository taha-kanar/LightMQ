// #15 — Removed dead pg/sqlite blocks
let redis = null;

if (process.env.CACHE === 'redis') {
    const Redis = require('ioredis');
    redis = new Redis({
        host: process.env.REDIS_HOST || '127.0.0.1',
        port: process.env.REDIS_PORT || 6379,
        password: process.env.REDIS_PASSWORD || undefined,
    });
}

module.exports = { redis };
