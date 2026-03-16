let redis = null;
let pg = null;
let sqlite = null;

if (process.env.CACHE === 'redis') {
    const Redis = require('ioredis');
    redis = new Redis({
        host: process.env.REDIS_HOST || '127.0.0.1',
        port: process.env.REDIS_PORT || 6379,
        password: process.env.REDIS_PASSWORD || undefined,
    });
}

if (process.env.DRIVER === 'postgresql') {
    const { Pool } = require('pg');
    pg = new Pool({
        host: process.env.PG_HOST || '127.0.0.1',
        port: process.env.PG_PORT || 5432,
        user: process.env.PG_USER || 'postgres',
        password: process.env.PG_PASSWORD || undefined,
        database: process.env.PG_DATABASE || 'lightmq',
    });
} else {
    const Database = require('better-sqlite3');
    sqlite = new Database(process.env.SQLITE_PATH || 'lightmq.db');
}

module.exports = { redis, pg, sqlite };
