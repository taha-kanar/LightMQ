/**
 * Test helpers — boots the LightMQ server on a random port
 * and exposes tiny fetch wrappers.
 */
const path = require('path');
const fs = require('fs');

// Load .env before module-alias so services/cache picks up CACHE= (in-memory)
const envPath = path.join(__dirname, '..', '.env');
if (fs.existsSync(envPath)) {
    fs.readFileSync(envPath, 'utf-8').split('\n').forEach(line => {
        line = line.trim();
        if (!line || line.startsWith('#')) return;
        const [key, ...rest] = line.split('=');
        const value = rest.join('=');
        if (!process.env[key]) process.env[key] = value;
    });
}

// Force in-memory cache and disable auth for tests
process.env.CACHE = '';
process.env.API_KEY = '';
process.env.API_SECRET = '';
process.env.FRONTEND = 'false';

require('module-alias/register');

const express = require('express');
const cors = require('cors');

let serverInstance = null;
let baseUrl = '';

async function startServer() {
    const app = express();
    app.use(cors({ origin: '*' }));
    app.use(express.json());
    app.use('/queues', require('@routes/queue'));
    app.use('/topics', require('@routes/topic'));
    app.use('/webhooks', require('@routes/webhook'));

    return new Promise((resolve) => {
        serverInstance = app.listen(0, () => {
            const port = serverInstance.address().port;
            baseUrl = `http://127.0.0.1:${port}`;
            resolve(baseUrl);
        });
    });
}

async function stopServer() {
    if (serverInstance) {
        return new Promise((resolve) => serverInstance.close(resolve));
    }
}

// Reset in-memory cache and all queue service indexes between tests
async function resetCache() {
    const cache = require('@services/cache');
    const { resetAll } = require('@services/queue');
    const allKeys = await cache.keys('*');
    for (const k of allKeys) await cache.del(k);
    resetAll();
}

async function request(method, path, body) {
    const opts = {
        method,
        headers: { 'Content-Type': 'application/json' },
    };
    if (body !== undefined) opts.body = JSON.stringify(body);
    const res = await fetch(`${baseUrl}${path}`, opts);
    const text = await res.text();
    let json = null;
    try { json = JSON.parse(text); } catch {}
    return { status: res.status, json, text };
}

const api = {
    post: (path, body) => request('POST', path, body),
    get: (path) => request('GET', path),
    put: (path, body) => request('PUT', path, body),
    del: (path) => request('DELETE', path),
};

module.exports = { startServer, stopServer, resetCache, api };
