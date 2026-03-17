const fs = require('fs');

const redis = process.env.CACHE === 'redis'
    ? require('@services/connections').redis
    : null;

const SNAPSHOT_PATH = process.env.SNAPSHOT_PATH || null;

const memory = {};

// #15 — Proper regex escaping for glob-to-regex conversion
function patternToRegex(pattern) {
    const escaped = pattern.split('*').map(s =>
        s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    ).join('.*');
    return new RegExp('^' + escaped + '$');
}

// #8 — Worker thread for snapshot persist (stringify + I/O off main thread)
let worker = null;
let workerBusy = false;
let persistTimer = null;

if (!redis && SNAPSHOT_PATH) {
    const { Worker } = require('worker_threads');
    worker = new Worker(require('path').join(__dirname, 'persist-worker.js'));
    worker.on('message', () => { workerBusy = false; });
    worker.on('error', (err) => {
        console.error('Persist worker error:', err);
        workerBusy = false;
    });
}

function persist() {
    if (redis || !SNAPSHOT_PATH) return;
    if (persistTimer) return;
    persistTimer = setTimeout(() => {
        persistTimer = null;
        if (!worker || workerBusy) return;
        workerBusy = true;
        // V8 structured clone transfers the object to the worker thread;
        // JSON.stringify happens off the main thread.
        worker.postMessage({ memory, filePath: SNAPSHOT_PATH });
    }, 1000);
    if (persistTimer.unref) persistTimer.unref();
}

function load() {
    if (redis || !SNAPSHOT_PATH) return;
    if (fs.existsSync(SNAPSHOT_PATH)) {
        const data = JSON.parse(fs.readFileSync(SNAPSHOT_PATH, 'utf-8'));
        Object.assign(memory, data);
    }
}

async function set(key, value) {
    if (redis) {
        await redis.set(key, JSON.stringify(value));
    } else {
        memory[key] = value;
        persist();
    }
}

async function get(key) {
    if (redis) {
        const data = await redis.get(key);
        return data ? JSON.parse(data) : null;
    }
    return memory[key] ?? null;
}

// #13 — Use SCAN instead of KEYS for Redis (KEYS blocks the server)
async function keys(pattern) {
    if (redis) {
        const results = [];
        let cursor = '0';
        do {
            const [next, matched] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
            cursor = next;
            results.push(...matched);
        } while (cursor !== '0');
        return results;
    }
    const regex = patternToRegex(pattern);
    return Object.keys(memory).filter(k => regex.test(k));
}

async function del(key) {
    if (redis) {
        await redis.del(key);
    } else {
        delete memory[key];
        persist();
    }
}

async function delPattern(pattern) {
    if (redis) {
        let cursor = '0';
        do {
            const [next, matched] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
            cursor = next;
            if (matched.length > 0) await redis.unlink(...matched);
        } while (cursor !== '0');
    } else {
        const regex = patternToRegex(pattern);
        for (const k of Object.keys(memory)) {
            if (regex.test(k)) delete memory[k];
        }
        persist();
    }
}

async function setMany(pairs) {
    if (redis) {
        const pipeline = redis.pipeline();
        for (const [key, value] of pairs) {
            pipeline.set(key, JSON.stringify(value));
        }
        await pipeline.exec();
    } else {
        for (const [key, value] of pairs) {
            memory[key] = value;
        }
        persist();
    }
}

// Sync variants for in-memory mode only (throws if Redis is active)
function setSync(key, value) {
    if (redis) throw new Error('setSync is not supported with Redis — use set() instead');
    memory[key] = value;
    persist();
}

function getSync(key) {
    if (redis) throw new Error('getSync is not supported with Redis — use get() instead');
    return memory[key] ?? null;
}

function delSync(key) {
    if (redis) throw new Error('delSync is not supported with Redis — use del() instead');
    delete memory[key];
    persist();
}

module.exports = { set, get, keys, del, delPattern, setMany, load, setSync, getSync, delSync, isRedis: () => !!redis };
