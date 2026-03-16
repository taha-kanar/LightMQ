const redis = process.env.CACHE === 'redis'
    ? require('@services/connections').redis
    : null;

const memory = {};

async function set(key, value) {
    if (redis) {
        await redis.set(key, JSON.stringify(value));
    } else {
        memory[key] = value;
    }
}

async function get(key) {
    if (redis) {
        const data = await redis.get(key);
        return data ? JSON.parse(data) : null;
    }
    return memory[key] ?? null;
}

async function keys(pattern) {
    if (redis) {
        return redis.keys(pattern);
    }
    const regex = new RegExp('^' + pattern.replace(/\*/g, '.*') + '$');
    return Object.keys(memory).filter(k => regex.test(k));
}

async function del(key) {
    if (redis) {
        await redis.del(key);
    } else {
        delete memory[key];
    }
}

module.exports = { set, get, keys, del };
