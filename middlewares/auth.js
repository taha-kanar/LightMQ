const crypto = require('crypto');

const apiKey = process.env.API_KEY;
const apiSecret = process.env.API_SECRET;

function auth(req, res, next) {
    if (!apiKey || !apiSecret) return next();

    const header = req.headers.authorization;
    if (!header || !header.startsWith('Basic ')) {
        return res.status(401).json({ error: 'Unauthorized' });
    }

    const decoded = Buffer.from(header.slice(6), 'base64').toString();

    // #2 — Split at first colon only (passwords may contain colons)
    const colonIdx = decoded.indexOf(':');
    if (colonIdx === -1) return res.status(401).json({ error: 'Invalid credentials' });
    const key = decoded.slice(0, colonIdx);
    const secret = decoded.slice(colonIdx + 1);

    // #21 — Timing-safe comparison
    const keyBuf = Buffer.from(key);
    const secretBuf = Buffer.from(secret);
    const apiKeyBuf = Buffer.from(apiKey);
    const apiSecretBuf = Buffer.from(apiSecret);

    const keyMatch = keyBuf.length === apiKeyBuf.length && crypto.timingSafeEqual(keyBuf, apiKeyBuf);
    const secretMatch = secretBuf.length === apiSecretBuf.length && crypto.timingSafeEqual(secretBuf, apiSecretBuf);

    if (!keyMatch || !secretMatch) {
        return res.status(401).json({ error: 'Invalid credentials' });
    }

    next();
}

module.exports = auth;
