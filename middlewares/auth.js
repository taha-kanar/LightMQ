function auth(req, res, next) {
    const apiKey = process.env.API_KEY;
    const apiSecret = process.env.API_SECRET;
    
    if (!apiKey || !apiSecret) return next();

    const header = req.headers.authorization;
    if (!header || !header.startsWith('Basic ')) {
        return res.status(401).json({ error: 'Unauthorized' });
    }

    const decoded = Buffer.from(header.slice(6), 'base64').toString();
    const [key, secret] = decoded.split(':');

    if (key !== apiKey || secret !== apiSecret) {
        return res.status(401).json({ error: 'Invalid credentials' });
    }

    next();
}

module.exports = auth;
