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

app.use(cors({ origin: CORS_ORIGIN }));
app.use(express.json());

if (process.env.FRONTEND === 'true') {
  const path = require('path');
  app.use(express.static(path.join(__dirname, 'public')));
}

app.use(require('@middlewares/auth'));
app.use('/queues', require('@routes/queue'));

app.listen(PORT, () => {
  console.log(`LightMQ listening on port ${PORT}`);
});
