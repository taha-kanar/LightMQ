const { parentPort } = require('worker_threads');
const fs = require('fs');

parentPort.on('message', ({ memory, filePath }) => {
    try {
        const tmp = filePath + '.tmp';
        fs.writeFileSync(tmp, JSON.stringify(memory));
        fs.renameSync(tmp, filePath);
    } catch (err) {
        console.error('Persist worker error:', err);
    }
    parentPort.postMessage('done');
});
