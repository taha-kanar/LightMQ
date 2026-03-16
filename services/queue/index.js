const {v7} = require('uuid');
const cache = require('@services/cache');

async function CreateNewQueue(name) {
    try {
        const existing = await cache.get(`lightmq:queue:${name}`);
        if (existing) 
            throw new Error('Queue already exists');
        
        const queue = {
            createdAt: new Date().toISOString(),
        };


        await cache.set(`lightmq:queue:${name}`, queue);
        return queue;

    } catch (error) {
        console.error('Error creating queue:', error);
        throw error;
    }
}


async function addJob(queueName, payload, options = {
    id: v7(),
    createdAt: new Date().getTime(),
    acquiredAt: null,
    finishedAt: null,
    status : 'pending',
    deleteOnFinish: process.env.DELETE_ON_FINISH === 'true',
}) {
    
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    
    if (!queue) {
        throw new Error('Queue not found');
    }

    if (!JSON.stringify(payload)) {
        throw new Error('Payload must be JSON serializable');
    }

    const job = {
        ...options,
        data: payload,
    };

    await cache.set(`lightmq:job:${job.id}`, job);
    return job;
}


const locks = {};

async function acquireJob(queueName) {
    const queue = await cache.get(`lightmq:queue:${queueName}`);
    if (!queue) throw new Error('Queue not found');

    // wait if another consume is in progress for this queue
    while (locks[queueName]) {
        await new Promise(r => setTimeout(r, 5));
    }
    locks[queueName] = true;

    try {
        const jobKeys = await cache.keys('lightmq:job:*');
        for (const key of jobKeys) {
            const job = await cache.get(key);
            if (job && job.status === 'pending') {
                job.status = 'acquired';
                job.acquiredAt = new Date().getTime();
                await cache.set(key, job);
                return job;
            }
        }
        return null;
    } finally {
        delete locks[queueName];
    }
}

module.exports = { CreateNewQueue, addJob, acquireJob };