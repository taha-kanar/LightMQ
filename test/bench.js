const autocannon = require('autocannon');

const BASE = 'http://127.0.0.1:9834';
const DURATION = 5;
const BACKLOG = 1_000_000;

async function run(title, opts) {
    console.log(`\n${'─'.repeat(50)}`);
    console.log(`  ${title}`);
    console.log('─'.repeat(50));
    const result = await autocannon({ ...opts, url: BASE + opts.path });
    console.log(`  Req/sec   avg: ${result.requests.average}   total: ${result.requests.total}`);
    console.log(`  Latency   avg: ${result.latency.average}ms   p99: ${result.latency.p99}ms`);
    console.log(`  2xx: ${result['2xx']}   non-2xx: ${result.non2xx}   Errors: ${result.errors}`);
    return result;
}

async function resetQueue(name) {
    await fetch(`${BASE}/queues/${name}`, { method: 'DELETE' }).catch(() => {});
    await fetch(`${BASE}/queues`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name }),
    });

    // Fill 1M in batches of 1000
    const batch = Array.from({ length: 1000 }, (_, i) => ({ data: { i } }));
    const body = JSON.stringify({ messages: batch });
    const start = Date.now();
    for (let i = 0; i < BACKLOG / 1000; i++) {
        await fetch(`${BASE}/queues/${name}/messages/batch`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body,
        });
        if ((i + 1) % 100 === 0) {
            const pct = ((i + 1) / (BACKLOG / 1000) * 100).toFixed(0);
            const elapsed = ((Date.now() - start) / 1000).toFixed(1);
            process.stdout.write(`\r  Filling... ${pct}% (${(i+1)*1000} msgs, ${elapsed}s)`);
        }
    }
    const elapsed = ((Date.now() - start) / 1000).toFixed(1);
    console.log(`\r  Filled ${BACKLOG.toLocaleString()} messages in ${elapsed}s          `);
}

(async () => {
    // ─── 1) Consume 10 conn, 1M backlog ───
    await resetQueue('bench');
    await run('CONSUME (10 conn, 1M backlog)', {
        path: '/queues/bench/messages',
        method: 'GET',
        connections: 10,
        duration: DURATION,
    });
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    // ─── 2) Consume 50 conn, 1M backlog ───
    await resetQueue('bench');
    await run('CONSUME (50 conn, 1M backlog)', {
        path: '/queues/bench/messages',
        method: 'GET',
        connections: 50,
        duration: DURATION,
    });
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    // ─── 3) Consume 100 conn, 1M backlog ───
    await resetQueue('bench');
    await run('CONSUME (100 conn, 1M backlog)', {
        path: '/queues/bench/messages',
        method: 'GET',
        connections: 100,
        duration: DURATION,
    });
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    // ─── 4) Batch consume 10msg, 10 conn, 1M backlog ───
    await resetQueue('bench');
    await run('BATCH CONSUME 10msg (10 conn, 1M backlog)', {
        path: '/queues/bench/messages/batch?count=10',
        method: 'GET',
        connections: 10,
        duration: DURATION,
    });
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    // ─── 5) Batch consume 100msg, 10 conn, 1M backlog ───
    await resetQueue('bench');
    await run('BATCH CONSUME 100msg (10 conn, 1M backlog)', {
        path: '/queues/bench/messages/batch?count=100',
        method: 'GET',
        connections: 10,
        duration: DURATION,
    });
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    // ─── 6) Full lifecycle, 1M backlog ───
    await resetQueue('bench');
    console.log(`\n${'─'.repeat(50)}`);
    console.log('  FULL LIFECYCLE (publish → consume → ack, 1M backlog)');
    console.log('─'.repeat(50));
    const start = Date.now();
    let ops = 0;
    while (Date.now() - start < 5000) {
        const pub = await fetch(`${BASE}/queues/bench/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ data: { n: ops } }),
        });
        if (!pub.ok) continue;
        const con = await fetch(`${BASE}/queues/bench/messages`);
        if (!con.ok || con.status === 204) continue;
        const acquired = await con.json();
        if (!acquired || !acquired.id) continue;
        await fetch(`${BASE}/queues/bench/messages/${acquired.id}/ack`, { method: 'POST' });
        ops++;
    }
    console.log(`  ${ops} cycles in 5s → ${(ops / 5).toFixed(0)} ops/sec`);
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' });

    console.log('\nDone.');
    process.exit(0);
})();
