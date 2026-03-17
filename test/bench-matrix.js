const autocannon = require('autocannon');
const { spawn } = require('child_process');
const fs = require('fs');
const path = require('path');

const PORT = 9899;
const BASE = `http://127.0.0.1:${PORT}`;
const DURATION = 3;

const BACKLOGS = [
  10_000, 20_000, 30_000, 40_000, 50_000,
  60_000, 70_000, 80_000, 90_000, 100_000,
  200_000, 300_000, 400_000, 500_000,
  600_000, 700_000, 800_000, 900_000, 1_000_000,
  2_000_000, 3_000_000, 4_000_000, 5_000_000,
];

// ── Process metrics from /proc ──

function getMemoryMB(pid) {
  try {
    const status = fs.readFileSync(`/proc/${pid}/status`, 'utf8');
    const match = status.match(/VmRSS:\s+(\d+)/);
    return match ? Math.round(+match[1] / 1024) : null;
  } catch { return null; }
}

function getCpuTimes(pid) {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    const parts = stat.split(' ');
    const utime = +parts[13]; // user time in clock ticks
    const stime = +parts[14]; // system time in clock ticks
    return { utime, stime, total: utime + stime, wall: Date.now() };
  } catch { return null; }
}

function cpuPercent(before, after) {
  if (!before || !after) return null;
  const ticksPerSec = 100;
  const cpuTicks = (after.total - before.total);
  const wallSec = (after.wall - before.wall) / 1000;
  if (wallSec <= 0) return 0;
  return Math.round((cpuTicks / ticksPerSec / wallSec) * 100);
}

// ── Container limits (cgroup v1/v2) ──

function getContainerLimits() {
  const limits = {};
  // Memory limit
  for (const p of ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']) {
    try {
      const v = fs.readFileSync(p, 'utf8').trim();
      if (v !== 'max' && v !== '9223372036854771712') { limits.memoryLimitMB = Math.round(+v / 1024 / 1024); break; }
    } catch {}
  }
  // CPU quota
  for (const p of ['/sys/fs/cgroup/cpu.max']) {
    try {
      const v = fs.readFileSync(p, 'utf8').trim(); // "quota period" e.g. "100000 100000"
      const [quota, period] = v.split(' ');
      if (quota !== 'max') { limits.cpuCores = (+quota / +period).toFixed(2); break; }
    } catch {}
  }
  try {
    const v = fs.readFileSync('/sys/fs/cgroup/cpu/cpu.cfs_quota_us', 'utf8').trim();
    const p = fs.readFileSync('/sys/fs/cgroup/cpu/cpu.cfs_period_us', 'utf8').trim();
    if (+v > 0) limits.cpuCores = (+v / +p).toFixed(2);
  } catch {}
  return limits;
}

// ── Live metrics collector (samples every 500ms while a test runs) ──

class MetricsCollector {
  constructor(pid) {
    this.pid = pid;
    this.samples = [];
    this.timer = null;
    this.prevCpu = null;
  }

  start() {
    this.samples = [];
    this.prevCpu = getCpuTimes(this.pid);
    this.timer = setInterval(() => this._sample(), 500);
  }

  _sample() {
    const mem = getMemoryMB(this.pid);
    const cpu = getCpuTimes(this.pid);
    const pct = cpuPercent(this.prevCpu, cpu);
    this.prevCpu = cpu;
    this.samples.push({ ts: Date.now(), memMB: mem, cpuPct: pct });
  }

  stop() {
    if (this.timer) { clearInterval(this.timer); this.timer = null; }
    // Take one final sample
    this._sample();
    return this.summarize();
  }

  summarize() {
    if (!this.samples.length) return { memAvgMB: null, memPeakMB: null, cpuAvgPct: null, cpuPeakPct: null, sampleCount: 0 };
    const mems = this.samples.map(s => s.memMB).filter(v => v != null);
    const cpus = this.samples.map(s => s.cpuPct).filter(v => v != null);
    return {
      memAvgMB: mems.length ? Math.round(mems.reduce((a, b) => a + b, 0) / mems.length) : null,
      memPeakMB: mems.length ? Math.max(...mems) : null,
      memMinMB: mems.length ? Math.min(...mems) : null,
      cpuAvgPct: cpus.length ? Math.round(cpus.reduce((a, b) => a + b, 0) / cpus.length) : null,
      cpuPeakPct: cpus.length ? Math.max(...cpus) : null,
      sampleCount: this.samples.length,
    };
  }
}

// ── Server management ──

let serverProc = null;

function startServer() {
  return new Promise((resolve, reject) => {
    const env = { ...process.env, PORT: String(PORT), CACHE: '', API_KEY: '', API_SECRET: '', FRONTEND: 'false', SNAPSHOT_PATH: '' };
    serverProc = spawn('node', ['index.js'], { cwd: path.join(__dirname, '..'), env, stdio: ['ignore', 'pipe', 'pipe'] });
    let started = false;
    serverProc.stdout.on('data', (d) => {
      if (!started && d.toString().includes('listening')) {
        started = true;
        setTimeout(() => resolve(serverProc.pid), 200);
      }
    });
    serverProc.stderr.on('data', (d) => process.stderr.write(d));
    serverProc.on('error', reject);
    setTimeout(() => { if (!started) reject(new Error('Server start timeout')); }, 15000);
  });
}

function stopServer() {
  return new Promise((resolve) => {
    if (!serverProc) return resolve();
    serverProc.on('exit', () => resolve());
    serverProc.kill('SIGTERM');
    setTimeout(() => { try { serverProc.kill('SIGKILL'); } catch {} resolve(); }, 3000);
  });
}

// ── Queue helpers ──

async function resetQueue(name, count) {
  await fetch(`${BASE}/queues/${name}`, { method: 'DELETE' }).catch(() => {});
  await new Promise(r => setTimeout(r, 50));
  await fetch(`${BASE}/queues`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name }),
  });

  const batchSize = 1000;
  const batch = Array.from({ length: batchSize }, (_, i) => ({ data: { i } }));
  const body = JSON.stringify({ messages: batch });
  const start = Date.now();
  for (let i = 0; i < count / batchSize; i++) {
    await fetch(`${BASE}/queues/${name}/messages/batch`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body,
    });
  }
  return Date.now() - start;
}

async function deleteQueueTimed(name) {
  const start = Date.now();
  await fetch(`${BASE}/queues/${name}`, { method: 'DELETE' });
  return Date.now() - start;
}

// ── Pre-fill for ACK test: publish N, consume all, return acquired job IDs ──

async function fillAndAcquire(name, count) {
  await resetQueue(name, count);
  // Acquire jobs in batches
  const ids = [];
  while (ids.length < Math.min(count, 5000)) { // cap at 5000 for ACK test
    const res = await fetch(`${BASE}/queues/${name}/messages/batch?count=100`);
    if (res.status === 204) break;
    const { jobs } = await res.json();
    for (const j of jobs) ids.push(j.id);
  }
  return ids;
}

// ── Autocannon wrapper (with live metrics collection) ──

let collector = null;

async function bench(title, opts) {
  collector.start();
  const result = await autocannon({ ...opts, url: BASE + opts.path, duration: DURATION });
  const metrics = collector.stop();
  return {
    reqsAvg: result.requests.average,
    reqsTotal: result.requests.total,
    latAvg: result.latency.average,
    latP50: result.latency.p50,
    latP99: result.latency.p99,
    latMax: result.latency.max,
    errors: result.errors,
    timeouts: result.timeouts,
    r2xx: result['2xx'],
    non2xx: result.non2xx,
    ...metrics, // memAvgMB, memPeakMB, memMinMB, cpuAvgPct, cpuPeakPct, sampleCount
  };
}

// ── Format helpers ──

function fmt(n) {
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(1) + 'M';
  if (n >= 1_000) return (n / 1_000).toFixed(0) + 'K';
  return String(n);
}

function log(msg) { process.stdout.write(msg); }
function logln(msg) { console.log(msg); }

// ── Main ──

(async () => {
  const containerLimits = getContainerLimits();
  logln('Container limits: ' + (Object.keys(containerLimits).length ? JSON.stringify(containerLimits) : 'none detected (bare metal or unlimited)'));
  logln('Starting LightMQ server...');
  const pid = await startServer();
  collector = new MetricsCollector(pid);
  logln(`Server PID: ${pid}, port: ${PORT}\n`);

  const results = [];
  const totalStart = Date.now();

  for (let idx = 0; idx < BACKLOGS.length; idx++) {
    const backlog = BACKLOGS[idx];
    const label = fmt(backlog);
    logln(`\n${'═'.repeat(60)}`);
    logln(`  [${idx + 1}/${BACKLOGS.length}] Backlog: ${label} (${backlog.toLocaleString()})`);
    logln('═'.repeat(60));

    const row = { backlog, label };

    // ── Baseline memory ──
    row.memBeforeMB = getMemoryMB(pid);
    const cpuBefore = getCpuTimes(pid);

    // ── Fill ──
    log(`  Fill ${label}...`);
    collector.start();
    row.fillTimeMs = await resetQueue('bench', backlog);
    row.fillMetrics = collector.stop();
    logln(` ${(row.fillTimeMs / 1000).toFixed(1)}s (mem: ${row.fillMetrics.memMinMB}→${row.fillMetrics.memPeakMB}MB, cpu peak: ${row.fillMetrics.cpuPeakPct}%)`);

    row.memAfterFillMB = getMemoryMB(pid);

    // ── Stats endpoint ──
    log('  Stats...');
    row.stats = await bench('stats', { path: '/queues/bench/stats', method: 'GET', connections: 10 });
    logln(` ${row.stats.reqsAvg} req/s, ${row.stats.latAvg}ms | mem: ${row.stats.memPeakMB}MB cpu: ${row.stats.cpuPeakPct}%`);

    // ── Peek ──
    log('  Peek...');
    row.peek = await bench('peek', { path: '/queues/bench/messages/peek?count=50', method: 'GET', connections: 10 });
    logln(` ${row.peek.reqsAvg} req/s, ${row.peek.latAvg}ms | mem: ${row.peek.memPeakMB}MB cpu: ${row.peek.cpuPeakPct}%`);

    // ── Consume single ──
    log('  Consume (single)...');
    row.consumeSingle = await bench('consume1', { path: '/queues/bench/messages', method: 'GET', connections: 10 });
    logln(` ${row.consumeSingle.reqsAvg} req/s, ${row.consumeSingle.latAvg}ms | mem: ${row.consumeSingle.memPeakMB}MB cpu: ${row.consumeSingle.cpuPeakPct}%`);

    // ── Refill for batch tests (delete + recreate) ──
    log('  Refill...');
    row.refill1Ms = await resetQueue('bench', backlog);
    logln(` ${(row.refill1Ms / 1000).toFixed(1)}s`);

    // ── Consume batch 10 ──
    log('  Consume (batch 10)...');
    row.consumeBatch10 = await bench('b10', { path: '/queues/bench/messages/batch?count=10', method: 'GET', connections: 10 });
    row.consumeBatch10.effectiveMsgS = row.consumeBatch10.reqsAvg * 10;
    logln(` ${row.consumeBatch10.reqsAvg} req/s (${row.consumeBatch10.effectiveMsgS} msg/s), ${row.consumeBatch10.latAvg}ms`);

    // ── Refill ──
    log('  Refill...');
    await resetQueue('bench', backlog);
    logln(' done');

    // ── Consume batch 100 ──
    log('  Consume (batch 100)...');
    row.consumeBatch100 = await bench('b100', { path: '/queues/bench/messages/batch?count=100', method: 'GET', connections: 10 });
    row.consumeBatch100.effectiveMsgS = row.consumeBatch100.reqsAvg * 100;
    logln(` ${row.consumeBatch100.reqsAvg} req/s (${row.consumeBatch100.effectiveMsgS} msg/s), ${row.consumeBatch100.latAvg}ms`);

    // ── Refill ──
    log('  Refill...');
    await resetQueue('bench', backlog);
    logln(' done');

    // ── Consume batch 1000 ──
    log('  Consume (batch 1000)...');
    row.consumeBatch1000 = await bench('b1000', { path: '/queues/bench/messages/batch?count=1000', method: 'GET', connections: 10 });
    row.consumeBatch1000.effectiveMsgS = row.consumeBatch1000.reqsAvg * 1000;
    logln(` ${row.consumeBatch1000.reqsAvg} req/s (${row.consumeBatch1000.effectiveMsgS} msg/s), ${row.consumeBatch1000.latAvg}ms`);

    // ── Publish single (on top of existing backlog) ──
    log('  Refill...');
    await resetQueue('bench', backlog);
    logln(' done');

    log('  Publish (single)...');
    row.publishSingle = await bench('pub1', {
      path: '/queues/bench/messages',
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ data: { bench: true } }),
      connections: 10,
    });
    logln(` ${row.publishSingle.reqsAvg} req/s, ${row.publishSingle.latAvg}ms`);

    // ── Publish batch 100 ──
    log('  Publish (batch 100)...');
    const pubBatchBody = JSON.stringify({ messages: Array.from({ length: 100 }, (_, i) => ({ data: { i } })) });
    row.publishBatch100 = await bench('pub100', {
      path: '/queues/bench/messages/batch',
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: pubBatchBody,
      connections: 10,
    });
    row.publishBatch100.effectiveMsgS = row.publishBatch100.reqsAvg * 100;
    logln(` ${row.publishBatch100.reqsAvg} req/s (${row.publishBatch100.effectiveMsgS} msg/s), ${row.publishBatch100.latAvg}ms`);

    // ── ACK throughput ──
    log('  ACK throughput...');
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' }).catch(() => {});
    await new Promise(r => setTimeout(r, 50));
    const ackIds = await fillAndAcquire('bench', Math.min(backlog, 5000));
    if (ackIds.length > 0) {
      collector.start();
      let acked = 0;
      const ackStart = Date.now();
      for (const id of ackIds) {
        const r = await fetch(`${BASE}/queues/bench/messages/${id}/ack`, { method: 'POST' });
        if (r.ok) acked++;
        if (Date.now() - ackStart > DURATION * 1000) break;
      }
      const ackElapsed = (Date.now() - ackStart) / 1000;
      const ackMetrics = collector.stop();
      row.ackThroughput = { opsPerSec: Math.round(acked / ackElapsed), total: acked, elapsed: ackElapsed, ...ackMetrics };
      logln(` ${row.ackThroughput.opsPerSec} ack/s (mem peak: ${ackMetrics.memPeakMB}MB, cpu peak: ${ackMetrics.cpuPeakPct}%)`);
    } else {
      row.ackThroughput = { opsPerSec: 0, total: 0, elapsed: 0 };
      logln(' (no jobs to ack)');
    }

    // ── Priority consume (mixed priorities) ──
    log('  Priority consume...');
    await fetch(`${BASE}/queues/bench`, { method: 'DELETE' }).catch(() => {});
    await new Promise(r => setTimeout(r, 50));
    await fetch(`${BASE}/queues`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: 'bench' }) });
    // Fill with mixed priorities
    const prioSize = Math.min(backlog, 50000);
    const prioBatch = [];
    for (let i = 0; i < 1000; i++) prioBatch.push({ data: { i }, priority: Math.floor(Math.random() * 10) });
    const prioBatchBody = JSON.stringify({ messages: prioBatch });
    for (let i = 0; i < prioSize / 1000; i++) {
      await fetch(`${BASE}/queues/bench/messages/batch`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: prioBatchBody });
    }
    row.priorityConsume = await bench('prio', { path: '/queues/bench/messages', method: 'GET', connections: 10 });
    logln(` ${row.priorityConsume.reqsAvg} req/s, ${row.priorityConsume.latAvg}ms`);

    // ── Lifecycle ──
    log('  Lifecycle...');
    await resetQueue('bench', backlog);
    collector.start();
    const lcStart = Date.now();
    let lcOps = 0;
    while (Date.now() - lcStart < DURATION * 1000) {
      const pub = await fetch(`${BASE}/queues/bench/messages`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ data: { n: lcOps } }),
      });
      if (!pub.ok) continue;
      const con = await fetch(`${BASE}/queues/bench/messages`);
      if (!con.ok || con.status === 204) continue;
      const acquired = await con.json();
      if (!acquired?.id) continue;
      await fetch(`${BASE}/queues/bench/messages/${acquired.id}/ack`, { method: 'POST' });
      lcOps++;
    }
    const lcElapsed = (Date.now() - lcStart) / 1000;
    const lcMetrics = collector.stop();
    row.lifecycle = { opsPerSec: Math.round(lcOps / lcElapsed), total: lcOps, ...lcMetrics };
    logln(` ${row.lifecycle.opsPerSec} ops/s (mem peak: ${lcMetrics.memPeakMB}MB, cpu peak: ${lcMetrics.cpuPeakPct}%)`);


    // ── Memory after all tests ──
    row.memAfterTestsMB = getMemoryMB(pid);

    // ── CPU usage ──
    const cpuAfter = getCpuTimes(pid);
    row.cpuPercent = cpuPercent(cpuBefore, cpuAfter);
    logln(`  Memory: ${row.memAfterTestsMB}MB | CPU: ${row.cpuPercent}%`);

    // ── Delete time ──
    log('  Delete queue...');
    collector.start();
    row.deleteTimeMs = await deleteQueueTimed('bench');
    row.deleteMetrics = collector.stop();
    logln(` ${row.deleteTimeMs}ms (mem: ${row.deleteMetrics.memPeakMB}→${getMemoryMB(pid)}MB, cpu peak: ${row.deleteMetrics.cpuPeakPct}%)`);

    results.push(row);
  }

  const totalMin = ((Date.now() - totalStart) / 1000 / 60).toFixed(1);
  logln(`\n${'═'.repeat(60)}`);
  logln(`  All done in ${totalMin} minutes`);
  logln('═'.repeat(60));

  // ── Write JSON ──
  const outPath = path.join(__dirname, 'benchmark-results.json');
  fs.writeFileSync(outPath, JSON.stringify({
    meta: {
      date: new Date().toISOString(),
      durationPerTest: DURATION,
      connections: 10,
      nodeVersion: process.version,
      platform: process.platform + ' ' + process.arch,
      totalMinutes: +totalMin,
      containerLimits,
    },
    results,
  }, null, 2));
  logln(`\nResults saved to ${outPath}`);

  // ── Print summary table ──
  logln('\n  THROUGHPUT SUMMARY');
  logln('  ─────────────────────────────────────────────────────────────────────────────────────────────');
  logln('  Backlog  │ Pub/s   PubB/s │ Con/s    B10m/s  B100m/s  B1Km/s │ ACK/s  Life/s │ Stats/s Peek/s');
  logln('  ─────────┼────────────────┼────────────────────────────────────┼───────────────┼───────────────');
  for (const r of results) {
    logln(`  ${r.label.padEnd(8)} │ ${String(r.publishSingle?.reqsAvg ?? '-').padStart(6)}  ${String(r.publishBatch100?.effectiveMsgS ?? '-').padStart(6)} │ ${String(r.consumeSingle?.reqsAvg ?? '-').padStart(6)}  ${String(r.consumeBatch10?.effectiveMsgS ?? '-').padStart(7)}  ${String(r.consumeBatch100?.effectiveMsgS ?? '-').padStart(7)}  ${String(r.consumeBatch1000?.effectiveMsgS ?? '-').padStart(7)} │ ${String(r.ackThroughput?.opsPerSec ?? '-').padStart(5)}  ${String(r.lifecycle?.opsPerSec ?? '-').padStart(5)} │ ${String(r.stats?.reqsAvg ?? '-').padStart(6)}  ${String(r.peek?.reqsAvg ?? '-').padStart(5)}`);
  }

  logln('\n  RESOURCE USAGE (during consume single test)');
  logln('  ─────────────────────────────────────────────────────────────────────');
  logln('  Backlog  │ Mem After Fill │ Mem Peak (load) │ CPU Peak │ Delete ms');
  logln('  ─────────┼────────────────┼─────────────────┼──────────┼──────────');
  for (const r of results) {
    logln(`  ${r.label.padEnd(8)} │ ${String((r.memAfterFillMB ?? '-') + ' MB').padStart(13)} │ ${String((r.consumeSingle?.memPeakMB ?? '-') + ' MB').padStart(15)} │ ${String((r.consumeSingle?.cpuPeakPct ?? '-') + '%').padStart(7)}  │ ${String((r.deleteTimeMs ?? '-') + 'ms').padStart(8)}`);
  }

  await stopServer();
  process.exit(0);
})().catch(async (e) => {
  console.error('Fatal:', e);
  await stopServer();
  process.exit(1);
});
