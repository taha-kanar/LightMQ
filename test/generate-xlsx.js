const XLSX = require('xlsx');
const data = JSON.parse(require('fs').readFileSync('test/benchmark-results.json', 'utf8'));
const wb = XLSX.utils.book_new();

// ── Sheet 1: Throughput ──
const throughput = data.results.map(r => ({
  'Backlog': r.label,
  'Backlog (exact)': r.backlog,
  'Publish req/s': r.publishSingle?.reqsAvg,
  'Publish lat avg (ms)': r.publishSingle?.latAvg,
  'Publish lat p99 (ms)': r.publishSingle?.latP99,
  'Pub Batch100 req/s': r.publishBatch100?.reqsAvg,
  'Pub Batch100 msg/s': r.publishBatch100?.effectiveMsgS,
  'Pub Batch100 lat (ms)': r.publishBatch100?.latAvg,
  'Consume req/s': r.consumeSingle?.reqsAvg,
  'Consume lat avg (ms)': r.consumeSingle?.latAvg,
  'Consume lat p99 (ms)': r.consumeSingle?.latP99,
  'Batch10 req/s': r.consumeBatch10?.reqsAvg,
  'Batch10 msg/s': r.consumeBatch10?.effectiveMsgS,
  'Batch10 lat (ms)': r.consumeBatch10?.latAvg,
  'Batch100 req/s': r.consumeBatch100?.reqsAvg,
  'Batch100 msg/s': r.consumeBatch100?.effectiveMsgS,
  'Batch100 lat (ms)': r.consumeBatch100?.latAvg,
  'Batch1000 req/s': r.consumeBatch1000?.reqsAvg,
  'Batch1000 msg/s': r.consumeBatch1000?.effectiveMsgS,
  'Batch1000 lat (ms)': r.consumeBatch1000?.latAvg,
  'ACK ops/s': r.ackThroughput?.opsPerSec,
  'Lifecycle ops/s': r.lifecycle?.opsPerSec,
  'Stats req/s': r.stats?.reqsAvg,
  'Peek req/s': r.peek?.reqsAvg,
  'Priority Con req/s': r.priorityConsume?.reqsAvg,
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(throughput), 'Throughput');

// ── Sheet 2: Memory ──
const memory = data.results.map(r => ({
  'Backlog': r.label,
  'Backlog (exact)': r.backlog,
  'Before Fill (MB)': r.memBeforeMB,
  'After Fill (MB)': r.memAfterFillMB,
  'Fill Peak (MB)': r.fillMetrics?.memPeakMB,
  'Consume Peak (MB)': r.consumeSingle?.memPeakMB,
  'Consume Avg (MB)': r.consumeSingle?.memAvgMB,
  'Batch10 Peak (MB)': r.consumeBatch10?.memPeakMB,
  'Batch100 Peak (MB)': r.consumeBatch100?.memPeakMB,
  'Batch1000 Peak (MB)': r.consumeBatch1000?.memPeakMB,
  'Publish Peak (MB)': r.publishSingle?.memPeakMB,
  'PubBatch Peak (MB)': r.publishBatch100?.memPeakMB,
  'ACK Peak (MB)': r.ackThroughput?.memPeakMB,
  'Lifecycle Peak (MB)': r.lifecycle?.memPeakMB,
  'Stats Peak (MB)': r.stats?.memPeakMB,
  'Peek Peak (MB)': r.peek?.memPeakMB,
  'After Tests (MB)': r.memAfterTestsMB,
  'MB per 1K messages': r.memAfterFillMB && r.backlog ? +((r.memAfterFillMB - r.memBeforeMB) / (r.backlog / 1000)).toFixed(2) : null,
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(memory), 'Memory');

// ── Sheet 3: CPU ──
const cpu = data.results.map(r => ({
  'Backlog': r.label,
  'Backlog (exact)': r.backlog,
  'Fill CPU Peak %': r.fillMetrics?.cpuPeakPct,
  'Fill CPU Avg %': r.fillMetrics?.cpuAvgPct,
  'Consume CPU Peak %': r.consumeSingle?.cpuPeakPct,
  'Consume CPU Avg %': r.consumeSingle?.cpuAvgPct,
  'Batch10 CPU Peak %': r.consumeBatch10?.cpuPeakPct,
  'Batch100 CPU Peak %': r.consumeBatch100?.cpuPeakPct,
  'Batch1000 CPU Peak %': r.consumeBatch1000?.cpuPeakPct,
  'Publish CPU Peak %': r.publishSingle?.cpuPeakPct,
  'PubBatch CPU Peak %': r.publishBatch100?.cpuPeakPct,
  'ACK CPU Peak %': r.ackThroughput?.cpuPeakPct,
  'Lifecycle CPU Peak %': r.lifecycle?.cpuPeakPct,
  'Stats CPU Peak %': r.stats?.cpuPeakPct,
  'Peek CPU Peak %': r.peek?.cpuPeakPct,
  'Overall CPU %': r.cpuPercent,
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(cpu), 'CPU');

// ── Sheet 4: Latency Detail ──
const latency = data.results.map(r => ({
  'Backlog': r.label,
  'Pub avg': r.publishSingle?.latAvg, 'Pub p50': r.publishSingle?.latP50, 'Pub p99': r.publishSingle?.latP99, 'Pub max': r.publishSingle?.latMax,
  'Con avg': r.consumeSingle?.latAvg, 'Con p50': r.consumeSingle?.latP50, 'Con p99': r.consumeSingle?.latP99, 'Con max': r.consumeSingle?.latMax,
  'B10 avg': r.consumeBatch10?.latAvg, 'B10 p99': r.consumeBatch10?.latP99,
  'B100 avg': r.consumeBatch100?.latAvg, 'B100 p99': r.consumeBatch100?.latP99,
  'B1K avg': r.consumeBatch1000?.latAvg, 'B1K p99': r.consumeBatch1000?.latP99,
  'Stats avg': r.stats?.latAvg, 'Stats p99': r.stats?.latP99,
  'Peek avg': r.peek?.latAvg, 'Peek p99': r.peek?.latP99,
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(latency), 'Latency Detail');

// ── Sheet 5: Operations (fill, delete, errors) ──
const ops = data.results.map(r => ({
  'Backlog': r.label,
  'Backlog (exact)': r.backlog,
  'Fill Time (ms)': r.fillTimeMs,
  'Fill Rate (msg/s)': r.fillTimeMs ? Math.round(r.backlog / (r.fillTimeMs / 1000)) : null,
  'Delete Time (ms)': r.deleteTimeMs,
  'Delete Mem Peak (MB)': r.deleteMetrics?.memPeakMB,
  'Delete CPU Peak %': r.deleteMetrics?.cpuPeakPct,
  'Consume Errors': r.consumeSingle?.errors,
  'Consume non-2xx': r.consumeSingle?.non2xx,
  'Publish Errors': r.publishSingle?.errors,
  'Batch10 Errors': r.consumeBatch10?.errors,
  'Batch100 Errors': r.consumeBatch100?.errors,
  'Batch1000 Errors': r.consumeBatch1000?.errors,
  'ACK Total': r.ackThroughput?.total,
  'Lifecycle Total': r.lifecycle?.total,
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(ops), 'Operations');

// ── Sheet 6: Scaling Analysis ──
const base = data.results[0];
const scaling = data.results.map(r => ({
  'Backlog': r.label,
  'Consume vs 10K': r.consumeSingle?.reqsAvg && base.consumeSingle?.reqsAvg ? +((r.consumeSingle.reqsAvg / base.consumeSingle.reqsAvg) * 100).toFixed(1) + '%' : '-',
  'Batch1000 vs 10K': r.consumeBatch1000?.effectiveMsgS && base.consumeBatch1000?.effectiveMsgS ? +((r.consumeBatch1000.effectiveMsgS / base.consumeBatch1000.effectiveMsgS) * 100).toFixed(1) + '%' : '-',
  'Publish vs 10K': r.publishSingle?.reqsAvg && base.publishSingle?.reqsAvg ? +((r.publishSingle.reqsAvg / base.publishSingle.reqsAvg) * 100).toFixed(1) + '%' : '-',
  'Stats vs 10K': r.stats?.reqsAvg && base.stats?.reqsAvg ? +((r.stats.reqsAvg / base.stats.reqsAvg) * 100).toFixed(1) + '%' : '-',
  'Memory vs 10K': r.memAfterFillMB && base.memAfterFillMB ? +((r.memAfterFillMB / base.memAfterFillMB) * 100).toFixed(0) + '%' : '-',
  'Lifecycle vs 10K': r.lifecycle?.opsPerSec && base.lifecycle?.opsPerSec ? +((r.lifecycle.opsPerSec / base.lifecycle.opsPerSec) * 100).toFixed(1) + '%' : '-',
}));
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet(scaling), 'Scaling vs 10K');

// ── Sheet 7: Test Config ──
XLSX.utils.book_append_sheet(wb, XLSX.utils.json_to_sheet([{
  'Date': data.meta.date,
  'Duration per test (s)': data.meta.durationPerTest,
  'Connections': data.meta.connections,
  'Node.js': data.meta.nodeVersion,
  'Platform': data.meta.platform,
  'Total Time (min)': data.meta.totalMinutes,
  'Container Limits': JSON.stringify(data.meta.containerLimits),
  'Backlogs': data.results.length,
  'Tests per backlog': 'stats, peek, consume, batch10, batch100, batch1000, publish, pubBatch100, ack, priority, lifecycle',
}]), 'Test Config');

const outPath = 'test/benchmark-results.xlsx';
XLSX.writeFile(wb, outPath);
console.log(`Saved to ${outPath} (${data.results.length} backlogs, 7 sheets)`);
