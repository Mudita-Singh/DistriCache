const fs = require('fs');
const path = require('path');
const http = require('http');
const { spawn } = require('child_process');
const { app: coordinatorApp, startFailureDetector, stopFailureDetector } = require('../coordinator/coordinator');
const CacheClient = require('../client/cache_client');
const { generateWorkload } = require('./workload');

const COORDINATOR_PORT = 4000;
const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;
const TOTAL_OPS = parseInt(process.env.TOTAL_OPS || '20000', 10);
const RESULTS_DIR = path.join(__dirname, 'results');

function isPortOpen(port) {
  return new Promise((resolve) => {
    const req = http.get(`http://localhost:${port}/health`, () => resolve(true));
    req.on('error', () => resolve(false));
    req.setTimeout(300, () => { req.destroy(); resolve(false); });
  });
}

function spawnNodeProcess(nodeId, port) {
  const env = {
    ...process.env,
    PORT: String(port),
    NODE_ID: nodeId,
    HOST: 'localhost',
    COORDINATOR_URL: COORDINATOR_URL,
    REPLICATION_FACTOR: '2',
    HEARTBEAT_INTERVAL_MS: '1000',
    RATE_LIMIT_MAX: '100000' // High threshold for benchmark execution
  };
  return spawn('node', ['node/server.js'], { env, stdio: 'pipe' });
}

function calculatePercentiles(latencies, errorCount) {
  const sorted = Float64Array.from(latencies).sort();
  const len = sorted.length;
  if (len === 0) {
    return { min: 0, max: 0, avg: 0, p50: 0, p95: 0, p99: 0 };
  }

  const p50 = sorted[Math.floor(len * 0.50)];
  const p95 = sorted[Math.floor(len * 0.95)];
  const p99 = sorted[Math.floor(len * 0.99)];
  const min = sorted[0];
  const max = sorted[len - 1];
  const avg = sorted.reduce((a, b) => a + b, 0) / len;

  return { min, max, avg, p50, p95, p99 };
}

async function main() {
  console.log(`================================================================`);
  console.log(` DistriCache Multi-Node Cluster Benchmark (JWT Auth Enabled)`);
  console.log(` Coordinator: ${COORDINATOR_URL}`);
  console.log(` Total Ops:   ${TOTAL_OPS.toLocaleString()}`);
  console.log(` Workload:    80% GET / 20% SET (Uniform key distribution)`);
  console.log(`================================================================\n`);

  let spawnedProcesses = [];
  let coordinatorServer = null;

  const coordinatorAlive = await isPortOpen(COORDINATOR_PORT);
  if (!coordinatorAlive) {
    console.log(`[+] Starting local Coordinator & 3-Node cluster for benchmark...`);
    startFailureDetector();
    coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT);

    const n1 = spawnNodeProcess('node-1', 3001);
    const n2 = spawnNodeProcess('node-2', 3002);
    const n3 = spawnNodeProcess('node-3', 3003);
    spawnedProcesses.push(n1, n2, n3);
    await new Promise(r => setTimeout(r, 1500));
  }

  const client = new CacheClient({
    coordinatorUrl: COORDINATOR_URL,
    pollIntervalMs: 5000,
    requestTimeoutMs: 1000,
    clientId: 'bench-client-id'
  });

  try {
    await client.init();
    console.log(`[+] Obtained JWT Auth Token from Coordinator for client: ${client.clientId}`);
  } catch (err) {
    console.error(`[-] Failed to connect to Coordinator at ${COORDINATOR_URL}:`, err.message);
    process.exit(1);
  }

  const liveNodes = Array.from(client.ringClient.nodesMap.keys());
  console.log(`[+] Connected to cluster with ${liveNodes.length} live node(s):`, liveNodes);

  // Pre-populate key space
  console.log(`[+] Pre-populating cache key space...`);
  const initWorkload = generateWorkload({ totalOps: 2000, seed: 999 });
  for (const op of initWorkload) {
    if (op.type === 'SET') await client.set(op.key, op.value, op.ttl_seconds);
  }

  // Generate deterministic benchmark workload
  const workload = generateWorkload({ totalOps: TOTAL_OPS, readRatio: 0.8, seed: 12345 });
  const latencies = [];
  let errorCount = 0;

  console.log(`\n[>] Executing ${TOTAL_OPS.toLocaleString()} benchmark operations...`);
  const startTime = performance.now();

  for (let i = 0; i < workload.length; i++) {
    const op = workload[i];
    const opStart = performance.now();
    try {
      if (op.type === 'GET') {
        await client.get(op.key);
      } else {
        await client.set(op.key, op.value, op.ttl_seconds);
      }
      const duration = performance.now() - opStart;
      latencies.push(duration);
    } catch (err) {
      errorCount++;
    }
  }

  const endTime = performance.now();
  const totalDurationSec = (endTime - startTime) / 1000;
  const opsPerSec = (latencies.length) / totalDurationSec;
  const stats = calculatePercentiles(latencies, errorCount);
  const errorRatePct = (errorCount / TOTAL_OPS) * 100;

  console.log(`\n--- DistriCache Benchmark Results (JWT Auth Enabled) ---`);
  console.log(`Total Operations: ${TOTAL_OPS.toLocaleString()}`);
  console.log(`Total Duration:   ${totalDurationSec.toFixed(2)} s`);
  console.log(`Throughput:       ${opsPerSec.toFixed(0)} ops/sec`);
  console.log(`p50 Latency:      ${stats.p50.toFixed(3)} ms`);
  console.log(`p95 Latency:      ${stats.p95.toFixed(3)} ms`);
  console.log(`p99 Latency:      ${stats.p99.toFixed(3)} ms`);
  console.log(`Errors:           ${errorCount} (${errorRatePct.toFixed(2)}%)`);

  if (!fs.existsSync(RESULTS_DIR)) {
    fs.mkdirSync(RESULTS_DIR, { recursive: true });
  }

  const timestamp = Date.now();
  const resultData = {
    system: 'DistriCache (Multi-Node HTTP Cluster + JWT Auth)',
    timestamp: new Date().toISOString(),
    totalOps: TOTAL_OPS,
    durationSec: parseFloat(totalDurationSec.toFixed(2)),
    throughputOpsSec: parseFloat(opsPerSec.toFixed(0)),
    latenciesMs: {
      min: parseFloat(stats.min.toFixed(3)),
      avg: parseFloat(stats.avg.toFixed(3)),
      p50: parseFloat(stats.p50.toFixed(3)),
      p95: parseFloat(stats.p95.toFixed(3)),
      p99: parseFloat(stats.p99.toFixed(3)),
      max: parseFloat(stats.max.toFixed(3))
    },
    errorCount,
    errorRatePct: parseFloat(errorRatePct.toFixed(2))
  };

  fs.writeFileSync(path.join(RESULTS_DIR, `districache-${timestamp}.json`), JSON.stringify(resultData, null, 2));
  fs.writeFileSync(path.join(RESULTS_DIR, `districache-latest.json`), JSON.stringify(resultData, null, 2));
  console.log(`\n[+] Results saved to bench/results/districache-latest.json`);

  client.close();
  spawnedProcesses.forEach(p => p.kill('SIGKILL'));
  stopFailureDetector();
  if (coordinatorServer) coordinatorServer.close();
}

main().catch(err => {
  console.error('DistriCache benchmark error:', err);
  process.exit(1);
});
