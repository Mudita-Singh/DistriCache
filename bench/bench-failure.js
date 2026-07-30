const fs = require('fs');
const path = require('path');
const http = require('http');
const { spawn } = require('child_process');
const { app: coordinatorApp, startFailureDetector, stopFailureDetector } = require('../coordinator/coordinator');
const CacheClient = require('../client/cache_client');
const { generateWorkload } = require('./workload');

const COORDINATOR_PORT = 4000;
const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;
const BUCKET_MS = 500; // 500ms time buckets
const DURATION_SEC = 10;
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
    HEARTBEAT_INTERVAL_MS: '1000'
  };
  return spawn('node', ['node/server.js'], { env, stdio: 'pipe' });
}

function calculatePercentiles(latencies) {
  if (latencies.length === 0) return { avg: 0, p99: 0 };
  const sorted = Float64Array.from(latencies).sort();
  const len = sorted.length;
  const avg = sorted.reduce((a, b) => a + b, 0) / len;
  const p99 = sorted[Math.floor(len * 0.99)] || sorted[len - 1];
  return { avg, p99 };
}

async function main() {
  console.log(`================================================================`);
  console.log(` DistriCache Sustained Load Failure Window Benchmark`);
  console.log(` Duration:     ${DURATION_SEC} seconds`);
  console.log(` Time Buckets: ${BUCKET_MS} ms`);
  console.log(` Event:        Kill node-1 at T = 3.5s`);
  console.log(`================================================================\n`);

  let spawnedProcesses = [];
  let coordinatorServer = null;

  const coordinatorAlive = await isPortOpen(COORDINATOR_PORT);
  if (!coordinatorAlive) {
    console.log(`[+] Starting local Coordinator & 3-Node cluster...`);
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
    pollIntervalMs: 1000,
    replicationFactor: 2,
    requestTimeoutMs: 500
  });

  await client.init();

  // Populate key space
  console.log(`[+] Pre-populating cache key space...`);
  const workload = generateWorkload({ totalOps: 2000, seed: 999 });
  for (const op of workload) {
    if (op.type === 'SET') await client.set(op.key, op.value, op.ttl_seconds);
  }

  console.log(`\n[>] Starting sustained load run...`);
  const buckets = [];
  const startTime = Date.now();
  const endTime = startTime + DURATION_SEC * 1000;
  let killed = false;

  let currentBucketIdx = 0;
  let currentBucketLatencies = [];
  let currentBucketErrors = 0;
  let bucketStart = Date.now();

  const opsQueue = generateWorkload({ totalOps: 50000, seed: 12345 });
  let opIdx = 0;

  while (Date.now() < endTime) {
    const now = Date.now();
    const elapsedSec = (now - startTime) / 1000;

    // Check if time to advance bucket (every 500ms)
    if (now - bucketStart >= BUCKET_MS) {
      const stats = calculatePercentiles(currentBucketLatencies);
      const opsCount = currentBucketLatencies.length + currentBucketErrors;
      const opsPerSec = (opsCount / BUCKET_MS) * 1000;

      let eventNote = 'Normal Cluster';
      if (elapsedSec >= 3.5 && elapsedSec < 4.0) {
        eventNote = 'NODE-1 KILLED!';
      } else if (elapsedSec >= 4.0 && elapsedSec < 7.0) {
        eventNote = 'Detection Window (Missed HBs)';
      } else if (elapsedSec >= 7.0) {
        eventNote = 'Topology Recovered';
      }

      buckets.push({
        bucketIndex: currentBucketIdx,
        timeWindow: `${(elapsedSec - 0.5).toFixed(1)}s - ${elapsedSec.toFixed(1)}s`,
        elapsedSec: parseFloat(elapsedSec.toFixed(2)),
        eventNote,
        opsCount,
        opsPerSec: parseFloat(opsPerSec.toFixed(0)),
        avgLatencyMs: parseFloat(stats.avg.toFixed(2)),
        p99LatencyMs: parseFloat(stats.p99.toFixed(2)),
        errors: currentBucketErrors
      });

      currentBucketIdx++;
      currentBucketLatencies = [];
      currentBucketErrors = 0;
      bucketStart = now;
    }

    // CHAOS EVENT: Kill node-1 at T = 3.5s
    if (!killed && elapsedSec >= 3.5) {
      killed = true;
      console.log(`\n----------------------------------------------------------------`);
      console.log(` [T = ${elapsedSec.toFixed(2)}s] CHAOS EVENT: KILLING NODE-1`);
      console.log(`----------------------------------------------------------------\n`);
      if (spawnedProcesses.length > 0) {
        spawnedProcesses[0].kill('SIGKILL');
      }
    }

    // Execute workload operation
    const op = opsQueue[opIdx++ % opsQueue.length];
    const opStart = performance.now();
    try {
      if (op.type === 'GET') {
        await client.get(op.key);
      } else {
        await client.set(op.key, op.value, op.ttl_seconds);
      }
      currentBucketLatencies.push(performance.now() - opStart);
    } catch (e) {
      currentBucketErrors++;
    }

    // Brief pacing sleep to avoid overwhelming single thread
    await new Promise(r => setTimeout(r, 2));
  }

  // Print results table
  console.log(`\n--- Sustained Load Failure Window Results (500ms Buckets) ---`);
  console.log(`Time Bucket   | Phase / Event Note               | Ops/sec | Avg Lat (ms) | p99 Lat (ms) | Errors`);
  console.log(`----------------------------------------------------------------------------------------------------`);

  buckets.forEach(b => {
    const timeStr = b.timeWindow.padEnd(13);
    const eventStr = b.eventNote.padEnd(32);
    const opsStr = String(b.opsPerSec).padStart(7);
    const avgStr = b.avgLatencyMs.toFixed(2).padStart(12);
    const p99Str = b.p99LatencyMs.toFixed(2).padStart(12);
    const errStr = String(b.errors).padStart(6);
    console.log(`${timeStr} | ${eventStr} | ${opsStr} | ${avgStr} | ${p99Str} | ${errStr}`);
  });

  if (!fs.existsSync(RESULTS_DIR)) {
    fs.mkdirSync(RESULTS_DIR, { recursive: true });
  }

  const timestamp = Date.now();
  const resultData = {
    system: 'DistriCache Failure Window Analysis',
    timestamp: new Date().toISOString(),
    bucketMs: BUCKET_MS,
    killTimeSec: 3.5,
    buckets
  };

  fs.writeFileSync(path.join(RESULTS_DIR, `failure-${timestamp}.json`), JSON.stringify(resultData, null, 2));
  fs.writeFileSync(path.join(RESULTS_DIR, `failure-latest.json`), JSON.stringify(resultData, null, 2));
  console.log(`\n[+] Results saved to bench/results/failure-latest.json`);

  client.close();
  spawnedProcesses.forEach(p => p.kill('SIGKILL'));
  stopFailureDetector();
  if (coordinatorServer) coordinatorServer.close();
}

main().catch(err => {
  console.error('Failure window benchmark error:', err);
  process.exit(1);
});
