const http = require('http');
const { URL } = require('url');

const TARGET_URL = process.env.TARGET_URL || 'http://127.0.0.1:3000';
const TOTAL_OPS = parseInt(process.env.TOTAL_OPS || '100000', 10);
const CONCURRENCY = parseInt(process.env.CONCURRENCY || '50', 10);

const target = new URL(TARGET_URL);

// HTTP Keep-Alive Agent for high performance request recycling
const agent = new http.Agent({
  keepAlive: true,
  maxSockets: CONCURRENCY * 2,
  keepAliveMsecs: 10000
});

function httpRequest(method, path, body = null) {
  return new Promise((resolve, reject) => {
    const start = process.hrtime.bigint();
    const payload = body ? JSON.stringify(body) : null;

    const options = {
      hostname: target.hostname,
      port: target.port,
      path: path,
      method: method,
      agent: agent,
      headers: {
        'Content-Type': 'application/json',
        'Connection': 'keep-alive'
      }
    };

    if (payload) {
      options.headers['Content-Length'] = Buffer.byteLength(payload);
    }

    const req = http.request(options, (res) => {
      let data = '';
      res.on('data', (chunk) => { data += chunk; });
      res.on('end', () => {
        const end = process.hrtime.bigint();
        const latencyMs = Number(end - start) / 1e6;
        if (res.statusCode >= 200 && res.statusCode < 300) {
          resolve(latencyMs);
        } else {
          reject(new Error(`HTTP ${res.statusCode}: ${data}`));
        }
      });
    });

    req.on('error', (err) => reject(err));
    if (payload) req.write(payload);
    req.end();
  });
}

function calculatePercentiles(latencies) {
  const sorted = Float64Array.from(latencies).sort();
  const len = sorted.length;
  const p50 = sorted[Math.floor(len * 0.50)];
  const p90 = sorted[Math.floor(len * 0.90)];
  const p99 = sorted[Math.floor(len * 0.99)];
  const min = sorted[0];
  const max = sorted[len - 1];
  const avg = sorted.reduce((a, b) => a + b, 0) / len;

  return { min, max, avg, p50, p90, p99 };
}

async function runWorkerPool(totalTasks, concurrency, taskFn) {
  const latencies = new Float64Array(totalTasks);
  let currentIndex = 0;

  async function worker() {
    while (true) {
      const idx = currentIndex++;
      if (idx >= totalTasks) break;
      latencies[idx] = await taskFn(idx);
    }
  }

  const workers = [];
  for (let i = 0; i < concurrency; i++) {
    workers.push(worker());
  }

  await Promise.all(workers);
  return latencies;
}

async function main() {
  console.log(`================================================================`);
  console.log(` DistriCache Phase 1 HTTP Benchmark Tool`);
  console.log(` Target Node URL: ${TARGET_URL}`);
  console.log(` Operations:      ${TOTAL_OPS.toLocaleString()} SET + ${TOTAL_OPS.toLocaleString()} GET`);
  console.log(` Concurrency:     ${CONCURRENCY} concurrent workers`);
  console.log(`================================================================\n`);

  // 1. Verify health endpoint
  try {
    const healthStart = Date.now();
    const healthLat = await httpRequest('GET', '/health');
    console.log(`[+] Target server is alive. Health check response time: ${healthLat.toFixed(2)} ms`);
  } catch (err) {
    console.error(`[-] Unable to connect to DistriCache node at ${TARGET_URL}. Make sure server.js is running.`);
    console.error(`    Error details: ${err.message}`);
    process.exit(1);
  }

  // 2. SET Phase Benchmark
  console.log(`\n[>] Starting SET Phase (${TOTAL_OPS.toLocaleString()} requests)...`);
  const setStartTotal = Date.now();
  const setLatencies = await runWorkerPool(TOTAL_OPS, CONCURRENCY, (i) => {
    return httpRequest('POST', '/set', {
      key: `bench_key_${i}`,
      value: `bench_val_${i}`,
      ttl_seconds: 3600
    });
  });
  const setEndTotal = Date.now();
  const setDurationSec = (setEndTotal - setStartTotal) / 1000;
  const setOpsPerSec = TOTAL_OPS / setDurationSec;
  const setStats = calculatePercentiles(setLatencies);

  console.log(`\n--- SET Phase Benchmark Results ---`);
  console.log(`Total SET Time:   ${setDurationSec.toFixed(2)} seconds`);
  console.log(`Throughput:       ${setOpsPerSec.toFixed(0)} ops/sec`);
  console.log(`Min Latency:      ${setStats.min.toFixed(3)} ms`);
  console.log(`Avg Latency:      ${setStats.avg.toFixed(3)} ms`);
  console.log(`p50 Latency:      ${setStats.p50.toFixed(3)} ms`);
  console.log(`p90 Latency:      ${setStats.p90.toFixed(3)} ms`);
  console.log(`p99 Latency:      ${setStats.p99.toFixed(3)} ms`);
  console.log(`Max Latency:      ${setStats.max.toFixed(3)} ms`);

  // 3. GET Phase Benchmark
  console.log(`\n[>] Starting GET Phase (${TOTAL_OPS.toLocaleString()} requests)...`);
  const getStartTotal = Date.now();
  const getLatencies = await runWorkerPool(TOTAL_OPS, CONCURRENCY, (i) => {
    return httpRequest('GET', `/get/bench_key_${i}`);
  });
  const getEndTotal = Date.now();
  const getDurationSec = (getEndTotal - getStartTotal) / 1000;
  const getOpsPerSec = TOTAL_OPS / getDurationSec;
  const getStats = calculatePercentiles(getLatencies);

  console.log(`\n--- GET Phase Benchmark Results ---`);
  console.log(`Total GET Time:   ${getDurationSec.toFixed(2)} seconds`);
  console.log(`Throughput:       ${getOpsPerSec.toFixed(0)} ops/sec`);
  console.log(`Min Latency:      ${getStats.min.toFixed(3)} ms`);
  console.log(`Avg Latency:      ${getStats.avg.toFixed(3)} ms`);
  console.log(`p50 Latency:      ${setStats.p50.toFixed(3)} ms`);
  console.log(`p90 Latency:      ${getStats.p90.toFixed(3)} ms`);
  console.log(`p99 Latency:      ${getStats.p99.toFixed(3)} ms`);
  console.log(`Max Latency:      ${getStats.max.toFixed(3)} ms`);

  // 4. Post-benchmark node health check
  try {
    const healthLat = await httpRequest('GET', '/health');
    console.log(`\n================================================================`);
    console.log(` Final Benchmark Summary & Health Metrics`);
    console.log(` Total Operations:   ${(TOTAL_OPS * 2).toLocaleString()}`);
    console.log(` Combined Duration:  ${(setDurationSec + getDurationSec).toFixed(2)} s`);
    console.log(` Combined Avg Speed: ${((TOTAL_OPS * 2) / (setDurationSec + getDurationSec)).toFixed(0)} ops/sec`);
    console.log(` SET p50 / p99:      ${setStats.p50.toFixed(3)} ms / ${setStats.p99.toFixed(3)} ms`);
    console.log(` GET p50 / p99:      ${getStats.p50.toFixed(3)} ms / ${getStats.p99.toFixed(3)} ms`);
    console.log(`================================================================`);
  } catch (e) {
    // Ignore post check errors
  }

  agent.destroy();
}

main().catch((err) => {
  console.error('Benchmark failed:', err);
  agent.destroy();
  process.exit(1);
});
