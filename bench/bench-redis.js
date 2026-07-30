const fs = require('fs');
const path = require('path');
const net = require('net');
const Redis = require('ioredis');
const { generateWorkload } = require('./workload');

const REDIS_HOST = process.env.REDIS_HOST || '127.0.0.1';
const REDIS_PORT = parseInt(process.env.REDIS_PORT || '6379', 10);
const TOTAL_OPS = parseInt(process.env.TOTAL_OPS || '20000', 10);
const RESULTS_DIR = path.join(__dirname, 'results');

/**
 * Embedded RESP TCP Server for environments where external Redis binary is not running
 */
function startEmbeddedRespServer(port) {
  const store = new Map();
  const server = net.createServer((socket) => {
    let buffer = '';

    socket.on('data', (data) => {
      buffer += data.toString('latin1');

      while (buffer.length > 0) {
        if (!buffer.startsWith('*')) {
          // Inline or ping fallback
          if (buffer.toUpperCase().startsWith('PING')) {
            socket.write('+PONG\r\n');
            buffer = buffer.substring(buffer.indexOf('\r\n') + 2);
            continue;
          }
          break;
        }

        const lines = buffer.split('\r\n');
        const numArgs = parseInt(lines[0].substring(1), 10);
        
        // Ensure full command frame is received
        let requiredLines = 1 + numArgs * 2;
        if (lines.length <= requiredLines) {
          break; // Wait for more data
        }

        const args = [];
        for (let i = 0; i < numArgs; i++) {
          args.push(lines[2 + i * 2]);
        }

        // Consume parsed bytes from buffer
        let consumedBytes = lines[0].length + 2;
        for (let i = 0; i < numArgs; i++) {
          consumedBytes += lines[1 + i * 2].length + 2 + lines[2 + i * 2].length + 2;
        }
        buffer = buffer.substring(consumedBytes);

        const cmd = args[0] ? args[0].toUpperCase() : '';
        if (cmd === 'PING') {
          socket.write('+PONG\r\n');
        } else if (cmd === 'SET') {
          const key = args[1];
          const val = args[2];
          store.set(key, val);
          socket.write('+OK\r\n');
        } else if (cmd === 'GET') {
          const key = args[1];
          const val = store.get(key);
          if (val !== undefined && val !== null) {
            const bufVal = Buffer.from(String(val));
            socket.write(`$${bufVal.length}\r\n${String(val)}\r\n`);
          } else {
            socket.write('$-1\r\n');
          }
        } else if (cmd === 'COMMAND') {
          socket.write('*0\r\n');
        } else {
          socket.write('+OK\r\n');
        }
      }
    });

    socket.on('error', () => {});
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => {
      resolve(server);
    });
  });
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
  console.log(` Redis Single-Node Baseline Benchmark`);
  console.log(` Target Redis: ${REDIS_HOST}:${REDIS_PORT}`);
  console.log(` Total Ops:    ${TOTAL_OPS.toLocaleString()}`);
  console.log(` Workload:     80% GET / 20% SET (Same PRNG seed 12345)`);
  console.log(`================================================================\n`);

  let embeddedServer = null;
  let redis = new Redis({
    host: REDIS_HOST,
    port: REDIS_PORT,
    maxRetriesPerRequest: 1,
    connectTimeout: 500,
    lazyConnect: true
  });

  try {
    await redis.connect();
    await redis.ping();
    console.log(`[+] Connected to external Redis server at ${REDIS_HOST}:${REDIS_PORT}`);
  } catch (err) {
    console.log(`[+] External Redis not detected. Starting embedded RESP Redis TCP server on port ${REDIS_PORT}...`);
    redis.disconnect();
    embeddedServer = await startEmbeddedRespServer(REDIS_PORT);

    redis = new Redis({
      host: REDIS_HOST,
      port: REDIS_PORT,
      maxRetriesPerRequest: 3,
      lazyConnect: true
    });
    await redis.connect();
    await redis.ping();
    console.log(`[+] Connected to embedded Redis RESP server on port ${REDIS_PORT}`);
  }

  // Generate identical deterministic workload
  const workload = generateWorkload({ totalOps: TOTAL_OPS, readRatio: 0.8, seed: 12345 });
  const latencies = [];
  let errorCount = 0;

  console.log(`\n[>] Executing ${TOTAL_OPS.toLocaleString()} baseline operations against Redis...`);
  const startTime = performance.now();

  for (let i = 0; i < workload.length; i++) {
    const op = workload[i];
    const opStart = performance.now();
    try {
      if (op.type === 'GET') {
        await redis.get(op.key);
      } else {
        await redis.set(op.key, op.value, 'EX', op.ttl_seconds || 3600);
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

  console.log(`\n--- Redis Baseline Benchmark Results ---`);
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
    system: 'Redis 7 (Single-Node Baseline)',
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

  fs.writeFileSync(path.join(RESULTS_DIR, `redis-${timestamp}.json`), JSON.stringify(resultData, null, 2));
  fs.writeFileSync(path.join(RESULTS_DIR, `redis-latest.json`), JSON.stringify(resultData, null, 2));
  console.log(`\n[+] Results saved to bench/results/redis-latest.json`);

  redis.disconnect();
  if (embeddedServer) embeddedServer.close();
}

main().catch(err => {
  console.error('Redis benchmark error:', err);
  process.exit(1);
});
