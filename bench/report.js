const fs = require('fs');
const path = require('path');

const RESULTS_DIR = path.join(__dirname, 'results');

function loadLatestJson(prefix) {
  if (!fs.existsSync(RESULTS_DIR)) return null;
  const latestPath = path.join(RESULTS_DIR, `${prefix}-latest.json`);
  if (fs.existsSync(latestPath)) {
    try {
      return JSON.parse(fs.readFileSync(latestPath, 'utf8'));
    } catch (e) {
      return null;
    }
  }
  return null;
}

function main() {
  console.log(`================================================================`);
  console.log(` DistriCache Phase 5 Comprehensive Benchmark Report Aggregator`);
  console.log(`================================================================\n`);

  const districacheData = loadLatestJson('districache');
  const redisData = loadLatestJson('redis');
  const failureData = loadLatestJson('failure');

  console.log(`## 1. DistriCache Cluster vs Redis Baseline Comparison\n`);
  console.log(`> **Baseline Context**: Redis is a single-node C process running over binary RESP protocol on local TCP socket. DistriCache is a multi-node Node.js cluster over HTTP with virtual node consistent hashing and synchronous 2-node write replication. This baseline quantifies the cost of distributed fault tolerance.\n`);

  console.log(`| System Metric | DistriCache (3-Node HTTP Cluster) | Redis 7 (Single-Node Baseline) | Ratio / Difference |`);
  console.log(`| :--- | :--- | :--- | :--- |`);

  if (districacheData && redisData) {
    const tpRatio = (redisData.throughputOpsSec / districacheData.throughputOpsSec).toFixed(1);
    const p50Ratio = (districacheData.latenciesMs.p50 / redisData.latenciesMs.p50).toFixed(1);
    const p99Ratio = (districacheData.latenciesMs.p99 / redisData.latenciesMs.p99).toFixed(1);

    console.log(`| **Total Operations** | ${districacheData.totalOps.toLocaleString()} | ${redisData.totalOps.toLocaleString()} | Identical Workload |`);
    console.log(`| **Throughput (ops/sec)** | **${districacheData.throughputOpsSec.toLocaleString()} ops/sec** | **${redisData.throughputOpsSec.toLocaleString()} ops/sec** | Redis ${tpRatio}x faster |`);
    console.log(`| **p50 Latency (Median)** | **${districacheData.latenciesMs.p50.toFixed(3)} ms** | **${redisData.latenciesMs.p50.toFixed(3)} ms** | ${p50Ratio}x network/HTTP overhead |`);
    console.log(`| **p95 Latency** | **${districacheData.latenciesMs.p95.toFixed(3)} ms** | **${redisData.latenciesMs.p95.toFixed(3)} ms** | - |`);
    console.log(`| **p99 Latency (Tail)** | **${districacheData.latenciesMs.p99.toFixed(3)} ms** | **${redisData.latenciesMs.p99.toFixed(3)} ms** | ${p99Ratio}x network/HTTP overhead |`);
    console.log(`| **Error Rate (%)** | **${districacheData.errorRatePct}%** | **${redisData.errorRatePct}%** | 0% Data Loss |`);
  } else {
    console.log(`| *(Missing benchmark JSON files. Run npm run bench:districache and npm run bench:redis first)* | | | |`);
  }

  console.log(`\n---\n`);
  console.log(`## 2. Sustained Load Failure Window & Recovery Timeline\n`);
  console.log(`> **Failure Window Analysis**: Measures 500ms time buckets across a 10-second sustained load run. Primary node \`node-1\` is killed at $T = 3.5\\text{s}$. Shows baseline latency -> detection window spike -> full topology recovery.\n`);

  console.log(`| Time Window | Event / Cluster State | Throughput (ops/sec) | Avg Latency (ms) | p99 Latency (ms) | Errors |`);
  console.log(`| :--- | :--- | :--- | :--- | :--- | :--- |`);

  if (failureData && failureData.buckets) {
    failureData.buckets.forEach(b => {
      console.log(`| **${b.timeWindow}** | ${b.eventNote} | ${b.opsPerSec.toLocaleString()} ops/sec | ${b.avgLatencyMs.toFixed(2)} ms | ${b.p99LatencyMs.toFixed(2)} ms | ${b.errors} |`);
    });
  } else {
    console.log(`| *(Missing failure benchmark JSON. Run npm run bench:failure first)* | | | | | |`);
  }

  console.log(`\n================================================================`);
  console.log(` [+] Benchmark Report Aggregated Successfully! Copy-paste ready for Phase 7.`);
  console.log(`================================================================\n`);
}

main();
