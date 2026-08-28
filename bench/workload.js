/**
 * Shared Workload Generator for DistriCache vs Redis Benchmarking
 * ----------------------------------------------------------------
 * Distribution Note:
 * Currently generates a uniform random key distribution using a deterministic 
 * Mulberry32 PRNG seed. This ensures that DistriCache and Redis benchmark runs 
 * execute the EXACT SAME sequence of operations (same key choices, value payloads, 
 * and GET/SET ratio) for strict side-by-side comparability. 
 * Real-world cache workloads frequently follow a Zipfian / Pareto (80/20 power law) 
 * distribution where a small set of hot keys receives most reads; noted as a future 
 * benchmark suite variant.
 */

// Mulberry32 deterministic PRNG generator
function createPRNG(seed = 12345) {
  let s = seed >>> 0;
  return function random() {
    let t = (s += 0x6d2b79f5);
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Generate string payload of target byte length
 */
function generateValue(sizeBytes, rng) {
  const chars = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  let res = '';
  for (let i = 0; i < sizeBytes; i++) {
    res += chars[Math.floor(rng() * chars.length)];
  }
  return res;
}

/**
 * Generate a deterministic workload array of GET and SET operations
 * @param {Object} options
 * @param {number} [options.totalOps=50000] - Total operations count
 * @param {number} [options.readRatio=0.8] - Proportion of GET operations (0.8 = 80% GET, 20% SET)
 * @param {number} [options.keySpaceSize=10000] - Distinct key space size
 * @param {number} [options.valueSize=100] - Payload size in bytes for SET operations
 * @param {number} [options.seed=12345] - Deterministic PRNG seed
 * @returns {Array<{ type: 'GET'|'SET', key: string, value?: string, ttl_seconds?: number }>}
 */
function generateWorkload({
  totalOps = 50000,
  readRatio = 0.8,
  keySpaceSize = 10000,
  valueSize = 100,
  seed = 12345
} = {}) {
  const rng = createPRNG(seed);
  const workload = [];

  // Pre-generate shared fixed payload samples for efficiency
  const sampleValues = Array.from({ length: 100 }, () => generateValue(valueSize, rng));

  for (let i = 0; i < totalOps; i++) {
    const isRead = rng() < readRatio;
    const keyIdx = Math.floor(rng() * keySpaceSize);
    const key = `cache_bench_key_${keyIdx}`;

    if (isRead) {
      workload.push({ type: 'GET', key });
    } else {
      const valIdx = Math.floor(rng() * sampleValues.length);
      const value = sampleValues[valIdx];
      workload.push({ type: 'SET', key, value, ttl_seconds: 3600 });
    }
  }

  return workload;
}

/**
 * Generate a batched workload array containing MGET and MSET operations
 * @param {Object} options
 * @param {number} [options.totalOps=5000] - Total batched operations count
 * @param {number} [options.readRatio=0.8] - Proportion of MGET operations (0.8 = 80% MGET, 20% MSET)
 * @param {number} [options.batchSize=10] - Number of keys per batch operation
 * @param {number} [options.keySpaceSize=10000] - Distinct key space size
 * @param {number} [options.valueSize=100] - Payload size in bytes for MSET entries
 * @param {number} [options.seed=12345] - Deterministic PRNG seed
 * @returns {Array<{ type: 'MGET'|'MSET', keys?: string[], entries?: Array<{ key: string, value: string, ttl_seconds: number }> }>}
 */
function generateBatchedWorkload({
  totalOps = 5000,
  readRatio = 0.8,
  batchSize = 10,
  keySpaceSize = 10000,
  valueSize = 100,
  seed = 12345
} = {}) {
  const rng = createPRNG(seed);
  const workload = [];

  const sampleValues = Array.from({ length: 100 }, () => generateValue(valueSize, rng));

  for (let i = 0; i < totalOps; i++) {
    const isRead = rng() < readRatio;
    const keys = [];
    for (let b = 0; b < batchSize; b++) {
      const keyIdx = Math.floor(rng() * keySpaceSize);
      keys.push(`cache_bench_key_${keyIdx}`);
    }

    if (isRead) {
      workload.push({ type: 'MGET', keys });
    } else {
      const entries = keys.map(key => {
        const valIdx = Math.floor(rng() * sampleValues.length);
        return { key, value: sampleValues[valIdx], ttl_seconds: 3600 };
      });
      workload.push({ type: 'MSET', entries });
    }
  }

  return workload;
}

module.exports = {
  generateWorkload,
  generateBatchedWorkload,
  createPRNG
};
