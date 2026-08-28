const client = require('prom-client');

// Dedicated Prometheus metric registry for DistriCache
const register = new client.Registry();

// Collect default process metrics (CPU, memory, heap usage, event loop lag)
client.collectDefaultMetrics({ register, prefix: 'districache_' });

const cacheHitsTotal = new client.Counter({
  name: 'cache_hits_total',
  help: 'Total number of cache hits',
  registers: [register]
});

const cacheMissesTotal = new client.Counter({
  name: 'cache_misses_total',
  help: 'Total number of cache misses',
  registers: [register]
});

const cacheEvictionsTotal = new client.Counter({
  name: 'cache_evictions_total',
  help: 'Total number of cache evictions (LRU capacity or TTL expiration)',
  registers: [register]
});

const cacheRequestDurationSeconds = new client.Histogram({
  name: 'cache_request_duration_seconds',
  help: 'HTTP request duration in seconds',
  labelNames: ['endpoint', 'method'],
  buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register]
});

const replicationLagSeconds = new client.Histogram({
  name: 'replication_lag_seconds',
  help: 'Time taken between primary write and replica acknowledgment in seconds',
  buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register]
});

const clusterNodesAlive = new client.Gauge({
  name: 'cluster_nodes_alive',
  help: 'Number of active live nodes in cluster topology',
  registers: [register]
});

const snapshotSavesTotal = new client.Counter({
  name: 'snapshot_saves_total',
  help: 'Total number of atomic snapshot save operations completed',
  registers: [register]
});

const snapshotLastDurationSeconds = new client.Gauge({
  name: 'snapshot_last_duration_seconds',
  help: 'Duration of last snapshot save operation in seconds',
  registers: [register]
});

const nodeRejoinTotal = new client.Counter({
  name: 'node_rejoin_total',
  help: 'Total number of node rejoin events in cluster topology',
  registers: [register]
});

const repairKeysPulledTotal = new client.Counter({
  name: 'repair_keys_pulled_total',
  help: 'Total number of keys backfilled during node rejoin repair operations',
  registers: [register]
});

module.exports = {
  register,
  cacheHitsTotal,
  cacheMissesTotal,
  cacheEvictionsTotal,
  cacheRequestDurationSeconds,
  replicationLagSeconds,
  clusterNodesAlive,
  snapshotSavesTotal,
  snapshotLastDurationSeconds,
  nodeRejoinTotal,
  repairKeysPulledTotal
};
