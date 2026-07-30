const express = require('express');

const PORT = parseInt(process.env.PORT || '4000', 10);
const HEARTBEAT_INTERVAL_MS = parseInt(process.env.HEARTBEAT_INTERVAL_MS || '1000', 10);
const MISSED_HEARTBEATS_THRESHOLD = parseInt(process.env.MISSED_HEARTBEATS_THRESHOLD || '3', 10);

/**
 * Failure Detection Threshold Rationale
 * -------------------------------------
 * Threshold formula: MISSED_HEARTBEATS_THRESHOLD * HEARTBEAT_INTERVAL_MS (Default: 3 * 1000ms = 3000ms).
 * 
 * 1. Flapping Immunity (Anti-False-Positive): A threshold < 2 intervals (e.g. 1000ms) 
 *    is overly aggressive. A brief garbage collection pause, transient CPU spike, 
 *    or single dropped packet would cause the Coordinator to falsely declare a healthy 
 *    node dead, causing unnecessary ring churn and cache invalidation.
 * 
 * 2. Rapid Recovery: A threshold > 5 intervals (e.g. 10,000ms) is too lax, leaving 
 *    a 10-second window where clients might send requests to a dead node before 
 *    topology updates.
 * 
 * 3. Optimal Balance: 3 consecutive missed heartbeats (3.0 seconds) ensures the node 
 *    is genuinely dead before removing it from the ring, while maintaining rapid 
 *    failover convergence.
 */

const app = express();
app.use(express.json());

// In-memory membership tracking: Map<node_id, { node_id, host, port, registered_at, last_seen, status }>
const nodesMap = new Map();
let sweepTimer = null;

// POST /join - Node registers itself { node_id, host, port }
app.post('/join', (req, res) => {
  const { node_id, host, port } = req.body;
  if (!node_id || !host || !port) {
    return res.status(400).json({
      error: 'Missing required parameters: node_id, host, port'
    });
  }

  const now = Date.now();
  const existing = nodesMap.get(node_id);
  const wasDead = existing && existing.status === 'dead';

  const nodeInfo = {
    node_id: String(node_id),
    host: String(host),
    port: Number(port),
    registered_at: existing ? existing.registered_at : new Date().toISOString(),
    last_seen: now,
    status: 'alive'
  };

  nodesMap.set(node_id, nodeInfo);

  if (wasDead) {
    console.log(`[Coordinator] Node REJOINED cluster: ${node_id} (${host}:${port})`);
  } else {
    console.log(`[Coordinator] Node joined cluster: ${node_id} (${host}:${port}). Total live: ${getLiveNodes().length}`);
  }

  return res.json({
    success: true,
    node_id: node_id,
    nodes: getLiveNodes()
  });
});

// POST /heartbeat { node_id } - Node sends periodic heartbeat
app.post('/heartbeat', (req, res) => {
  const { node_id } = req.body;
  if (!node_id) {
    return res.status(400).json({ error: 'Missing required field: node_id' });
  }

  const node = nodesMap.get(node_id);
  const now = Date.now();

  if (!node) {
    return res.status(404).json({ error: `Node ${node_id} not registered with coordinator` });
  }

  const wasDead = node.status === 'dead';
  node.last_seen = now;
  node.status = 'alive';

  if (wasDead) {
    console.log(`[Coordinator] Node ${node_id} resumed heartbeating and REJOINED cluster topology`);
  }

  return res.json({ success: true, node_id, status: 'alive' });
});

// Helper to get array of active live nodes
function getLiveNodes() {
  const now = Date.now();
  const deadTimeoutMs = MISSED_HEARTBEATS_THRESHOLD * HEARTBEAT_INTERVAL_MS;
  return Array.from(nodesMap.values()).filter(node => {
    return node.status === 'alive' && (now - node.last_seen) <= deadTimeoutMs;
  });
}

// GET /topology - Returns list of registered live nodes
app.get('/topology', (req, res) => {
  return res.json({
    status: 'ok',
    nodes: getLiveNodes()
  });
});

/**
 * Execute periodic failure detection sweep
 */
function checkNodeFailures() {
  const now = Date.now();
  const deadTimeoutMs = MISSED_HEARTBEATS_THRESHOLD * HEARTBEAT_INTERVAL_MS;

  for (const node of nodesMap.values()) {
    if (node.status === 'alive') {
      const elapsed = now - node.last_seen;
      if (elapsed > deadTimeoutMs) {
        node.status = 'dead';
        console.warn(`[Coordinator Failure Detection] Node [${node.node_id}] declared DEAD (No heartbeat for ${elapsed}ms > ${deadTimeoutMs}ms threshold)`);
      }
    }
  }
}

/**
 * Start background failure detection sweep timer
 */
function startFailureDetector() {
  if (sweepTimer) return;
  sweepTimer = setInterval(() => {
    checkNodeFailures();
  }, HEARTBEAT_INTERVAL_MS);

  if (sweepTimer.unref) {
    sweepTimer.unref();
  }
}

/**
 * Stop failure detection sweep timer
 */
function stopFailureDetector() {
  if (sweepTimer) {
    clearInterval(sweepTimer);
    sweepTimer = null;
  }
}

let server = null;
if (require.main === module) {
  startFailureDetector();
  server = app.listen(PORT, () => {
    console.log(`[Coordinator] Running on http://localhost:${PORT} (Heartbeat: ${HEARTBEAT_INTERVAL_MS}ms, Miss Threshold: ${MISSED_HEARTBEATS_THRESHOLD})`);
  });

  const shutdown = () => {
    console.log('[Coordinator] Shutting down...');
    stopFailureDetector();
    if (server) {
      server.close(() => process.exit(0));
    } else {
      process.exit(0);
    }
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = {
  app,
  nodesMap,
  server,
  checkNodeFailures,
  startFailureDetector,
  stopFailureDetector,
  getLiveNodes
};
