const express = require('express');
const { generateToken } = require('../node/auth');
const { register, clusterNodesAlive, nodeRejoinTotal } = require('../node/metrics');

const PORT = parseInt(process.env.PORT || '4000', 10);
const HEARTBEAT_INTERVAL_MS = parseInt(process.env.HEARTBEAT_INTERVAL_MS || '1000', 10);
const MISSED_HEARTBEATS_THRESHOLD = parseInt(process.env.MISSED_HEARTBEATS_THRESHOLD || '3', 10);

const app = express();
app.use(express.json());

// In-memory membership tracking: Map<node_id, { node_id, host, port, registered_at, last_seen, status, epoch }>
const nodesMap = new Map();
let sweepTimer = null;

// GET /metrics - Prometheus metrics text exposition format
app.get('/metrics', async (req, res) => {
  try {
    clusterNodesAlive.set(getLiveNodes().length);
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  } catch (err) {
    res.status(500).end(err.message);
  }
});

// POST /auth/token - Client obtains signed JWT token
app.post('/auth/token', (req, res) => {
  const clientId = (req.body && req.body.client_id) || 'client-default';
  try {
    const token = generateToken(clientId, '24h');
    return res.json({
      success: true,
      client_id: clientId,
      token,
      expires_in: '24h'
    });
  } catch (err) {
    return res.status(500).json({ error: `Failed to issue token: ${err.message}` });
  }
});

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
  
  let epoch = existing ? (existing.epoch || 1) : 1;
  if (wasDead) {
    epoch += 1;
    nodeRejoinTotal.inc();
  }

  const nodeInfo = {
    node_id: String(node_id),
    host: String(host),
    port: Number(port),
    registered_at: existing ? existing.registered_at : new Date().toISOString(),
    last_seen: now,
    status: 'alive',
    epoch
  };

  nodesMap.set(node_id, nodeInfo);

  if (wasDead) {
    console.log(`[Coordinator] Node REJOINED cluster: ${node_id} (${host}:${port}) [Epoch: ${epoch}]`);
  } else {
    console.log(`[Coordinator] Node joined cluster: ${node_id} (${host}:${port}) [Epoch: ${epoch}]. Total live: ${getLiveNodes().length}`);
  }

  return res.json({
    success: true,
    node_id: node_id,
    epoch: epoch,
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
  const live = Array.from(nodesMap.values()).filter(node => {
    return node.status === 'alive' && (now - node.last_seen) <= deadTimeoutMs;
  });
  clusterNodesAlive.set(live.length);
  return live;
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

const TLS_ENABLED = process.env.TLS_ENABLED === 'true';

let server = null;
if (require.main === module) {
  startFailureDetector();
  if (TLS_ENABLED) {
    const https = require('https');
    const fs = require('fs');
    const path = require('path');
    const caPath = process.env.CA_CERT_PATH || path.join(__dirname, '../certs/ca.crt');
    const certPath = process.env.SERVER_CERT_PATH || path.join(__dirname, '../certs/coordinator.crt');
    const keyPath = process.env.SERVER_KEY_PATH || path.join(__dirname, '../certs/coordinator.key');

    const tlsOptions = {
      key: fs.readFileSync(keyPath),
      cert: fs.readFileSync(certPath),
      ca: fs.readFileSync(caPath),
      requestCert: true,
      rejectUnauthorized: process.env.TLS_REJECT_UNAUTHORIZED !== 'false'
    };

    server = https.createServer(tlsOptions, app).listen(PORT, () => {
      console.log(`[Coordinator] Running on https://localhost:${PORT} [mTLS Enabled] (Heartbeat: ${HEARTBEAT_INTERVAL_MS}ms)`);
    });
  } else {
    server = app.listen(PORT, () => {
      console.log(`[Coordinator] Running on http://localhost:${PORT} (Heartbeat: ${HEARTBEAT_INTERVAL_MS}ms, Miss Threshold: ${MISSED_HEARTBEATS_THRESHOLD})`);
    });
  }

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
