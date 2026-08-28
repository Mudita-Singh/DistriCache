const express = require('express');
const http = require('http');
const { URL } = require('url');
const rateLimit = require('express-rate-limit');
const LRUStore = require('./store');
const { ConsistentHashRing } = require('./ring');
const { forwardWriteToReplicas } = require('./replication');
const HeartbeatSender = require('./heartbeat');
const {
  INTERNAL_SECRET,
  authenticateClientMiddleware,
  authenticateInternalMiddleware
} = require('./auth');

const { register, cacheRequestDurationSeconds, repairKeysPulledTotal } = require('./metrics');

const PORT = parseInt(process.env.PORT || '3000', 10);
const HOST = process.env.HOST || 'localhost';
const NODE_ID = process.env.NODE_ID || 'node-1';
const MAX_ITEMS = parseInt(process.env.MAX_ITEMS || '100000', 10);
const COORDINATOR_URL = process.env.COORDINATOR_URL || 'http://localhost:4000';
const VNODES_PER_NODE = parseInt(process.env.VNODES_PER_NODE || '100', 10);
const REPLICATION_FACTOR = parseInt(process.env.REPLICATION_FACTOR || '2', 10);
const HEARTBEAT_INTERVAL_MS = parseInt(process.env.HEARTBEAT_INTERVAL_MS || '1000', 10);
const ENABLE_AUTH = process.env.ENABLE_AUTH !== 'false'; // Enabled by default
const RATE_LIMIT_MAX = parseInt(process.env.RATE_LIMIT_MAX || '1000', 10);
const RATE_LIMIT_WINDOW_MS = parseInt(process.env.RATE_LIMIT_WINDOW_MS || '60000', 10);

const app = express();
app.use(express.json({ limit: '10mb' }));

// Measure HTTP request latency for Prometheus metrics
app.use((req, res, next) => {
  const start = performance.now();
  res.on('finish', () => {
    const durationSec = (performance.now() - start) / 1000;
    const endpoint = req.route ? req.route.path : req.path;
    cacheRequestDurationSeconds.labels(endpoint, req.method).observe(durationSec);
  });
  next();
});

// GET /metrics -> Prometheus text exposition format (Unauthenticated)
app.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  } catch (err) {
    res.status(500).end(err.message);
  }
});

const store = new LRUStore({ maxItems: MAX_ITEMS });
let heartbeatSender = null;

// Cluster ring & node metadata cache for replication target computation
const clusterRing = new ConsistentHashRing({ vnodesPerNode: VNODES_PER_NODE });
const clusterNodesMap = new Map();

// Local node positions
clusterRing.addNode(NODE_ID);
const ringPositions = clusterRing.getPositions(NODE_ID);

// Per-client Rate Limiting Middleware (Keyed by authenticated client_id or IP)
const clientRateLimiter = rateLimit({
  windowMs: RATE_LIMIT_WINDOW_MS,
  max: RATE_LIMIT_MAX,
  standardHeaders: true,
  legacyHeaders: false,
  keyGenerator: (req) => {
    return req.client_id || req.ip || 'anonymous-client';
  },
  handler: (req, res) => {
    res.setHeader('Retry-After', Math.ceil(RATE_LIMIT_WINDOW_MS / 1000));
    return res.status(429).json({
      error: 'Too Many Requests: Rate limit exceeded for this client identity'
    });
  }
});

// Auth middleware wrapper allowing toggle via ENABLE_AUTH=false for benchmarks if requested
const optionalClientAuth = (req, res, next) => {
  if (!ENABLE_AUTH) return next();
  return authenticateClientMiddleware(req, res, next);
};

const optionalInternalAuth = (req, res, next) => {
  if (!ENABLE_AUTH) return next();
  return authenticateInternalMiddleware(req, res, next);
};

/**
 * Fetch topology from Coordinator to update local cluster ring
 */
function refreshClusterTopology() {
  if (!COORDINATOR_URL) return Promise.resolve();

  return new Promise((resolve) => {
    const url = new URL(`${COORDINATOR_URL}/topology`);
    const req = http.request({
      hostname: url.hostname,
      port: url.port,
      path: url.pathname,
      method: 'GET'
    }, (res) => {
      let data = '';
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          try {
            const parsed = JSON.parse(data);
            const liveNodes = parsed.nodes || [];
            const currentIds = new Set(liveNodes.map(n => n.node_id));

            for (const id of clusterNodesMap.keys()) {
              if (!currentIds.has(id)) {
                clusterRing.removeNode(id);
                clusterNodesMap.delete(id);
              }
            }

            for (const node of liveNodes) {
              if (!clusterNodesMap.has(node.node_id)) {
                clusterRing.addNode(node.node_id);
              }
              clusterNodesMap.set(node.node_id, {
                ...node,
                url: `http://${node.host}:${node.port}`
              });
            }
          } catch (e) {}
        }
        resolve();
      });
    });

    req.on('error', () => resolve());
    req.end();
  });
}

// POST /set { key, value, ttl_seconds } -> { success: true }
app.post('/set', optionalClientAuth, clientRateLimiter, async (req, res) => {
  const { key, value, ttl_seconds } = req.body;
  if (!key) {
    return res.status(400).json({ error: 'Missing required field: key' });
  }

  const ttl = ttl_seconds !== undefined && ttl_seconds !== null ? Number(ttl_seconds) : null;
  store.set(key, value, ttl);

  const isReplicated = req.headers['x-replicated'] === 'true';

  if (!isReplicated && REPLICATION_FACTOR > 1) {
    await refreshClusterTopology();
    const replicaNodeIds = clusterRing.getReplicaNodes(key, REPLICATION_FACTOR);
    const replicaNodes = replicaNodeIds
      .map(id => clusterNodesMap.get(id))
      .filter(Boolean);

    forwardWriteToReplicas({
      action: 'set',
      key,
      value,
      ttl_seconds: ttl,
      replicaNodes,
      currentNodeId: NODE_ID
    }).catch(err => {
      console.warn(`[Node ${NODE_ID}] Replication dispatch error:`, err.message);
    });
  }

  return res.json({ success: true, node_id: NODE_ID });
});

// POST /mset { entries: [ { key, value, ttl_seconds } ] } -> { success: true, count, node_id }
app.post('/mset', optionalClientAuth, clientRateLimiter, async (req, res) => {
  const { entries } = req.body;
  if (!Array.isArray(entries) || entries.length === 0) {
    return res.status(400).json({ error: 'Missing or invalid required field: entries (must be non-empty array)' });
  }

  const isReplicated = req.headers['x-replicated'] === 'true';

  for (const entry of entries) {
    if (!entry || !entry.key) continue;
    const ttl = entry.ttl_seconds !== undefined && entry.ttl_seconds !== null ? Number(entry.ttl_seconds) : null;
    store.set(entry.key, entry.value, ttl);
  }

  if (!isReplicated && REPLICATION_FACTOR > 1) {
    await refreshClusterTopology();
    for (const entry of entries) {
      if (!entry || !entry.key) continue;
      const ttl = entry.ttl_seconds !== undefined && entry.ttl_seconds !== null ? Number(entry.ttl_seconds) : null;
      const replicaNodeIds = clusterRing.getReplicaNodes(entry.key, REPLICATION_FACTOR);
      const replicaNodes = replicaNodeIds
        .map(id => clusterNodesMap.get(id))
        .filter(Boolean);

      forwardWriteToReplicas({
        action: 'set',
        key: entry.key,
        value: entry.value,
        ttl_seconds: ttl,
        replicaNodes,
        currentNodeId: NODE_ID
      }).catch(err => {
        console.warn(`[Node ${NODE_ID}] Batch replication dispatch error:`, err.message);
      });
    }
  }

  return res.json({ success: true, count: entries.length, node_id: NODE_ID });
});

// POST /replicate { action, key, value, ttl_seconds, entries } - Internal Node-to-Node Replication (No rate limiting)
app.post('/replicate', optionalInternalAuth, (req, res) => {
  const { action, key, value, ttl_seconds, entries } = req.body;
  if (Array.isArray(entries)) {
    for (const item of entries) {
      if (!item || !item.key) continue;
      const itemAction = item.action || action || 'set';
      if (itemAction === 'set') {
        const ttl = item.ttl_seconds !== undefined && item.ttl_seconds !== null ? Number(item.ttl_seconds) : null;
        store.set(item.key, item.value, ttl);
      } else if (itemAction === 'delete') {
        store.delete(item.key);
      }
    }
    return res.json({ success: true, replicated: true, count: entries.length, node_id: NODE_ID });
  }

  if (!key || !action) {
    return res.status(400).json({ error: 'Missing key or action' });
  }

  if (action === 'set') {
    const ttl = ttl_seconds !== undefined && ttl_seconds !== null ? Number(ttl_seconds) : null;
    store.set(key, value, ttl);
  } else if (action === 'delete') {
    store.delete(key);
  }

  return res.json({ success: true, replicated: true, node_id: NODE_ID });
});

// GET /get/:key -> { value, found: true/false }
app.get('/get/:key', optionalClientAuth, clientRateLimiter, (req, res) => {
  const { key } = req.params;
  const result = store.get(key);
  return res.json({
    value: result.value,
    found: result.found,
    node_id: NODE_ID
  });
});

// POST /mget { keys: string[] } -> { items: [ { key, value, found } ], node_id }
app.post('/mget', optionalClientAuth, clientRateLimiter, (req, res) => {
  const { keys } = req.body;
  if (!Array.isArray(keys)) {
    return res.status(400).json({ error: 'Missing or invalid required field: keys (must be array)' });
  }

  const items = keys.map(key => {
    const result = store.get(key);
    return {
      key,
      value: result.value,
      found: result.found
    };
  });

  return res.json({
    items,
    node_id: NODE_ID
  });
});

// DELETE /delete/:key -> { success: true }
app.delete('/delete/:key', optionalClientAuth, clientRateLimiter, async (req, res) => {
  const { key } = req.params;
  store.delete(key);

  const isReplicated = req.headers['x-replicated'] === 'true';

  if (!isReplicated && REPLICATION_FACTOR > 1) {
    await refreshClusterTopology();
    const replicaNodeIds = clusterRing.getReplicaNodes(key, REPLICATION_FACTOR);
    const replicaNodes = replicaNodeIds
      .map(id => clusterNodesMap.get(id))
      .filter(Boolean);

    forwardWriteToReplicas({
      action: 'delete',
      key,
      replicaNodes,
      currentNodeId: NODE_ID
    }).catch(err => {
      console.warn(`[Node ${NODE_ID}] Replication delete dispatch error:`, err.message);
    });
  }

  return res.json({ success: true, node_id: NODE_ID });
});

// POST /repair { requesting_node_id: string } -> returns entries falling within requesting node's ring ranges
app.post('/repair', optionalInternalAuth, async (req, res) => {
  const requestingNodeId = req.body && req.body.requesting_node_id;
  if (!requestingNodeId) {
    return res.status(400).json({ error: 'Missing required parameter: requesting_node_id' });
  }

  await refreshClusterTopology();

  const now = Date.now();
  const entries = [];

  for (const [key, node] of store.map.entries()) {
    if (store._isExpired(node, now)) continue;
    if (clusterRing.isKeyOwnedByNode(key, requestingNodeId, REPLICATION_FACTOR)) {
      const ttl_seconds = node.expiresAt ? Math.max(1, Math.ceil((node.expiresAt - now) / 1000)) : null;
      entries.push({
        key: node.key,
        value: node.value,
        ttl_seconds,
        expiresAt: node.expiresAt,
        lastModified: node.lastModified
      });
    }
  }

  return res.json({
    success: true,
    count: entries.length,
    entries,
    node_id: NODE_ID
  });
});

// GET /health -> { status, node_id, memory_used, item_count, ring_positions, virtual_nodes_count } (Unauthenticated)
app.get('/health', (req, res) => {
  return res.json({
    status: 'ok',
    node_id: NODE_ID,
    memory_used: store.getMemoryUsed(),
    item_count: store.getItemCount(),
    ring_positions: ringPositions,
    virtual_nodes_count: ringPositions.length
  });
});

/**
 * Execute node repair procedure at startup to backfill missing keys from healthy replica peers using Last-Write-Wins (LWW)
 */
async function performNodeRepair() {
  if (!COORDINATOR_URL) return 0;
  await refreshClusterTopology();

  const peerNodes = Array.from(clusterNodesMap.values()).filter(n => n.node_id !== NODE_ID);
  if (peerNodes.length === 0) return 0;

  let totalRepaired = 0;

  for (const peer of peerNodes) {
    try {
      const payload = JSON.stringify({ requesting_node_id: NODE_ID });
      const target = new URL(`${peer.url}/repair`);

      const resData = await new Promise((resolve, reject) => {
        const req = http.request({
          hostname: target.hostname,
          port: target.port,
          path: target.pathname,
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
            'X-Internal-Secret': INTERNAL_SECRET
          }
        }, (res) => {
          let body = '';
          res.on('data', chunk => { body += chunk; });
          res.on('end', () => {
            if (res.statusCode >= 200 && res.statusCode < 300) {
              try { resolve(JSON.parse(body)); } catch (e) { reject(e); }
            } else {
              reject(new Error(`Peer HTTP ${res.statusCode}: ${body}`));
            }
          });
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
      });

      if (resData && Array.isArray(resData.entries)) {
        for (const entry of resData.entries) {
          if (!entry || !entry.key) continue;
          // Apply Last-Write-Wins (LWW) resolution
          const updated = store.set(entry.key, entry.value, entry.ttl_seconds, entry.lastModified);
          if (updated) {
            totalRepaired++;
          }
        }
      }
    } catch (err) {
      console.warn(`[Node ${NODE_ID}] Failed to repair keys from peer [${peer.node_id}]: ${err.message}`);
    }
  }

  if (totalRepaired > 0) {
    repairKeysPulledTotal.inc(totalRepaired);
    console.log(`[Node ${NODE_ID}] Completed key range repair: backfilled ${totalRepaired} key(s) from peers.`);
  }
  return totalRepaired;
}

/**
 * Register node with Coordinator service via POST /join and start heartbeats
 */
function registerWithCoordinator() {
  if (!COORDINATOR_URL) return;

  const target = new URL(`${COORDINATOR_URL}/join`);
  const payload = JSON.stringify({
    node_id: NODE_ID,
    host: HOST,
    port: PORT
  });

  const options = {
    hostname: target.hostname,
    port: target.port,
    path: target.pathname,
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(payload)
    }
  };

  const req = http.request(options, (res) => {
    let data = '';
    res.on('data', chunk => { data += chunk; });
    res.on('end', async () => {
      if (res.statusCode >= 200 && res.statusCode < 300) {
        console.log(`[Node ${NODE_ID}] Successfully registered with coordinator at ${COORDINATOR_URL}`);
        await refreshClusterTopology();
        await performNodeRepair();

        // Start periodic heartbeat sender
        heartbeatSender = new HeartbeatSender({
          nodeId: NODE_ID,
          coordinatorUrl: COORDINATOR_URL,
          intervalMs: HEARTBEAT_INTERVAL_MS
        });
        heartbeatSender.start();
      } else {
        console.warn(`[Node ${NODE_ID}] Failed to register with coordinator (HTTP ${res.statusCode}): ${data}`);
      }
    });
  });

  req.on('error', (err) => {
    console.warn(`[Node ${NODE_ID}] Coordinator registration error: ${err.message}`);
  });

  req.write(payload);
  req.end();
}

const { getTransportModule, getAgent, TLS_ENABLED, getTlsOptions } = require('./transport');

let server = null;
if (require.main === module) {
  (async () => {
    // 1. Restore local disk snapshot if available
    store.snapshotLoad();

    // 2. Perform key range repair from live peers BEFORE listening to external traffic
    await performNodeRepair();

    // 3. Start listening to external HTTP/HTTPS requests
    if (TLS_ENABLED) {
      const https = require('https');
      const tlsOptions = {
        ...getTlsOptions(),
        requestCert: true
      };
      server = https.createServer(tlsOptions, app).listen(PORT, () => {
        console.log(`DistriCache node [${NODE_ID}] running on https://${HOST}:${PORT} [mTLS Enabled] (Max Items: ${MAX_ITEMS}, Auth: ${ENABLE_AUTH})`);
        registerWithCoordinator();
      });
    } else {
      server = app.listen(PORT, () => {
        console.log(`DistriCache node [${NODE_ID}] running on http://${HOST}:${PORT} (Max Items: ${MAX_ITEMS}, Auth: ${ENABLE_AUTH})`);
        registerWithCoordinator();
      });
    }
  })();

  const shutdown = () => {
    console.log(`Shutting down node [${NODE_ID}]...`);
    if (heartbeatSender) heartbeatSender.stop();
    store.stopSweep();
    store.stopSnapshotTimer();
    try {
      store.snapshotSave();
      console.log(`[Node ${NODE_ID}] Final snapshot saved on shutdown.`);
    } catch (err) {
      console.warn(`[Node ${NODE_ID}] Shutdown snapshot error:`, err.message);
    }
    if (server) {
      server.close(() => process.exit(0));
    } else {
      process.exit(0);
    }
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { app, store, server, ringPositions, performNodeRepair };
