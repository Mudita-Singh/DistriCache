const express = require('express');
const http = require('http');
const { URL } = require('url');
const LRUStore = require('./store');
const { ConsistentHashRing } = require('./ring');
const { forwardWriteToReplicas } = require('./replication');
const HeartbeatSender = require('./heartbeat');

const PORT = parseInt(process.env.PORT || '3000', 10);
const HOST = process.env.HOST || 'localhost';
const NODE_ID = process.env.NODE_ID || 'node-1';
const MAX_ITEMS = parseInt(process.env.MAX_ITEMS || '100000', 10);
const COORDINATOR_URL = process.env.COORDINATOR_URL || 'http://localhost:4000';
const VNODES_PER_NODE = parseInt(process.env.VNODES_PER_NODE || '100', 10);
const REPLICATION_FACTOR = parseInt(process.env.REPLICATION_FACTOR || '2', 10);
const HEARTBEAT_INTERVAL_MS = parseInt(process.env.HEARTBEAT_INTERVAL_MS || '1000', 10);

const app = express();
app.use(express.json({ limit: '10mb' }));

const store = new LRUStore({ maxItems: MAX_ITEMS });
let heartbeatSender = null;

// Cluster ring & node metadata cache for replication target computation
const clusterRing = new ConsistentHashRing({ vnodesPerNode: VNODES_PER_NODE });
const clusterNodesMap = new Map();

// Local node positions
clusterRing.addNode(NODE_ID);
const ringPositions = clusterRing.getPositions(NODE_ID);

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
app.post('/set', async (req, res) => {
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

// POST /replicate { action, key, value, ttl_seconds }
app.post('/replicate', (req, res) => {
  const { action, key, value, ttl_seconds } = req.body;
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
app.get('/get/:key', (req, res) => {
  const { key } = req.params;
  const result = store.get(key);
  return res.json({
    value: result.value,
    found: result.found,
    node_id: NODE_ID
  });
});

// DELETE /delete/:key -> { success: true }
app.delete('/delete/:key', async (req, res) => {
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

// GET /health -> { status, node_id, memory_used, item_count, ring_positions, virtual_nodes_count }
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
    res.on('end', () => {
      if (res.statusCode >= 200 && res.statusCode < 300) {
        console.log(`[Node ${NODE_ID}] Successfully registered with coordinator at ${COORDINATOR_URL}`);
        refreshClusterTopology();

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

let server = null;
if (require.main === module) {
  server = app.listen(PORT, () => {
    console.log(`DistriCache node [${NODE_ID}] running on http://${HOST}:${PORT} (Max Items: ${MAX_ITEMS})`);
    registerWithCoordinator();
  });

  const shutdown = () => {
    console.log(`Shutting down node [${NODE_ID}]...`);
    if (heartbeatSender) heartbeatSender.stop();
    store.stopSweep();
    if (server) {
      server.close(() => process.exit(0));
    } else {
      process.exit(0);
    }
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { app, store, server, ringPositions };
