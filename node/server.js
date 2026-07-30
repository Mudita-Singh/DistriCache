const express = require('express');
const http = require('http');
const { URL } = require('url');
const LRUStore = require('./store');
const { ConsistentHashRing } = require('./ring');

const PORT = parseInt(process.env.PORT || '3000', 10);
const HOST = process.env.HOST || 'localhost';
const NODE_ID = process.env.NODE_ID || 'node-1';
const MAX_ITEMS = parseInt(process.env.MAX_ITEMS || '100000', 10);
const COORDINATOR_URL = process.env.COORDINATOR_URL || 'http://localhost:4000';
const VNODES_PER_NODE = parseInt(process.env.VNODES_PER_NODE || '100', 10);

const app = express();
app.use(express.json({ limit: '10mb' }));

const store = new LRUStore({ maxItems: MAX_ITEMS });

// Local ring instance to calculate node's own virtual ring positions
const nodeRing = new ConsistentHashRing({ vnodesPerNode: VNODES_PER_NODE });
nodeRing.addNode(NODE_ID);
const ringPositions = nodeRing.getPositions(NODE_ID);

// POST /set { key, value, ttl_seconds } -> { success: true }
app.post('/set', (req, res) => {
  const { key, value, ttl_seconds } = req.body;
  if (!key) {
    return res.status(400).json({ error: 'Missing required field: key' });
  }

  const ttl = ttl_seconds !== undefined && ttl_seconds !== null ? Number(ttl_seconds) : null;
  store.set(key, value, ttl);
  return res.json({ success: true });
});

// GET /get/:key -> { value, found: true/false }
app.get('/get/:key', (req, res) => {
  const { key } = req.params;
  const result = store.get(key);
  return res.json({
    value: result.value,
    found: result.found
  });
});

// DELETE /delete/:key -> { success: true }
app.delete('/delete/:key', (req, res) => {
  const { key } = req.params;
  store.delete(key);
  return res.json({ success: true });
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
 * Register node with Coordinator service via POST /join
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
