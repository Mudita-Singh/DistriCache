const express = require('express');
const LRUStore = require('./store');

const PORT = parseInt(process.env.PORT || '3000', 10);
const NODE_ID = process.env.NODE_ID || 'node-1';
const MAX_ITEMS = parseInt(process.env.MAX_ITEMS || '100000', 10);

const app = express();
app.use(express.json({ limit: '10mb' }));

const store = new LRUStore({ maxItems: MAX_ITEMS });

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

// GET /health -> { status, node_id, memory_used, item_count }
app.get('/health', (req, res) => {
  return res.json({
    status: 'ok',
    node_id: NODE_ID,
    memory_used: store.getMemoryUsed(),
    item_count: store.getItemCount()
  });
});

let server = null;
if (require.main === module) {
  server = app.listen(PORT, () => {
    console.log(`DistriCache node [${NODE_ID}] running on http://localhost:${PORT} (Max Items: ${MAX_ITEMS})`);
  });

  // Graceful shutdown handling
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

module.exports = { app, store, server };
