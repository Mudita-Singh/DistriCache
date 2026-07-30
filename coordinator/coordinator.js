const express = require('express');

const PORT = parseInt(process.env.PORT || '4000', 10);
const app = express();
app.use(express.json());

// In-memory membership list: Map<node_id, { node_id, host, port, registered_at }>
const nodesMap = new Map();

// POST /join - Node registers itself { node_id, host, port }
app.post('/join', (req, res) => {
  const { node_id, host, port } = req.body;
  if (!node_id || !host || !port) {
    return res.status(400).json({
      error: 'Missing required parameters: node_id, host, port'
    });
  }

  const nodeInfo = {
    node_id: String(node_id),
    host: String(host),
    port: Number(port),
    registered_at: new Date().toISOString()
  };

  nodesMap.set(node_id, nodeInfo);
  console.log(`[Coordinator] Node joined: ${node_id} (${host}:${port}). Total nodes: ${nodesMap.size}`);

  return res.json({
    success: true,
    node_id: node_id,
    nodes: Array.from(nodesMap.values())
  });
});

// GET /topology - Returns list of registered live nodes
app.get('/topology', (req, res) => {
  return res.json({
    status: 'ok',
    nodes: Array.from(nodesMap.values())
  });
});

let server = null;
if (require.main === module) {
  server = app.listen(PORT, () => {
    console.log(`[Coordinator] Running on http://localhost:${PORT}`);
  });

  const shutdown = () => {
    console.log('[Coordinator] Shutting down...');
    if (server) {
      server.close(() => process.exit(0));
    } else {
      process.exit(0);
    }
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { app, nodesMap, server };
