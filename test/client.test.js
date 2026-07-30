const express = require('express');
const { app: coordinatorApp } = require('../coordinator/coordinator');
const LRUStore = require('../node/store');
const CacheClient = require('../client/cache_client');

describe('CacheClient End-to-End Routing Unit Tests', () => {
  let coordinatorServer;
  let node1Server, node2Server;
  let store1, store2;
  let client;

  const COORDINATOR_PORT = 4005;
  const NODE1_PORT = 3101;
  const NODE2_PORT = 3102;
  const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;

  beforeAll((done) => {
    // 1. Start Coordinator Server
    coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT, () => {
      // 2. Helper to create Express Cache Node app
      function createNodeApp(nodeId, port) {
        const app = express();
        app.use(express.json());
        const store = new LRUStore({ maxItems: 1000, enableSweep: false });

        app.post('/set', (req, res) => {
          const { key, value, ttl_seconds } = req.body;
          store.set(key, value, ttl_seconds);
          res.json({ success: true, handledBy: nodeId });
        });

        app.get('/get/:key', (req, res) => {
          const result = store.get(req.params.key);
          res.json({ ...result, handledBy: nodeId });
        });

        app.delete('/delete/:key', (req, res) => {
          const success = store.delete(req.params.key);
          res.json({ success, handledBy: nodeId });
        });

        const server = app.listen(port, () => {
          // Register with coordinator
          const http = require('http');
          const payload = JSON.stringify({ node_id: nodeId, host: 'localhost', port });
          const req = http.request({
            hostname: 'localhost',
            port: COORDINATOR_PORT,
            path: '/join',
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length }
          });
          req.write(payload);
          req.end();
        });

        return { server, store };
      }

      const res1 = createNodeApp('node-1', NODE1_PORT);
      node1Server = res1.server;
      store1 = res1.store;

      const res2 = createNodeApp('node-2', NODE2_PORT);
      node2Server = res2.server;
      store2 = res2.store;

      // Allow servers to register
      setTimeout(done, 300);
    });
  });

  afterAll((done) => {
    if (client) client.close();
    if (node1Server) node1Server.close();
    if (node2Server) node2Server.close();
    if (coordinatorServer) coordinatorServer.close(done);
    else done();
  });

  test('client should initialize topology and route set/get/delete to correct owning node', async () => {
    client = new CacheClient({ coordinatorUrl: COORDINATOR_URL, pollIntervalMs: 1000 });
    await client.init();

    // Verify ring client discovered both nodes
    expect(client.ringClient.nodesMap.size).toBe(2);

    const testKeys = ['alpha', 'beta', 'gamma', 'delta', 'epsilon', 'zeta'];

    for (const key of testKeys) {
      const targetNode = client.ringClient.getNodeForKey(key);
      expect(targetNode).not.toBeNull();

      // Perform set via client
      const setRes = await client.set(key, `val_${key}`);
      expect(setRes.success).toBe(true);

      // Perform get via client
      const getRes = await client.get(key);
      expect(getRes.found).toBe(true);
      expect(getRes.value).toBe(`val_${key}`);
      expect(getRes.handledBy).toBe(targetNode.node_id);

      // Verify the value was actually stored on the specific target node store, and NOT on the other
      if (targetNode.node_id === 'node-1') {
        expect(store1.get(key).found).toBe(true);
        expect(store2.get(key).found).toBe(false);
      } else {
        expect(store2.get(key).found).toBe(true);
        expect(store1.get(key).found).toBe(false);
      }

      // Perform delete via client
      const delRes = await client.delete(key);
      expect(delRes.success).toBe(true);

      const resAfterDel = await client.get(key);
      expect(resAfterDel.found).toBe(false);
    }
  });
});
