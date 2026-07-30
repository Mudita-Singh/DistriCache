const express = require('express');
const { app: coordinatorApp } = require('../coordinator/coordinator');
const LRUStore = require('../node/store');
const CacheClient = require('../client/cache_client');

describe('CacheClient End-to-End Routing & Failover Unit Tests', () => {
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
      // Helper to create Express Cache Node app with replication handler
      function createNodeApp(nodeId, port, otherPort) {
        const app = express();
        app.use(express.json());
        const store = new LRUStore({ maxItems: 1000, enableSweep: false });

        app.post('/set', (req, res) => {
          const { key, value, ttl_seconds } = req.body;
          store.set(key, value, ttl_seconds);

          // Forward to replica if client request
          if (req.headers['x-replicated'] !== 'true') {
            const http = require('http');
            const payload = JSON.stringify({ action: 'set', key, value, ttl_seconds });
            const r = http.request({
              hostname: 'localhost',
              port: otherPort,
              path: '/replicate',
              method: 'POST',
              headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length, 'X-Replicated': 'true' }
            });
            r.on('error', () => {});
            r.write(payload);
            r.end();
          }

          res.json({ success: true, handledBy: nodeId });
        });

        app.post('/replicate', (req, res) => {
          const { action, key, value, ttl_seconds } = req.body;
          if (action === 'set') store.set(key, value, ttl_seconds);
          res.json({ success: true, replicated: true, handledBy: nodeId });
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
          const http = require('http');
          const payload = JSON.stringify({ node_id: nodeId, host: 'localhost', port });
          const r = http.request({
            hostname: 'localhost',
            port: COORDINATOR_PORT,
            path: '/join',
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length }
          });
          r.write(payload);
          r.end();
        });

        return { server, store };
      }

      const res1 = createNodeApp('node-1', NODE1_PORT, NODE2_PORT);
      node1Server = res1.server;
      store1 = res1.store;

      const res2 = createNodeApp('node-2', NODE2_PORT, NODE1_PORT);
      node2Server = res2.server;
      store2 = res2.store;

      setTimeout(done, 300);
    });
  });

  afterAll((done) => {
    if (client) client.close();
    if (node1Server && node1Server.listening) node1Server.close();
    if (node2Server && node2Server.listening) node2Server.close();
    if (coordinatorServer && coordinatorServer.listening) coordinatorServer.close(done);
    else done();
  });

  test('client should initialize topology and route set/get/delete to correct owning node', async () => {
    client = new CacheClient({ coordinatorUrl: COORDINATOR_URL, pollIntervalMs: 1000, requestTimeoutMs: 300 });
    await client.init();

    expect(client.ringClient.nodesMap.size).toBe(2);

    const testKeys = ['alpha', 'beta', 'gamma', 'delta'];

    for (const key of testKeys) {
      const targetNode = client.ringClient.getNodeForKey(key);
      expect(targetNode).not.toBeNull();

      const setRes = await client.set(key, `val_${key}`);
      expect(setRes.success).toBe(true);

      const getRes = await client.get(key);
      expect(getRes.found).toBe(true);
      expect(getRes.value).toBe(`val_${key}`);

      const delRes = await client.delete(key);
      expect(delRes.success).toBe(true);

      const resAfterDel = await client.get(key);
      expect(resAfterDel.found).toBe(false);
    }
  });

  test('client should failover to replica node when primary node crashes', async () => {
    // Find key whose primary owner is guaranteed to be node-1
    let testKey = null;
    for (let i = 0; i < 100; i++) {
      const candidate = `key_candidate_${i}`;
      if (client.ringClient.getNodeForKey(candidate)?.node_id === 'node-1') {
        testKey = candidate;
        break;
      }
    }

    expect(testKey).not.toBeNull();
    expect(client.ringClient.getNodeForKey(testKey).node_id).toBe('node-1');

    // Write key via client (primary node-1 handles write and replicates to node-2)
    await client.set(testKey, 'failover_data_123');

    // Give asynchronous replication a brief moment to finish
    await new Promise(r => setTimeout(r, 100));

    // Verify key exists on both store1 (primary) and store2 (replica)
    expect(store1.get(testKey).found).toBe(true);
    expect(store2.get(testKey).found).toBe(true);

    // Simulate primary node crash (close node1Server)
    await new Promise(resolve => node1Server.close(resolve));

    // Execute client GET - primary node-1 is down, client must automatically failover to node-2 replica!
    const getRes = await client.get(testKey);

    expect(getRes.found).toBe(true);
    expect(getRes.value).toBe('failover_data_123');
    expect(getRes.failover).toBe(true);
    expect(getRes.servedBy).toBe('node-2');
  });
});
