const express = require('express');
const { app: coordinatorApp } = require('../coordinator/coordinator');
const LRUStore = require('../node/store');
const CacheClient = require('../client/cache_client');

describe('Batch API (mset/mget) and Keep-Alive Connection Reuse Unit Tests', () => {
  let coordinatorServer;
  let node1Server, node2Server;
  let store1, store2;
  let client;

  const COORDINATOR_PORT = 4006;
  const NODE1_PORT = 3111;
  const NODE2_PORT = 3112;
  const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;

  beforeAll((done) => {
    coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT, () => {
      function createNodeApp(nodeId, port, otherPort) {
        const app = express();
        app.use(express.json());
        const store = new LRUStore({ maxItems: 1000, enableSweep: false });

        app.post('/set', (req, res) => {
          const { key, value, ttl_seconds } = req.body;
          store.set(key, value, ttl_seconds);
          res.json({ success: true, handledBy: nodeId });
        });

        app.post('/mset', (req, res) => {
          const { entries } = req.body;
          if (Array.isArray(entries)) {
            for (const item of entries) {
              if (item && item.key) {
                store.set(item.key, item.value, item.ttl_seconds);
              }
            }
          }
          res.json({ success: true, count: entries ? entries.length : 0, handledBy: nodeId });
        });

        app.get('/get/:key', (req, res) => {
          const result = store.get(req.params.key);
          res.json({ ...result, handledBy: nodeId });
        });

        app.post('/mget', (req, res) => {
          const { keys } = req.body;
          const items = Array.isArray(keys) ? keys.map(key => {
            const r = store.get(key);
            return { key, value: r.value, found: r.found };
          }) : [];
          res.json({ items, handledBy: nodeId });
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

  test('client should perform mset and mget across multiple nodes with order preservation', async () => {
    client = new CacheClient({ coordinatorUrl: COORDINATOR_URL, pollIntervalMs: 1000, requestTimeoutMs: 300 });
    await client.init();

    expect(client.ringClient.nodesMap.size).toBe(2);

    const entries = [
      { key: 'batch_key_1', value: 'val1' },
      { key: 'batch_key_2', value: 'val2' },
      { key: 'batch_key_3', value: 'val3' },
      { key: 'batch_key_4', value: 'val4' },
      { key: 'batch_key_5', value: 'val5' }
    ];

    const msetRes = await client.mset(entries);
    expect(msetRes.success).toBe(true);
    expect(msetRes.count).toBe(5);

    const keys = entries.map(e => e.key);
    const mgetRes = await client.mget(keys);

    expect(mgetRes.length).toBe(5);
    for (let i = 0; i < entries.length; i++) {
      expect(mgetRes[i].key).toBe(entries[i].key);
      expect(mgetRes[i].value).toBe(entries[i].value);
      expect(mgetRes[i].found).toBe(true);
    }
  });

  test('client keep-alive agent should reuse sockets', () => {
    expect(client.ringClient.agent).toBeDefined();
    expect(client.ringClient.agent.keepAlive).toBe(true);
    expect(client.ringClient.agent.maxSockets).toBe(50);
  });
});
