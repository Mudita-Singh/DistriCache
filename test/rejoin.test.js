const express = require('express');
const http = require('http');
const { app: coordinatorApp, checkNodeFailures } = require('../coordinator/coordinator');
const LRUStore = require('../node/store');
const { ConsistentHashRing } = require('../node/ring');
const CacheClient = require('../client/cache_client');

function postJson(urlStr, payload) {
  return new Promise((resolve, reject) => {
    const url = new URL(urlStr);
    const body = JSON.stringify(payload);
    const req = http.request({
      hostname: url.hostname,
      port: url.port,
      path: url.pathname,
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body)
      }
    }, (res) => {
      let data = '';
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          resolve(JSON.parse(data));
        } else {
          reject(new Error(`HTTP ${res.statusCode}: ${data}`));
        }
      });
    });
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

describe('Node Rejoin, Epoch Tracking & Key Range Repair Unit Tests', () => {
  let coordinatorServer;
  let node1Server, node2Server;
  let store1, store2;
  let ring;

  const COORDINATOR_PORT = 4008;
  const NODE1_PORT = 3131;
  const NODE2_PORT = 3132;
  const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;

  beforeAll((done) => {
    ring = new ConsistentHashRing({ vnodesPerNode: 100 });
    ring.addNode('node-1');
    ring.addNode('node-2');

    coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT, () => {
      // Create Node 1 App
      const app1 = express();
      app1.use(express.json());
      store1 = new LRUStore({ maxItems: 1000, enableSweep: false });

      app1.post('/set', (req, res) => {
        const { key, value, ttl_seconds } = req.body;
        store1.set(key, value, ttl_seconds);
        res.json({ success: true, node_id: 'node-1' });
      });

      app1.get('/get/:key', (req, res) => {
        const result = store1.get(req.params.key);
        res.json({ ...result, node_id: 'node-1' });
      });

      app1.post('/repair', (req, res) => {
        const requestingNodeId = req.body.requesting_node_id;
        const entries = [];
        for (const [key, node] of store1.map.entries()) {
          if (ring.isKeyOwnedByNode(key, requestingNodeId, 2)) {
            entries.push({ key: node.key, value: node.value, expiresAt: node.expiresAt, lastModified: node.lastModified });
          }
        }
        res.json({ success: true, count: entries.length, entries });
      });

      node1Server = app1.listen(NODE1_PORT);

      // Create Node 2 App
      const app2 = express();
      app2.use(express.json());
      store2 = new LRUStore({ maxItems: 1000, enableSweep: false });

      app2.post('/set', (req, res) => {
        const { key, value, ttl_seconds } = req.body;
        store2.set(key, value, ttl_seconds);
        res.json({ success: true, node_id: 'node-2' });
      });

      app2.get('/get/:key', (req, res) => {
        const result = store2.get(req.params.key);
        res.json({ ...result, node_id: 'node-2' });
      });

      app2.post('/repair', (req, res) => {
        const requestingNodeId = req.body.requesting_node_id;
        const entries = [];
        for (const [key, node] of store2.map.entries()) {
          if (ring.isKeyOwnedByNode(key, requestingNodeId, 2)) {
            entries.push({ key: node.key, value: node.value, expiresAt: node.expiresAt, lastModified: node.lastModified });
          }
        }
        res.json({ success: true, count: entries.length, entries });
      });

      node2Server = app2.listen(NODE2_PORT, done);
    });
  });

  afterAll((done) => {
    if (node1Server && node1Server.listening) node1Server.close();
    if (node2Server && node2Server.listening) node2Server.close();
    if (coordinatorServer && coordinatorServer.listening) coordinatorServer.close(done);
    else done();
  });

  test('node rejoin should increment epoch and repair owned key ranges from replica peer', async () => {
    // 1. Initial join for node-1 and node-2
    const join1 = await postJson(`${COORDINATOR_URL}/join`, { node_id: 'node-1', host: 'localhost', port: NODE1_PORT });
    const join2 = await postJson(`${COORDINATOR_URL}/join`, { node_id: 'node-2', host: 'localhost', port: NODE2_PORT });

    expect(join1.epoch).toBe(1);
    expect(join2.epoch).toBe(1);

    // 2. Simulate node-1 death in coordinator
    const node1Obj = require('../coordinator/coordinator').nodesMap.get('node-1');
    node1Obj.last_seen = Date.now() - 5000;
    checkNodeFailures();
    expect(node1Obj.status).toBe('dead');

    // 3. Write keys to node-2 while node-1 is dead (simulating replica receiving writes)
    const testKeys = ['rejoin_key_a', 'rejoin_key_b', 'rejoin_key_c'];
    for (const key of testKeys) {
      store2.set(key, `value_for_${key}`);
    }

    // 4. Node 1 restarts & calls POST /join again (rejoins cluster)
    const rejoin1 = await postJson(`${COORDINATOR_URL}/join`, { node_id: 'node-1', host: 'localhost', port: NODE1_PORT });

    // Epoch MUST increment to 2 on rejoin
    expect(rejoin1.epoch).toBe(2);

    // 5. Node 1 executes POST /repair on node-2 peer
    const repairRes = await postJson(`http://localhost:${NODE2_PORT}/repair`, { requesting_node_id: 'node-1' });

    expect(repairRes.success).toBe(true);
    expect(repairRes.entries.length).toBeGreaterThan(0);

    // Apply repaired keys into store1 with Last-Write-Wins
    for (const entry of repairRes.entries) {
      store1.set(entry.key, entry.value, entry.ttl_seconds, entry.lastModified);
    }

    // 6. Assert node-1's data matches node-2's data post-repair
    for (const key of testKeys) {
      if (ring.isKeyOwnedByNode(key, 'node-1', 2)) {
        expect(store1.get(key).found).toBe(true);
        expect(store1.get(key).value).toBe(`value_for_${key}`);
      }
    }
  });

  test('rejoining node with stale local data should keep newer value from peer via Last-Write-Wins', async () => {
    const lwwKey = 'lww_conflict_key';
    const oldTimestamp = Date.now() - 10000;
    const newTimestamp = Date.now();

    // Rejoining node has stale local data (old timestamp)
    store1.set(lwwKey, 'stale_value_old', null, oldTimestamp);

    // Peer node has newer data for the same key (new timestamp)
    store2.set(lwwKey, 'fresh_value_new', null, newTimestamp);

    // Node 1 pulls repair entries from peer Node 2
    const repairRes = await postJson(`http://localhost:${NODE2_PORT}/repair`, { requesting_node_id: 'node-1' });

    for (const entry of repairRes.entries) {
      if (entry.key === lwwKey) {
        store1.set(entry.key, entry.value, entry.ttl_seconds, entry.lastModified);
      }
    }

    // Verify repair kept the newer value from peer
    expect(store1.get(lwwKey).found).toBe(true);
    expect(store1.get(lwwKey).value).toBe('fresh_value_new');

    // Vice versa: if local node had newer data, older peer entry should be ignored
    const newestLocalTimestamp = Date.now() + 5000;
    store1.set(lwwKey, 'newest_local_value', null, newestLocalTimestamp);

    const oldPeerEntry = { key: lwwKey, value: 'older_peer_value', lastModified: newTimestamp };
    store1.set(oldPeerEntry.key, oldPeerEntry.value, null, oldPeerEntry.lastModified);

    expect(store1.get(lwwKey).value).toBe('newest_local_value');
  });
});
