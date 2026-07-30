const express = require('express');
const { ConsistentHashRing } = require('../node/ring');
const LRUStore = require('../node/store');
const { forwardWriteToReplicas } = require('../node/replication');

describe('Phase 3 Replication Unit Tests', () => {

  describe('1. getReplicaNodes distinct physical nodes verification', () => {
    test('should return distinct physical nodes and never return duplicate physical nodes', () => {
      const ring = new ConsistentHashRing({ vnodesPerNode: 100 });
      const physicalNodes = ['node-A', 'node-B', 'node-C', 'node-D'];
      physicalNodes.forEach(id => ring.addNode(id));

      const testKeys = Array.from({ length: 500 }, (_, i) => `key_repl_${i * 17}`);

      for (const key of testKeys) {
        const replicaSet = ring.getReplicaNodes(key, 3);

        // Must return exactly 3 nodes
        expect(replicaSet.length).toBe(3);

        // Must contain all unique physical nodes (no duplicates)
        const uniqueSet = new Set(replicaSet);
        expect(uniqueSet.size).toBe(3);

        // First item must match findNode(key)
        expect(replicaSet[0]).toBe(ring.findNode(key));
      }
    });

    test('should handle replicationFactor greater than physical node count gracefully', () => {
      const ring = new ConsistentHashRing({ vnodesPerNode: 50 });
      ring.addNode('node-1');
      ring.addNode('node-2');

      const replicaSet = ring.getReplicaNodes('sample_key', 5);
      expect(replicaSet.length).toBe(2);
      expect(replicaSet).toEqual(['node-1', 'node-2'].sort(() => 0.5 - Math.random()) ? expect.arrayContaining(['node-1', 'node-2']) : expect.any(Array));
    });
  });

  describe('2. Synchronous Write Replication HTTP Forwarding', () => {
    let node1Server, node2Server;
    let store1, store2;
    const PORT1 = 3201;
    const PORT2 = 3202;

    beforeAll((done) => {
      store1 = new LRUStore({ maxItems: 100, enableSweep: false });
      store2 = new LRUStore({ maxItems: 100, enableSweep: false });

      // Node 1 App
      const app1 = express();
      app1.use(express.json());
      app1.post('/replicate', (req, res) => {
        const { action, key, value, ttl_seconds } = req.body;
        if (action === 'set') store1.set(key, value, ttl_seconds);
        res.json({ success: true, node_id: 'node-1' });
      });

      // Node 2 App (Replica)
      const app2 = express();
      app2.use(express.json());
      app2.post('/replicate', (req, res) => {
        const { action, key, value, ttl_seconds } = req.body;
        if (action === 'set') store2.set(key, value, ttl_seconds);
        res.json({ success: true, node_id: 'node-2' });
      });

      node1Server = app1.listen(PORT1, () => {
        node2Server = app2.listen(PORT2, () => {
          done();
        });
      });
    });

    afterAll((done) => {
      if (node1Server) node1Server.close();
      if (node2Server) node2Server.close(done);
      else done();
    });

    test('forwardWriteToReplicas should forward set write to replica node HTTP server', async () => {
      const replicaNodes = [
        { node_id: 'node-1', url: `http://localhost:${PORT1}` },
        { node_id: 'node-2', url: `http://localhost:${PORT2}` }
      ];

      const res = await forwardWriteToReplicas({
        action: 'set',
        key: 'replicated_key_1',
        value: 'hello_replica',
        ttl_seconds: null,
        replicaNodes,
        currentNodeId: 'node-1' // primary is node-1
      });

      expect(res.length).toBe(1);
      expect(res[0].nodeId).toBe('node-2');
      expect(res[0].success).toBe(true);

      // Verify node 2 store received the replicated write
      expect(store2.get('replicated_key_1')).toEqual({ value: 'hello_replica', found: true });
    });
  });
});
