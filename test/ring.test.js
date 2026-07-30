const { ConsistentHashRing } = require('../node/ring');

describe('Consistent Hash Ring Unit Tests', () => {

  test('should correctly add and remove nodes on the ring', () => {
    const ring = new ConsistentHashRing({ vnodesPerNode: 50 });

    ring.addNode('node-1');
    expect(ring.getNodes()).toEqual(['node-1']);
    expect(ring.getVnodeCount()).toBe(50);

    ring.addNode('node-2');
    expect(ring.getNodes()).toEqual(['node-1', 'node-2']);
    expect(ring.getVnodeCount()).toBe(100);

    ring.removeNode('node-1');
    expect(ring.getNodes()).toEqual(['node-2']);
    expect(ring.getVnodeCount()).toBe(50);
  });

  test('should return correct positions for virtual nodes', () => {
    const ring = new ConsistentHashRing({ vnodesPerNode: 100 });
    ring.addNode('node-A');

    const positions = ring.getPositions('node-A');
    expect(positions.length).toBe(100);
    positions.forEach(pos => {
      expect(typeof pos).toBe('number');
      expect(pos).toBeGreaterThanOrEqual(0);
    });
  });

  test('virtual nodes improve key distribution vs single point per node (distribution proof)', () => {
    const nodeIds = ['node-1', 'node-2', 'node-3'];
    const totalKeys = 10000;
    const testKeys = Array.from({ length: totalKeys }, (_, i) => `user_session_key_${i * 37 + 13}`);

    // 1. Ring WITHOUT virtual nodes (1 point per physical node)
    const ringWithoutVnodes = new ConsistentHashRing({ vnodesPerNode: 1 });
    nodeIds.forEach(id => ringWithoutVnodes.addNode(id));

    const distWithout = { 'node-1': 0, 'node-2': 0, 'node-3': 0 };
    testKeys.forEach(key => {
      const owner = ringWithoutVnodes.findNode(key);
      distWithout[owner]++;
    });

    // 2. Ring WITH virtual nodes (100 points per physical node)
    const ringWithVnodes = new ConsistentHashRing({ vnodesPerNode: 100 });
    nodeIds.forEach(id => ringWithVnodes.addNode(id));

    const distWith = { 'node-1': 0, 'node-2': 0, 'node-3': 0 };
    testKeys.forEach(key => {
      const owner = ringWithVnodes.findNode(key);
      distWith[owner]++;
    });

    // Compute standard deviation for both distributions
    function computeStdDev(dist, count, total) {
      const expected = total / count;
      const variance = Object.values(dist).reduce((acc, val) => acc + Math.pow(val - expected, 2), 0) / count;
      return Math.sqrt(variance);
    }

    const stdDevWithout = computeStdDev(distWithout, 3, totalKeys);
    const stdDevWith = computeStdDev(distWith, 3, totalKeys);

    console.log('\n--- Consistent Hash Ring Distribution Comparison (10,000 Keys across 3 Nodes) ---');
    console.log('Mode                       | node-1     | node-2     | node-3     | Std Deviation');
    console.log('----------------------------------------------------------------------------------');
    console.log(`WITHOUT Virtual Nodes (1)  | ${String(distWithout['node-1']).padStart(10)} | ${String(distWithout['node-2']).padStart(10)} | ${String(distWithout['node-3']).padStart(10)} | ${stdDevWithout.toFixed(2).padStart(13)}`);
    console.log(`WITH Virtual Nodes (100)   | ${String(distWith['node-1']).padStart(10)} | ${String(distWith['node-2']).padStart(10)} | ${String(distWith['node-3']).padStart(10)} | ${stdDevWith.toFixed(2).padStart(13)}`);
    console.log('----------------------------------------------------------------------------------\n');

    // Assert that virtual nodes produce significantly better balance (lower standard deviation)
    expect(stdDevWith).toBeLessThan(stdDevWithout);
    expect(stdDevWithout / stdDevWith).toBeGreaterThan(2.0); // At least 2x reduction in imbalance
  });
});
