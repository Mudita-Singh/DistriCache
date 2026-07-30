const { ConsistentHashRing } = require('../node/ring');

function runRebalanceBenchmark({ totalKeys = 10000, vnodesPerNode = 100 } = {}) {
  console.log(`================================================================`);
  console.log(` DistriCache Consistent Hashing Rebalance Benchmark`);
  console.log(` Keys evaluated:    ${totalKeys.toLocaleString()}`);
  console.log(` Virtual Nodes/Node:${vnodesPerNode}`);
  console.log(` Scaling transition: 3 Nodes -> 4 Nodes`);
  console.log(`================================================================\n`);

  // Generate 10,000 representative keys
  const keys = Array.from({ length: totalKeys }, (_, i) => `cache_key_user_${i * 104729 + 7}`);

  // 1. Initial ring with 3 physical nodes
  const ringInitial = new ConsistentHashRing({ vnodesPerNode });
  const initialNodes = ['node-1', 'node-2', 'node-3'];
  initialNodes.forEach(nodeId => ringInitial.addNode(nodeId));

  const initialMapping = new Map();
  const initialCounts = { 'node-1': 0, 'node-2': 0, 'node-3': 0 };

  for (const key of keys) {
    const owner = ringInitial.findNode(key);
    initialMapping.set(key, owner);
    initialCounts[owner]++;
  }

  console.log(`[+] Initial 3-Node Distribution:`);
  Object.entries(initialCounts).forEach(([node, count]) => {
    const pct = ((count / totalKeys) * 100).toFixed(2);
    console.log(`    - ${node}: ${count.toLocaleString()} keys (${pct}%)`);
  });

  // 2. Add 4th physical node to the ring
  const ringUpdated = new ConsistentHashRing({ vnodesPerNode });
  const updatedNodes = ['node-1', 'node-2', 'node-3', 'node-4'];
  updatedNodes.forEach(nodeId => ringUpdated.addNode(nodeId));

  const updatedMapping = new Map();
  const updatedCounts = { 'node-1': 0, 'node-2': 0, 'node-3': 0, 'node-4': 0 };

  let rebalancedCount = 0;
  for (const key of keys) {
    const newOwner = ringUpdated.findNode(key);
    const oldOwner = initialMapping.get(key);
    updatedMapping.set(key, newOwner);
    updatedCounts[newOwner]++;

    if (newOwner !== oldOwner) {
      rebalancedCount++;
    }
  }

  const rebalancePct = ((rebalancedCount / totalKeys) * 100).toFixed(2);
  const theoreticalMinPct = ((1 / updatedNodes.length) * 100).toFixed(2); // 25.00%

  console.log(`\n[+] Updated 4-Node Distribution (after adding node-4):`);
  Object.entries(updatedCounts).forEach(([node, count]) => {
    const pct = ((count / totalKeys) * 100).toFixed(2);
    console.log(`    - ${node}: ${count.toLocaleString()} keys (${pct}%)`);
  });

  console.log(`\n================================================================`);
  console.log(` Rebalance Benchmark Summary`);
  console.log(` Total Keys:            ${totalKeys.toLocaleString()}`);
  console.log(` Rebalanced Keys:       ${rebalancedCount.toLocaleString()}`);
  console.log(` Measured Rebalance %:  ${rebalancePct}%`);
  console.log(` Theoretical Target:    ~${theoreticalMinPct}% (1/N_new)`);
  console.log(`================================================================\n`);

  // Verify rebalance percentage lands close to 25% (20% - 30%)
  const numericPct = parseFloat(rebalancePct);
  if (numericPct >= 20.0 && numericPct <= 30.0) {
    console.log(`[SUCCESS] Rebalance ratio is ${rebalancePct}%, which matches consistent hashing expectation (~25%)!`);
  } else {
    console.error(`[ERROR] Rebalance ratio is ${rebalancePct}%, which is outside expected range (20-30%).`);
    process.exit(1);
  }

  return { rebalancedCount, rebalancePct };
}

if (require.main === module) {
  runRebalanceBenchmark();
}

module.exports = runRebalanceBenchmark;
