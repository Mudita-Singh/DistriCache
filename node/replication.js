const { URL } = require('url');
const { INTERNAL_SECRET } = require('./auth');
const { replicationLagSeconds } = require('./metrics');
const { getTransportModule, getAgent } = require('./transport');

/**
 * Design Decision: Write Availability vs Strict Replication Consistency
 * ----------------------------------------------------------------------
 * In DistriCache Phase 3+, when a primary node processes a write operation (`set` 
 * or `delete`), it applies the write to its local store first and then 
 * synchronously forwards the write to designated replica nodes via `POST /replicate`.
 * 
 * IF A REPLICA WRITE FAILS (e.g. replica node is down, unreachable, or times out):
 * The primary write STILL SUCCEEDS and returns success to the client while logging 
 * a replica failure warning.
 * 
 * RATIONALE & JUSTIFICATION:
 * This design favors High Availability (AP model in the CAP theorem, similar to 
 * Amazon Dynamo / Apache Cassandra default write modes). If a single replica node 
 * crashes, blocking primary writes would convert a single-node failure into a 
 * cluster-wide write outage. By completing the primary write and logging replica 
 * status, client writes remain fast and available. Client-side read failover handles 
 * reading from available live nodes in the replica set.
 */

function sendReplicationRequest(replicaUrl, payload) {
  const start = performance.now();
  return new Promise((resolve, reject) => {
    const target = new URL(`${replicaUrl}/replicate`);
    const data = JSON.stringify(payload);
    const transport = getTransportModule(replicaUrl);
    const agent = getAgent(replicaUrl.startsWith('https://'));

    const req = transport.request({
      hostname: target.hostname,
      port: target.port,
      path: target.pathname,
      method: 'POST',
      timeout: 1000,
      agent,
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(data),
        'X-Replicated': 'true',
        'X-Internal-Secret': INTERNAL_SECRET
      }
    }, (res) => {
      let body = '';
      res.on('data', chunk => { body += chunk; });
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          const durationSec = (performance.now() - start) / 1000;
          replicationLagSeconds.observe(durationSec);
          resolve({ success: true, statusCode: res.statusCode });
        } else {
          reject(new Error(`Replica HTTP ${res.statusCode}: ${body}`));
        }
      });
    });

    req.on('error', err => reject(err));
    req.on('timeout', () => {
      req.destroy(new Error('Replication request timed out (1000ms)'));
    });

    req.write(data);
    req.end();
  });
}

/**
 * Synchronously forward a write operation to all replica nodes in the key's replica set
 * @param {Object} options
 * @param {string} options.action - 'set' or 'delete'
 * @param {string} options.key - Cache key
 * @param {any} [options.value=null] - Cache value
 * @param {number|null} [options.ttl_seconds=null] - TTL in seconds
 * @param {Array<{ node_id: string, url: string }>} options.replicaNodes - Replica nodes array
 * @param {string} options.currentNodeId - ID of physical node executing primary write
 * @returns {Promise<Array<{ nodeId: string, success: boolean, error?: string }>>}
 */
async function forwardWriteToReplicas({ action, key, value = null, ttl_seconds = null, replicaNodes = [], currentNodeId }) {
  const targets = replicaNodes.filter(n => n.node_id !== currentNodeId);
  if (targets.length === 0) {
    return [];
  }

  const payload = { action, key, value, ttl_seconds };

  const results = await Promise.allSettled(
    targets.map(async (replica) => {
      try {
        await sendReplicationRequest(replica.url, payload);
        return { nodeId: replica.node_id, success: true };
      } catch (err) {
        console.warn(`[Replication Warning] Failed to replicate ${action} '${key}' to replica [${replica.node_id}]: ${err.message}`);
        return { nodeId: replica.node_id, success: false, error: err.message };
      }
    })
  );

  return results.map(r => r.status === 'fulfilled' ? r.value : { success: false, error: r.reason });
}

module.exports = {
  forwardWriteToReplicas,
  sendReplicationRequest
};
