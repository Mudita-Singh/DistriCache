const { URL } = require('url');
const { ConsistentHashRing } = require('../node/ring');
const { getTransportModule, getAgent } = require('../node/transport');

class RingClient {
  /**
   * @param {Object} options
   * @param {string} [options.coordinatorUrl='http://localhost:4000']
   * @param {number} [options.pollIntervalMs=5000]
   * @param {number} [options.vnodesPerNode=100]
   */
  constructor({
    coordinatorUrl = 'http://localhost:4000',
    pollIntervalMs = 5000,
    vnodesPerNode = 100,
    agent = null
  } = {}) {
    this.coordinatorUrl = coordinatorUrl;
    this.pollIntervalMs = pollIntervalMs;
    this.ring = new ConsistentHashRing({ vnodesPerNode });
    
    // Persistent Keep-Alive Agent for socket reuse
    this.agent = agent || getAgent(coordinatorUrl.startsWith('https://'));
    
    // Map<node_id, { node_id, host, port, url }>
    this.nodesMap = new Map();
    this.pollTimer = null;
  }

  /**
   * Helper to perform HTTP GET request
   * @private
   */
  _httpGet(urlStr) {
    return new Promise((resolve, reject) => {
      const url = new URL(urlStr);
      const transport = getTransportModule(urlStr);
      const req = transport.request({
        hostname: url.hostname,
        port: url.port,
        path: url.pathname + url.search,
        method: 'GET',
        agent: this.agent,
        headers: { 'Accept': 'application/json' }
      }, (res) => {
        let data = '';
        res.on('data', chunk => { data += chunk; });
        res.on('end', () => {
          if (res.statusCode >= 200 && res.statusCode < 300) {
            try {
              resolve(JSON.parse(data));
            } catch (e) {
              reject(e);
            }
          } else {
            reject(new Error(`HTTP ${res.statusCode}: ${data}`));
          }
        });
      });

      req.on('error', err => reject(err));
      req.end();
    });
  }

  /**
   * Fetch current topology from Coordinator and synchronize local ring
   * @returns {Promise<Array>} Array of current nodes
   */
  async fetchTopology() {
    const data = await this._httpGet(`${this.coordinatorUrl}/topology`);
    const liveNodes = data.nodes || [];
    const currentLiveIds = new Set(liveNodes.map(n => n.node_id));

    // Remove nodes that are no longer in topology
    for (const nodeId of this.nodesMap.keys()) {
      if (!currentLiveIds.has(nodeId)) {
        this.ring.removeNode(nodeId);
        this.nodesMap.delete(nodeId);
      }
    }

    // Add new nodes
    for (const node of liveNodes) {
      if (!this.nodesMap.has(node.node_id)) {
        const url = `http://${node.host}:${node.port}`;
        this.nodesMap.set(node.node_id, { ...node, url });
        this.ring.addNode(node.node_id);
      }
    }

    return Array.from(this.nodesMap.values());
  }

  /**
   * Start polling coordinator periodically
   */
  startPolling() {
    if (this.pollTimer) return;
    this.pollTimer = setInterval(() => {
      this.fetchTopology().catch(err => {
        console.error('[RingClient] Topology refresh failed:', err.message);
      });
    }, this.pollIntervalMs);

    if (this.pollTimer.unref) {
      this.pollTimer.unref();
    }
  }

  /**
   * Stop background polling
   */
  stopPolling() {
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
  }

  /**
   * Locate the primary target node responsible for a key
   * @param {string} key 
   * @returns {{ node_id: string, host: string, port: number, url: string } | null}
   */
  getNodeForKey(key) {
    const targetNodeId = this.ring.findNode(key);
    if (!targetNodeId) return null;
    return this.nodesMap.get(targetNodeId) || null;
  }

  /**
   * Get primary owner PLUS replica nodes for a key
   * @param {string} key 
   * @param {number} [replicationFactor=2] 
   * @returns {Array<{ node_id: string, host: string, port: number, url: string }>}
   */
  getReplicaNodesForKey(key, replicationFactor = 2) {
    const nodeIds = this.ring.getReplicaNodes(key, replicationFactor);
    return nodeIds
      .map(id => this.nodesMap.get(id))
      .filter(Boolean);
  }
}

module.exports = RingClient;
