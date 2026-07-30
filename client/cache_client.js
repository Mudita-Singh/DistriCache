const http = require('http');
const { URL } = require('url');
const RingClient = require('./ring_client');

class CacheClient {
  /**
   * @param {Object} options
   * @param {string} [options.coordinatorUrl='http://localhost:4000']
   * @param {number} [options.pollIntervalMs=5000]
   * @param {number} [options.replicationFactor=2]
   * @param {number} [options.requestTimeoutMs=500]
   */
  constructor({
    coordinatorUrl = 'http://localhost:4000',
    pollIntervalMs = 5000,
    replicationFactor = 2,
    requestTimeoutMs = 500
  } = {}) {
    this.ringClient = new RingClient({ coordinatorUrl, pollIntervalMs });
    this.replicationFactor = replicationFactor;
    this.requestTimeoutMs = requestTimeoutMs;
  }

  /**
   * Initialize client by fetching initial cluster topology
   */
  async init() {
    await this.ringClient.fetchTopology();
    this.ringClient.startPolling();
  }

  /**
   * Helper to perform HTTP request to target cache node with strict timeout
   * @private
   */
  _httpRequest(method, nodeUrl, path, body = null, timeoutMs = 500) {
    return new Promise((resolve, reject) => {
      const target = new URL(nodeUrl);
      const payload = body ? JSON.stringify(body) : null;

      const options = {
        hostname: target.hostname,
        port: target.port,
        path: path,
        method: method,
        timeout: timeoutMs,
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'application/json'
        }
      };

      if (payload) {
        options.headers['Content-Length'] = Buffer.byteLength(payload);
      }

      const req = http.request(options, (res) => {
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
            reject(new Error(`Node HTTP ${res.statusCode}: ${data}`));
          }
        });
      });

      req.on('error', err => reject(err));
      req.on('timeout', () => {
        req.destroy(new Error(`Request timed out after ${timeoutMs}ms`));
      });

      if (payload) req.write(payload);
      req.end();
    });
  }

  /**
   * Set key-value pair on the primary responsible node
   * @param {string} key 
   * @param {any} value 
   * @param {number|null} [ttlSeconds=null] 
   * @returns {Promise<{ success: boolean }>}
   */
  async set(key, value, ttlSeconds = null) {
    const node = this.ringClient.getNodeForKey(key);
    if (!node) {
      throw new Error(`No available node found in topology for key: ${key}`);
    }
    return await this._httpRequest('POST', node.url, '/set', {
      key,
      value,
      ttl_seconds: ttlSeconds
    }, this.requestTimeoutMs);
  }

  /**
   * Get value for key from primary node, falling back to replica nodes if primary fails
   * @param {string} key 
   * @returns {Promise<{ value: any, found: boolean, servedBy: string, failover: boolean }>}
   */
  async get(key) {
    const replicaNodes = this.ringClient.getReplicaNodesForKey(key, this.replicationFactor);
    if (replicaNodes.length === 0) {
      throw new Error(`No available nodes found in topology for key: ${key}`);
    }

    let lastError = null;

    for (let i = 0; i < replicaNodes.length; i++) {
      const node = replicaNodes[i];
      const isFailover = i > 0;

      try {
        const res = await this._httpRequest(
          'GET',
          node.url,
          `/get/${encodeURIComponent(key)}`,
          null,
          this.requestTimeoutMs
        );

        if (isFailover) {
          console.log(`[CacheClient Failover] Key '${key}' successfully served by REPLICA node [${node.node_id}] (Primary failed)`);
        }

        return {
          ...res,
          servedBy: node.node_id,
          failover: isFailover
        };
      } catch (err) {
        lastError = err;
        console.warn(`[CacheClient Failover Notice] Node [${node.node_id}] unreachable for GET '${key}': ${err.message}. Retrying next replica...`);
      }
    }

    throw new Error(`All replica nodes failed for GET key '${key}'. Last error: ${lastError ? lastError.message : 'Unknown'}`);
  }

  /**
   * Delete key from primary node
   * @param {string} key 
   * @returns {Promise<{ success: boolean }>}
   */
  async delete(key) {
    const node = this.ringClient.getNodeForKey(key);
    if (!node) {
      throw new Error(`No available node found in topology for key: ${key}`);
    }
    return await this._httpRequest('DELETE', node.url, `/delete/${encodeURIComponent(key)}`, null, this.requestTimeoutMs);
  }

  /**
   * Close client and stop topology polling
   */
  close() {
    this.ringClient.stopPolling();
  }
}

module.exports = CacheClient;
