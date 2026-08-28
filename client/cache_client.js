const { URL } = require('url');
const RingClient = require('./ring_client');
const { getTransportModule } = require('../node/transport');

class CacheClient {
  /**
   * @param {Object} options
   * @param {string} [options.coordinatorUrl='http://localhost:4000']
   * @param {number} [options.pollIntervalMs=5000]
   * @param {number} [options.replicationFactor=2]
   * @param {number} [options.requestTimeoutMs=500]
   * @param {string} [options.token=null] - Pre-issued JWT auth token
   * @param {string} [options.clientId='client-app-1'] - Client identifier used for token generation & rate-limiting
   */
  constructor({
    coordinatorUrl = 'http://localhost:4000',
    pollIntervalMs = 5000,
    replicationFactor = 2,
    requestTimeoutMs = 500,
    token = null,
    clientId = 'client-app-1'
  } = {}) {
    this.ringClient = new RingClient({ coordinatorUrl, pollIntervalMs });
    this.replicationFactor = replicationFactor;
    this.requestTimeoutMs = requestTimeoutMs;
    this.token = token;
    this.clientId = clientId;
  }

  /**
   * Fetch JWT authentication token from Coordinator if not already provided
   * @private
   */
  async _fetchAuthToken() {
    return new Promise((resolve, reject) => {
      const target = new URL(`${this.ringClient.coordinatorUrl}/auth/token`);
      const payload = JSON.stringify({ client_id: this.clientId });
      const transport = getTransportModule(this.ringClient.coordinatorUrl);

      const req = transport.request({
        hostname: target.hostname,
        port: target.port,
        path: target.pathname,
        method: 'POST',
        agent: this.ringClient.agent,
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload)
        }
      }, (res) => {
        let data = '';
        res.on('data', chunk => { data += chunk; });
        res.on('end', () => {
          if (res.statusCode >= 200 && res.statusCode < 300) {
            try {
              const parsed = JSON.parse(data);
              resolve(parsed.token);
            } catch (e) {
              reject(e);
            }
          } else {
            reject(new Error(`Coordinator auth HTTP ${res.statusCode}: ${data}`));
          }
        });
      });

      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  }

  /**
   * Initialize client by obtaining auth token and fetching initial cluster topology
   */
  async init() {
    if (!this.token) {
      try {
        this.token = await this._fetchAuthToken();
      } catch (err) {
        console.warn(`[CacheClient] Unable to obtain token from coordinator (${err.message}). Proceeding without token.`);
      }
    }
    await this.ringClient.fetchTopology();
    this.ringClient.startPolling();
  }

  /**
   * Helper to perform HTTP request to target cache node with strict timeout and Authorization header
   * @private
   */
  _httpRequest(method, nodeUrl, path, body = null, timeoutMs = 500) {
    return new Promise((resolve, reject) => {
      const target = new URL(nodeUrl);
      const payload = body ? JSON.stringify(body) : null;

      const headers = {
        'Content-Type': 'application/json',
        'Accept': 'application/json'
      };

      if (this.token) {
        headers['Authorization'] = `Bearer ${this.token}`;
      }

      if (payload) {
        headers['Content-Length'] = Buffer.byteLength(payload);
      }

      const options = {
        hostname: target.hostname,
        port: target.port,
        path: path,
        method: method,
        timeout: timeoutMs,
        agent: this.ringClient.agent,
        headers
      };

      const req = getTransportModule(nodeUrl).request(options, (res) => {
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
            const err = new Error(`Node HTTP ${res.statusCode}: ${data}`);
            err.statusCode = res.statusCode;
            err.headers = res.headers;
            reject(err);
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
   * Set multiple key-value pairs efficiently by grouping entries per primary physical node.
   * @param {Array<{ key: string, value: any, ttl_seconds?: number, ttlSeconds?: number }>} entries 
   * @returns {Promise<{ success: boolean, count: number }>}
   */
  async mset(entries) {
    if (!Array.isArray(entries) || entries.length === 0) {
      return { success: true, count: 0 };
    }

    const nodeGroups = new Map();

    for (const rawEntry of entries) {
      if (!rawEntry || !rawEntry.key) continue;
      const ttl = rawEntry.ttl_seconds !== undefined ? rawEntry.ttl_seconds : (rawEntry.ttlSeconds !== undefined ? rawEntry.ttlSeconds : null);
      const entry = { key: rawEntry.key, value: rawEntry.value, ttl_seconds: ttl };
      const node = this.ringClient.getNodeForKey(entry.key);
      if (!node) {
        throw new Error(`No available node found in topology for key: ${entry.key}`);
      }
      if (!nodeGroups.has(node.url)) {
        nodeGroups.set(node.url, { node, entries: [] });
      }
      nodeGroups.get(node.url).entries.push(entry);
    }

    const promises = Array.from(nodeGroups.values()).map(async ({ node, entries: groupEntries }) => {
      return await this._httpRequest('POST', node.url, '/mset', { entries: groupEntries }, this.requestTimeoutMs);
    });

    await Promise.all(promises);
    return { success: true, count: entries.length };
  }

  /**
   * Get values for multiple keys efficiently by grouping keys per physical node.
   * Falls back to single-key get for individual key retries if a node batch fails.
   * @param {string[]} keys 
   * @returns {Promise<Array<{ key: string, value: any, found: boolean, servedBy?: string, failover?: boolean }>>}
   */
  async mget(keys) {
    if (!Array.isArray(keys) || keys.length === 0) return [];

    const nodeGroups = new Map();
    const unmappedKeys = [];

    for (const key of keys) {
      const node = this.ringClient.getNodeForKey(key);
      if (!node) {
        unmappedKeys.push(key);
        continue;
      }
      if (!nodeGroups.has(node.url)) {
        nodeGroups.set(node.url, { node, keys: [] });
      }
      nodeGroups.get(node.url).keys.push(key);
    }

    const resultMap = new Map();
    for (const key of unmappedKeys) {
      resultMap.set(key, { key, value: null, found: false });
    }

    const promises = Array.from(nodeGroups.values()).map(async ({ node, keys: groupKeys }) => {
      try {
        const res = await this._httpRequest('POST', node.url, '/mget', { keys: groupKeys }, this.requestTimeoutMs);
        if (res && Array.isArray(res.items)) {
          for (const item of res.items) {
            resultMap.set(item.key, {
              ...item,
              servedBy: node.node_id,
              failover: false
            });
          }
        }
      } catch (err) {
        console.warn(`[CacheClient mget Notice] Batch mget failed on primary node [${node.node_id}]: ${err.message}. Retrying individual keys via failover...`);
        for (const key of groupKeys) {
          try {
            const singleRes = await this.get(key);
            resultMap.set(key, {
              key,
              value: singleRes.value,
              found: singleRes.found,
              servedBy: singleRes.servedBy,
              failover: singleRes.failover
            });
          } catch (singleErr) {
            resultMap.set(key, { key, value: null, found: false });
          }
        }
      }
    });

    await Promise.all(promises);
    return keys.map(key => resultMap.get(key) || { key, value: null, found: false });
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
    if (this.ringClient.agent && typeof this.ringClient.agent.destroy === 'function') {
      this.ringClient.agent.destroy();
    }
  }
}

module.exports = CacheClient;
