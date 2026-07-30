const http = require('http');
const { URL } = require('url');
const RingClient = require('./ring_client');

class CacheClient {
  /**
   * @param {Object} options
   * @param {string} [options.coordinatorUrl='http://localhost:4000']
   * @param {number} [options.pollIntervalMs=5000]
   */
  constructor({
    coordinatorUrl = 'http://localhost:4000',
    pollIntervalMs = 5000
  } = {}) {
    this.ringClient = new RingClient({ coordinatorUrl, pollIntervalMs });
  }

  /**
   * Initialize client by fetching initial cluster topology
   */
  async init() {
    await this.ringClient.fetchTopology();
    this.ringClient.startPolling();
  }

  /**
   * Helper to perform HTTP request to target cache node
   * @private
   */
  _httpRequest(method, nodeUrl, path, body = null) {
    return new Promise((resolve, reject) => {
      const target = new URL(nodeUrl);
      const payload = body ? JSON.stringify(body) : null;

      const options = {
        hostname: target.hostname,
        port: target.port,
        path: path,
        method: method,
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
      if (payload) req.write(payload);
      req.end();
    });
  }

  /**
   * Resolve target node for key, throwing error if no node is available
   * @private
   */
  _targetNode(key) {
    const node = this.ringClient.getNodeForKey(key);
    if (!node) {
      throw new Error(`No available node found in topology for key: ${key}`);
    }
    return node;
  }

  /**
   * Set key-value pair on the responsible node
   * @param {string} key 
   * @param {any} value 
   * @param {number|null} [ttlSeconds=null] 
   * @returns {Promise<{ success: boolean }>}
   */
  async set(key, value, ttlSeconds = null) {
    const node = this._targetNode(key);
    return await this._httpRequest('POST', node.url, '/set', {
      key,
      value,
      ttl_seconds: ttlSeconds
    });
  }

  /**
   * Get value for key from responsible node
   * @param {string} key 
   * @returns {Promise<{ value: any, found: boolean }>}
   */
  async get(key) {
    const node = this._targetNode(key);
    return await this._httpRequest('GET', node.url, `/get/${encodeURIComponent(key)}`);
  }

  /**
   * Delete key from responsible node
   * @param {string} key 
   * @returns {Promise<{ success: boolean }>}
   */
  async delete(key) {
    const node = this._targetNode(key);
    return await this._httpRequest('DELETE', node.url, `/delete/${encodeURIComponent(key)}`);
  }

  /**
   * Close client and stop topology polling
   */
  close() {
    this.ringClient.stopPolling();
  }
}

module.exports = CacheClient;
