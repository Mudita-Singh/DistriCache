const { URL } = require('url');
const { getTransportModule, getAgent } = require('./transport');

class HeartbeatSender {
  /**
   * @param {Object} options
   * @param {string} options.nodeId - ID of physical node sending heartbeats
   * @param {string} [options.coordinatorUrl='http://localhost:4000']
   * @param {number} [options.intervalMs=1000] - Heartbeat emission frequency in ms
   */
  constructor({ nodeId, coordinatorUrl = 'http://localhost:4000', intervalMs = 1000 } = {}) {
    if (!nodeId) throw new Error('HeartbeatSender requires a valid nodeId');
    this.nodeId = nodeId;
    this.coordinatorUrl = coordinatorUrl;
    this.intervalMs = intervalMs;
    this.timer = null;
  }

  /**
   * Send single heartbeat HTTP request to Coordinator
   * @returns {Promise<{ success: boolean }>}
   */
  sendHeartbeat() {
    return new Promise((resolve, reject) => {
      const target = new URL(`${this.coordinatorUrl}/heartbeat`);
      const payload = JSON.stringify({ node_id: this.nodeId });
      const transport = getTransportModule(this.coordinatorUrl);
      const agent = getAgent(this.coordinatorUrl.startsWith('https://'));

      const req = transport.request({
        hostname: target.hostname,
        port: target.port,
        path: target.pathname,
        method: 'POST',
        timeout: 800,
        agent,
        headers: {
          'Content-Type': 'application/json',
          'Content-Length': Buffer.byteLength(payload)
        }
      }, (res) => {
        let body = '';
        res.on('data', chunk => { body += chunk; });
        res.on('end', () => {
          if (res.statusCode >= 200 && res.statusCode < 300) {
            resolve({ success: true });
          } else {
            reject(new Error(`Coordinator HTTP ${res.statusCode}: ${body}`));
          }
        });
      });

      req.on('error', err => reject(err));
      req.on('timeout', () => {
        req.destroy(new Error('Heartbeat request timed out'));
      });

      req.write(payload);
      req.end();
    });
  }

  /**
   * Start sending periodic heartbeats
   */
  start() {
    if (this.timer) return;
    
    // Send immediate initial heartbeat
    this.sendHeartbeat().catch(err => {
      console.warn(`[Node ${this.nodeId}] Initial heartbeat warning: ${err.message}`);
    });

    this.timer = setInterval(() => {
      this.sendHeartbeat().catch(err => {
        console.warn(`[Node ${this.nodeId}] Heartbeat warning: ${err.message}`);
      });
    }, this.intervalMs);

    if (this.timer.unref) {
      this.timer.unref();
    }
  }

  /**
   * Stop sending heartbeats
   */
  stop() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}

module.exports = HeartbeatSender;
