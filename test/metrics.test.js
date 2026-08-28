const express = require('express');
const http = require('http');
const { app: coordinatorApp } = require('../coordinator/coordinator');
const LRUStore = require('../node/store');
const { register, cacheHitsTotal, cacheMissesTotal } = require('../node/metrics');

function httpGetRaw(urlStr) {
  return new Promise((resolve, reject) => {
    const url = new URL(urlStr);
    const req = http.request({
      hostname: url.hostname,
      port: url.port,
      path: url.pathname + url.search,
      method: 'GET'
    }, (res) => {
      let data = '';
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => {
        resolve({ statusCode: res.statusCode, headers: res.headers, body: data });
      });
    });
    req.on('error', reject);
    req.end();
  });
}

describe('Prometheus Metrics Unit Tests', () => {
  let coordinatorServer;
  let nodeApp, nodeServer, store;

  const COORDINATOR_PORT = 4007;
  const NODE_PORT = 3121;
  const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;
  const NODE_URL = `http://localhost:${NODE_PORT}`;

  beforeAll((done) => {
    coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT, () => {
      nodeApp = express();
      nodeApp.use(express.json());
      store = new LRUStore({ maxItems: 1000, enableSweep: false });

      nodeApp.get('/metrics', async (req, res) => {
        res.set('Content-Type', register.contentType);
        res.end(await register.metrics());
      });

      nodeApp.get('/get/:key', (req, res) => {
        const result = store.get(req.params.key);
        res.json(result);
      });

      nodeApp.post('/set', (req, res) => {
        const { key, value } = req.body;
        store.set(key, value);
        res.json({ success: true });
      });

      nodeServer = nodeApp.listen(NODE_PORT, () => {
        setTimeout(done, 200);
      });
    });
  });

  afterAll((done) => {
    if (nodeServer && nodeServer.listening) nodeServer.close();
    if (coordinatorServer && coordinatorServer.listening) coordinatorServer.close(done);
    else done();
  });

  test('GET /metrics on coordinator should return valid Prometheus exposition text and cluster_nodes_alive gauge', async () => {
    const res = await httpGetRaw(`${COORDINATOR_URL}/metrics`);
    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toContain('text/plain');
    expect(res.body).toContain('cluster_nodes_alive');
  });

  test('GET /metrics on node should return Prometheus format and track hit/miss counters', async () => {
    // 1. Initial metrics check
    let res = await httpGetRaw(`${NODE_URL}/metrics`);
    expect(res.statusCode).toBe(200);
    expect(res.body).toContain('cache_hits_total');
    expect(res.body).toContain('cache_misses_total');

    // 2. Perform a GET miss for nonexistent key
    await httpGetRaw(`${NODE_URL}/get/missing_key_xyz`);

    let metricsText = (await httpGetRaw(`${NODE_URL}/metrics`)).body;
    expect(metricsText).toMatch(/cache_misses_total\s+[1-9]\d*/);

    // 3. Perform a SET followed by a GET hit
    const http = require('http');
    const payload = JSON.stringify({ key: 'metric_key_1', value: 'hello' });
    await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: NODE_PORT,
        path: '/set',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length }
      }, resolve);
      req.write(payload);
      req.end();
    });

    await httpGetRaw(`${NODE_URL}/get/metric_key_1`);

    metricsText = (await httpGetRaw(`${NODE_URL}/metrics`)).body;
    expect(metricsText).toMatch(/cache_hits_total\s+[1-9]\d*/);
  });
});
