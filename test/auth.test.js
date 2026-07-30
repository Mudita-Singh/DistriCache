const express = require('express');
const { generateToken } = require('../node/auth');
const LRUStore = require('../node/store');
const {
  INTERNAL_SECRET,
  authenticateClientMiddleware,
  authenticateInternalMiddleware
} = require('../node/auth');

describe('JWT & Internal Authentication Unit Tests', () => {
  let server;
  let store;
  const PORT = 4020;
  const validToken = generateToken('client-test-1', '1h');
  const expiredToken = generateToken('client-test-expired', '-1s');

  beforeAll((done) => {
    store = new LRUStore({ maxItems: 10, enableSweep: false });
    const app = express();
    app.use(express.json());

    // Protected client routes
    app.post('/set', authenticateClientMiddleware, (req, res) => {
      const { key, value } = req.body;
      store.set(key, value);
      res.json({ success: true, client_id: req.client_id });
    });

    app.get('/get/:key', authenticateClientMiddleware, (req, res) => {
      const result = store.get(req.params.key);
      res.json({ ...result, client_id: req.client_id });
    });

    // Protected internal route
    app.post('/replicate', authenticateInternalMiddleware, (req, res) => {
      const { key, value } = req.body;
      store.set(key, value);
      res.json({ success: true, replicated: true });
    });

    // Unauthenticated public route
    app.get('/health', (req, res) => {
      res.json({ status: 'ok' });
    });

    server = app.listen(PORT, done);
  });

  afterAll((done) => {
    if (server) server.close(done);
    else done();
  });

  test('valid JWT token should allow client access to /set and /get', async () => {
    const http = require('http');

    // 1. SET with valid token
    const setPayload = JSON.stringify({ key: 'auth_key_1', value: 'auth_val_1' });
    const setRes = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/set',
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Authorization': `Bearer ${validToken}`,
          'Content-Length': setPayload.length
        }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.write(setPayload);
      req.end();
    });

    expect(setRes.status).toBe(200);
    expect(setRes.data.success).toBe(true);
    expect(setRes.data.client_id).toBe('client-test-1');

    // 2. GET with valid token
    const getRes = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/get/auth_key_1',
        method: 'GET',
        headers: { 'Authorization': `Bearer ${validToken}` }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.end();
    });

    expect(getRes.status).toBe(200);
    expect(getRes.data.value).toBe('auth_val_1');
  });

  test('missing or invalid token should return 401 Unauthorized', async () => {
    const http = require('http');

    // Missing token
    const resMissing = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/get/auth_key_1',
        method: 'GET'
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.end();
    });

    expect(resMissing.status).toBe(401);
    expect(resMissing.data.error).toContain('Unauthorized');

    // Invalid token
    const resInvalid = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/get/auth_key_1',
        method: 'GET',
        headers: { 'Authorization': 'Bearer fake-bogus-token-xyz' }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.end();
    });

    expect(resInvalid.status).toBe(401);
    expect(resInvalid.data.error).toContain('Unauthorized');
  });

  test('expired JWT token should return 401 Unauthorized', async () => {
    const http = require('http');

    const resExpired = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/get/auth_key_1',
        method: 'GET',
        headers: { 'Authorization': `Bearer ${expiredToken}` }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.end();
    });

    expect(resExpired.status).toBe(401);
    expect(resExpired.data.error).toContain('Unauthorized');
  });

  test('/health endpoint should be accessible without authentication', async () => {
    const http = require('http');

    const resHealth = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/health',
        method: 'GET'
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.end();
    });

    expect(resHealth.status).toBe(200);
    expect(resHealth.data.status).toBe('ok');
  });

  test('/replicate should require X-Internal-Secret header', async () => {
    const http = require('http');
    const payload = JSON.stringify({ key: 'repl_k', value: 'repl_v' });

    // Missing secret
    const resNoSecret = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/replicate',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Content-Length': payload.length }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.write(payload);
      req.end();
    });

    expect(resNoSecret.status).toBe(401);

    // Valid secret
    const resValidSecret = await new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/replicate',
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Internal-Secret': INTERNAL_SECRET,
          'Content-Length': payload.length
        }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => resolve({ status: res.statusCode, data: JSON.parse(body) }));
      });
      req.write(payload);
      req.end();
    });

    expect(resValidSecret.status).toBe(200);
    expect(resValidSecret.data.replicated).toBe(true);
  });
});
