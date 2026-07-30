const express = require('express');
const http = require('http');
const rateLimit = require('express-rate-limit');
const { generateToken, authenticateClientMiddleware } = require('../node/auth');

describe('Per-Client Rate Limiting Unit Tests', () => {
  let server;
  const PORT = 4025;

  const tokenClientA = generateToken('client-A', '1h');
  const tokenClientB = generateToken('client-B', '1h');

  beforeAll((done) => {
    const app = express();
    app.use(express.json());

    // Per-client Rate Limiting Middleware (Max 5 requests per 1000ms per client)
    const limiter = rateLimit({
      windowMs: 1000,
      max: 5,
      standardHeaders: true,
      legacyHeaders: false,
      keyGenerator: (req) => req.client_id || 'anonymous',
      handler: (req, res) => {
        res.setHeader('Retry-After', 1);
        return res.status(429).json({
          error: 'Too Many Requests: Rate limit exceeded for this client identity'
        });
      }
    });

    app.get('/get/:key', authenticateClientMiddleware, limiter, (req, res) => {
      res.json({ value: 'sample', found: true, client_id: req.client_id });
    });

    server = app.listen(PORT, done);
  });

  afterAll((done) => {
    if (server) server.close(done);
    else done();
  });

  function makeRequest(token) {
    return new Promise((resolve) => {
      const req = http.request({
        hostname: 'localhost',
        port: PORT,
        path: '/get/testkey',
        method: 'GET',
        headers: { 'Authorization': `Bearer ${token}` }
      }, (res) => {
        let body = '';
        res.on('data', c => { body += c; });
        res.on('end', () => {
          let data = {};
          try { data = JSON.parse(body); } catch (e) {}
          resolve({ status: res.statusCode, data, headers: res.headers });
        });
      });
      req.end();
    });
  }

  test('should allow requests up to limit for client-A and return 429 with Retry-After when exceeded', async () => {
    // 1. Send 5 requests for client-A (all should succeed 200)
    for (let i = 0; i < 5; i++) {
      const res = await makeRequest(tokenClientA);
      expect(res.status).toBe(200);
      expect(res.data.client_id).toBe('client-A');
    }

    // 2. 6th request for client-A should be blocked with HTTP 429
    const resBlocked = await makeRequest(tokenClientA);
    expect(resBlocked.status).toBe(429);
    expect(resBlocked.data.error).toContain('Too Many Requests');
    expect(resBlocked.headers['retry-after']).toBeDefined();
  });

  test('rate limiting client-A should NOT affect client-B (per-client isolation)', async () => {
    // Client-A is rate-limited (429)
    const resBlockedA = await makeRequest(tokenClientA);
    expect(resBlockedA.status).toBe(429);

    // Client-B makes request - should succeed HTTP 200!
    const resAllowedB = await makeRequest(tokenClientB);
    expect(resAllowedB.status).toBe(200);
    expect(resAllowedB.data.client_id).toBe('client-B');
  });
});
