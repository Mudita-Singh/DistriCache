const https = require('https');
const fs = require('fs');
const path = require('path');
const express = require('express');

describe('Mutual TLS (mTLS) Node & Client Security Unit Tests', () => {
  const CERTS_DIR = path.join(__dirname, '../certs');
  const caCrt = path.join(CERTS_DIR, 'ca.crt');
  const serverCrt = path.join(CERTS_DIR, 'server.crt');
  const serverKey = path.join(CERTS_DIR, 'server.key');
  const clientCrt = path.join(CERTS_DIR, 'client.crt');
  const clientKey = path.join(CERTS_DIR, 'client.key');

  let server;
  const PORT = 4099;

  beforeAll((done) => {
    // Ensure certificates exist
    if (!fs.existsSync(caCrt)) {
      require('../scripts/gen-certs').generateCertificates();
    }

    const app = express();
    app.get('/secure-data', (req, res) => {
      const isAuthorized = req.socket && req.socket.authorized;
      res.json({ success: true, authorized: Boolean(isAuthorized), message: 'mTLS handshake successful' });
    });

    const tlsOptions = {
      key: fs.readFileSync(serverKey),
      cert: fs.readFileSync(serverCrt),
      ca: fs.readFileSync(caCrt),
      requestCert: true,
      rejectUnauthorized: true
    };

    server = https.createServer(tlsOptions, app).listen(PORT, done);
  });

  afterAll((done) => {
    if (server && server.listening) {
      server.close(done);
    } else {
      done();
    }
  });

  test('request with valid CA-signed client certificate should succeed over mTLS', (done) => {
    const req = https.request({
      hostname: 'localhost',
      port: PORT,
      path: '/secure-data',
      method: 'GET',
      ca: fs.readFileSync(caCrt),
      cert: fs.readFileSync(clientCrt),
      key: fs.readFileSync(clientKey),
      rejectUnauthorized: true
    }, (res) => {
      let data = '';
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => {
        expect(res.statusCode).toBe(200);
        const parsed = JSON.parse(data);
        expect(parsed.success).toBe(true);
        expect(parsed.authorized).toBe(true);
        done();
      });
    });

    req.on('error', (err) => done(new Error(err.message)));
    req.end();
  });

  test('request with missing client certificate should be rejected by mTLS server', (done) => {
    const req = https.request({
      hostname: 'localhost',
      port: PORT,
      path: '/secure-data',
      method: 'GET',
      ca: fs.readFileSync(caCrt),
      rejectUnauthorized: true
    }, (res) => {
      // If server sends response or closes connection
      done(new Error('Server should have rejected request without client cert'));
    });

    req.on('error', (err) => {
      // Expect TLS error (connection reset, cert required, alert, etc.)
      expect(err).toBeDefined();
      done();
    });

    req.end();
  });

  test('request with untrusted self-signed client certificate should be rejected by mTLS server', (done) => {
    const untrustedKey = path.join(CERTS_DIR, 'untrusted.key');
    const untrustedCrt = path.join(CERTS_DIR, 'untrusted.crt');

    const { execSync } = require('child_process');
    try {
      execSync(`openssl req -new -x509 -days 1 -nodes -out "${untrustedCrt}" -keyout "${untrustedKey}" -subj "/CN=Untrusted"`, { stdio: 'pipe' });
    } catch (e) {
      return done();
    }

    const req = https.request({
      hostname: 'localhost',
      port: PORT,
      path: '/secure-data',
      method: 'GET',
      ca: fs.readFileSync(caCrt),
      cert: fs.readFileSync(untrustedCrt),
      key: fs.readFileSync(untrustedKey),
      rejectUnauthorized: true
    }, (res) => {
      done(new Error('Server should have rejected untrusted client cert'));
    });

    req.on('error', (err) => {
      expect(err).toBeDefined();
      if (fs.existsSync(untrustedKey)) fs.unlinkSync(untrustedKey);
      if (fs.existsSync(untrustedCrt)) fs.unlinkSync(untrustedCrt);
      done();
    });

    req.end();
  });
});
