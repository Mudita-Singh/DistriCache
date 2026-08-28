const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');

const TLS_ENABLED = process.env.TLS_ENABLED === 'true';

let tlsAgent = null;
let plainAgent = null;

/**
 * Load TLS certificate options from files or defaults
 * @returns {Object} { ca, cert, key, rejectUnauthorized }
 */
function getTlsOptions() {
  const caPath = process.env.CA_CERT_PATH || process.env.TLS_CA_PATH || path.join(__dirname, '../certs/ca.crt');
  const certPath = process.env.CLIENT_CERT_PATH || process.env.SERVER_CERT_PATH || process.env.TLS_CERT_PATH || path.join(__dirname, '../certs/client.crt');
  const keyPath = process.env.CLIENT_KEY_PATH || process.env.SERVER_KEY_PATH || process.env.TLS_KEY_PATH || path.join(__dirname, '../certs/client.key');

  const options = {
    rejectUnauthorized: process.env.TLS_REJECT_UNAUTHORIZED !== 'false'
  };

  if (fs.existsSync(caPath)) {
    options.ca = fs.readFileSync(caPath);
  }
  if (fs.existsSync(certPath)) {
    options.cert = fs.readFileSync(certPath);
  }
  if (fs.existsSync(keyPath)) {
    options.key = fs.readFileSync(keyPath);
  }

  return options;
}

/**
 * Get or create persistent HTTP / HTTPS agent with keep-alive
 * @param {boolean} [isTls=TLS_ENABLED]
 * @returns {http.Agent|https.Agent}
 */
function getAgent(isTls = TLS_ENABLED) {
  if (isTls) {
    if (!tlsAgent) {
      const opts = getTlsOptions();
      tlsAgent = new https.Agent({
        keepAlive: true,
        maxSockets: 50,
        ...opts
      });
    }
    return tlsAgent;
  } else {
    if (!plainAgent) {
      plainAgent = new http.Agent({
        keepAlive: true,
        maxSockets: 50
      });
    }
    return plainAgent;
  }
}

/**
 * Get appropriate HTTP/HTTPS module for a target URL
 * @param {string} [urlStr]
 * @returns {typeof http | typeof https}
 */
function getTransportModule(urlStr) {
  if (!urlStr) return TLS_ENABLED ? https : http;
  if (urlStr.startsWith('https://')) return https;
  if (urlStr.startsWith('http://')) return http;
  return TLS_ENABLED ? https : http;
}

module.exports = {
  TLS_ENABLED,
  getTlsOptions,
  getAgent,
  getTransportModule
};
