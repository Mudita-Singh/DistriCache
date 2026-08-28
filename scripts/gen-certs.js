const fs = require('fs');
const path = require('path');
const { execSync } = require('child_process');

const CERTS_DIR = path.join(__dirname, '../certs');

function ensureDir(dir) {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

function runCmd(cmd) {
  try {
    execSync(cmd, { stdio: 'pipe' });
  } catch (err) {
    console.error(`Command failed: ${cmd}\nError: ${err.message}`);
    throw err;
  }
}

function generateCertificates() {
  ensureDir(CERTS_DIR);

  console.log(`[+] Generating mTLS Certificate Authority (CA) and Node/Client Certificates...`);

  // 1. Generate CA key and self-signed CA cert
  const caKey = path.join(CERTS_DIR, 'ca.key');
  const caCrt = path.join(CERTS_DIR, 'ca.crt');
  
  runCmd(`openssl req -new -x509 -days 365 -nodes -out "${caCrt}" -keyout "${caKey}" -subj "/CN=DistriCache-CA/O=DistriCache"`);

  // Entities to generate certs for
  const entities = ['coordinator', 'node-1', 'node-2', 'node-3', 'server', 'client'];

  for (const entity of entities) {
    const keyPath = path.join(CERTS_DIR, `${entity}.key`);
    const csrPath = path.join(CERTS_DIR, `${entity}.csr`);
    const crtPath = path.join(CERTS_DIR, `${entity}.crt`);
    const extPath = path.join(CERTS_DIR, `${entity}.ext`);

    // Generate Private Key
    runCmd(`openssl genrsa -out "${keyPath}" 2048`);

    // Generate CSR
    runCmd(`openssl req -new -key "${keyPath}" -out "${csrPath}" -subj "/CN=${entity}/O=DistriCache"`);

    // Create extfile with SANs (Subject Alternative Names) for localhost, 127.0.0.1, and entity name
    fs.writeFileSync(extPath, `subjectAltName = DNS:localhost, IP:127.0.0.1, DNS:${entity}\n`, 'utf8');

    // Sign CSR with CA including SAN extension
    runCmd(`openssl x509 -req -in "${csrPath}" -CA "${caCrt}" -CAkey "${caKey}" -CAcreateserial -out "${crtPath}" -days 365 -extfile "${extPath}"`);

    // Clean up CSR and ext file
    if (fs.existsSync(csrPath)) fs.unlinkSync(csrPath);
    if (fs.existsSync(extPath)) fs.unlinkSync(extPath);
  }

  // Clean up srl file if created
  const srlPath = path.join(CERTS_DIR, 'ca.srl');
  if (fs.existsSync(srlPath)) {
    fs.unlinkSync(srlPath);
  }

  console.log(`[+] Successfully generated mTLS certificates in ${CERTS_DIR}`);
}

if (require.main === module) {
  try {
    generateCertificates();
  } catch (err) {
    console.error('[-] Failed to generate certificates with openssl:', err.message);
  }
}

module.exports = { generateCertificates, CERTS_DIR };
