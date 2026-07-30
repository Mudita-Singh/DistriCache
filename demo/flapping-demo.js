const http = require('http');
const { app: coordinatorApp, checkNodeFailures } = require('../coordinator/coordinator');

const COORDINATOR_PORT = 4015;
const COORDINATOR_URL = `http://localhost:${COORDINATOR_PORT}`;

function httpRequest(method, path, body = null) {
  return new Promise((resolve, reject) => {
    const payload = body ? JSON.stringify(body) : null;
    const req = http.request({
      hostname: 'localhost',
      port: COORDINATOR_PORT,
      path: path,
      method: method,
      headers: {
        'Content-Type': 'application/json',
        'Accept': 'application/json',
        ...(payload ? { 'Content-Length': Buffer.byteLength(payload) } : {})
      }
    }, (res) => {
      let data = '';
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          try { resolve(JSON.parse(data)); } catch (e) { reject(e); }
        } else {
          reject(new Error(`HTTP ${res.statusCode}: ${data}`));
        }
      });
    });

    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

async function main() {
  console.log(`================================================================`);
  console.log(` DistriCache Phase 4 Demo: Flapping Protection vs True Death`);
  console.log(`================================================================\n`);

  const coordinatorServer = coordinatorApp.listen(COORDINATOR_PORT);
  console.log(`[+] Started Coordinator service on port ${COORDINATOR_PORT}`);

  // 1. Register node-flapping
  await httpRequest('POST', '/join', { node_id: 'node-flapping', host: 'localhost', port: 3110 });
  await httpRequest('POST', '/heartbeat', { node_id: 'node-flapping' });

  let topo = await httpRequest('GET', '/topology');
  console.log(`[+] Initial Topology Check: ${topo.nodes.length} live node(s) registered:`, topo.nodes.map(n => n.node_id));

  // 2. SIMULATE TRANSIENT NETWORK BLIP / FLAPPING (1.5s delay = 1 missed heartbeat)
  console.log(`\n----------------------------------------------------------------`);
  console.log(` [FLAPPING ACTION] Pausing heartbeats for 1.5s (1 missed heartbeat)...`);
  console.log(`----------------------------------------------------------------`);

  await new Promise(r => setTimeout(r, 1500)); // 1.5s elapsed (>1000ms heartbeat interval, but <3000ms threshold)
  checkNodeFailures();

  topo = await httpRequest('GET', '/topology');
  const isStillAlive = topo.nodes.some(n => n.node_id === 'node-flapping');

  console.log(`[+] Topology Check after 1 missed heartbeat:`);
  console.log(`    Node status in topology: ${isStillAlive ? 'ALIVE (PASSED FLAPPING TEST)' : 'DEAD (FAILED)'}`);

  // Resume heartbeat
  await httpRequest('POST', '/heartbeat', { node_id: 'node-flapping' });
  console.log(`[+] Node sent resuming heartbeat. Status: ALIVE`);

  // 3. SIMULATE TRUE NODE DEATH (>3.5s delay = 3+ missed heartbeats)
  console.log(`\n----------------------------------------------------------------`);
  console.log(` [CHAOS ACTION] Stopping heartbeats completely for 3.5s (>3 misses)...`);
  console.log(`----------------------------------------------------------------`);

  console.log(`[>] Waiting 3.5 seconds for failure detection threshold (3 * 1000ms)...`);
  await new Promise(r => setTimeout(r, 3500));
  checkNodeFailures();

  topo = await httpRequest('GET', '/topology');
  const isNowDead = !topo.nodes.some(n => n.node_id === 'node-flapping');

  console.log(`[+] Topology Check after 3.5s missed heartbeats:`);
  console.log(`    Node status in topology: ${isNowDead ? 'REMOVED / DEAD (PROACTIVE FAILURE DETECTED)' : 'STILL ALIVE'}`);

  console.log(`\n================================================================`);
  if (isStillAlive && isNowDead) {
    console.log(` [DEMO SUCCESS] Proved that 1 missed heartbeat did NOT falsely mark`);
    console.log(` the node dead, but >3 missed heartbeats properly declared it DEAD!`);
    console.log(`================================================================\n`);
  } else {
    console.error(` [-] Demo failed threshold verification.`);
  }

  coordinatorServer.close();
  process.exit(isStillAlive && isNowDead ? 0 : 1);
}

main().catch(err => {
  console.error('Flapping demo error:', err);
  process.exit(1);
});
