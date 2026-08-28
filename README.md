# DistriCache - Distributed In-Memory Key-Value Cache

[![CI](https://github.com/Mudita-Singh/DistriCache/actions/workflows/ci.yml/badge.svg)](https://github.com/Mudita-Singh/DistriCache/actions/workflows/ci.yml)

**DistriCache** is a high-performance, fault-tolerant distributed in-memory key-value cache (a simplified Redis Cluster) built in Node.js. It features $O(1)$ LRU eviction with dual TTL expiration, SHA-1 consistent hashing with 100 virtual nodes per physical instance, primary-replica write replication, proactive heartbeat-based failure detection, per-client JWT authentication, and per-client rate limiting with automatic client read failover.

---

## Architecture Overview

DistriCache achieves fault tolerance and horizontal scalability through three decoupled layers:

```
                  +-----------------------------------+
                  |   Coordinator Service (Port 4000)  |
                  | - Topology Registry (/topology)   |
                  | - Proactive Heartbeat Detector    |
                  | - JWT Token Authority (/auth/token)|
                  +-----------------------------------+
                                    ^
       1. Polls /topology           | 2. Sends POST /heartbeat (1s)
       & fetches JWT token          |
                                    v
+------------------+     Direct HTTP Requests     +-------------------+
|   CacheClient    |=============================>| Primary Cache Node|
| (App Integration)|                              | (e.g. Node 1)     |
+------------------+                              +-------------------+
       ||                                                   ||
       || Reads fail over seamlessly                        || 3. Synchronously forwards
       || if primary node is down                           ||    POST /replicate
       \/                                                   \/
+---------------------------------------------------------------------+
| Replica Cache Node (e.g. Node 2)                                    |
+---------------------------------------------------------------------+
```

1. **Coordinator Service (`coordinator/coordinator.js`)**:
   - Acts as cluster membership registry (`POST /join`) and JWT token issuing authority (`POST /auth/token`).
   - Tracks node health via periodic heartbeats (`POST /heartbeat`). If a node misses 3 consecutive heartbeats ($3 \times 1000\text{ms} = 3000\text{ms}$), the Coordinator marks it `DEAD` and ejects it from cluster topology (`GET /topology`).

2. **Consistent Hash Ring (`node/ring.js`)**:
   - Hashes keys and physical node IDs onto a 32-bit unsigned numeric ring $[0, 2^{32}-1]$ using SHA-1.
   - Assigns **100 virtual node points per physical node** to guarantee uniform key distribution and eliminate storage hotspots.
   - `getReplicaNodes(key, N)` computes a key's primary node plus the next $(N-1)$ distinct physical nodes walking clockwise around the ring.

3. **Cache Nodes (`node/store.js` & `node/server.js`)**:
   - Core storage backed by a hash map (`Map<key, Node>`) and doubly linked list for $O(1)$ LRU eviction and dual TTL expiration (lazy read check + active background sweep).
   - Serves authenticated HTTP endpoints (`POST /set`, `GET /get/:key`, `DELETE /delete/:key`) protected by per-client rate limiting (`express-rate-limit`).
   - Primary nodes synchronously forward writes to designated replica nodes via `POST /replicate` (authenticated via `X-Internal-Secret`).

4. **Client Library (`client/cache_client.js` & `client/ring_client.js`)**:
   - Obtains signed JWT token from Coordinator on initialization and polls `GET /topology` every 5 seconds to sync its local ring.
   - Hashes keys locally and routes requests directly to responsible cache nodes over HTTP.
   - **Read-Path Failover**: If a primary node is unreachable, the client catches the error and retries the request against the replica node within 500ms.

---

## Quickstart & How to Run

### 1. Installation

```bash
npm install
```

### 2. Run with Docker Compose

Spin up Redis 7 (port 6379), Coordinator (port 4000), and 3 Cache Nodes (`node-1`: 3001, `node-2`: 3002, `node-3`: 3003):

```bash
docker-compose up --build
```
*(or `docker compose up --build`)*

### 3. Run Unit Test Suite

Executes 28 unit tests across 8 test suites (LRU store, ring distribution, client routing, replication, heartbeats, failure detection, JWT auth, rate limiting):

```bash
npm test
```

### 4. Run Chaos Demos

- **Proactive Failure Detection & Zero-Fail Routing Demo**:
  ```bash
  npm run demo
  ```
  *Writes 1,000 keys, kills `node-1`, waits 3.5s for Coordinator heartbeat failure sweep, and proves client GETs route directly to replica nodes with 0 HTTP retries.*

- **Flapping Protection Demo**:
  ```bash
  npm run demo:flapping
  ```
  *Proves 1 missed heartbeat does NOT falsely mark a node dead, but >3 missed heartbeats properly declares it DEAD.*

---

## Real Benchmark Results

Benchmarks evaluated on identical 20,000-operation workloads (80% GET / 20% SET, 10,000 key space, 100-byte payloads, PRNG seed `12345`).

### 1. DistriCache Cluster vs Redis 7 Baseline

> **Baseline Context**: Single-node C Redis process over binary RESP protocol on local TCP socket vs multi-node Node.js cluster over HTTP with virtual node consistent hashing, JWT auth verification, and 2-node write replication. This baseline quantifies the cost of distributed fault tolerance.

| System Metric | DistriCache (3-Node HTTP Cluster + JWT Auth) | Redis 7 (Single-Node Baseline) | Ratio / Difference |
| :--- | :--- | :--- | :--- |
| **Total Operations** | 20,000 | 20,000 | Identical Workload |
| **Throughput (ops/sec)** | **1,102 ops/sec** | **34,240 ops/sec** | Redis 31.1x faster |
| **p50 Latency (Median)** | **0.701 ms** | **0.023 ms** | 30.5x network/HTTP overhead |
| **p95 Latency** | **2.169 ms** | **0.046 ms** | - |
| **p99 Latency (Tail)** | **3.381 ms** | **0.137 ms** | 24.7x network/HTTP overhead |
| **Error Rate (%)** | **0.00%** | **0.00%** | 0% Data Loss |

---

### 2. Sustained Load Failure Window Timeline (500ms Buckets)

Primary node `node-1` killed at $T = 3.5\text{s}$ during 10-second sustained load run:

| Time Window | Event / Cluster State | Throughput (ops/sec) | Avg Latency (ms) | p99 Latency (ms) | Errors |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **0.0s - 0.5s** | Normal Cluster | 64 ops/sec | 1.73 ms | 4.66 ms | 0 |
| **0.5s - 1.0s** | Normal Cluster | 64 ops/sec | 1.71 ms | 3.43 ms | 0 |
| **1.0s - 1.5s** | Normal Cluster | 74 ops/sec | 1.83 ms | 4.62 ms | 0 |
| **1.5s - 2.0s** | Normal Cluster | 64 ops/sec | 1.55 ms | 3.41 ms | 0 |
| **2.0s - 2.5s** | Normal Cluster | 64 ops/sec | 1.65 ms | 3.34 ms | 0 |
| **2.5s - 3.0s** | Normal Cluster | 64 ops/sec | 1.68 ms | 4.45 ms | 0 |
| **3.0s - 3.5s** | NODE-1 KILLED! | 66 ops/sec | 1.74 ms | 8.16 ms | 1 |
| **3.5s - 4.0s** | Detection Window (Missed HBs) | 68 ops/sec | 2.12 ms | 6.89 ms | 2 |
| **4.0s - 4.5s** | Detection Window (Missed HBs) | 66 ops/sec | 2.26 ms | 5.37 ms | 1 |
| **4.5s - 5.0s** | Detection Window (Missed HBs) | 64 ops/sec | 2.07 ms | 4.75 ms | 4 |
| **5.0s - 5.5s** | Detection Window (Missed HBs) | 66 ops/sec | 2.04 ms | 5.70 ms | 2 |
| **5.5s - 6.0s** | Detection Window (Missed HBs) | 64 ops/sec | 2.07 ms | 4.36 ms | 4 |
| **6.0s - 6.5s** | Detection Window (Missed HBs) | 64 ops/sec | 2.54 ms | 6.83 ms | 2 |
| **6.6s - 7.1s** | Topology Recovered | 64 ops/sec | 1.69 ms | 4.04 ms | 0 |
| **7.1s - 7.6s** | Topology Recovered | 64 ops/sec | 1.74 ms | 4.87 ms | 0 |
| **7.6s - 8.1s** | Topology Recovered | 66 ops/sec | 1.37 ms | 3.64 ms | 0 |
| **8.1s - 8.6s** | Topology Recovered | 66 ops/sec | 1.76 ms | 4.26 ms | 0 |
| **8.6s - 9.1s** | Topology Recovered | 64 ops/sec | 1.52 ms | 3.12 ms | 0 |
| **9.1s - 9.6s** | Topology Recovered | 68 ops/sec | 1.81 ms | 4.58 ms | 0 |

---

## Documentation Links

- [**Architecture Deep-Dive (`docs/architecture.md`)**](file:///c:/Users/smudi/OneDrive/Word%20folder/DistriCache/docs/architecture.md): Complete component flow, write/read sequences, and Mermaid diagrams.
- [**Failure Story (`docs/failure-story.md`)**](file:///c:/Users/smudi/OneDrive/Word%20folder/DistriCache/docs/failure-story.md): Comprehensive narrative analysis of node death, phase-by-phase evolution, and 3.5s detection window trade-offs.
- [**TLS Architecture & Future Encryption (`docs/tls-future-work.md`)**](file:///c:/Users/smudi/OneDrive/Word%20folder/DistriCache/docs/tls-future-work.md): Technical specification for mTLS node-to-node encryption and Envoy reverse proxy sidecar integration.
- [**Secrets Configuration Reference (`.env.example`)**](file:///c:/Users/smudi/OneDrive/Word%20folder/DistriCache/.env.example): Environment variable definitions across all features.

---

## Mutual TLS (mTLS) & Wire Encryption

DistriCache supports optional **Mutual TLS (mTLS)** for node-to-coordinator, node-to-node replication, and client connections.

### Enabling mTLS Mode

By default, `TLS_ENABLED` is set to `false` for local development simplicity (plain HTTP). To enable mTLS:

1. **Generate Certificates**:
   Run the certificate generation script to create a self-signed Root CA and signed node certificates in `./certs/`:
   ```bash
   ./scripts/gen-certs.sh
   # Or cross-platform via Node.js:
   node scripts/gen-certs.js
   ```

2. **Configure Environment Variables**:
   ```env
   TLS_ENABLED=true
   CA_CERT_PATH=./certs/ca.crt
   SERVER_CERT_PATH=./certs/server.crt
   SERVER_KEY_PATH=./certs/server.key
   ```

When `TLS_ENABLED=true`, servers configure `requestCert: true, rejectUnauthorized: true`. Only clients and peer nodes presenting a valid X.509 certificate signed by the trusted CA can establish connections. Docker Compose automatically mounts `./certs` and enables `TLS_ENABLED=true`.

---

## Known Limitations & AP Consistency Trade-offs

1. **Last-Write-Wins (LWW) Conflict Resolution**:
   - During node rejoin and peer repair (`POST /repair`), DistriCache uses explicit Last-Write-Wins (LWW) timestamp comparison (`lastModified`) to resolve key value conflicts between a rejoining node's local snapshot and its healthy replica peers. Complex conflict resolution primitives such as Vector Clocks or CRDTs are intentionally omitted in favor of architectural simplicity and low-latency throughput—matching the high-availability (AP model) write trade-offs present throughout the replication layer.

2. **TLS / Wire Encryption**:
   - Supported natively via `TLS_ENABLED=true` and mTLS client certificate validation. Defaults to plain HTTP when unset for zero-overhead local development.

3. **Uniform Benchmark Key Distribution**:
   - Benchmark suite currently evaluates uniform random key distribution with a deterministic PRNG seed. Real-world Pareto/Zipfian hot-key distributions are noted for future benchmark suite expansions.

4. **AP Availability Write Trade-off**:
   - Primary writes return success even if a secondary replica write temporarily fails. This favors write availability over strict multi-replica write consistency.
