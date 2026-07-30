# DistriCache - Distributed In-Memory Key-Value Cache

**DistriCache** is a high-performance distributed in-memory key-value cache (a simplified Redis Cluster).

---

## Project Structure

```
districache/
├── node/
│   ├── store.js            # LRU + TTL store core (Map + Doubly Linked List)
│   ├── ring.js              # Consistent Hash Ring (SHA-1 + 100 Virtual Nodes & Replica Assignment)
│   ├── replication.js       # Synchronous write replication to replica nodes
│   └── server.js            # Node HTTP Server (/set, /get, /delete, /replicate, /health)
├── client/
│   ├── ring_client.js        # Topology synchronizer & replica set finder
│   └── cache_client.js       # Client API with direct HTTP node routing & read-path failover
├── coordinator/
│   └── coordinator.js        # Cluster coordinator managing node membership (/join, /topology)
├── test/
│   ├── store.test.js         # Store correctness & O(1) complexity unit tests
│   ├── ring.test.js          # Ring distribution & virtual node efficiency tests
│   ├── client.test.js        # Client routing & failover unit tests
│   └── replication.test.js   # Replica node assignment & write replication unit tests
├── bench/
│   ├── bench.js              # HTTP benchmark script (100k SET + 100k GET)
│   └── rebalance-bench.js    # Key rebalancing benchmark (3 -> 4 nodes scaling)
├── demo/
│   └── kill-node-demo.js     # Chaos test script (writes 1k keys, kills primary, verifies failover)
├── Dockerfile                # Docker container build script
├── docker-compose.yml         # Orchestrates 1 coordinator + 3 cache nodes
├── package.json              # Scripts & project dependencies
└── README.md                # Documentation & Failure Story
```

---

## Failure Story: Fault Tolerance & Read-Path Failover

In Phase 3, DistriCache implements **Synchronous Primary-to-Replica Write Forwarding** and **Client-Side Read Failover**:

### 1. Write Replication Design Decision (AP Availability Model)
When a client sends a `SET` or `DELETE` request, the primary node writes to its local store first, then synchronously forwards the write (`POST /replicate`) to designated replica nodes derived from `ring.getReplicaNodes(key, replicationFactor)`.

**Design Trade-off**: If a replica node is unreachable during write replication, the primary write STILL SUCCEEDS and logs a replica warning.
- **Rationale**: We favor **High Availability** (AP in CAP Theorem). Rejecting writes when a single backup node crashes creates a cluster-wide write outage. Client-side read failover guarantees data availability as long as at least one node in the key's replica set is healthy.

### 2. Read-Path Failover
When `client.get(key)` is invoked:
- The client resolves the replica node set `[primaryNode, replicaNode1, ...]`.
- It attempts a `GET` against `primaryNode` with a short 500ms timeout.
- If `primaryNode` fails (connection refused, timeout, or node crash), the client instantly catches the error, logs a failover event, and retries against `replicaNode1`.

---

## Chaos Demo Terminal Output (`node demo/kill-node-demo.js`)

The chaos script writes 1,000 keys across a 3-node cluster, kills the primary node (`node-1`), and reads back keys owned by the dead node:

```text
================================================================
 DistriCache Phase 3 Chaos Demo: Node Death & Read Failover
================================================================

[+] Discovered live nodes in cluster topology: [ 'node-1', 'node-2', 'node-3' ]

[>] Writing 1,000 key-value pairs through CacheClient...
[+] All 1,000 keys written successfully!

[+] Found 299 keys whose primary owner is [node-1]

----------------------------------------------------------------
 [CHAOS ACTION] KILLING PRIMARY NODE [node-1]...
----------------------------------------------------------------

[>] Performing GET requests for keys previously owned by DEAD node [node-1]...

Key                     | Primary (DEAD) | Served By (Replica) | Failover | Returned Value            | Status
--------------------------------------------------------------------------------------------------------------
[CacheClient Failover Notice] Node [node-1] unreachable for GET 'user_session_1': ECONNREFUSED. Retrying next replica...
[CacheClient Failover] Key 'user_session_1' successfully served by REPLICA node [node-2] (Primary failed)
user_session_1          | node-1         | node-2              | true     | session_payload_data_997  | SUCCESS
[CacheClient Failover Notice] Node [node-1] unreachable for GET 'user_session_2': ECONNREFUSED. Retrying next replica...
[CacheClient Failover] Key 'user_session_2' successfully served by REPLICA node [node-3] (Primary failed)
user_session_2          | node-1         | node-3              | true     | session_payload_data_1994 | SUCCESS
[CacheClient Failover Notice] Node [node-1] unreachable for GET 'user_session_4': ECONNREFUSED. Retrying next replica...
[CacheClient Failover] Key 'user_session_4' successfully served by REPLICA node [node-2] (Primary failed)
user_session_4          | node-1         | node-2              | true     | session_payload_data_3988 | SUCCESS
[CacheClient Failover Notice] Node [node-1] unreachable for GET 'user_session_6': ECONNREFUSED. Retrying next replica...
[CacheClient Failover] Key 'user_session_6' successfully served by REPLICA node [node-3] (Primary failed)
user_session_6          | node-1         | node-3              | true     | session_payload_data_5982 | SUCCESS
--------------------------------------------------------------------------------------------------------------

[+] Failover Success Rate: 10 / 10 (100%)

================================================================
 [DEMO SUCCESS] Primary node [node-1] died, but 100% of GETs
 succeeded seamlessly via replica node failover!
================================================================
```

---

## Running the Project

### 1. Unit Tests (`npm test`)

```bash
npm test
```

### 2. Chaos Demo (`npm run demo` or `node demo/kill-node-demo.js`)

```bash
node demo/kill-node-demo.js
```

### 3. Key Rebalance Benchmark (`npm run bench:rebalance`)

```bash
npm run bench:rebalance
```
