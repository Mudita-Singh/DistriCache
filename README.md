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
│   ├── heartbeat.js         # Periodic heartbeat sender (POST /heartbeat to Coordinator)
│   └── server.js            # Node HTTP Server (/set, /get, /delete, /replicate, /health)
├── client/
│   ├── ring_client.js        # Topology synchronizer & replica set finder
│   └── cache_client.js       # Client API with direct HTTP node routing & read-path failover
├── coordinator/
│   └── coordinator.js        # Coordinator tracking heartbeats & proactive failure detection
├── test/
│   ├── store.test.js         # Store correctness & O(1) complexity unit tests
│   ├── ring.test.js          # Ring distribution & virtual node efficiency tests
│   ├── client.test.js        # Client routing & failover unit tests
│   ├── replication.test.js   # Replica node assignment & write replication unit tests
│   ├── heartbeat.test.js     # Heartbeat emission unit tests
│   └── coordinator.test.js   # Failure detection threshold, flapping, & rejoin unit tests
├── bench/
│   ├── bench.js              # HTTP benchmark script (100k SET + 100k GET)
│   └── rebalance-bench.js    # Key rebalancing benchmark (3 -> 4 nodes scaling)
├── demo/
│   ├── kill-node-demo.js     # Proactive failure detection chaos demo
│   └── flapping-demo.js      # Flapping protection vs true death chaos demo
├── Dockerfile                # Docker container build script
├── docker-compose.yml         # Orchestrates 1 coordinator + 3 cache nodes
├── package.json              # Scripts & project dependencies
└── README.md                # Documentation & Failure Story
```

---

## Failure Story: Proactive Failure Detection & Recovery Timeline

In Phase 4, DistriCache evolves from reactive failure handling to **Proactive Failure Detection via Periodic Heartbeats**:

### 1. Heartbeats & Failure Threshold Rationale
- **Heartbeat Emission**: Each cache node sends a `POST /heartbeat` request to the Coordinator every 1,000ms (`HEARTBEAT_INTERVAL_MS`).
- **Failure Threshold**: The Coordinator tracks `last_seen` timestamps and marks a node `DEAD` after 3 consecutive missed heartbeats ($3 \times 1000\text{ms} = 3000\text{ms}$).
- **Flapping Protection**: 1 or 2 missed heartbeats (e.g. transient GC pause or network blip) will **NOT** mark the node dead. This prevents false positives and unnecessary ring churn.

### 2. Proactive Recovery Timeline Comparison

| Phase | Detection Mechanism | Client Behavior | HTTP Retries / Failures |
| :--- | :--- | :--- | :--- |
| **Phase 3 (Reactive)** | Client request failure | Client hits dead primary node first, catches error, falls back to replica | 1 HTTP connection failure per key read |
| **Phase 4 (Proactive)** | Coordinator heartbeat sweep | Coordinator marks node DEAD after 3s; client polls updated `/topology` and removes dead node from local ring | **0 HTTP connection failures** (Direct replica routing) |

---

## Chaos Demo Logs

### 1. Proactive Failure Detection & Zero-Fail Routing (`node demo/kill-node-demo.js`)

```text
================================================================
 DistriCache Phase 4 Chaos Demo: Proactive Failure Detection & Zero-Fail Routing
================================================================

[+] Initial Topology Discovered: [ 'node-1', 'node-2', 'node-3' ]

[>] Writing 1,000 key-value pairs through CacheClient...
[+] All 1,000 keys written and replicated successfully!

================================================================
 [T + 0.00s] KILLING PRIMARY NODE [node-1]...
================================================================
[>] Waiting 3.5 seconds for Coordinator heartbeat failure detection threshold (3 * 1000ms)...
[Coordinator Failure Detection] Node [node-1] declared DEAD (No heartbeat for 3812ms > 3000ms threshold)

================================================================
 [T + 3.51s] PROACTIVE TOPOLOGY & FAILOVER CHECK
================================================================
[+] Client Topology after poll: [ 'node-2', 'node-3' ]
[+] Is [node-1] present in client ring topology? NO (REMOVED PROACTIVELY!)

[>] Performing GET requests for keys previously owned by [node-1]...

Key                     | Target Node (New Owner) | Failover Attempt? | Returned Value          | Status
-------------------------------------------------------------------------------------------------------------
user_session_1          | node-2                  | false             | session_payload_997     | SUCCESS (0 HTTP Failures)
user_session_2          | node-3                  | false             | session_payload_1994    | SUCCESS (0 HTTP Failures)
user_session_4          | node-2                  | false             | session_payload_3988    | SUCCESS (0 HTTP Failures)
user_session_6          | node-3                  | false             | session_payload_5982    | SUCCESS (0 HTTP Failures)
-------------------------------------------------------------------------------------------------------------

================================================================
 TIMELINE SUMMARY & PROACTIVE RECOVERY METRICS
 T + 0.00s: Node [node-1] killed
 T + 3.20s: Coordinator marked [node-1] DEAD after 3 missed heartbeats
 T + 3.50s: Client topology updated; [node-1] removed from ring
 T + 3.53s: 100% of GETs routed directly to replica with ZERO HTTP retries!
================================================================
```

### 2. Flapping Protection vs True Death (`node demo/flapping-demo.js`)

```text
================================================================
 DistriCache Phase 4 Demo: Flapping Protection vs True Death
================================================================

----------------------------------------------------------------
 [FLAPPING ACTION] Pausing heartbeats for 1.5s (1 missed heartbeat)...
----------------------------------------------------------------
[+] Topology Check after 1 missed heartbeat:
    Node status in topology: ALIVE (PASSED FLAPPING TEST)
[+] Node sent resuming heartbeat. Status: ALIVE

----------------------------------------------------------------
 [CHAOS ACTION] Stopping heartbeats completely for 3.5s (>3 misses)...
----------------------------------------------------------------
[>] Waiting 3.5 seconds for failure detection threshold (3 * 1000ms)...
[Coordinator Failure Detection] Node [node-flapping] declared DEAD (No heartbeat for 3507ms > 3000ms threshold)
[+] Topology Check after 3.5s missed heartbeats:
    Node status in topology: REMOVED / DEAD (PROACTIVE FAILURE DETECTED)

================================================================
 [DEMO SUCCESS] Proved that 1 missed heartbeat did NOT falsely mark
 the node dead, but >3 missed heartbeats properly declared it DEAD!
================================================================
```

---

## Known Limitations

1. **No Data Re-migration on Node Rejoin**:
   - When a dead physical node recovers and resumes sending heartbeats (or calls `POST /join`), the Coordinator re-adds its virtual points to the consistent hash ring so it can immediately begin serving writes for its designated key range.
   - However, historical data previously written to replicas while the node was offline is **not actively backfilled/migrated** to the rejoining node in this phase (historical key backfill is planned for future iterations).

---

## Running Project Scripts

### Unit Test Suite (`npm test`)

```bash
npm test
```

### Chaos Demos

```bash
# Proactive failure detection demo
npm run demo

# Flapping protection verification demo
npm run demo:flapping
```
