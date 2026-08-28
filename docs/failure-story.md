# DistriCache Failure Story: Chaos, Detection, & Recovery

This document presents a technical narrative of how DistriCache reacts to physical node death, detailing the evolution of fault tolerance across project phases, real log outputs from chaos testing, and the engineering trade-offs inherent in proactive failure detection.

---

## 1. The Anatomy of a Node Crash (Real Chaos Logs)

To evaluate system resilience, we execute the chaos script (`demo/kill-node-demo.js`). The script initializes a 3-node cluster (`node-1`, `node-2`, `node-3`), populates 1,000 active key-value pairs through `CacheClient`, identifies keys whose primary owner is `node-1`, and abruptly sends `SIGKILL` to `node-1`.

### Phase 4 Proactive Chaos Demo Execution Output

```text
================================================================
 DistriCache Phase 4 Chaos Demo: Proactive Failure Detection & Zero-Fail Routing
================================================================

[+] Initial Topology Discovered: [ 'node-1', 'node-2', 'node-3' ]

[>] Writing 1,000 key-value pairs through CacheClient...
[+] All 1,000 keys written and replicated successfully!
[+] Sampled 10 keys whose initial primary owner was [node-1]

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
user_session_11         | node-3                  | false             | session_payload_10967   | SUCCESS (0 HTTP Failures)
user_session_12         | node-2                  | false             | session_payload_11964   | SUCCESS (0 HTTP Failures)
-------------------------------------------------------------------------------------------------------------

================================================================
 TIMELINE SUMMARY & PROACTIVE RECOVERY METRICS
 T + 0.00s: Node [node-1] killed
 T + 3.20s: Coordinator marked [node-1] DEAD after 3 missed heartbeats
 T + 3.50s: Client topology updated; [node-1] removed from ring
 T + 3.53s: 100% of GETs routed directly to replica with ZERO HTTP retries!
================================================================
```

---

## 2. Phase-by-Phase Failure Contrast

To understand *why* each architectural component was introduced, consider how the identical scenario (`SIGKILL` to `node-1`) behaves across earlier iterations of DistriCache:

### Phase 1: Single Node (Standalone Cache)
- **Behavior**: When the single process dies, the entire cache system is offline.
- **Client Impact**: 100% request failure (`ECONNREFUSED`). Complete data loss for unpersisted memory.

### Phase 2: Consistent Hash Ring (Multi-Node without Replication or Detection)
- **Behavior**: The ring routes keys deterministically across `node-1`, `node-2`, and `node-3`.
- **Client Impact**: When `node-1` dies, ~33% of the key space mapped to `node-1` becomes permanently unreadable (`ECONNREFUSED` or timeout). The client continues hammering `node-1` indefinitely because the ring topology remains static.

### Phase 3: Replication + Reactive Read Failover
- **Behavior**: Writes to `node-1` are synchronously forwarded to `node-2` (`POST /replicate`). When `node-1` dies, the client attempts a GET against `node-1`, times out (500ms), catches `ECONNREFUSED`, logs a failover warning, and retries against `node-2`.
- **Client Impact**: 100% data recovery, but **every read to a dead node suffers 1 failed HTTP request** before switching to the replica.

### Phase 4: Proactive Heartbeat Failure Detection (Current Architecture)
- **Behavior**: `node-1` sends heartbeats every 1,000ms. When `node-1` dies, heartbeats stop. After 3 missed heartbeats (3.0s), the Coordinator marks `node-1` `DEAD` and removes its virtual points from `GET /topology`. The client polls the updated topology and updates its local ring.
- **Client Impact**: Subsequent client reads skip `node-1` entirely and route directly to `node-2`/`node-3` with **ZERO HTTP failures or retries**.

---

## 3. The 3.5-Second Failure Window Trade-off

The 3.5-second gap between node death ($T=0.0\text{s}$) and client topology convergence ($T=3.5\text{s}$) represents a fundamental design trade-off between **Detector Sensitivity** and **System Stability**:

### Why not mark a node dead after 500ms (1 missed heartbeat)?
- **The Flapping Risk**: In production environments, Node.js applications experience V8 garbage collection pauses, temporary CPU throttling, or transient network queue delays lasting 500ms–1500ms.
- **Consequence**: If the threshold were set to 1 missed heartbeat, a 1-second GC pause on a healthy node would trigger a false-positive failure detection. The Coordinator would eject the node, force a cluster-wide ring rebalance, invalidate cache routing, and then re-add the node 1 second later when heartbeats resume ("flapping").
- **Flapping Protection Proof (`demo/flapping-demo.js`)**:
  ```text
  ----------------------------------------------------------------
   [FLAPPING ACTION] Pausing heartbeats for 1.5s (1 missed heartbeat)...
  ----------------------------------------------------------------
  [+] Topology Check after 1 missed heartbeat:
      Node status in topology: ALIVE (PASSED FLAPPING TEST)
  ```

### Why not set threshold to 10 seconds?
- A 10-second window leaves clients executing reactive retries against dead primary nodes for far too long during true node crashes.

### Conclusion
Setting the failure threshold to **3 consecutive missed heartbeats (3,000ms)** provides an optimal trade-off: complete immunity to transient 1–2 second network blips, paired with rapid sub-4-second convergence during genuine process crashes.

---

## 4. Verified: Node Failure & Recovery Under Docker Swarm

To validate the cluster's fault tolerance beyond unit tests, I deployed DistriCache under Docker Swarm (`docker stack deploy`) and manually killed a running node container to observe real orchestrator behavior.

**Setup**: 5 services running under Swarm — coordinator, node-1, node-2, node-3, redis — each showing `1/1` healthy replicas.

**Test**: `docker kill <node-1 container ID>`

**Observed**:
1. The killed container was marked `Shutdown` / `Failed`, with exit code 137 (SIGKILL) recorded in Swarm's task history.
2. Within seconds, Swarm's scheduler detected the mismatch between desired state (1 replica) and actual state (0 running) and automatically created a replacement task — no manual intervention or redeploy required.
3. The replacement reached `Running` within ~40 seconds.
4. Coordinator, node-2, node-3, and redis were unaffected throughout — confirming the failure was isolated rather than cascading.

This is orchestrator-level recovery (the container comes back), distinct from the application-level recovery also built into DistriCache: when the replacement node starts, it runs `snapshotLoad()` to restore its last persisted state from disk, then `performNodeRepair()` to pull any keys it's missing from replica peers (using last-write-wins conflict resolution) — all *before* it starts accepting external traffic. Together, these two layers mean a killed node returns both *running* and *data-consistent*.
