# DistriCache Architecture Deep-Dive

**DistriCache** is a distributed, fault-tolerant, in-memory key-value cache designed with consistent hashing, primary-replica write replication, proactive heartbeat-based failure detection, and client-side direct routing.

---

## 1. System Overview & Component Roles

The system consists of three primary components:

```mermaid
graph TD
    subgraph Cluster Layer
        Coord["Coordinator (Port 4000)<br/>- Node Membership /join<br/>- Topology Tracker /topology<br/>- Proactive Failure Detector<br/>- JWT Token Authority /auth/token"]
        Node1["Cache Node 1 (Port 3001)<br/>- LRU + TTL Store<br/>- Replication Forwarder<br/>- Heartbeat Sender"]
        Node2["Cache Node 2 (Port 3002)<br/>- LRU + TTL Store<br/>- Replication Forwarder<br/>- Heartbeat Sender"]
        Node3["Cache Node 3 (Port 3003)<br/>- LRU + TTL Store<br/>- Replication Forwarder<br/>- Heartbeat Sender"]
    end

    Client["CacheClient (Application Layer)<br/>- Local Consistent Hash Ring<br/>- Periodic Topology Sync (5s)<br/>- Direct Node HTTP Routing<br/>- Automatic Read Failover"]

    Client -- "1. Polls /topology & /auth/token" --> Coord
    Client == "2. Direct HTTP GET/SET/DELETE" ==> Node1
    Client == "2. Direct HTTP GET/SET/DELETE" ==> Node2
    Client == "2. Direct HTTP GET/SET/DELETE" ==> Node3

    Node1 -- "POST /heartbeat (1s)" --> Coord
    Node2 -- "POST /heartbeat (1s)" --> Coord
    Node3 -- "POST /heartbeat (1s)" --> Coord

    Node1 <== "POST /replicate (X-Internal-Secret)" ==> Node2
    Node2 <== "POST /replicate (X-Internal-Secret)" ==> Node3
```

- **Coordinator Service**: A lightweight discovery service that maintains cluster membership, issues JWT client authentication tokens, processes periodic node heartbeats, and proactively marks dead nodes offline.
- **Cache Nodes**: Independent in-memory key-value storage processes backed by $O(1)$ LRU doubly linked lists and hash maps with dual TTL expiration (lazy check + background sweep). Nodes synchronously forward writes to replica nodes via `POST /replicate`.
- **CacheClient**: Public client library that polls the Coordinator for topology updates, computes key placement locally on an internal consistent hash ring, sends requests directly to responsible cache nodes over HTTP, and automatically fails over reads if a node is unreachable.

---

## 2. Consistent Hash Ring & Virtual Nodes

DistriCache hashes physical node identifiers and cache keys onto a 32-bit numeric ring space $[0, 2^{32} - 1]$ using SHA-1.

To prevent hotspots and uneven data placement, each physical node generates **100 virtual node points** on the ring (e.g. `node-1#vnode-0`, `node-1#vnode-1`, ..., `node-1#vnode-99`):

```mermaid
ringchart
    title Consistent Hash Ring Space (0 to 2^32 - 1)
    "node-1#vnode-12": 10
    "node-2#vnode-44": 10
    "node-3#vnode-89": 10
    "node-1#vnode-77": 10
    "node-2#vnode-03": 10
    "node-3#vnode-15": 10
```

### Key Lookup & Replica Assignment (`node/ring.js`):
1. **Primary Node**: Given a `key`, `findNode(key)` computes $\text{hash}(key)$ using SHA-1, performs a binary search to find the smallest virtual node point hash $\ge \text{hash}(key)$, and returns the associated physical `nodeId` (wrapping around to index 0 if hash exceeds all ring points).
2. **Replica Set (`getReplicaNodes(key, N)`)**: Walks clockwise around the ring from $\text{hash}(key)$ to collect $N$ **distinct physical nodes**, skipping any virtual points belonging to physical nodes already present in the replica set.

---

## 3. Write-Path Replication Sequence

When a client executes `client.set(key, value, ttl)`:

```mermaid
sequenceDiagram
    autonumber
    actor Client as CacheClient
    participant Primary as Primary Node (node-1)
    participant Replica as Replica Node (node-2)

    Client->>Primary: POST /set { key, value, ttl_seconds } (Auth: Bearer JWT)
    Note over Primary: 1. Write to local LRU + TTL Store O(1)
    Primary->>Replica: POST /replicate { action: 'set', key, value } (X-Internal-Secret)
    Note over Replica: 2. Write to replica store (isReplicated=true)
    Replica-->>Primary: HTTP 200 OK { success: true, replicated: true }
    Primary-->>Client: HTTP 200 OK { success: true }
```

> **Write Availability Trade-off**: If the synchronous HTTP call to `Replica Node` fails or times out, `Primary Node` logs a replication warning but STILL returns success to `Client`. This favors **High Availability (AP model)** so write operations remain available during partial node outages.

---

## 4. Read-Path & Client Failover Sequence

When a client executes `client.get(key)`:

```mermaid
sequenceDiagram
    autonumber
    actor Client as CacheClient
    participant Primary as Primary Node (node-1 DEAD)
    participant Replica as Replica Node (node-2 ALIVE)

    Client->>Primary: GET /get/:key (Timeout: 500ms)
    Note over Primary: Node process crashed / network failure
    Primary--xClient: Connection Refused / Timeout 500ms
    Note over Client: Catch Error -> Failover Warning -> Retry next replica
    Client->>Replica: GET /get/:key (Timeout: 500ms)
    Note over Replica: Read from local store
    Replica-->>Client: HTTP 200 OK { value: "data", found: true }
```

---

## 5. Heartbeat & Proactive Failure Detection

```mermaid
sequenceDiagram
    autonumber
    participant Node as Cache Node (node-1)
    participant Coord as Coordinator Service
    actor Client as CacheClient

    loop Every 1,000ms
        Node->>Coord: POST /heartbeat { node_id: "node-1" }
        Coord-->>Node: HTTP 200 OK { status: "alive" }
    end

    Note over Node: Node crashes at T=0.0s (Heartbeats stop)

    loop Every 1,000ms Failure Detection Sweep
        Note over Coord: Check Date.now() - node.last_seen
    end

    Note over Coord: T=3.2s: Missed 3 consecutive heartbeats (>3000ms)<br/>Mark node-1 DEAD & remove from GET /topology

    Client->>Coord: GET /topology (Periodic poll)
    Coord-->>Client: HTTP 200 OK { nodes: ["node-2", "node-3"] }
    Note over Client: Local ring updated. node-1 removed.<br/>Next GET routed directly to node-2 with ZERO HTTP retries!
```
