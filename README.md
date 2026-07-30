# DistriCache - Distributed In-Memory Key-Value Cache

**DistriCache** is a high-performance distributed in-memory key-value cache (a simplified Redis Cluster).

---

## Project Structure

```
districache/
├── node/
│   ├── store.js          # LRU + TTL core data structure (Map + Doubly Linked List)
│   ├── ring.js            # Consistent Hash Ring (SHA-1 + 100 Virtual Nodes per physical node)
│   └── server.js          # Node HTTP Server (/set, /get, /delete, /health)
├── client/
│   ├── ring_client.js      # Topology synchronizer & node mapping finder
│   └── cache_client.js     # Public client library API with direct HTTP node routing
├── coordinator/
│   └── coordinator.js      # Cluster coordinator managing node membership (/join, /topology)
├── test/
│   ├── store.test.js       # Store correctness & O(1) complexity unit tests
│   ├── ring.test.js        # Ring distribution & virtual node efficiency tests
│   └── client.test.js      # Client routing end-to-end unit tests
├── bench/
│   ├── bench.js            # HTTP benchmark script (100k SET + 100k GET)
│   └── rebalance-bench.js  # Key rebalancing benchmark (3 -> 4 nodes scaling)
├── Dockerfile              # Docker container build script
├── docker-compose.yml       # Orchestrates 1 coordinator + 3 cache nodes
├── package.json            # Scripts & project dependencies
└── README.md              # Project documentation & benchmark metrics
```

---

## Getting Started

### 1. Installation

```bash
npm install
```

### 2. Running with Docker Compose

Spin up 1 Coordinator (port 4000) and 3 Cache Nodes (`node-1`: 3001, `node-2`: 3002, `node-3`: 3003):

```bash
docker-compose up --build
```
*(or `docker compose up --build`)*

### 3. Running Locally (Without Docker)

1. **Start Coordinator**:
   ```bash
   npm run coordinator
   ```
2. **Start Cache Nodes**:
   ```bash
   PORT=3001 NODE_ID=node-1 HOST=localhost COORDINATOR_URL=http://localhost:4000 npm start
   PORT=3002 NODE_ID=node-2 HOST=localhost COORDINATOR_URL=http://localhost:4000 npm start
   PORT=3003 NODE_ID=node-3 HOST=localhost COORDINATOR_URL=http://localhost:4000 npm start
   ```

---

## Running Unit Tests & Benchmarks

### 1. Execute All Unit Tests

Runs test suites for LRU store, Consistent Hashing ring distribution, and Cache Client direct routing:

```bash
npm test
```

### 2. Run Rebalance Benchmark

Measures the key migration percentage when scaling a cluster from 3 physical nodes to 4 physical nodes across 10,000 keys:

```bash
npm run bench:rebalance
```

#### Measured Rebalance Results (3 Nodes -> 4 Nodes)

- **Total Keys Evaluated**: 10,000
- **Virtual Nodes per Node**: 100
- **Keys Rebalanced**: 2,476
- **Measured Rebalance Ratio**: **24.76%**
- **Theoretical Optimum ($1/N_{new}$)**: **25.00%** ($1/4$)

> **Key Takeaway**: Standard modulo hashing ($key \pmod N$) reassigns $\sim 75\%$ of all keys when scaling from 3 to 4 nodes. Consistent Hashing with 100 virtual nodes reassigns **only 24.76%** (virtually equal to the theoretical minimum of 25.00%), proving minimal cache disruption during cluster re-scaling.

### 3. Virtual Node Distribution Impact

The test suite (`test/ring.test.js`) proves the critical role of virtual nodes by evaluating 10,000 keys across 3 physical nodes:

| Configuration | node-1 Keys | node-2 Keys | node-3 Keys | Standard Deviation |
| :--- | :--- | :--- | :--- | :--- |
| **WITHOUT Virtual Nodes (1 point/node)** | 2,489 | 309 | 7,202 | **2,876.69** (Severe Imbalance) |
| **WITH Virtual Nodes (100 points/node)** | 2,836 | 3,711 | 3,453 | **367.10** (Balanced Distribution) |

---

## API Summary

### Coordinator API (Port 4000)
- `POST /join` - `{ "node_id": "node-1", "host": "localhost", "port": 3001 }` → Register node metadata.
- `GET /topology` → Returns list of all live registered nodes.

### Cache Node API (Ports 3001, 3002, 3003, etc.)
- `POST /set` - `{ "key": "user:1", "value": "Alice", "ttl_seconds": 60 }` → Set key on node.
- `GET /get/:key` → Return value and existence flag.
- `DELETE /delete/:key` → Delete key from node.
- `GET /health` → Return node memory, item count, and virtual ring positions.
