# DistriCache - Phase 1 Single Node

**DistriCache** is a distributed in-memory key-value cache (a simplified Redis Cluster). This repository contains Phase 1: a high-performance single-node in-memory store featuring $O(1)$ LRU eviction, dual TTL expiration, an Express HTTP API, comprehensive unit testing, and standalone HTTP benchmarking tools.

---

## Folder Structure

```
districache/
├── node/
│   ├── store.js       # LRU + TTL core data structure (Map + Doubly Linked List)
│   └── server.js      # Express HTTP server & API endpoints
├── test/
│   └── store.test.js  # Jest unit tests & store complexity benchmark
├── bench/
│   └── bench.js       # Standalone HTTP benchmark script (100k SET + 100k GET)
├── package.json       # Dependencies & npm scripts
└── README.md          # Architecture & usage instructions
```

---

## Getting Started

### 1. Installation

Install project dependencies:

```bash
npm install
```

### 2. Running the Node Server

Start the DistriCache HTTP server on default port `3000`:

```bash
npm start
```

Custom configuration via environment variables:

```bash
PORT=4000 NODE_ID=node-prod-1 MAX_ITEMS=500000 npm start
```

### 3. API Reference

- **`POST /set`**
  - **Body**: `{ "key": "user:100", "value": { "name": "Alice" }, "ttl_seconds": 60 }`
  - **Response**: `{ "success": true }`

- **`GET /get/:key`**
  - **Response (Found)**: `{ "value": { "name": "Alice" }, "found": true }`
  - **Response (Not Found / Expired)**: `{ "value": null, "found": false }`

- **`DELETE /delete/:key`**
  - **Response**: `{ "success": true }`

- **`GET /health`**
  - **Response**: `{ "status": "ok", "node_id": "node-1", "memory_used": 14285712, "item_count": 100 }`

---

## Running Unit Tests & O(1) Store Verification

Run all unit tests and the 100k store complexity verification curve:

```bash
npm test
```

The test suite verifies:
1. **Basic Correctness**: `set`, `get`, `delete`, and value updates.
2. **LRU Eviction**: Eviction order when `maxItems` capacity is reached, including item promotion via `get()`.
3. **TTL Expiry**: Lazy eviction on `get()` and active background sweep cleanup using Jest fake timers.
4. **$O(1)$ Performance Curve**: Runs 100,000 `set` and `get` operations, outputting execution timing curves across 10k buckets.

---

## Running the Standalone HTTP Benchmark

Start the cache node server first:

```bash
npm start
```

In a separate terminal window, run the HTTP benchmark (executes 100k SET + 100k GET operations):

```bash
npm run bench
```

Optional parameters:

```bash
TARGET_URL=http://127.0.0.1:3000 TOTAL_OPS=100000 CONCURRENCY=50 npm run bench
```

---

## TTL Strategy & Architecture Decision

DistriCache uses a **Dual Expiration Mechanism** combining **Lazy Expiration** and a **Background Sweep**:

1. **Lazy Expiration**:
   - **Mechanism**: When `get(key)` or `has(key)` is invoked, the key's `expiresAt` timestamp is checked against `Date.now()`. If the key has expired, it is immediately deleted from both the hash map and the doubly linked list.
   - **Advantage**: Zero overhead during write operations (`set`). Keeps reads fast without scanning timers upfront.

2. **Background Sweep**:
   - **Mechanism**: A periodic timer (`setInterval`) runs in the background to scan stored items and remove expired keys.
   - **Why Both Are Required**: Relying *exclusively* on lazy expiration causes a memory leak for unread keys. If a key is set with a TTL but is **never requested again**, lazy expiration will never be triggered for it. Over time, these orphaned expired keys would linger in memory indefinitely until forced out by LRU eviction. The background sweep actively reclaims memory from unread expired keys.
