/**
 * DistriCache - Single Node Core Store (LRU + TTL)
 * 
 * TTL Strategy: Dual Expiration Mechanism (Lazy Expiry + Background Sweep)
 * -----------------------------------------------------------------------
 * 1. Lazy Expiry: When a key is read via `get()` or checked via `has()`, its 
 *    expiration timestamp (`expiresAt`) is evaluated. If expired, the key is 
 *    immediately evicted from both the doubly linked list and hash map. This 
 *    ensures that reads never return stale data and incurs zero overhead for 
 *    unaccessed keys during writes.
 * 
 * 2. Background Sweep: A periodic background timer (`setInterval`) scans 
 *    stored items and evicts any expired keys.
 *    WHY BOTH ARE REQUIRED: Relying on lazy expiry alone creates a subtle memory 
 *    leak risk. If keys with a TTL are set but never read again, lazy expiry will 
 *    never be triggered for them. Over time, these orphaned, expired keys would 
 *    permanently occupy space in memory until pushed out by LRU eviction. The 
 *    background sweep actively reclaims memory from unread expired keys.
 */

const fs = require('fs');
const path = require('path');
const {
  cacheHitsTotal,
  cacheMissesTotal,
  cacheEvictionsTotal,
  snapshotSavesTotal,
  snapshotLastDurationSeconds
} = require('./metrics');

class Node {
  constructor(key, value, expiresAt = null, lastModified = null) {
    this.key = key;
    this.value = value;
    this.expiresAt = expiresAt;
    this.lastModified = lastModified || Date.now();
    this.prev = null;
    this.next = null;
  }
}

class LRUStore {
  /**
   * @param {Object} options
   * @param {number} [options.maxItems=10000] - Maximum capacity of the cache
   * @param {number} [options.sweepIntervalMs=1000] - Background sweep frequency in ms
   * @param {boolean} [options.enableSweep=true] - Enable background sweep timer
   * @param {string|null} [options.snapshotPath=null] - File path for JSON snapshots
   * @param {number} [options.snapshotIntervalMs=60000] - Periodic snapshot interval in ms
   * @param {boolean} [options.enableSnapshot=true] - Enable background snapshot timer
   * @param {boolean} [options.loadOnStartup=true] - Restore snapshot on init if file exists
   */
  constructor({
    maxItems = 10000,
    sweepIntervalMs = 1000,
    enableSweep = true,
    snapshotPath = process.env.SNAPSHOT_PATH || null,
    snapshotIntervalMs = parseInt(process.env.SNAPSHOT_INTERVAL_MS || '60000', 10),
    enableSnapshot = true,
    loadOnStartup = true
  } = {}) {
    this.maxItems = maxItems;
    this.sweepIntervalMs = sweepIntervalMs;
    this.snapshotPath = snapshotPath;
    this.snapshotIntervalMs = snapshotIntervalMs;
    
    // Hash map for O(1) key -> Node lookup
    this.map = new Map();

    // Doubly linked list dummy sentinels
    // Head = Most Recently Used (MRU), Tail = Least Recently Used (LRU)
    this.head = new Node(null, null);
    this.tail = new Node(null, null);
    this.head.next = this.tail;
    this.tail.prev = this.head;

    this.sweepTimer = null;
    if (enableSweep && sweepIntervalMs > 0) {
      this.startSweep();
    }

    this.snapshotTimer = null;
    if (this.snapshotPath && loadOnStartup) {
      this.snapshotLoad();
    }
    if (this.snapshotPath && enableSnapshot && snapshotIntervalMs > 0) {
      this.startSnapshotTimer();
    }
  }

  /**
   * Insert a node right after head (MRU position)
   * @private
   */
  _addNode(node) {
    node.prev = this.head;
    node.next = this.head.next;
    this.head.next.prev = node;
    this.head.next = node;
  }

  /**
   * Remove a node from the doubly linked list
   * @private
   */
  _removeNode(node) {
    const prev = node.prev;
    const next = node.next;
    if (prev) prev.next = next;
    if (next) next.prev = prev;
    node.prev = null;
    node.next = null;
  }

  /**
   * Move an existing node to head (MRU position)
   * @private
   */
  _moveToHead(node) {
    this._removeNode(node);
    this._addNode(node);
  }

  /**
   * Pop the least recently used node (node right before tail sentinel)
   * @private
   */
  _popTail() {
    const res = this.tail.prev;
    if (res === this.head) {
      return null; // List is empty
    }
    this._removeNode(res);
    return res;
  }

  /**
   * Helper to check if a node has expired
   * @private
   */
  _isExpired(node, now = Date.now()) {
    return node.expiresAt !== null && now >= node.expiresAt;
  }

  /**
   * Helper to evict a specific node completely
   * @private
   */
  _evictNode(node, isEviction = false) {
    this._removeNode(node);
    this.map.delete(node.key);
    if (isEviction) {
      cacheEvictionsTotal.inc();
    }
  }

  /**
   * Get value by key. O(1) complexity.
   * Touches the item to move it to MRU if found and valid.
   * Performs lazy expiration check.
   * @param {string} key
   * @returns {{ value: any, found: boolean }}
   */
  get(key) {
    const node = this.map.get(key);
    if (!node) {
      cacheMissesTotal.inc();
      return { value: null, found: false };
    }

    // Lazy TTL Expiry Check
    if (this._isExpired(node)) {
      this._evictNode(node, true);
      cacheMissesTotal.inc();
      return { value: null, found: false };
    }

    // Move accessed item to head (MRU)
    this._moveToHead(node);
    cacheHitsTotal.inc();
    return { value: node.value, found: true };
  }

  /**
   * Set key-value pair with optional TTL in seconds and lastModified timestamp. O(1) complexity.
   * Enforces Last-Write-Wins (LWW): if entry already exists, only overwrites if lastModified >= existing.lastModified.
   * Evicts least recently used item if max capacity is exceeded.
   * @param {string} key
   * @param {any} value
   * @param {number|null} [ttlSeconds=null]
   * @param {number|null} [lastModified=null]
   * @returns {boolean} true if value was set or updated, false if skipped due to older lastModified
   */
  set(key, value, ttlSeconds = null, lastModified = null) {
    const now = Date.now();
    const expiresAt = ttlSeconds && ttlSeconds > 0 ? now + ttlSeconds * 1000 : null;
    const nodeLastModified = lastModified || now;

    const existingNode = this.map.get(key);
    if (existingNode) {
      // Last-Write-Wins: only update if incoming write is newer or equal
      if (nodeLastModified < existingNode.lastModified) {
        return false;
      }
      existingNode.value = value;
      existingNode.expiresAt = expiresAt;
      existingNode.lastModified = nodeLastModified;
      this._moveToHead(existingNode);
      return true;
    }

    // If cache is at full capacity, evict the LRU item before adding new one
    if (this.map.size >= this.maxItems) {
      const lruNode = this._popTail();
      if (lruNode) {
        this.map.delete(lruNode.key);
        cacheEvictionsTotal.inc();
      }
    }

    const newNode = new Node(key, value, expiresAt, nodeLastModified);
    this.map.set(key, newNode);
    this._addNode(newNode);
    return true;
  }

  /**
   * Delete a key from the store. O(1) complexity.
   * @param {string} key
   * @returns {boolean} true if key was present and deleted, false otherwise
   */
  delete(key) {
    const node = this.map.get(key);
    if (!node) {
      return false;
    }
    this._evictNode(node);
    return true;
  }

  /**
   * Execute background sweep to clean up expired keys
   * @returns {number} Count of evicted expired keys
   */
  sweepExpiredKeys() {
    const now = Date.now();
    let evictedCount = 0;

    for (const [key, node] of this.map.entries()) {
      if (this._isExpired(node, now)) {
        this._evictNode(node);
        evictedCount++;
      }
    }
    return evictedCount;
  }

  /**
   * Start the background sweep timer
   */
  startSweep() {
    if (this.sweepTimer) return;
    this.sweepTimer = setInterval(() => {
      this.sweepExpiredKeys();
    }, this.sweepIntervalMs);

    // Unref interval so it doesn't prevent Node process exit
    if (this.sweepTimer.unref) {
      this.sweepTimer.unref();
    }
  }

  /**
   * Stop the background sweep timer
   */
  stopSweep() {
    if (this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
  }

  /**
   * Serialize active cache state to disk atomically using temporary file rename.
   * @param {string} [targetPath=this.snapshotPath]
   * @returns {boolean} true on success
   */
  snapshotSave(targetPath = this.snapshotPath) {
    if (!targetPath) return false;
    const start = performance.now();

    const entries = [];
    for (const [key, node] of this.map.entries()) {
      entries.push({
        key: node.key,
        value: node.value,
        expiresAt: node.expiresAt,
        lastModified: node.lastModified
      });
    }

    const payload = JSON.stringify(entries, null, 2);
    const tempPath = `${targetPath}.tmp`;

    try {
      const dir = path.dirname(targetPath);
      if (dir && !fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }

      fs.writeFileSync(tempPath, payload, 'utf8');
      fs.renameSync(tempPath, targetPath);

      const durationSec = (performance.now() - start) / 1000;
      snapshotSavesTotal.inc();
      snapshotLastDurationSeconds.set(durationSec);
      return true;
    } catch (err) {
      if (fs.existsSync(tempPath)) {
        try { fs.unlinkSync(tempPath); } catch (_) {}
      }
      throw err;
    }
  }

  /**
   * Restore cache state from disk snapshot, skipping expired keys.
   * @param {string} [targetPath=this.snapshotPath]
   * @returns {number} Count of restored valid keys
   */
  snapshotLoad(targetPath = this.snapshotPath) {
    if (!targetPath || !fs.existsSync(targetPath)) {
      return 0;
    }

    const content = fs.readFileSync(targetPath, 'utf8');
    let entries;
    try {
      entries = JSON.parse(content);
    } catch (e) {
      return 0;
    }

    if (!Array.isArray(entries)) return 0;

    const now = Date.now();
    let restoredCount = 0;

    for (const entry of entries) {
      if (!entry || !entry.key) continue;
      if (entry.expiresAt !== null && entry.expiresAt !== undefined && now >= entry.expiresAt) {
        continue; // Drop expired key
      }

      const entryLastModified = entry.lastModified || now;
      const existing = this.map.get(entry.key);
      if (existing) {
        if (entryLastModified >= existing.lastModified) {
          existing.value = entry.value;
          existing.expiresAt = entry.expiresAt;
          existing.lastModified = entryLastModified;
          this._moveToHead(existing);
        }
      } else {
        const node = new Node(entry.key, entry.value, entry.expiresAt, entryLastModified);
        this.map.set(entry.key, node);
        this._addNode(node);
      }
      restoredCount++;
    }

    return restoredCount;
  }

  /**
   * Start periodic background snapshot timer
   */
  startSnapshotTimer() {
    if (this.snapshotTimer || !this.snapshotPath || this.snapshotIntervalMs <= 0) return;
    this.snapshotTimer = setInterval(() => {
      try {
        this.snapshotSave();
      } catch (err) {
        console.warn('[LRUStore Snapshot Warning] Periodic snapshot failed:', err.message);
      }
    }, this.snapshotIntervalMs);

    if (this.snapshotTimer.unref) {
      this.snapshotTimer.unref();
    }
  }

  /**
   * Stop periodic background snapshot timer
   */
  stopSnapshotTimer() {
    if (this.snapshotTimer) {
      clearInterval(this.snapshotTimer);
      this.snapshotTimer = null;
    }
  }

  /**
   * Return total number of active items in the store
   * @returns {number}
   */
  getItemCount() {
    return this.map.size;
  }

  /**
   * Estimate current heap memory usage in bytes
   * @returns {number}
   */
  getMemoryUsed() {
    return process.memoryUsage().heapUsed;
  }

  /**
   * Clear all items in the store
   */
  clear() {
    this.map.clear();
    this.head.next = this.tail;
    this.tail.prev = this.head;
  }
}

module.exports = LRUStore;
