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

class Node {
  constructor(key, value, expiresAt = null) {
    this.key = key;
    this.value = value;
    this.expiresAt = expiresAt;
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
   */
  constructor({ maxItems = 10000, sweepIntervalMs = 1000, enableSweep = true } = {}) {
    this.maxItems = maxItems;
    this.sweepIntervalMs = sweepIntervalMs;
    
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
  _evictNode(node) {
    this._removeNode(node);
    this.map.delete(node.key);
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
      return { value: null, found: false };
    }

    // Lazy TTL Expiry Check
    if (this._isExpired(node)) {
      this._evictNode(node);
      return { value: null, found: false };
    }

    // Move accessed item to head (MRU)
    this._moveToHead(node);
    return { value: node.value, found: true };
  }

  /**
   * Set key-value pair with optional TTL in seconds. O(1) complexity.
   * Evicts least recently used item if max capacity is exceeded.
   * @param {string} key
   * @param {any} value
   * @param {number|null} [ttlSeconds=null]
   * @returns {boolean} true on success
   */
  set(key, value, ttlSeconds = null) {
    const now = Date.now();
    const expiresAt = ttlSeconds && ttlSeconds > 0 ? now + ttlSeconds * 1000 : null;

    const existingNode = this.map.get(key);
    if (existingNode) {
      existingNode.value = value;
      existingNode.expiresAt = expiresAt;
      this._moveToHead(existingNode);
      return true;
    }

    // If cache is at full capacity, evict the LRU item before adding new one
    if (this.map.size >= this.maxItems) {
      const lruNode = this._popTail();
      if (lruNode) {
        this.map.delete(lruNode.key);
      }
    }

    const newNode = new Node(key, value, expiresAt);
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
