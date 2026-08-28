const crypto = require('crypto');

/**
 * Utility function to compute a 32-bit unsigned integer hash using SHA-1.
 * @param {string} input 
 * @returns {number} Unsigned 32-bit integer [0, 2^32 - 1]
 */
function hashSHA1(input) {
  const hex = crypto.createHash('sha1').update(String(input)).digest('hex');
  // Read first 8 hex characters (32 bits) as unsigned integer
  return parseInt(hex.substring(0, 8), 16);
}

class ConsistentHashRing {
  /**
   * @param {Object} options
   * @param {number} [options.vnodesPerNode=100] - Number of virtual nodes per physical node
   */
  constructor({ vnodesPerNode = 100 } = {}) {
    this.vnodesPerNode = vnodesPerNode;
    // Sorted array of { hash: number, nodeId: string, vnodeId: string }
    this.ring = [];
    // Set of registered physical node IDs
    this.nodes = new Set();
  }

  /**
   * Add a physical node to the ring, generating virtual node points
   * @param {string} nodeId 
   */
  addNode(nodeId) {
    if (!nodeId || this.nodes.has(nodeId)) {
      return;
    }

    this.nodes.add(nodeId);

    for (let i = 0; i < this.vnodesPerNode; i++) {
      const vnodeId = `${nodeId}#vnode-${i}`;
      const h = hashSHA1(vnodeId);
      this.ring.push({
        hash: h,
        nodeId: nodeId,
        vnodeId: vnodeId
      });
    }

    // Sort ring points ascending by hash
    this.ring.sort((a, b) => a.hash - b.hash);
  }

  /**
   * Remove a physical node and all its virtual node points from the ring
   * @param {string} nodeId 
   */
  removeNode(nodeId) {
    if (!this.nodes.has(nodeId)) {
      return;
    }

    this.nodes.delete(nodeId);
    this.ring = this.ring.filter((point) => point.nodeId !== nodeId);
  }

  /**
   * Binary search to find the index of the first virtual node point with hash >= targetHash.
   * Wraps around to 0 if targetHash > max ring hash.
   * @private
   */
  _findRingIndex(targetHash) {
    if (this.ring.length === 0) return -1;
    
    // Wrap around to ring index 0 if hash is greater than all ring points
    if (targetHash > this.ring[this.ring.length - 1].hash) {
      return 0;
    }

    let low = 0;
    let high = this.ring.length - 1;
    let resultIdx = 0;

    while (low <= high) {
      const mid = Math.floor((low + high) / 2);
      if (this.ring[mid].hash >= targetHash) {
        resultIdx = mid;
        high = mid - 1; // Look for smaller candidate
      } else {
        low = mid + 1;
      }
    }

    return resultIdx;
  }

  /**
   * Locate the primary physical node that owns a given key
   * @param {string} key 
   * @returns {string|null} Physical node ID or null if ring is empty
   */
  findNode(key) {
    if (this.ring.length === 0) {
      return null;
    }

    const keyHash = hashSHA1(key);
    const index = this._findRingIndex(keyHash);
    return this.ring[index].nodeId;
  }

  /**
   * Get the primary owner node PLUS the next (replicationFactor - 1) distinct physical nodes
   * walking clockwise around the ring. Skips virtual points belonging to already selected physical nodes.
   * @param {string} key 
   * @param {number} [replicationFactor=2] 
   * @returns {string[]} Array of distinct physical node IDs [primary, replica1, ...]
   */
  getReplicaNodes(key, replicationFactor = 2) {
    if (this.ring.length === 0) return [];
    const targetCount = Math.min(replicationFactor, this.nodes.size);
    if (targetCount <= 0) return [];

    const keyHash = hashSHA1(key);
    const startIdx = this._findRingIndex(keyHash);
    if (startIdx === -1) return [];

    const result = [];
    const seenNodes = new Set();
    const len = this.ring.length;

    for (let i = 0; i < len; i++) {
      const idx = (startIdx + i) % len;
      const point = this.ring[idx];
      if (!seenNodes.has(point.nodeId)) {
        seenNodes.add(point.nodeId);
        result.push(point.nodeId);
        if (result.length === targetCount) {
          break;
        }
      }
    }

    return result;
  }

  /**
   * Check if a given physical node owns a key as primary or replica in the current ring topology
   * @param {string} key 
   * @param {string} nodeId 
   * @param {number} [replicationFactor=2] 
   * @returns {boolean}
   */
  isKeyOwnedByNode(key, nodeId, replicationFactor = 2) {
    if (!key || !nodeId) return false;
    const owners = this.getReplicaNodes(key, replicationFactor);
    return owners.includes(nodeId);
  }

  /**
   * Filter list of keys to return only those owned by target nodeId
   * @param {string[]} keys 
   * @param {string} nodeId 
   * @param {number} [replicationFactor=2] 
   * @returns {string[]}
   */
  getOwnedKeysForNode(keys, nodeId, replicationFactor = 2) {
    if (!Array.isArray(keys)) return [];
    return keys.filter(key => this.isKeyOwnedByNode(key, nodeId, replicationFactor));
  }

  /**
   * Get all virtual node hash positions for a specific physical node
   * @param {string} nodeId 
   * @returns {number[]} Array of hash values
   */
  getPositions(nodeId) {
    return this.ring
      .filter((point) => point.nodeId === nodeId)
      .map((point) => point.hash);
  }

  /**
   * Get list of all physical node IDs currently registered
   * @returns {string[]}
   */
  getNodes() {
    return Array.from(this.nodes);
  }

  /**
   * Get total number of virtual points on the ring
   * @returns {number}
   */
  getVnodeCount() {
    return this.ring.length;
  }
}

module.exports = {
  ConsistentHashRing,
  hashSHA1
};
