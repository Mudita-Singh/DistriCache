const LRUStore = require('../node/store');

describe('LRUStore Unit Tests', () => {

  describe('1. Basic set/get/delete correctness', () => {
    let store;
    beforeEach(() => {
      store = new LRUStore({ maxItems: 10, enableSweep: false });
    });

    test('should set and get values correctly', () => {
      store.set('key1', 'value1');
      store.set('key2', { foo: 'bar' });
      store.set('key3', 12345);

      expect(store.get('key1')).toEqual({ value: 'value1', found: true });
      expect(store.get('key2')).toEqual({ value: { foo: 'bar' }, found: true });
      expect(store.get('key3')).toEqual({ value: 12345, found: true });
    });

    test('should return found: false for non-existent keys', () => {
      expect(store.get('unknown')).toEqual({ value: null, found: false });
    });

    test('should update existing keys without increasing item count', () => {
      store.set('key1', 'v1');
      expect(store.getItemCount()).toBe(1);

      store.set('key1', 'v2');
      expect(store.getItemCount()).toBe(1);
      expect(store.get('key1')).toEqual({ value: 'v2', found: true });
    });

    test('should delete keys correctly', () => {
      store.set('key1', 'v1');
      expect(store.delete('key1')).toBe(true);
      expect(store.get('key1')).toEqual({ value: null, found: false });
      expect(store.getItemCount()).toBe(0);

      // Deleting non-existent key returns false
      expect(store.delete('key1')).toBe(false);
    });
  });

  describe('2. LRU Eviction Order', () => {
    test('should evict the least recently used item when maxItems is reached', () => {
      const store = new LRUStore({ maxItems: 3, enableSweep: false });

      store.set('A', 1);
      store.set('B', 2);
      store.set('C', 3);
      // Recency order (MRU -> LRU): C, B, A

      // Adding D should evict A
      store.set('D', 4);

      expect(store.get('A')).toEqual({ value: null, found: false });
      expect(store.get('B')).toEqual({ value: 2, found: true });
      expect(store.get('C')).toEqual({ value: 3, found: true });
      expect(store.get('D')).toEqual({ value: 4, found: true });
    });

    test('should promote item on get() so it is not evicted next', () => {
      const store = new LRUStore({ maxItems: 3, enableSweep: false });

      store.set('A', 1);
      store.set('B', 2);
      store.set('C', 3);
      // Initial recency order (MRU -> LRU): C, B, A

      // Accessing A promotes A to MRU position (A, C, B)
      const res = store.get('A');
      expect(res.found).toBe(true);

      // Adding D should now evict B (since B is now LRU)
      store.set('D', 4);

      expect(store.get('B')).toEqual({ value: null, found: false }); // B evicted
      expect(store.get('A')).toEqual({ value: 1, found: true });    // A still present!
      expect(store.get('C')).toEqual({ value: 3, found: true });
      expect(store.get('D')).toEqual({ value: 4, found: true });
    });
  });

  describe('3. TTL Expiry (Fake Timers)', () => {
    beforeEach(() => {
      jest.useFakeTimers();
    });

    afterEach(() => {
      jest.useRealTimers();
    });

    test('should perform lazy eviction on get() after TTL expires', () => {
      const store = new LRUStore({ maxItems: 10, enableSweep: false });

      store.set('tempKey', 'tempVal', 5); // 5 seconds TTL

      // Advance by 4 seconds - item should still be valid
      jest.advanceTimersByTime(4000);
      expect(store.get('tempKey')).toEqual({ value: 'tempVal', found: true });

      // Advance past TTL (2 more seconds -> 6s total)
      jest.advanceTimersByTime(2000);

      // Lazy check on get() should evict item
      expect(store.get('tempKey')).toEqual({ value: null, found: false });
      expect(store.getItemCount()).toBe(0);
    });

    test('should perform background sweep to clean unread expired keys', () => {
      const store = new LRUStore({
        maxItems: 10,
        sweepIntervalMs: 1000,
        enableSweep: true
      });

      // Set key with 2 seconds TTL and NEVER call get() on it
      store.set('unreadKey', 'data', 2);
      expect(store.getItemCount()).toBe(1);

      // Advance timers by 2.5 seconds (2500 ms) so TTL expires and background sweep runs
      jest.advanceTimersByTime(2500);

      // Background sweep should have removed unreadKey without any get() call
      expect(store.getItemCount()).toBe(0);

      store.stopSweep();
    });
  });

  describe('4. Store Complexity Verification Benchmark (100k ops)', () => {
    beforeAll(() => {
      jest.useRealTimers();
    });

    test('should maintain O(1) performance curve as store fills up to 100,000 items', () => {
      const totalOps = 100000;
      const chunkSize = 10000;
      const numChunks = totalOps / chunkSize;
      const store = new LRUStore({ maxItems: totalOps, enableSweep: false });

      const setChunkTimesMs = [];
      const getChunkTimesMs = [];

      console.log('\n--- LRU Store O(1) Performance Benchmark Curve (100k ops) ---');

      // Run 100k SET operations in 10k chunks
      for (let chunk = 0; chunk < numChunks; chunk++) {
        const start = performance.now();
        for (let i = 0; i < chunkSize; i++) {
          const idx = chunk * chunkSize + i;
          store.set(`key_${idx}`, `value_${idx}`);
        }
        const end = performance.now();
        const duration = end - start;
        setChunkTimesMs.push(duration);
      }

      // Run 100k GET operations in 10k chunks
      for (let chunk = 0; chunk < numChunks; chunk++) {
        const start = performance.now();
        for (let i = 0; i < chunkSize; i++) {
          const idx = chunk * chunkSize + i;
          store.get(`key_${idx}`);
        }
        const end = performance.now();
        const duration = end - start;
        getChunkTimesMs.push(duration);
      }

      // Print timing table
      console.log('Fill Level | Items Range       | 10k SETs (ms) | 10k GETs (ms) | ns / SET | ns / GET');
      console.log('----------------------------------------------------------------------------------');
      for (let c = 0; c < numChunks; c++) {
        const fillPercent = `${((c + 1) * 10).toString().padStart(3, ' ')}%`;
        const itemRange = `${(c * chunkSize).toString().padStart(6, ' ')} - ${((c + 1) * chunkSize).toString().padStart(6, ' ')}`;
        const setMs = setChunkTimesMs[c].toFixed(2).padStart(11, ' ');
        const getMs = getChunkTimesMs[c].toFixed(2).padStart(11, ' ');
        const nsPerSet = ((setChunkTimesMs[c] * 1e6) / chunkSize).toFixed(0).padStart(8, ' ');
        const nsPerGet = ((getChunkTimesMs[c] * 1e6) / chunkSize).toFixed(0).padStart(8, ' ');

        console.log(`   ${fillPercent}   | ${itemRange} | ${setMs} | ${getMs} | ${nsPerSet} | ${nsPerGet}`);
      }

      const avgSetMs = setChunkTimesMs.reduce((a, b) => a + b, 0) / numChunks;
      const avgGetMs = getChunkTimesMs.reduce((a, b) => a + b, 0) / numChunks;

      console.log('----------------------------------------------------------------------------------');
      console.log(`Average time per 10k SET ops: ${avgSetMs.toFixed(2)} ms (${((avgSetMs * 1e6) / chunkSize).toFixed(0)} ns/op)`);
      console.log(`Average time per 10k GET ops: ${avgGetMs.toFixed(2)} ms (${((avgGetMs * 1e6) / chunkSize).toFixed(0)} ns/op)`);

      // Verify flat O(1) curve: last chunk time should not be significantly worse than first chunk
      // Allowing reasonable variance for GC pauses or JIT compilation
      const firstSetMs = setChunkTimesMs[0];
      const lastSetMs = setChunkTimesMs[numChunks - 1];
      const firstGetMs = getChunkTimesMs[0];
      const lastGetMs = getChunkTimesMs[numChunks - 1];

      // O(1) assertion: time per operation remains flat (under 3x ratio between start and end fill levels)
      expect(lastSetMs / firstSetMs).toBeLessThan(3.5);
      expect(lastGetMs / firstGetMs).toBeLessThan(3.5);
    });
  });
});
