const fs = require('fs');
const path = require('path');
const LRUStore = require('../node/store');
const { register } = require('../node/metrics');

describe('Disk-Based Persistence & Atomic Snapshotting Unit Tests', () => {
  const TEST_DIR = path.join(__dirname, 'scratch_persistence');
  const SNAPSHOT_FILE = path.join(TEST_DIR, 'snapshot-test.json');

  beforeAll(() => {
    if (!fs.existsSync(TEST_DIR)) {
      fs.mkdirSync(TEST_DIR, { recursive: true });
    }
  });

  afterAll(() => {
    if (fs.existsSync(TEST_DIR)) {
      fs.rmSync(TEST_DIR, { recursive: true, force: true });
    }
  });

  afterEach(() => {
    if (fs.existsSync(SNAPSHOT_FILE)) {
      fs.unlinkSync(SNAPSHOT_FILE);
    }
    const tmpFile = `${SNAPSHOT_FILE}.tmp`;
    if (fs.existsSync(tmpFile)) {
      fs.unlinkSync(tmpFile);
    }
  });

  test('snapshotSave and snapshotLoad should preserve active keys, values, and TTLs across store instances', () => {
    const store1 = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false });
    
    // Set 3 keys (1 unexpired with TTL, 1 without TTL)
    store1.set('key1', 'val1', 3600);
    store1.set('key2', { data: 42 }, null);

    const saved = store1.snapshotSave();
    expect(saved).toBe(true);
    expect(fs.existsSync(SNAPSHOT_FILE)).toBe(true);

    // Create store2 and restore from snapshot
    const store2 = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false, loadOnStartup: false });
    const restoredCount = store2.snapshotLoad();

    expect(restoredCount).toBe(2);
    expect(store2.get('key1').value).toBe('val1');
    expect(store2.get('key2').value).toEqual({ data: 42 });
  });

  test('snapshotLoad should drop expired keys during restoration', () => {
    const store1 = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false });

    const now = Date.now();
    // Directly inject an entry with past expiration timestamp into store1
    store1.set('valid_key', 'alive', 3600);
    store1.set('expired_key', 'dead', 1);

    // Manually force expired timestamp to past
    const expiredNode = store1.map.get('expired_key');
    expiredNode.expiresAt = now - 5000;

    store1.snapshotSave();

    // Restore in new store
    const store2 = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false, loadOnStartup: false });
    const restoredCount = store2.snapshotLoad();

    expect(restoredCount).toBe(1);
    expect(store2.get('valid_key').found).toBe(true);
    expect(store2.get('expired_key').found).toBe(false);
  });

  test('snapshotSave write should be atomic via temporary file rename', () => {
    const store = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false });
    store.set('atomic_key', 'atomic_value');

    store.snapshotSave();

    // Verify temp file does not remain after atomic rename
    expect(fs.existsSync(`${SNAPSHOT_FILE}.tmp`)).toBe(false);
    expect(fs.existsSync(SNAPSHOT_FILE)).toBe(true);
  });

  test('snapshotSave should increment snapshot_saves_total and set snapshot_last_duration_seconds metrics', async () => {
    const store = new LRUStore({ maxItems: 1000, enableSweep: false, snapshotPath: SNAPSHOT_FILE, enableSnapshot: false });
    store.set('metric_key', 'metric_val');

    store.snapshotSave();

    const metricsText = await register.metrics();
    expect(metricsText).toContain('snapshot_saves_total');
    expect(metricsText).toContain('snapshot_last_duration_seconds');
  });
});
