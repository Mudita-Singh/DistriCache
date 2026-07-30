const express = require('express');
const HeartbeatSender = require('../node/heartbeat');

describe('HeartbeatSender Unit Tests', () => {
  let server;
  let receivedHeartbeats = [];
  const PORT = 4010;
  const COORDINATOR_URL = `http://localhost:${PORT}`;

  beforeAll((done) => {
    const app = express();
    app.use(express.json());

    app.post('/heartbeat', (req, res) => {
      receivedHeartbeats.push({
        ...req.body,
        receivedAt: Date.now()
      });
      res.json({ success: true });
    });

    server = app.listen(PORT, done);
  });

  afterAll((done) => {
    if (server) server.close(done);
    else done();
  });

  beforeEach(() => {
    receivedHeartbeats = [];
  });

  test('should send initial heartbeat immediately and periodic heartbeats at configured interval', async () => {
    const sender = new HeartbeatSender({
      nodeId: 'test-node-1',
      coordinatorUrl: COORDINATOR_URL,
      intervalMs: 150
    });

    sender.start();

    // Wait 400ms (should receive initial + ~2 periodic = ~3 heartbeats)
    await new Promise(resolve => setTimeout(resolve, 400));
    sender.stop();

    expect(receivedHeartbeats.length).toBeGreaterThanOrEqual(2);
    expect(receivedHeartbeats[0].node_id).toBe('test-node-1');
  });
});
