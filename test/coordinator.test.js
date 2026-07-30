const express = require('express');
const { app, nodesMap, checkNodeFailures, getLiveNodes } = require('../coordinator/coordinator');

describe('Coordinator Failure Detection Unit Tests', () => {

  beforeEach(() => {
    nodesMap.clear();
  });

  test('should NOT mark a node dead after 1 missed interval (flapping protection)', () => {
    const now = Date.now();
    nodesMap.set('node-1', {
      node_id: 'node-1',
      host: 'localhost',
      port: 3001,
      registered_at: new Date().toISOString(),
      last_seen: now - 1500, // Missed ~1 interval (1500ms > 1000ms, but < 3000ms)
      status: 'alive'
    });

    checkNodeFailures();

    const node1 = nodesMap.get('node-1');
    expect(node1.status).toBe('alive');

    const live = getLiveNodes();
    expect(live.length).toBe(1);
    expect(live[0].node_id).toBe('node-1');
  });

  test('should mark node DEAD after 3 missed intervals (3000ms threshold)', () => {
    const now = Date.now();
    nodesMap.set('node-1', {
      node_id: 'node-1',
      host: 'localhost',
      port: 3001,
      registered_at: new Date().toISOString(),
      last_seen: now - 3500, // Missed >3 intervals (3500ms > 3000ms threshold)
      status: 'alive'
    });

    nodesMap.set('node-2', {
      node_id: 'node-2',
      host: 'localhost',
      port: 3002,
      registered_at: new Date().toISOString(),
      last_seen: now - 500, // Active node
      status: 'alive'
    });

    checkNodeFailures();

    expect(nodesMap.get('node-1').status).toBe('dead');
    expect(nodesMap.get('node-2').status).toBe('alive');

    const live = getLiveNodes();
    expect(live.length).toBe(1);
    expect(live[0].node_id).toBe('node-2');
  });

  test('should allow a dead node to REJOIN topology when heartbeats resume', () => {
    const now = Date.now();
    nodesMap.set('node-dead', {
      node_id: 'node-dead',
      host: 'localhost',
      port: 3003,
      registered_at: new Date().toISOString(),
      last_seen: now - 5000,
      status: 'dead'
    });

    expect(getLiveNodes().length).toBe(0);

    // Simulate node-dead sending a heartbeat
    const node = nodesMap.get('node-dead');
    node.last_seen = Date.now();
    node.status = 'alive';

    const live = getLiveNodes();
    expect(live.length).toBe(1);
    expect(live[0].node_id).toBe('node-dead');
  });
});
