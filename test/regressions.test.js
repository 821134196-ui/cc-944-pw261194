import { test } from 'node:test';
import assert from 'node:assert/strict';

import { createBroker, LEASE_STATE, PortBroker } from '../src/lease.js';
import { SimNode } from '../src/sim-node.js';
import { Link } from '../src/link.js';
import { listen } from '../src/server.js';

/** Regression tests for the failure modes found in review. Each one used to
 *  either report a bound port as free or strand a lease. */
function rig(ports = [6000]) {
  const broker = createBroker({ seed: 1 });
  let clock = 1_000_000;
  broker.now = () => clock;
  const sims = new Map();
  const add = (nodeId, opts = {}) => {
    const sim = new SimNode({ nodeId, ports, ...opts });
    sims.set(nodeId, sim);
    broker.registerNode({ nodeId, ports, link: new Link((req) => sim.handle(req)) });
    return sim;
  };
  return {
    broker,
    sims,
    add,
    advance(ms) {
      clock += ms;
      return broker.expireLeases(clock);
    },
    async reserve(opts) {
      return broker.reserve({ ttlMs: 10_000, ackTimeoutMs: 2_000, ...opts });
    },
  };
}

test('a non-authoritative inventory never frees a port', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });

  for (const reply of [
    { ok: false, error: 'not-supported' },
    { ok: true },
    { ok: true, legs: 'nope', orphanPorts: [] },
  ]) {
    assert.throws(
      () => r.broker.applyInventory('h1', reply, {}),
      (err) => err.code === 'REPORT_STALE',
    );
    assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.IN_FORCE);
    assert.equal(r.broker.portState('h1', 6000).state, 'in_force');
  }
  assert.equal(sim.isBound(6000), true);
});

test('reconnect fails closed when the inventory is rejected', async () => {
  const r = rig();
  r.add('h1');
  r.broker.attachLink('h1', new Link(() => ({ ok: false, error: 'not-supported' })));
  r.broker.nodes.get('h1').status = 'online';
  await assert.rejects(
    r.broker.reconnect('h1', new Link(() => ({ ok: false }))),
    (err) => err.code === 'REPORT_STALE',
  );
  assert.equal(r.broker.nodeView('h1').status, 'offline');
});

test('a release reply without an explicit outcome does not close the lease', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });
  r.broker.attachLink('h1', new Link(() => ({ ok: true }))); // proxy stripped the fields
  r.broker.nodes.get('h1').status = 'online';

  const out = await r.broker.release(lease.leaseId);
  assert.equal(out.state, LEASE_STATE.UNRESOLVED);
  assert.equal(r.broker.portState('h1', 6000).state, 'unresolved');
  assert.equal(sim.isBound(6000), true);
});

test('a transport error with ALLOCATION_DENIED still yields a blocking lease', async () => {
  const r = rig();
  const sim = r.add('h1');
  // The probe answers, the dispatch dies in transport.
  r.broker.nodes.get('h1').link = {
    rpc: async (req) => {
      if (req.op === 'PROBE') return sim.handle(req);
      const err = new Error('link reset');
      err.code = 'ALLOCATION_DENIED';
      throw err;
    },
  };

  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });
  assert.equal(lease.state, LEASE_STATE.PENDING);
  assert.equal(lease.dispatch, 'failed');
  await r.advance(2_001);
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.UNRESOLVED);
  assert.equal(r.broker.portState('h1', 6000).leaseId, lease.leaseId);
});

test('an unreachable transport refuses before creating a lease', async () => {
  const r = rig();
  r.add('h1');
  r.broker.nodes.get('h1').link = {
    rpc: async () => {
      throw new Error('connection refused');
    },
  };
  r.broker.nodes.get('h1').status = 'online';
  const before = r.broker.leases.size;
  await assert.rejects(
    r.reserve({ taskId: 't', nodeId: 'h1' }),
    (err) => err.code === 'ALLOCATION_DENIED',
  );
  assert.equal(r.broker.leases.size, before, 'no orphan lease was left behind');
});

test('a release interrupted by a restart is retried after recovery', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });
  r.broker.disconnect('h1', 'partition');
  await r.broker.release(lease.leaseId);

  const restored = PortBroker.fromSnapshot(r.broker.snapshot());
  restored.now = r.broker.now;
  restored.attachLink('h1', new Link((req) => sim.handle(req)));
  await restored.reconnect('h1', new Link((req) => sim.handle(req)));

  assert.equal(restored.leaseView(lease.leaseId).state, LEASE_STATE.CLOSED);
  assert.equal(sim.isBound(6000), false);
});

test('a release interrupted mid-dispatch is retried, not stranded', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });
  // Simulate "we died while the expiry RPC was in flight".
  lease.state = LEASE_STATE.EXPIRING;
  lease.expiryCommand = 'dispatching';
  await r.advance(1);
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.CLOSED);
  assert.equal(sim.isBound(6000), false);
});

test('a foreign leg is one fact and becomes sweepable once its process exits', async () => {
  const r = rig([6900]);
  const sim = r.add('h1');
  sim.legs.set('lease-from-elsewhere', {
    leaseId: 'lease-from-elsewhere', taskId: 'other-cluster', port: 6900, epoch: 1, pid: 5,
  });
  await r.broker.reconnect('h1', new Link((req) => sim.handle(req)));

  const state = r.broker.portState('h1', 6900);
  assert.equal(state.facts.length, 1, 'one fact per port, not leg + orphan');
  assert.equal(state.facts[0].source, 'leg');
  await assert.rejects(
    r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6900 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
  );

  sim.legs.delete('lease-from-elsewhere');
  const cleared = await r.broker.sweepPorts('h1', [6900]);
  assert.deepEqual(cleared, [6900]);
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6900 });
  assert.equal(lease.state, LEASE_STATE.IN_FORCE);
});

test('a lease this broker owns is never cleared by a sweep', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });
  // Even if the kernel briefly looks free, the lease still owns the port.
  sim.legs.delete(lease.leaseId);
  const cleared = await r.broker.sweepPorts('h1', [6000]);
  assert.deepEqual(cleared, [], 'nothing was cleared');
  assert.equal(r.broker.portState('h1', 6000).leaseId, lease.leaseId);
});

test('redispatch refused for port-in-use leaves the port blocked', async () => {
  const r = rig();
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000, dropAck: true });
  // The task died and a different process took the port.
  sim.legs.delete(lease.leaseId);
  sim.escape({ port: 6000 });

  await assert.rejects(
    r.broker.redispatch(lease.leaseId),
    (err) => err.code === 'ALLOCATION_DENIED',
  );
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.CLOSED);
  assert.equal(r.broker.portState('h1', 6000).state, 'orphan');
});

test('a stale inventory cannot close a lease dispatched while it was in flight', async () => {
  const r = rig([6000, 6001]);
  const sim = r.add('h1');

  // The agent answers an inventory taken while the host was still empty, but
  // the reply arrives after a bind has landed.
  const staleReply = structuredClone(await sim.handle({ op: 'INVENTORY' }));
  const seqAtFetch = r.broker.leaseSeq;
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6000 });

  r.broker.applyInventory('h1', staleReply, { now: r.broker.now(), since: seqAtFetch });

  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.IN_FORCE);
  assert.equal(r.broker.portState('h1', 6000).state, 'in_force');
  assert.equal(sim.isBound(6000), true);
  await assert.rejects(
    r.reserve({ taskId: 'other', nodeId: 'h1', preferredPort: 6000 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
  );
});

test('duplicate node registration cannot swap the sim behind a live link', async () => {
  const server = await listen({ port: 0 });
  const base = `http://127.0.0.1:${server.address().port}`;
  const call = async (method, path, body) => {
    const res = await fetch(base + path, {
      method,
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    return { status: res.status, body: await res.json() };
  };
  try {
    assert.equal((await call('POST', '/nodes', { nodeId: 'h1', ports: [8000] })).status, 201);
    await call('POST', '/allocations', { taskId: 'A', nodeId: 'h1', preferredPort: 8000 });

    const dup = await call('POST', '/nodes', { nodeId: 'h1', ports: [8000] });
    assert.equal(dup.status, 400);

    const rec = await call('POST', '/nodes/h1/reconnect', { policy: 'observe' });
    assert.equal(rec.body.dispositions[0].state, 'in_force');
    assert.equal(rec.body.dispositions[0].observed, 'bound');

    const b = await call('POST', '/allocations', { taskId: 'B', nodeId: 'h1', preferredPort: 8000 });
    assert.equal(b.status, 409);
    assert.equal(b.body.error, 'PORT_UNAVAILABLE');
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test('HTTP edge cases are structured errors, not crashes', async () => {
  const server = await listen({ port: 0 });
  const port = server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const call = async (method, path, body) => {
    const res = await fetch(base + path, {
      method,
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    return { status: res.status, body: await res.json() };
  };
  try {
    let r = await call('POST', '/nodes', { ports: [8000] });
    assert.equal(r.status, 400);
    assert.equal(r.body.error, 'BAD_REQUEST');

    r = await call('POST', '/nodes', { nodeId: 'h1', ports: [8000] });
    r = await call('POST', '/allocations', { taskId: 't', nodeId: 'h1', ttlMs: '10000' });
    assert.equal(r.status, 400);
    assert.equal(r.body.error, 'BAD_REQUEST');

    r = await call('GET', '/nodes/%');
    assert.equal(r.status, 400);

    // The server is still alive after all of that.
    r = await call('GET', '/health');
    assert.equal(r.status, 200);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});
