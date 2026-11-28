import { test } from 'node:test';
import assert from 'node:assert/strict';

import { createBroker, LEASE_STATE } from '../src/lease.js';
import { SimNode } from '../src/sim-node.js';
import { Link } from '../src/link.js';
import { PortBrokerError } from '../src/errors.js';

/** Test rig: one broker, any number of simulated hosts, controllable clock. */
function rig(ports = [5000, 5001, 5002]) {
  const broker = createBroker({ seed: 1 });
  let clock = 1_000_000;
  broker.now = () => clock;
  const sims = new Map();
  const add = (nodeId, { orphans = [] } = {}) => {
    const sim = new SimNode({ nodeId, ports, orphans });
    sims.set(nodeId, sim);
    broker.registerNode({ nodeId, ports, link: new Link((req) => sim.handle(req)) });
    return sim;
  };
  return {
    broker,
    sims,
    add,
    now: () => clock,
    advance(ms) {
      clock += ms;
      return broker.expireLeases(clock);
    },
    reconnect(nodeId, opts = {}) {
      const sim = sims.get(nodeId);
      return broker.reconnect(nodeId, new Link((req) => sim.handle(req)), opts);
    },
    async reserve(opts) {
      return broker.reserve({ ttlMs: 10_000, ackTimeoutMs: 2_000, ...opts });
    },
  };
}

test('a lost ack leaves the port reserved and never binds twice', async (t) => {
  const r = rig([6000, 6001]);
  const sim = r.add('h1');

  const lease = await r.reserve({ taskId: 't1', nodeId: 'h1', preferredPort: 6000, dropAck: true });
  assert.equal(lease.state, LEASE_STATE.PENDING);
  assert.equal(lease.dispatch, 'ack-lost');
  assert.equal(sim.isBound(6000), true, 'the node did bind despite the lost ack');

  await assert.rejects(
    r.reserve({ taskId: 't2', nodeId: 'h1', preferredPort: 6000 }),
    (err) => err instanceof PortBrokerError && err.code === 'PORT_UNAVAILABLE',
  );

  await r.advance(2_001);
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.UNRESOLVED);

  await assert.rejects(
    r.reserve({ taskId: 't2', nodeId: 'h1', preferredPort: 6000 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
    'an expired ack deadline is not evidence the port is free',
  );
});

test('redispatch is idempotent on the node', async (t) => {
  const r = rig([6100]);
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't1', nodeId: 'h1', preferredPort: 6100, dropAck: true });
  const pid = sim.legs.get(lease.leaseId).pid;

  const again = await r.broker.redispatch(lease.leaseId);
  assert.equal(again.state, LEASE_STATE.IN_FORCE);
  assert.equal(again.process, pid);
  assert.equal(sim.legs.size, 1, 'no second leg was created');
  assert.equal(sim.duplicates, 1, 'node recognised the retry');
});

test('inventory decides between held and closed, nothing else', async (t) => {
  const r = rig([6200, 6201, 6202]);
  const sim = r.add('h1');
  const landed = await r.reserve({ taskId: 'landed', nodeId: 'h1', preferredPort: 6200, dropAck: true });
  const vanished = await r.reserve({ taskId: 'vanished', nodeId: 'h1', preferredPort: 6201, dropAck: true });
  // The process behind `vanished` died without telling anyone.
  sim.legs.delete(vanished.leaseId);

  await r.advance(2_001);
  const { dispositions } = await r.reconnect('h1');
  const byLease = Object.fromEntries(dispositions.map((d) => [d.leaseId, d]));

  assert.equal(byLease[landed.leaseId].state, LEASE_STATE.HELD);
  assert.equal(byLease[landed.leaseId].observed, 'bound');
  assert.equal(byLease[vanished.leaseId].state, LEASE_STATE.CLOSED);
  assert.equal(byLease[vanished.leaseId].observed, 'absent');
  // The port that vanished may be reused; the one that survived may not.
  const reuse = await r.reserve({ taskId: 'next', nodeId: 'h1', preferredPort: 6201 });
  assert.equal(reuse.port, 6201);
  await assert.rejects(
    r.reserve({ taskId: 'third', nodeId: 'h1', preferredPort: 6200 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
    'the surviving binding is still reserved',
  );
});

test('unknown binds discovered by probe block allocation', async (t) => {
  const r = rig([6300, 6301]);
  const sim = r.add('h1', { orphans: [{ port: 6301, pid: 77 }] });
  assert.equal(sim.isBound(6301), true);
  await assert.rejects(
    r.reserve({ taskId: 'a', nodeId: 'h1', preferredPort: 6301 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
  );
  assert.equal(r.broker.portState('h1', 6301).state, 'orphan');
  // Ports the platform can see are still allocated normally.
  const ok = await r.reserve({ taskId: 'b', nodeId: 'h1', preferredPort: 6300 });
  assert.equal(ok.port, 6300);
});

test('a host that stays unreachable keeps its ports blocked past the TTL', async (t) => {
  const r = rig([6400]);
  r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6400 });
  r.broker.disconnect('h1', 'network-partition');

  await r.advance(10_001);
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.UNRESOLVED);
  assert.equal(r.broker.portState('h1', 6400).leaseId, lease.leaseId);

  await assert.rejects(
    r.reserve({ taskId: 'other', nodeId: 'h1', preferredPort: 6400 }),
    (err) => err.code === 'ALLOCATION_DENIED',
    'an unreachable host is never a place to allocate',
  );
});

test('reboot erases every bind, so ports become reusable with a new epoch', async (t) => {
  const r = rig([6500, 6501]);
  const sim = r.add('h1', { orphans: [{ port: 6501, pid: 9 }] });
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6500 });
  r.broker.disconnect('h1', 'crash');
  await r.advance(10_001);
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.UNRESOLVED);

  sim.reboot();
  const { bootId, dispositions } = await r.reconnect('h1');
  assert.ok(bootId);
  assert.equal(dispositions[0].state, LEASE_STATE.CLOSED);
  assert.equal(sim.isBound(6501), false);

  const fresh = await r.reserve({ taskId: 't2', nodeId: 'h1', preferredPort: 6500 });
  assert.equal(fresh.state, LEASE_STATE.IN_FORCE);
  assert.equal(fresh.epoch, lease.epoch + 1);
});

test('a live release is only freed once the node confirms it', async (t) => {
  const r = rig([6600]);
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6600 });
  const released = await r.broker.release(lease.leaseId);
  assert.equal(released.state, LEASE_STATE.CLOSED);
  assert.equal(sim.isBound(6600), false);
  const reuse = await r.reserve({ taskId: 't2', nodeId: 'h1', preferredPort: 6600 });
  assert.equal(reuse.port, 6600);
});

test('a release the node cannot receive is queued and replayed on reconnect', async (t) => {
  const r = rig([6700]);
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6700 });
  sim.reboot(); // release queued first, inventory sees a healthy empty host
  sim.legs.set(lease.leaseId, { leaseId: lease.leaseId, taskId: 't', port: 6700, epoch: lease.epoch, pid: 1 });
  r.broker.disconnect('h1', 'partition');

  const pending = await r.broker.release(lease.leaseId);
  assert.equal(pending.state, LEASE_STATE.EXPIRING);
  assert.equal(sim.isBound(6700), true, 'the host still binds it');

  const result = await r.reconnect('h1');
  assert.equal(r.broker.leaseView(lease.leaseId).state, LEASE_STATE.CLOSED);
  assert.equal(sim.isBound(6700), false);
  assert.ok(result.dispositions.length === 1);
});

test('snapshot/restore never frees anything and refuses allocation until hosts report', async (t) => {
  const r = rig([6800, 6801]);
  const sim = r.add('h1');
  const live = await r.reserve({ taskId: 'live', nodeId: 'h1', preferredPort: 6800 });
  const inflight = await r.reserve({ taskId: 'inflight', nodeId: 'h1', preferredPort: 6801, dropAck: true });
  const snap = r.broker.snapshot();

  const { PortBroker } = await import('../src/lease.js');
  const restored = PortBroker.fromSnapshot(snap);
  assert.equal(restored.leaseView(inflight.leaseId).state, LEASE_STATE.UNRESOLVED);
  assert.equal(restored.leaseView(live.leaseId).state, LEASE_STATE.IN_FORCE);
  assert.equal(restored.nodeView('h1').status, 'offline');

  await assert.rejects(
    restored.reserve({ taskId: 'x', nodeId: 'h1' }),
    (err) => err.code === 'ALLOCATION_DENIED',
  );

  restored.now = r.now;
  restored.attachLink('h1', new Link((req) => sim.handle(req)));
  const out = await restored.reconnect('h1', new Link((req) => sim.handle(req)), { policy: 'adopt' });
  assert.equal(restored.leaseView(inflight.leaseId).state, LEASE_STATE.IN_FORCE);
  assert.equal(restored.leaseView(live.leaseId).state, LEASE_STATE.IN_FORCE);
  assert.equal(out.dispositions.length, 2);
});

test('an unregistered leg reported by a host blocks the port', async (t) => {
  const r = rig([6900, 6901]);
  const sim = r.add('h1');
  // A leg the control plane has no record of: it belongs to someone else.
  sim.legs.set('lease-from-other-cluster', {
    leaseId: 'lease-from-other-cluster', taskId: 'foreign', port: 6900, epoch: 1, pid: 5,
  });
  const { dispositions } = await r.reconnect('h1');
  assert.deepEqual(dispositions, []);
  const state = r.broker.portState('h1', 6900);
  assert.equal(state.state, 'bound');
  assert.equal(state.facts[0].source, 'leg');
  assert.equal(state.facts.length, 1, 'one fact, not both leg and orphan');
  await assert.rejects(
    r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 6900 }),
    (err) => err.code === 'PORT_UNAVAILABLE',
  );
});

test('probe-only facts can be swept once the process is gone', async (t) => {
  const r = rig([7000]);
  const sim = r.add('h1', { orphans: [{ port: 7000, pid: 123 }] });
  await assert.rejects(r.reserve({ taskId: 'a', nodeId: 'h1', preferredPort: 7000 }));
  assert.equal(r.broker.portState('h1', 7000).state, 'orphan');

  sim.kill(7000);
  const cleared = await r.broker.sweepPorts('h1', [7000]);
  assert.deepEqual(cleared, [7000]);
  const lease = await r.reserve({ taskId: 'a', nodeId: 'h1', preferredPort: 7000 });
  assert.equal(lease.port, 7000);
});

test('sweep refuses to run against an unreachable host', async (t) => {
  const r = rig([7100]);
  r.add('h1', { orphans: [{ port: 7100, pid: 1 }] });
  r.broker.disconnect('h1', 'partition');
  await assert.rejects(
    r.broker.sweepPorts('h1', [7100]),
    (err) => err.code === 'ALLOCATION_DENIED',
  );
});

test('concurrent allocations never share a port', async (t) => {
  const r = rig([7200, 7201, 7202, 7203]);
  r.add('h1');
  const leases = await Promise.all(
    ['a', 'b', 'c', 'd'].map((taskId) => r.reserve({ taskId, nodeId: 'h1' })),
  );
  assert.equal(new Set(leases.map((l) => l.port)).size, 4);
  await assert.rejects(r.reserve({ taskId: 'e', nodeId: 'h1' }), (err) => err.code === 'PORTS_EXHAUSTED');
});

test('inventory cannot revive a lease the host no longer holds', async (t) => {
  const r = rig([7300]);
  const sim = r.add('h1');
  const lease = await r.reserve({ taskId: 't', nodeId: 'h1', preferredPort: 7300 });
  sim.legs.delete(lease.leaseId);
  const { dispositions } = await r.reconnect('h1');
  assert.equal(dispositions[0].state, LEASE_STATE.CLOSED);
  assert.equal(dispositions[0].observed, 'absent');
});
