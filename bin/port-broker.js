#!/usr/bin/env node
/**
 * Command-line entry point for the port broker.
 *
 *   node bin/port-broker.js simulate                     run every scenario
 *   node bin/port-broker.js simulate repeated-ack-loss   run one scenario
 *   node bin/port-broker.js list
 *   node bin/port-broker.js json                         machine-readable result
 *
 * Exit code is 0 only when every invariant check held.
 */
import { Demo } from '../src/demo-kit.js';
import { fileURLToPath } from 'node:url';

const SCENARIOS = {
  'repeated-ack-loss': {
    title: '申请成功但回执丢失',
    summary: 'The bind landed on the host; the acknowledgement did not. The port must stay reserved; a retry must not double-bind.',
    run: async (d) => {
      d.step(1, 'Start a host bound to a small registered range (2001-2002).');
      d.register('h1', [2000, 2001, 2002]);
      d.say('h1 has ports [2000, 2001, 2002].');

      d.step(2, 'Task t1 asks for a port; the bind lands but the ACK is lost.');
      const l1 = await d.reserve({ taskId: 't1', nodeId: 'h1', preferredPort: 2001, dropAck: true });
      d.kv('lease', d.describeLease(l1));
      d.kv('actual binds on host', [...d.nodes.get('h1').boundPorts()].join(', '));
      d.check('host bound 2001 even though broker saw no ack', d.nodes.get('h1').isBound(2001), true);
      d.check('broker lease state is pending (not in_force)', l1.state, 'pending');
      d.check('broker marked the dispatch ack-lost', l1.dispatch, 'ack-lost');

      d.step(3, 'The scheduler asks for another port on the same host.');
      const l2 = await d.reserve({ taskId: 't2', nodeId: 'h1' });
      d.kv('second lease', d.describeLease(l2));
      d.check('second port was 2000, not the possibly-bound 2001', l2.port === 2000 || l2.port === 2002, true);
      d.renderNode('h1');

      d.step(4, 'The ack deadline elapses. Absence of an ACK is not evidence of failure.');
      await d.advance(5001);
      const view1 = d.broker.leaseView(l1.leaseId);
      d.kv('lease t1 now', `${view1.state} (${view1.reason})`);
      d.check('lease moved to unresolved, still blocking', view1.state, 'unresolved');
      d.check('port 2001 still reserved in the ledger',
        d.broker.portState('h1', 2001).leaseId, l1.leaseId);

      d.step(5, 'The node comes back and inventories what it actually binds.');
      const { dispositions } = await d.reconnect('h1');
      const disp = dispositions.find((x) => x.leaseId === l1.leaseId);
      d.kv('t1 disposition', `${disp.state} (observed ${disp.observed})`);
      d.check('inventory shows the bind survived', disp.observed, 'bound');
      d.check('lease is held, not closed, not reallocated', disp.state, 'held');

      d.step(6, 'The platform adopts the surviving binding.');
      d.broker.adopt(l1.leaseId, { now: d.clock });
      d.kv('t1', d.broker.leaseView(l1.leaseId).state);
      d.check('t1 is in force again', d.broker.leaseView(l1.leaseId).state, 'in_force');
      d.check('t1 and t2 did not collide', l1.port !== l2.port, true);
      d.say('No port was ever handed out twice.');
    },
  },

  'node-restart': {
    title: '节点重启后旧进程消失',
    summary: 'After a reboot the old bind is gone but a legacy process still holds a port. Only confirmed-free ports may be reused.',
    run: async (d) => {
      d.step(1, 'h2 boots with a legacy process already bound to 3001.');
      d.register('h2', [3000, 3001, 3002], { orphans: [{ port: 3001, pid: 42 }] });

      d.step(2, 'Task A takes 3000; task B takes 3002; the legacy port 3001 is never touched.');
      const a = await d.reserve({ taskId: 'A', nodeId: 'h2', preferredPort: 3000 });
      const b = await d.reserve({ taskId: 'B', nodeId: 'h2', preferredPort: 3002 });
      d.check('A got 3000', a.port, 3000);
      d.check('B got 3002', b.port, 3002);
      await d.expectError(
        '3001 is refused as a known unknown bind',
        () => d.reserve({ taskId: 'X', nodeId: 'h2', preferredPort: 3001 }),
        'PORT_UNAVAILABLE',
      );

      d.step(3, 'The host disappears. Its leases expire without confirmation.');
      d.disconnect('h2', 'power-loss');
      await d.advance(30_001);
      const st = d.broker.leaseView(a.leaseId).state;
      d.kv('task A lease', st);
      d.check('A became unresolved, not closed', st, 'unresolved');

      d.step(4, 'The machine power-cycles. Every process on it is gone.');
      const before = d.nodes.get('h2').reboot();
      d.kv('rebooted host', `boot ${before.bootId} -> ${d.nodes.get('h2').bootId}`);
      d.kv('binds before reboot', `legs=${before.legs}, orphans=${before.orphans}`);
      d.kv('binds after reboot', [...d.nodes.get('h2').boundPorts()].join(',') || '(none)');

      d.step(5, 'It reconnects and reports an empty bind table.');
      const { dispositions, bootId } = await d.reconnect('h2');
      d.kv('new bootId', bootId);
      for (const x of dispositions) d.kv(x.leaseId, `port ${x.port}: ${x.state} (${x.observed})`);
      d.check('A is closed only because the host says the bind is gone',
        dispositions.find((x) => x.leaseId === a.leaseId).state, 'closed');
      d.check('the legacy port is no longer bound', d.nodes.get('h2').isBound(3001), false);

      d.step(6, 'The freed ports become allocatable again.');
      const c = await d.reserve({ taskId: 'C', nodeId: 'h2', preferredPort: 3000 });
      d.check('3000 can be reused, with a new epoch', c.epoch, a.epoch + 1);
      d.say('Reuse only followed a positive statement from the host.');
    },
  },

  'control-plane-recovery': {
    title: '控制面恢复',
    summary: 'The control plane crashes with a dispatch in flight. After recovery every host must be re-inventoried before any port is reused.',
    run: async (d) => {
      d.step(1, 'h3 holds two live leases, one of them dispatched but never acked.');
      d.register('h3', [4000, 4001, 4002]);
      d.register('h4', [4000, 4001, 4002]);
      const live = await d.reserve({ taskId: 'live', nodeId: 'h3', preferredPort: 4000 });
      const inFlight = await d.reserve({ taskId: 'inflight', nodeId: 'h3', preferredPort: 4002, dropAck: true });
      d.kv('live lease', d.describeLease(live));
      d.kv('in-flight lease', d.describeLease(inFlight));

      d.step(2, 'Snapshot and crash the control plane.');
      const snapshot = d.broker.snapshot();
      d.kv('snapshot', `${snapshot.leases.length} leases, ${Object.keys(snapshot.occupancy).length} host tables`);
      const { PortBroker } = await import('../src/lease.js');
      const recovered = PortBroker.fromSnapshot(snapshot);
      recovered.now = () => d.clock;
      d.broker = recovered;
      d.kv('recovered in-flight lease', recovered.leaseView(inFlight.leaseId).state);
      d.check('every port the old process reserved is still reserved',
        [4000, 4002].every((p) => recovered.portState('h3', p).state !== 'free'), true);
      d.check('the in-flight dispatch is now unresolved',
        recovered.leaseView(inFlight.leaseId).state, 'unresolved');

      d.step(3, 'Before any host answers, allocation is refused outright.');
      await d.expectError(
        'scheduler cannot allocate while a host is un-inventoried',
        () => recovered.reserve({ taskId: 'new', nodeId: 'h3' }),
        'ALLOCATION_DENIED',
      );

      d.step(4, 'h4 reconnects first; h3 stays silent.');
      d.broker.attachLink('h4', d.linkTo('h4'));
      await recovered.reconnect('h4', d.linkTo('h4'));
      await d.expectError(
        'ports on the silent host stay blocked',
        () => recovered.reserve({ taskId: 'x', nodeId: 'h3' }),
        'ALLOCATION_DENIED',
      );
      d.check('the silent host is still offline', recovered.nodeView('h3').status, 'offline');

      d.step(5, 'h3 reconnects and inventories: both binds survived.');
      const r = await recovered.reconnect('h3', d.linkTo('h3'), { policy: 'adopt' });
      for (const x of r.dispositions) d.kv(x.leaseId, `port ${x.port}: ${x.state} (${x.observed})`);
      d.check('live lease restored', recovered.leaseView(live.leaseId).state, 'in_force');
      d.check('in-flight lease adopted, not reallocated', recovered.leaseView(inFlight.leaseId).state, 'in_force');
      await d.verifyHosts();
      d.say('Every port on h3 is still accounted for by the lease that held it.');
    },
  },
};

export async function runScenario(name, { log = console.log } = {}) {
  const scenario = SCENARIOS[name];
  if (!scenario) throw new Error(`unknown scenario: ${name}`);
  const demo = new Demo({ name, log });
  demo.title(`${scenario.title} — ${name}`);
  demo.say(scenario.summary);
  await scenario.run(demo);
  await demo.verifyHosts();
  demo.title('invariants');
  const result = demo.result();
  demo.say(`${result.checks.filter((c) => c.ok).length}/${result.checks.length} checks passed; ` +
    `${result.activeLeases.length} lease(s) still active`);
  return { demo, result };
}

const invokedDirectly = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (invokedDirectly) {
  const [cmd = 'simulate', arg] = process.argv.slice(2);
  try {
    if (cmd === 'list') {
      for (const [k, v] of Object.entries(SCENARIOS)) console.log(`${k.padEnd(26)} ${v.summary}`);
    } else if (cmd === 'simulate') {
      const names = arg ? [arg] : Object.keys(SCENARIOS);
      const results = [];
      for (const name of names) {
        const { demo, result } = await runScenario(name);
        if (!result.ok) throw new Error(`scenario ${name} failed its invariants`);
        results.push(result);
      }
      if (!arg) {
        console.log(`\n=== summary ===`);
        for (const r of results) {
          console.log(`  ${r.demo.padEnd(26)} ${r.checks.length} checks  ${r.ok ? 'PASS' : 'FAIL'}`);
        }
      }
    } else if (cmd === 'json') {
      const names = arg ? [arg] : Object.keys(SCENARIOS);
      const out = [];
      for (const name of names) {
        const { result } = await runScenario(name, { log: () => {} });
        out.push(result);
      }
      console.log(JSON.stringify(out.length === 1 ? out[0] : out, null, 2));
    } else {
      console.error(`unknown command: ${cmd}`);
      console.error('usage: port-broker <simulate|json|list> [scenario]');
      process.exit(2);
    }
  } catch (err) {
    console.error(`\n${err.stack ?? err.message}`);
    process.exit(1);
  }
}
