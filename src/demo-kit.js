import { createBroker, PortBroker, LEASE_STATE } from './lease.js';
import { SimNode } from './sim-node.js';
import { Link } from './link.js';
import { PortBrokerError } from './errors.js';

/** Tiny harness shared by the three demonstrations. It owns the fake clock so
 *  TTL and ack-timeout transitions are reproducible instead of wall-clock
 *  flaky. */
export class Demo {
  constructor({ name, log = console.log } = {}) {
    this.name = name;
    this.log = log;
    this.broker = createBroker({ seed: 7 });
    this.nodes = new Map();
    this.clock = Date.now();
    this.broker.now = () => this.clock;
    this.checks = [];
    this.steps = [];
    this.notes = 0;
  }

  title(text) {
    this.log(`\n=== ${text} ===`);
  }

  step(n, text) {
    this.log(`\n[${n}] ${text}`);
    this.steps.push(text);
  }

  say(text = '') {
    this.log(`    ${text}`);
  }

  kv(label, value) {
    this.log(`      ${label.padEnd(22)} ${value}`);
  }

  note(text) {
    this.notes += 1;
    this.log(`      ! ${text}`);
  }

  /** Hard invariant. A failed check aborts the demo with a non-zero status so a
   *  regression cannot be mistaken for narrative. */
  check(desc, actual, expected) {
    const ok = Object.is(actual, expected);
    this.checks.push({ desc, ok, actual, expected });
    if (ok) {
      this.log(`      [ok] ${desc}`);
    } else {
      this.log(`      [FAIL] ${desc}: got ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
      throw new Error(`invariant failed: ${desc}`);
    }
    return ok;
  }

  async expectError(desc, fn, code) {
    try {
      await fn();
      this.checks.push({ desc, ok: false, actual: 'no error', expected: code });
      throw new Error(`invariant failed: ${desc} (expected ${code}, got success)`);
    } catch (err) {
      if (err instanceof PortBrokerError) {
        this.checks.push({ desc, ok: err.code === code, actual: err.code, expected: code });
        if (err.code !== code) throw err;
        this.log(`      [ok] ${desc} -> ${err.code}`);
        return err;
      }
      throw err;
    }
  }

  register(nodeId, ports, { orphans = [], link = true } = {}) {
    const node = new SimNode({ nodeId, ports, orphans });
    this.nodes.set(nodeId, node);
    this.broker.registerNode({
      nodeId,
      ports,
      link: link ? this.linkTo(nodeId) : null,
    });
    return node;
  }

  linkTo(nodeId) {
    return new Link(async (req) => this.nodes.get(nodeId).handle(req));
  }

  reconnect(nodeId, { policy = 'observe' } = {}) {
    return this.broker.reconnect(nodeId, this.linkTo(nodeId), { policy, now: this.clock });
  }

  disconnect(nodeId, reason) {
    this.broker.disconnect(nodeId, reason);
  }

  async advance(ms) {
    this.clock += ms;
    return this.broker.expireLeases(this.clock);
  }

  async reserve(opts) {
    const lease = await this.broker.reserve({ ttlMs: 30_000, ackTimeoutMs: 5_000, ...opts });
    return lease;
  }

  describeLease(lease) {
    return `${lease.leaseId} task=${lease.taskId} ${lease.nodeId}:${lease.port} state=${lease.state} dispatched=${lease.dispatch}`;
  }

  /** Show a host as the scheduler sees it: one line per registered port. */
  renderNode(nodeId) {
    const view = this.broker.nodeView(nodeId);
    this.log(`      ${nodeId} (${view.status}) boot=${view.bootId ?? '-'}`);
    for (const p of view.ports) {
      const who = p.leaseId ? `${p.leaseId}/${p.leaseState}` : p.facts.length ? p.facts.map((f) => f.source).join(',') : '-';
      this.log(`        ${String(p.port).padEnd(6)} ${p.state.padEnd(12)} ${who}`);
    }
    return view;
  }

  /** Compare the ledger with what each host's kernel actually has bound. */
  async verifyHosts() {
    for (const node of this.nodes.values()) {
      const kernel = new Set(node.boundPorts());
      for (const [port, facts] of Object.entries(this.broker.occupancy.get(node.nodeId)?.snapshot() ?? {})) {
        if (facts.some((f) => f.holder != null) && !kernel.has(Number(port))) {
          throw new Error(`ledger claims ${node.nodeId}:${port} is held, kernel disagrees`);
        }
      }
      for (const port of kernel) {
        const facts = this.broker.occupancy.get(node.nodeId)?.holders(port) ?? [];
        if (facts.length === 0) {
          throw new Error(`kernel binds ${node.nodeId}:${port} but ledger has no fact`);
        }
      }
    }
  }

  /** Serialised view for --json. */
  result() {
    const active = [...this.broker.leases.values()].filter((l) => l.state !== LEASE_STATE.CLOSED);
    const byHost = new Map();
    for (const lease of active) {
      const key = `${lease.nodeId}:${lease.port}`;
      if (byHost.has(key)) {
        throw new Error(`DOUBLE ALLOCATION on ${key}: ${byHost.get(key)} and ${lease.leaseId}`);
      }
      byHost.set(key, lease.leaseId);
    }
    return {
      demo: this.name,
      ok: this.checks.every((c) => c.ok),
      checks: this.checks,
      steps: this.steps,
      activeLeases: active.map((l) => ({
        leaseId: l.leaseId,
        nodeId: l.nodeId,
        port: l.port,
        taskId: l.taskId,
        state: l.state,
        reason: l.reason,
      })),
      notes: this.notes,
      events: this.broker.events.length,
    };
  }
}
