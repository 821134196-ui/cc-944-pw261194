import { normalizeRange } from './ports.js';
import { OPS, assertOp } from './link.js';
import { PortBrokerError, ERR } from './errors.js';

/**
 * A simulated host. It owns the truth about what is bound on itself and
 * nothing else. The "kernel" is abstract: `bindings` is the set of ports the
 * process table would show. The platform only learns it through an inventory.
 */
export class SimNode {
  /**
   * @param {object} opts
   * @param {string} opts.nodeId
   * @param {number[]} opts.ports      registered port range (persists across reboots)
   * @param {string} [opts.bootId]     opaque id for this OS boot
   * @param {Array<{port:number,pid:number,bornAt:number}>} [opts.orphans]
   *        processes bound before the platform started talking to this host
   */
  constructor({ nodeId, ports, bootId = `boot-${nodeId}`, orphans = [], hidden = false }) {
    this.nodeId = nodeId;
    this.ports = normalizeRange(ports);
    this.bootId = bootId;
    this.legs = new Map(); // leaseId -> { leaseId, taskId, port, epoch, pid }
    this.orphans = new Map(); // port -> { port, pid, bornAt, origin: 'inherited'|'escaped' }
    this.pidSeq = 4000;
    this.requests = 0;
    this.duplicates = 0;
    this.hidden = hidden;
    for (const o of orphans) {
      this.orphans.set(o.port, { port: o.port, pid: o.pid, bornAt: o.bornAt ?? Date.now(), origin: 'inherited' });
    }
  }

  _nextPid() {
    this.pidSeq += 1;
    return this.pidSeq;
  }

  /** Exact set of bound ports, orphan included. */
  boundPorts() {
    const set = new Set();
    for (const leg of this.legs.values()) set.add(leg.port);
    for (const port of this.orphans.keys()) set.add(port);
    return set;
  }

  isBound(port) {
    return this.boundPorts().has(port);
  }

  /** A port that answers a connect but has no owning process the platform can
   *  name. This is the "escaped" leftover: a child process outlived the task.
   *  It only becomes reported when it exits or the host is restarted. */
  escape({ port, pid = null, bornAt = Date.now() } = {}) {
    if (this.isBound(port)) {
      throw new PortBrokerError(ERR.PORT_UNAVAILABLE, `port ${port} is already bound on ${this.nodeId}`);
    }
    this.orphans.set(port, { port, pid: pid ?? this._nextPid(), bornAt, origin: 'escaped' });
    return port;
  }

  /** Make a legacy process go away (e.g. it was killed from a shell). */
  kill(port) {
    return this.orphans.delete(port);
  }

  /** The handle the broker holds. One function, all ops. */
  handle(req) {
    switch (req?.op) {
      case OPS.REQUEST:
        return this.onRequest(req);
      case OPS.STATUS:
        return this.onStatus(req);
      case OPS.LEASE_EXPIRY:
        return this.onExpiry(req);
      case OPS.REVOKE:
        return this.onRevoke(req);
      case OPS.UNBIND:
        return this.onUnbind(req);
      case OPS.INVENTORY:
        return this.onInventory(req);
      case OPS.PROBE:
        assertOp(req, OPS.PROBE);
        return this.onProbe(req);
      default:
        throw new PortBrokerError(ERR.BAD_REQUEST, `unknown op: ${req?.op}`);
    }
  }

  // ------------------------------------------------------------------ ops

  onRequest(req) {
    assertOp(req, OPS.REQUEST);
    this.requests += 1;
    const { leaseId, taskId, port, epoch } = req;
    if (this.legs.has(leaseId)) {
      // A retry after an ACK was lost. Do NOT bind twice; re-affirm.
      this.duplicates += 1;
      const leg = this.legs.get(leaseId);
      return { ok: true, duplicate: true, port: leg.port, pid: leg.pid, bootId: this.bootId };
    }
    if (!this.ports.includes(port)) {
      return { ok: false, error: 'out-of-range', port };
    }
    if (this.isBound(port)) {
      return { ok: false, error: 'port-in-use', port, occupiedBy: this.occupantOf(port) };
    }
    const leg = { leaseId, taskId, port, epoch, pid: this._nextPid() };
    this.legs.set(leaseId, leg);
    return { ok: true, duplicate: false, port, pid: leg.pid, bootId: this.bootId };
  }

  onStatus(req) {
    assertOp(req, OPS.STATUS);
    const leg = this.legs.get(req.leaseId);
    return leg
      ? { ok: true, port: leg.port, epoch: leg.epoch, pid: leg.pid, bootId: this.bootId }
      : { ok: true, missing: true, bootId: this.bootId };
  }

  /** Release. This is the only path that frees a port on the node. It is
   *  deliberately idempotent: a release for a lease we no longer have is a
   *  success (`already-gone`), because the platform only needs to know the
   *  port is not held by that task. */
  onExpiry(req) {
    assertOp(req, OPS.LEASE_EXPIRY);
    const leg = this.legs.get(req.leaseId);
    const released = [];
    const stillBound = [];
    if (leg && leg.port === req.port) {
      this.legs.delete(req.leaseId);
      released.push(req.port);
    } else if (req.port != null && this.isBound(req.port)) {
      stillBound.push(req.port);
    }
    return { ok: true, released, stillBound, bootId: this.bootId };
  }

  onRevoke(req) {
    assertOp(req, OPS.REVOKE);
    return this.onExpiry({ ...req, op: OPS.LEASE_EXPIRY });
  }

  onUnbind(req) {
    assertOp(req, OPS.UNBIND);
    if (req.port == null) return { ok: false, error: 'port-required' };
    const removed = this.orphans.delete(req.port);
    let released = [];
    for (const [leaseId, leg] of this.legs) {
      if (leg.port === req.port) {
        this.legs.delete(leaseId);
        released.push(leaseId);
      }
    }
    return { ok: true, removed, releasedLeases: released, port: req.port };
  }

  onProbe(req) {
    const bound = {};
    for (const port of req.ports ?? []) bound[port] = this.isBound(port);
    return { ok: true, bound, bootId: this.bootId };
  }

  /** The reconciliation payload. `legs` are binds the node attributes to a
   *  lease; `orphanPorts` are binds with no owning lease (a legacy process, or
   *  a child that outlived its parent). The platform must not free any port it
   *  does not see here, and must not free a port it *does* see here. */
  onInventory(req) {
    assertOp(req, OPS.INVENTORY);
    const legs = [...this.legs.values()].map((leg, i) => ({
      leaseId: leg.leaseId,
      taskId: leg.taskId,
      port: leg.port,
      epoch: leg.epoch,
      pid: leg.pid,
      upSince: leg.upSince ?? null,
      index: i,
    }));
    const listedLegPorts = new Set(legs.map((l) => l.port));
    const orphanPorts = [...this.orphans.values()].map((o) => ({
      port: o.port,
      pid: o.pid,
      origin: o.origin,
      bornAt: o.bornAt,
      escaped: !listedLegPorts.has(o.port),
    }));
    return { ok: true, nodeId: this.nodeId, bootId: this.bootId, at: Date.now(), legs, orphanPorts };
  }

  occupantOf(port) {
    for (const leg of this.legs.values()) if (leg.port === port) return { kind: 'leg', leaseId: leg.leaseId };
    if (this.orphans.has(port)) return { kind: 'orphan', pid: this.orphans.get(port).pid };
    return null;
  }

  // --------------------------------------------------------------- lifecycle

  /** Power-cycle the host: every process dies, the registered port range and
   *  the node id survive. A new bootId makes the restart visible to the
   *  control plane instead of looking like a normal reconnect. */
  reboot({ bootId = `boot-${this.nodeId}-${Math.random().toString(36).slice(2, 8)}` } = {}) {
    const before = { bootId: this.bootId, legs: this.legs.size, orphans: this.orphans.size };
    this.legs.clear();
    this.orphans.clear();
    this.bootId = bootId;
    return before;
  }
}
