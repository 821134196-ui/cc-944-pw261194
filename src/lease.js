import { normalizeRange } from './ports.js';
import { Occupancy } from './occupancy.js';
import { OPS } from './link.js';
import { PortBrokerError, ERR, mulberry32 } from './errors.js';

/**
 * Lease states. Only `closed` stops a lease from reserving its port on its
 * host. Everything else — including `unresolved`, which is where a lease lands
 * when it expired while the node was unreachable — keeps blocking.
 */
export const LEASE_STATE = {
  PENDING: 'pending', // allocation issued, no ack yet: we cannot know if it landed
  IN_FORCE: 'in_force', // node acked, port bound, lease within its TTL
  EXPIRING: 'expiring', // TTL elapsed and a release was requested, no confirmation
  UNRESOLVED: 'unresolved', // expired / ack lost while the node was unreachable
  HELD: 'held', // reconciled: the binding is confirmed to still exist, release not decided
  CLOSED: 'closed', // node confirmed the port is no longer bound by this lease
};

const BLOCKING = new Set([
  LEASE_STATE.PENDING,
  LEASE_STATE.IN_FORCE,
  LEASE_STATE.EXPIRING,
  LEASE_STATE.UNRESOLVED,
  LEASE_STATE.HELD,
]);

export function isBlocking(state) {
  return BLOCKING.has(state);
}

class Mutex {
  constructor() {
    this.tail = Promise.resolve();
  }

  run(fn) {
    const result = this.tail.then(fn, fn);
    this.tail = result.catch(() => {});
    return result;
  }
}

/**
 * Control-plane port ledger for a set of hosts.
 *
 * Invariants that the rest of this file exists to protect:
 *   1. A port on a host is allocatable only when no blocking lease and no
 *      occupancy fact mentions it. An expired lease is not evidence that the
 *      port is free.
 *   2. Absence of an acknowledgement is never evidence that a request failed.
 *   3. A port is released only on a positive statement from the node that owns
 *      it: an ack to an explicit release, or an inventory that no longer lists
 *      it. An unreachable node's ports therefore stay blocked indefinitely.
 */
export class PortBroker {
  constructor({ seed = 0x1234 } = {}) {
    this.nodes = new Map();
    this.leases = new Map();
    this.occupancy = new Map(); // nodeId -> Occupancy (only for nodes that reported)
    this.events = [];
    this.seq = 0;
    this.leaseSeq = 0;
    this.random = mulberry32(seed);
    this._allocLock = new Mutex();
    // Injectable so the demonstrations can drive a fake clock.
    this.now = () => Date.now();
  }

  // ---------------------------------------------------------------- events

  _emit(type, fields = {}) {
    const event = { seq: ++this.seq, at: this.now(), type, ...fields };
    this.events.push(event);
    return event;
  }

  _occ(nodeId) {
    let occ = this.occupancy.get(nodeId);
    if (!occ) {
      occ = new Occupancy(async (port) => {
        const node = this.nodes.get(nodeId);
        if (!node || node.status !== 'online' || !node.link) return null;
        try {
          const reply = await node.link.rpc({ op: OPS.PROBE, ports: [port] });
          return Boolean(reply.bound?.[port]);
        } catch {
          return null; // link failed: do not clear anything
        }
      });
      this.occupancy.set(nodeId, occ);
    }
    return occ;
  }

  // ----------------------------------------------------------------- nodes

  registerNode({ nodeId, ports, link = null }) {
    if (this.nodes.has(nodeId)) {
      throw new PortBrokerError(ERR.BAD_REQUEST, `node already registered: ${nodeId}`);
    }
    const node = {
      nodeId,
      ports: normalizeRange(ports),
      epochs: new Map(),
      status: link ? 'online' : 'offline',
      link,
      bootId: null,
      lastSeenAt: null,
      offlineSince: link ? null : this.now(),
      offlineReason: link ? null : 'never-connected',
    };
    this.nodes.set(nodeId, node);
    this._emit('node.registered', { nodeId, ports: node.ports.length });
    return node;
  }

  _node(nodeId) {
    const node = this.nodes.get(nodeId);
    if (!node) throw new PortBrokerError(ERR.UNKNOWN_NODE, `unknown node: ${nodeId}`, { nodeId });
    return node;
  }

  attachLink(nodeId, link) {
    const node = this._node(nodeId);
    node.link = link;
    return node;
  }

  /** Mark a host unreachable. Important: a lease is *NOT* ended here. It runs
   *  to its deadline and then becomes `expiring`, and when that deadline passes
   *  while the host stays silent it becomes `unresolved`. Both keep the port
   *  reserved, which is the rule the entire service exists to uphold. */
  disconnect(nodeId, reason = 'link-lost') {
    const node = this._node(nodeId);
    node.status = 'offline';
    node.link = null;
    node.offlineSince = this.now();
    node.offlineReason = reason;
    this._emit('node.unreachable', { nodeId, reason });
    return node;
  }

  /** Operator-driven close of a lease the node no longer binds (e.g. confirmed
   *  by the host inventory). Not a substitute for an ack from the node. */
  forceClose(leaseId, reason = 'operator-confirmed-free') {
    const lease = this._lease(leaseId);
    if (lease.state === LEASE_STATE.CLOSED) return lease;
    this._occ(lease.nodeId).forget(lease.port, { taskId: lease.taskId, leaseId });
    this._set(lease, LEASE_STATE.CLOSED, reason);
    return lease;
  }

  // ---------------------------------------------------------------- leases

  _set(lease, state, reason, extra = {}) {
    if (lease.state === state && Object.keys(extra).length === 0) return lease;
    const from = lease.state;
    lease.state = state;
    lease.reason = reason ?? lease.reason;
    Object.assign(lease, extra);
    lease.history.push({ at: this.now(), from, state, reason });
    this._emit('lease.state', {
      nodeId: lease.nodeId,
      leaseId: lease.leaseId,
      taskId: lease.taskId,
      port: lease.port,
      from,
      to: state,
      reason,
    });
    return lease;
  }

  _createLease({ node, taskId, port, ttlMs, ackTimeoutMs, now }) {
    now = now ?? this.now();
    const epoch = (node.epochs.get(port) ?? 0) + 1;
    node.epochs.set(port, epoch);
    const lease = {
      leaseId: `lease-${++this.leaseSeq}`,
      seq: this.leaseSeq,
      nodeId: node.nodeId,
      taskId,
      port,
      epoch,
      state: LEASE_STATE.PENDING,
      createdAt: now,
      dispatchedAt: null,
      ackedAt: null,
      deadlineAt: null,
      ackDeadlineAt: null,
      ttlMs,
      expiryCommand: null,
      observed: null,
      dispatch: 'not-sent',
      history: [],
      lastInventoryAt: null,
      process: null,
    };
    lease.history.push({ at: now, from: null, state: LEASE_STATE.PENDING, reason: 'created' });
    this.leases.set(lease.leaseId, lease);
    this._emit('lease.created', {
      nodeId: node.nodeId,
      leaseId: lease.leaseId,
      taskId,
      port,
      epoch,
    });
    return lease;
  }

  _lease(leaseId) {
    const lease = this.leases.get(leaseId);
    if (!lease) {
      throw new PortBrokerError(ERR.UNKNOWN_TASK, `unknown lease: ${leaseId}`, { leaseId });
    }
    return lease;
  }

  _leasesOn(nodeId) {
    return [...this.leases.values()].filter((l) => l.nodeId === nodeId);
  }

  _leaseBlocksPort(nodeId, port) {
    for (const lease of this.leases.values()) {
      if (lease.nodeId === nodeId && lease.port === port && isBlocking(lease.state)) return lease;
    }
    return null;
  }

  // ------------------------------------------------------------ allocation

  async _pickNode(nodeId, { preferredPort = null } = {}) {
    if (nodeId) {
      const node = this._node(nodeId);
      if (node.status !== 'online' || !node.link) {
        throw new PortBrokerError(
          ERR.ALLOCATION_DENIED,
          `node ${nodeId} is unreachable; refusing to allocate on it`,
          { nodeId, reason: 'node-unreachable' },
        );
      }
      return node;
    }
    const candidates = [...this.nodes.values()].filter(
      (n) =>
        n.status === 'online' &&
        n.link &&
        !this._allBlocked(n) &&
        (preferredPort == null || n.ports.includes(preferredPort)),
    );
    if (candidates.length === 0) {
      throw new PortBrokerError(ERR.ALLOCATION_DENIED, 'no reachable node has capacity', {
        reason: 'no-capacity',
      });
    }
    const start = Math.floor(this.random() * candidates.length);
    for (let i = 0; i < candidates.length; i += 1) {
      const node = candidates[(start + i) % candidates.length];
      if (await this._hasFreeCandidate(node, preferredPort)) return node;
    }
    throw new PortBrokerError(ERR.PORTS_EXHAUSTED, 'all reachable nodes are out of ports');
  }

  _allBlocked(node) {
    return node.ports.every((p) => this._leaseBlocksPort(node.nodeId, p) || this._occ(node.nodeId).isTaken(p));
  }

  async _hasFreeCandidate(node, preferredPort = null) {
    const occ = this._occ(node.nodeId);
    const candidates = node.ports.filter(
      (p) =>
        (preferredPort == null || p === preferredPort) &&
        !this._leaseBlocksPort(node.nodeId, p) &&
        !occ.isTaken(p),
    );
    if (candidates.length === 0) return false;
    const bound = await this._probeNode(node, candidates);
    return Boolean(bound && candidates.some((p) => !bound[p]));
  }

  async _probeNode(node, ports) {
    if (node.status !== 'online' || !node.link) return null;
    try {
      const reply = await node.link.rpc({ op: OPS.PROBE, ports });
      return reply.bound ?? {};
    } catch {
      return null; // can't verify -> treat as unreachable, never as free
    }
  }

  async _allocatePort(node, { preferredPort }) {
    const occ = this._occ(node.nodeId);
    const candidates = node.ports.filter(
      (p) => !this._leaseBlocksPort(node.nodeId, p) && !occ.isTaken(p),
    );
    if (preferredPort != null) {
      if (!node.ports.includes(preferredPort)) {
        throw new PortBrokerError(ERR.BAD_REQUEST, `port ${preferredPort} is not in ${node.nodeId}'s range`);
      }
      if (!candidates.includes(preferredPort)) {
        throw new PortBrokerError(ERR.PORT_UNAVAILABLE, `port ${preferredPort} is reserved on ${node.nodeId}`, {
          port: preferredPort,
        });
      }
    }
    if (candidates.length === 0) {
      throw new PortBrokerError(ERR.PORTS_EXHAUSTED, `all ports on ${node.nodeId} are reserved`, {
        nodeId: node.nodeId,
      });
    }
    const pool = preferredPort == null ? candidates : [preferredPort];
    const bound = await this._probeNode(node, pool);
    if (bound === null) {
      throw new PortBrokerError(
        ERR.ALLOCATION_DENIED,
        `cannot verify port state on ${node.nodeId}; refusing to allocate`,
        { nodeId: node.nodeId, reason: 'node-unreachable' },
      );
    }
    const free = [];
    for (const port of pool) {
      if (bound[port]) {
        // A live bind the platform never registered. Remember it so no later
        // allocation (or reconnect) forgets the host is not empty.
        occ.note(port, { holder: null, source: 'probe' });
        this._emit('port.unknown-bind', { nodeId: node.nodeId, port });
      } else {
        free.push(port);
      }
    }
    if (free.length === 0) {
      throw new PortBrokerError(
        ERR.PORT_UNAVAILABLE,
        preferredPort != null
          ? `port ${preferredPort} is bound on ${node.nodeId} by a process the platform did not register`
          : `no free port on ${node.nodeId}`,
        { nodeId: node.nodeId, port: preferredPort },
      );
    }
    return free[Math.floor(this.random() * free.length)];
  }

  /**
   * Ask a host for a port and dispatch the bind request.
   *
   * Returns the lease in every case where a request may have reached the node
   * — including when the ack is lost. The caller must inspect `lease.dispatch`
   * and `lease.state`; the port is reserved either way, so an ignored lost ack
   * degrades to "port blocked until reconciled", never to a double allocation.
   */
  async reserve({
    taskId,
    nodeId = null,
    preferredPort = null,
    ttlMs = 30_000,
    ackTimeoutMs = 5_000,
    dropAck = false,
  }) {
    if (!taskId) throw new PortBrokerError(ERR.BAD_REQUEST, 'taskId is required');
    ttlMs = positiveNumber('ttlMs', ttlMs);
    ackTimeoutMs = positiveNumber('ackTimeoutMs', ackTimeoutMs);
    let result;
    let refused = null;
    await this._allocLock.run(async () => {
      const node = await this._pickNode(nodeId, { preferredPort });
      // Verify the link before creating a lease. Otherwise a host that is
      // registered but whose transport refuses the *probe* (a transient
      // error) would leave behind a pending lease that no caller ever saw.
      if (node.status !== 'online' || !node.link) {
        throw new PortBrokerError(ERR.ALLOCATION_DENIED, `node ${node.nodeId} is unreachable`, {
          nodeId: node.nodeId,
          reason: 'node-unreachable',
        });
      }
      const port = await this._allocatePort(node, { preferredPort });
      const lease = this._createLease({ node, taskId, port, ttlMs, ackTimeoutMs, now: this.now() });
      const req = {
        op: OPS.REQUEST,
        nodeId: node.nodeId,
        leaseId: lease.leaseId,
        taskId,
        port,
        epoch: lease.epoch,
      };
      lease.dispatchedAt = this.now();
      lease.dispatch = 'sent';
      try {
        const reply = await node.link.rpc(req, { dropAck });
        if (!reply || reply.ok !== true) {
          this._set(lease, LEASE_STATE.CLOSED, `refused:${reply?.error ?? 'unknown'}`);
          refused = new PortBrokerError(
            ERR.ALLOCATION_DENIED,
            `node ${node.nodeId} refused ${port}: ${reply?.error ?? 'unknown'}`,
            { nodeId: node.nodeId, port, leaseId: lease.leaseId, reason: reply?.error },
          );
          return;
        }
        lease.dispatch = 'acked';
        lease.ackedAt = this.now();
        lease.deadlineAt = lease.ackedAt + ttlMs;
        lease.process = reply.pid ?? null;
        this._occ(node.nodeId).note(port, {
          taskId,
          leaseId: lease.leaseId,
          epoch: lease.epoch,
          source: 'ack',
        });
        this._set(lease, LEASE_STATE.IN_FORCE, 'acked');
        result = lease;
        return;
      } catch (err) {
        // Any transport failure — including one that arrives carrying the
        // ALLOCATION_DENIED code — means the request *may* have landed. The
        // port stays reserved and the caller gets the lease back to reconcile.
        // Only a well-formed refusal from the node (above) closes the lease.
        // The request may or may not have landed. Freeze the port as pending:
        // `expireLeases` will move it to `unresolved`, which still blocks.
        lease.dispatch = err.code === ERR.LINK_ACK_LOST ? 'ack-lost' : 'failed';
        lease.ackDeadlineAt = this.now() + ackTimeoutMs;
        this._emit('lease.dispatch-unconfirmed', {
          nodeId: node.nodeId,
          leaseId: lease.leaseId,
          port,
          taskId,
          detail: err.code ?? err.message,
        });
        result = lease;
        return;
      }
    });
    if (refused) throw refused;
    return result;
  }

  /** Retry the *same* bind request after an ACK was lost. The node recognises
   *  the leaseId and returns the original pid instead of binding twice. This is
   *  the cheapest way to resolve a pending dispatch; if the node has already
   *  lost the process, the request is refused and the lease is closed. */
  async redispatch(leaseId) {
    const lease = this._lease(leaseId);
    if (lease.state !== LEASE_STATE.PENDING && lease.state !== LEASE_STATE.UNRESOLVED) {
      throw new PortBrokerError(
        ERR.LEASE_NOT_ACTIVE,
        `lease ${leaseId} is ${lease.state}; only pending/unresolved can be retried`,
        { leaseId, state: lease.state },
      );
    }
    const node = this._node(lease.nodeId);
    if (node.status !== 'online' || !node.link) {
      throw new PortBrokerError(ERR.ALLOCATION_DENIED, `node ${lease.nodeId} is unreachable`, {
        nodeId: lease.nodeId,
        reason: 'node-unreachable',
      });
    }
    const reply = await node.link.rpc({
      op: OPS.REQUEST,
      nodeId: node.nodeId,
      leaseId,
      taskId: lease.taskId,
      port: lease.port,
      epoch: lease.epoch,
    });
    if (!reply || reply.ok !== true) {
      if (reply?.error === 'port-in-use') {
        // Someone else owns the port now. Record that, then close this lease:
        // the port must stay blocked, just not by us.
        this._occ(node.nodeId).note(lease.port, { holder: null, source: 'orphan' });
        this._set(lease, LEASE_STATE.CLOSED, 'retry-refused-port-in-use');
      }
      throw new PortBrokerError(
        ERR.ALLOCATION_DENIED,
        `node ${node.nodeId} refused retry of ${lease.port}: ${reply?.error ?? 'unknown'}`,
        { nodeId: node.nodeId, port: lease.port, leaseId },
      );
    }
    lease.dispatch = reply.duplicate ? 'ack-recovered-duplicate' : 'ack-recovered';
    lease.ackedAt = this.now();
    lease.deadlineAt = lease.ackedAt + lease.ttlMs;
    lease.process = reply.pid ?? lease.process;
    this._occ(node.nodeId).note(lease.port, {
      taskId: lease.taskId,
      leaseId,
      epoch: lease.epoch,
      source: 'ack',
    });
    this._set(lease, LEASE_STATE.IN_FORCE, 'redispatch-acked');
    return lease;
  }

  // ---------------------------------------------------- expiry / reconciling

  /** Advance deadlines. Returns a summary of every transition made. */
  async expireLeases(now = null) {
    now = now ?? this.now();
    const transitions = [];
    for (const lease of [...this.leases.values()]) {
      if (lease.state === LEASE_STATE.PENDING && lease.ackDeadlineAt != null && now >= lease.ackDeadlineAt) {
        this._set(lease, LEASE_STATE.UNRESOLVED, 'dispatch-unconfirmed');
        transitions.push({ leaseId: lease.leaseId, to: lease.state, reason: lease.reason });
        continue;
      }
      if (lease.state === LEASE_STATE.IN_FORCE && lease.deadlineAt != null && now >= lease.deadlineAt) {
        if (this.nodes.get(lease.nodeId)?.status !== 'online') {
          // The host is silent. Do not even pretend the lease is over: mark
          // it unresolved and keep the port reserved until it inventories.
          this._set(lease, LEASE_STATE.UNRESOLVED, 'expired-while-node-unreachable');
        } else {
          this._set(lease, LEASE_STATE.EXPIRING, 'lease-expired', { expiryCommand: 'dispatching' });
          await this._sendExpiry(lease, LEASE_STATE.EXPIRING);
        }
        transitions.push({ leaseId: lease.leaseId, to: lease.state, reason: lease.reason });
        continue;
      }
      if (lease.state === LEASE_STATE.EXPIRING) {
        const node = this.nodes.get(lease.nodeId);
        if (node?.status === 'online' && node.link && lease.expiryCommand !== 'delivered') {
          // We have the host back; retry the release instead of letting a
          // half-sent command strand the lease forever.
          lease.expiryCommand = 'dispatching';
          await this._sendExpiry(lease, LEASE_STATE.EXPIRING);
          transitions.push({ leaseId: lease.leaseId, to: lease.state, reason: lease.reason });
          continue;
        }
        if (lease.expiryCommand !== 'delivered') lease.expiryCommand = 'queued';
        // Still unreachable after the TTL: escalate to `unresolved`. The port
        // remains reserved — this is the exact case the scheduler must respect.
        this._set(lease, LEASE_STATE.UNRESOLVED, 'expired-unreachable-unconfirmed');
        transitions.push({ leaseId: lease.leaseId, to: lease.state, reason: lease.reason });
      }
    }
    return transitions;
  }

  async _sendExpiry(lease, reason) {
    const node = this.nodes.get(lease.nodeId);
    if (!node || node.status !== 'online' || !node.link) {
      if (lease.state !== LEASE_STATE.UNRESOLVED) {
        this._set(lease, LEASE_STATE.EXPIRING, 'expiry-command-undeliverable', {
          expiryCommand: 'queued',
        });
      }
      return 'queued';
    }
    try {
      const reply = await node.link.rpc({
        op: OPS.LEASE_EXPIRY,
        nodeId: lease.nodeId,
        leaseId: lease.leaseId,
        port: lease.port,
        epoch: lease.epoch,
      });
      // A reply is only authoritative if it actually enumerates the outcome.
      // `{ok:true}` with neither field may come from a proxy that stripped
      // them; closing on that would free a port the node still binds.
      const authoritative = Array.isArray(reply.released) || Array.isArray(reply.stillBound);
      if (!authoritative || reply.ok === false) {
        this._set(lease, LEASE_STATE.UNRESOLVED, 'release-reply-not-authoritative');
        return 'unconfirmed';
      }
      lease.expiryCommand = 'delivered';
      if (reply.released.includes(lease.port)) {
        this._occ(lease.nodeId).forget(lease.port, { taskId: lease.taskId, leaseId: lease.leaseId });
        this._set(lease, LEASE_STATE.CLOSED, 'release-acked');
      } else if (reply.stillBound.includes(lease.port)) {
        // The node says something else still holds the port. Keep it blocked
        // and record what the node said.
        this._occ(lease.nodeId).note(lease.port, { holder: null, source: 'orphan' });
        this._set(lease, LEASE_STATE.UNRESOLVED, 'port-still-bound-after-release');
      } else {
        this._set(lease, LEASE_STATE.CLOSED, 'leg-already-gone');
      }
      return 'delivered';
    } catch (err) {
      this._set(lease, LEASE_STATE.EXPIRING, 'expiry-command-lost', { expiryCommand: 'queued' });
      this._emit('lease.expiry-undelivered', {
        nodeId: lease.nodeId,
        leaseId: lease.leaseId,
        port: lease.port,
        detail: err.code ?? err.message,
      });
      return 'lost';
    }
  }

  /** Re-register a link and reconcile against what the node actually binds. */
  async reconnect(nodeId, link, { policy = 'observe', now = null } = {}) {
    now = now ?? this.now();
    const node = this._node(nodeId);
    if (link) node.link = link;
    if (!node.link) throw new PortBrokerError(ERR.BAD_REQUEST, `node ${nodeId} has no link`);
    node.status = 'online';
    node.offlineSince = null;
    node.offlineReason = null;
    this._emit('node.reconnected', { nodeId });

    // Complete release commands that were issued before the outage. Sending
    // them first means the inventory below already reflects their effect.
    for (const lease of this._leasesOn(nodeId)) {
      if (lease.state === LEASE_STATE.EXPIRING && lease.expiryCommand === 'queued') {
        await this._sendExpiry(lease, LEASE_STATE.EXPIRING);
      }
    }

    // A lease created after this point may race the snapshot: if the reply
    // does not mention it, that is not evidence it failed to bind.
    const seqAtFetch = this.leaseSeq;
    let inventory;
    try {
      inventory = await node.link.rpc({ op: OPS.INVENTORY, nodeId });
    } catch (err) {
      node.status = 'offline';
      node.link = null;
      node.offlineSince = this.now();
      node.offlineReason = 'inventory-failed';
      this._emit('node.inventory-failed', { nodeId, detail: err.code ?? err.message });
      throw new PortBrokerError(ERR.REPORT_STALE, `could not inventory ${nodeId}`, { nodeId });
    }
    let dispositions;
    try {
      dispositions = await this._allocLock.run(() =>
        this.applyInventory(nodeId, inventory, { now, since: seqAtFetch }),
      );
    } catch (err) {
      node.status = 'offline';
      node.link = null;
      node.offlineSince = this.now();
      node.offlineReason = 'inventory-rejected';
      this._emit('node.inventory-failed', { nodeId, detail: err.code ?? err.message });
      throw new PortBrokerError(ERR.REPORT_STALE, `inventory from ${nodeId} rejected`, { nodeId });
    }

    if (policy === 'adopt') {
      for (const d of dispositions) {
        if (d.state === LEASE_STATE.HELD) this.adopt(d.leaseId, { now });
      }
    } else if (policy === 'release') {
      for (const d of dispositions) {
        if (d.state === LEASE_STATE.HELD) await this.release(d.leaseId, { now });
      }
    }
    return { nodeId, bootId: inventory.bootId, dispositions, leases: this._leasesOn(nodeId).map(compact) };
  }

  /**
   * Fold a node inventory into the ledger.
   *
   * The inventory is authoritative for *this host only*: a port omitted from
   * it is not bound there. It is not evidence about any other host, and a host
   * that never reports keeps every previous fact.
   */
  applyInventory(nodeId, inventory, { now = null, since = null } = {}) {
    now = now ?? this.now();
    const node = this._node(nodeId);
    if (!inventory || typeof inventory !== 'object') {
      throw new PortBrokerError(ERR.BAD_REQUEST, 'inventory must be an object');
    }
    // Only a positive, well-formed inventory may replace the bind table. A
    // version-skewed agent that answers `{ok:false}` must not erase anything.
    if (inventory.ok === false || !Array.isArray(inventory.legs) || !Array.isArray(inventory.orphanPorts)) {
      throw new PortBrokerError(
        ERR.REPORT_STALE,
        `inventory from ${nodeId} is not authoritative`,
        { nodeId },
      );
    }
    node.lastSeenAt = now;
    node.bootId = inventory.bootId ?? node.bootId;

    const legs = inventory.legs;
    const orphanPorts = inventory.orphanPorts.map((o) => (typeof o === 'number' ? { port: o } : o));
    // Full replacement: the host just told us exactly what it has bound.
    const previous = this._occ(nodeId);
    this.occupancy.set(nodeId, new Occupancy(previous.probe));
    const fresh = this.occupancy.get(nodeId);
    for (const leg of legs) {
      fresh.note(leg.port, {
        taskId: leg.taskId,
        leaseId: leg.leaseId,
        epoch: leg.epoch,
        holder: leg.taskId,
        source: 'leg',
      });
    }
    for (const o of orphanPorts) {
      fresh.note(o.port, { holder: null, source: 'orphan', epoch: o.epoch ?? null });
    }

    const legsByLease = new Map(legs.map((l) => [l.leaseId, l]));
    const orphanSet = new Set(orphanPorts.map((o) => o.port));
    const knownLeases = this._leasesOn(nodeId);
    const dispositions = [];

    for (const lease of knownLeases) {
      lease.lastInventoryAt = now;
      const leg = legsByLease.get(lease.leaseId);
      const orphaned = orphanSet.has(lease.port);
      const seenInReply = Boolean(leg) || orphaned;
      if (since != null && !seenInReply && lease.seq > since) {
        // Dispatched while the inventory was in flight, and the reply does not
        // mention it. Absence is not evidence here: keep the current state,
        // carry over any bind fact it already established, and let the next
        // inventory (or a redispatch) decide.
        if (isBlocking(lease.state)) {
          for (const f of previous.holders(lease.port)) {
            if (f.leaseId === lease.leaseId) fresh.note(lease.port, { ...f });
          }
        }
        dispositions.push({
          leaseId: lease.leaseId,
          port: lease.port,
          state: lease.state,
          observed: 'racing',
        });
        continue;
      }
      if (leg && leg.port === lease.port) {
        lease.observed = 'bound';
        lease.process = leg.pid ?? lease.process;
        if (lease.state === LEASE_STATE.PENDING || lease.state === LEASE_STATE.UNRESOLVED) {
          // The request did land; the binding survived. Hold, never reallocate.
          this._set(lease, LEASE_STATE.HELD, 'binding-confirmed-after-outage');
        } else if (lease.state === LEASE_STATE.EXPIRING) {
          // We wanted it released but never saw proof. It is in fact still
          // bound, so keep it blocked until a release is actually confirmed.
          this._set(lease, LEASE_STATE.UNRESOLVED, 'release-unconfirmed-binding-survived');
        } else if (lease.state === LEASE_STATE.CLOSED) {
          // We thought it was released; the host disagrees. Trust the host.
          this._set(lease, LEASE_STATE.UNRESOLVED, 'inventory-contradicts-closure');
        }
      } else if (orphaned) {
        lease.observed = 'orphaned';
        if (lease.state !== LEASE_STATE.CLOSED) {
          this._set(lease, LEASE_STATE.CLOSED, 'leg-gone-port-bound-by-unreported-process');
        }
      } else {
        lease.observed = 'absent';
        if (lease.state !== LEASE_STATE.CLOSED) {
          this._set(lease, LEASE_STATE.CLOSED, lease.state === LEASE_STATE.PENDING
            ? 'dispatch-never-landed'
            : 'inventory-absent');
        }
      }
      dispositions.push({ leaseId: lease.leaseId, port: lease.port, state: lease.state, observed: lease.observed });
    }

    // Legs on the host that the control plane has no lease for: the platform
    // is not entitled to reuse those ports until the host reports them gone.
    for (const leg of legs) {
      if (knownLeases.some((l) => l.leaseId === leg.leaseId)) continue;
      // Already noted as a `leg` fact above. Do not add a second orphan fact:
      // one port should not have two independent clearing paths.
      this._emit('port.unregistered-leg', {
        nodeId,
        port: leg.port,
        leaseId: leg.leaseId,
        taskId: leg.taskId,
      });
    }

    this._emit('node.inventory', {
      nodeId,
      bootId: node.bootId,
      legs: legs.length,
      orphanPorts: orphanPorts.map((o) => o.port),
      dispositions,
    });
    return dispositions;
  }

  // ------------------------------------------------------- operator actions

  /** Accept a confirmed surviving binding as live again (same host, same port). */
  adopt(leaseId, { now = null, ttlMs = null } = {}) {
    now = now ?? this.now();
    const lease = this._lease(leaseId);
    if (lease.state !== LEASE_STATE.HELD) {
      throw new PortBrokerError(
        ERR.LEASE_NOT_ACTIVE,
        `lease ${leaseId} is ${lease.state}; only a held lease can be adopted`,
        { leaseId, state: lease.state },
      );
    }
    lease.deadlineAt = now + (ttlMs ?? lease.ttlMs);
    this._set(lease, LEASE_STATE.IN_FORCE, 'adopted-after-reconciliation');
    this._occ(lease.nodeId).note(lease.port, {
      taskId: lease.taskId,
      leaseId: lease.leaseId,
      epoch: lease.epoch,
      source: 'ack',
    });
    return lease;
  }

  /** Ask the node to drop the binding and confirm it. */
  async release(leaseId, { now = null } = {}) {
    now = now ?? this.now();
    const lease = this._lease(leaseId);
    if (lease.state === LEASE_STATE.CLOSED) return lease;
    if (!isBlocking(lease.state) && lease.state !== LEASE_STATE.EXPIRING) {
      throw new PortBrokerError(ERR.LEASE_NOT_ACTIVE, `lease ${leaseId} is ${lease.state}`);
    }
    if (lease.state !== LEASE_STATE.EXPIRING) {
      this._set(lease, LEASE_STATE.EXPIRING, 'release-requested', { expiryCommand: 'dispatching' });
    }
    const outcome = await this._sendExpiry(lease, LEASE_STATE.EXPIRING);
    if (outcome !== 'delivered') {
      lease.expiryCommand = 'queued';
      this._emit('lease.release-pending', {
        nodeId: lease.nodeId,
        leaseId,
        port: lease.port,
        detail: 'node unreachable; port stays reserved',
      });
    }
    if (lease.state === LEASE_STATE.CLOSED) lease.releasedAt = now;
    return lease;
  }

  /** Re-probe ports the platform marked busy from its own observation, e.g.
   *  after an unregistered process exits. Only a reachable node can clear. */
  async sweepPorts(nodeId, ports = null) {
    const node = this._node(nodeId);
    const occ = this._occ(nodeId);
    const candidates = ports ?? Object.keys(occ.snapshot()).map(Number);
    if (node.status !== 'online' || !node.link) {
      throw new PortBrokerError(ERR.ALLOCATION_DENIED, `cannot sweep ${nodeId}: unreachable`, {
        nodeId,
        reason: 'node-unreachable',
      });
    }
    const bound = await this._probeNode(node, candidates);
    if (bound === null) {
      throw new PortBrokerError(ERR.ALLOCATION_DENIED, `cannot sweep ${nodeId}: probe failed`, {
        nodeId,
        reason: 'node-unreachable',
      });
    }
    const cleared = [];
    for (const port of candidates) {
      if (bound[port]) continue;
      for (const fact of occ.holders(port)) {
        // `leg` facts from a lease this broker owns are owned by that lease's
        // lifecycle, never by a sweep. Foreign legs and orphan/probe facts
        // have no lifecycle here, so a free probe may clear them.
        const owned = fact.source === 'leg' && this.leases.has(fact.leaseId);
        if (owned) continue;
        if (fact.source === 'probe' || fact.source === 'orphan' || fact.source === 'leg') {
          occ.forget(port, { taskId: fact.taskId, leaseId: fact.leaseId });
          cleared.push(port);
        }
      }
    }
    if (cleared.length) this._emit('port.swept', { nodeId, ports: [...new Set(cleared)] });
    return [...new Set(cleared)];
  }

  // ------------------------------------------------------------- snapshots

  snapshot() {
    return {
      version: 1,
      savedAt: this.now(),
      nodes: [...this.nodes.values()].map((n) => ({
        nodeId: n.nodeId,
        ports: n.ports,
        epochs: [...n.epochs.entries()],
        status: n.status,
        bootId: n.bootId,
        lastSeenAt: n.lastSeenAt,
        offlineSince: n.offlineSince,
        offlineReason: n.offlineReason,
      })),
      leases: [...this.leases.values()].map((l) => ({
        ...l,
        history: [...l.history],
      })),
      occupancy: Object.fromEntries(
        [...this.occupancy.entries()].map(([nodeId, occ]) => [nodeId, occ.snapshot()]),
      ),
      events: [...this.events],
      seq: this.seq,
      leaseSeq: this.leaseSeq,
    };
  }

  /** Rebuild after a control-plane restart. Every node comes back offline;
   *  in-flight dispatches become unresolved; nothing is freed by the restart. */
  static fromSnapshot(snapshot, { seed = 0x1234 } = {}) {
    const broker = new PortBroker({ seed });
    broker.seq = snapshot.seq ?? 0;
    broker.leaseSeq = snapshot.leaseSeq ?? 0;
    broker.events = [...(snapshot.events ?? [])];
    for (const n of snapshot.nodes ?? []) {
      const node = {
        nodeId: n.nodeId,
        ports: n.ports,
        epochs: new Map(n.epochs ?? []),
        status: 'offline',
        link: null,
        bootId: n.bootId ?? null,
        lastSeenAt: n.lastSeenAt ?? null,
        offlineSince: Date.now(),
        offlineReason: 'control-plane-restart',
      };
      broker.nodes.set(node.nodeId, node);
    }
    for (const raw of snapshot.leases ?? []) {
      const lease = { ...raw, history: [...(raw.history ?? [])] };
      if (lease.state === LEASE_STATE.PENDING) {
        lease.state = LEASE_STATE.UNRESOLVED;
        lease.reason = 'control-plane-restart';
        lease.history.push({
          at: Date.now(),
          from: LEASE_STATE.PENDING,
          state: LEASE_STATE.UNRESOLVED,
          reason: 'control-plane-restart',
        });
      }
      if (lease.state === LEASE_STATE.EXPIRING) {
        // The release was in flight when we died; we never saw its outcome.
        // Make sure reconnect/expiry retries it instead of trusting it.
        lease.expiryCommand = 'queued';
      }
      broker.leases.set(lease.leaseId, lease);
    }
    for (const [nodeId, facts] of Object.entries(snapshot.occupancy ?? {})) {
      const occ = new Occupancy(async (port) => {
        const node = broker.nodes.get(nodeId);
        if (!node || node.status !== 'online' || !node.link) return null;
        try {
          const reply = await node.link.rpc({ op: OPS.PROBE, ports: [port] });
          return Boolean(reply.bound?.[port]);
        } catch {
          return null;
        }
      });
      for (const [port, list] of Object.entries(facts)) {
        for (const f of list) {
          occ.note(Number(port), {
            taskId: f.taskId,
            leaseId: f.leaseId,
            epoch: f.epoch,
            holder: f.holder,
            source: f.source,
            binding: f.binding,
          });
        }
      }
      broker.occupancy.set(nodeId, occ);
    }
    broker._emit('broker.recovered', {
      leases: broker.leases.size,
      blocking: [...broker.leases.values()].filter((l) => isBlocking(l.state)).length,
    });
    return broker;
  }

  /** Try to re-establish every node after recovery; unreachable hosts keep
   *  their ports blocked. Returns one line per node. */
  async resync({ policy = 'observe' } = {}) {
    const results = [];
    for (const node of this.nodes.values()) {
      if (!node.link) {
        results.push({ nodeId: node.nodeId, status: 'unreachable' });
        continue;
      }
      try {
        const r = await this.reconnect(node.nodeId, node.link, { policy });
        results.push({ nodeId: node.nodeId, status: 'synced', ...r });
      } catch (err) {
        results.push({ nodeId: node.nodeId, status: 'unreachable', error: err.code ?? err.message });
      }
    }
    return results;
  }

  // --------------------------------------------------------------- queries

  portState(nodeId, port) {
    const occ = this._occ(nodeId);
    const lease = this._leaseBlocksPort(nodeId, port);
    const facts = occ.holders(port);
    const base = { nodeId, port, leaseId: lease?.leaseId ?? null, leaseState: lease?.state ?? null };
    if (facts.some((f) => f.holder == null)) return { ...base, state: 'orphan', facts };
    if (lease) return { ...base, state: lease.state, facts };
    if (facts.length) return { ...base, state: 'bound', facts };
    return { ...base, state: 'free', facts };
  }

  nodeView(nodeId) {
    const node = this._node(nodeId);
    return {
      nodeId: node.nodeId,
      status: node.status,
      bootId: node.bootId,
      offlineReason: node.offlineReason,
      ports: node.ports.map((port) => this.portState(nodeId, port)),
    };
  }

  leaseView(leaseId) {
    return compact(this._lease(leaseId));
  }
}

function positiveNumber(name, value) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    throw new PortBrokerError(ERR.BAD_REQUEST, `${name} must be a positive number`);
  }
  return value;
}

function compact(lease) {
  return {
    leaseId: lease.leaseId,
    nodeId: lease.nodeId,
    taskId: lease.taskId,
    port: lease.port,
    epoch: lease.epoch,
    state: lease.state,
    reason: lease.reason ?? null,
    dispatch: lease.dispatch,
    observed: lease.observed ?? null,
    deadlineAt: lease.deadlineAt ?? null,
    process: lease.process ?? null,
    history: lease.history.slice(-6),
  };
}

export function createBroker(options) {
  return new PortBroker(options);
}
