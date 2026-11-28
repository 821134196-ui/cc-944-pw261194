/**
 * Ports that are actually bound on a host right now.
 *
 * Two independent sources feed this:
 *   - `note()`   — what the task on this host itself bound (a fast hint, and
 *                  the only source for ports the platform explicitly asked it
 *                  to bind);
 *   - `probe()`  — a platform-side bind attempt, used to find *unknown* binds
 *                  (orphans left behind by a process the platform cannot see).
 *
 * The platform's own probe is treated as "same holder, earlier" (Stale): it is
 * a reservation so no *other* task gets the port, but the holder may take it.
 */
export class Occupancy {
  constructor(probe) {
    this.probe = probe;
    this.facts = new Map(); // port -> [{ holder, taskId, leaseId, epoch, source, at? }]
  }

  /** Record that `taskId` (on `leaseId`) is bound to `port`. Idempotent per
   *  holder. Orphan facts keep `holder: null` so the owner of the port is
   *  unknown to the platform. */
  note(port, { taskId = null, leaseId = null, holder = taskId, epoch = null, source = 'process' } = {}) {
    const list = this.facts.get(port) ?? [];
    const existing = list.find(
      (f) => f.leaseId === leaseId && f.epoch === epoch && f.source === source,
    );
    if (existing) return existing;
    const fact = { port, holder, taskId, leaseId, epoch, source, at: Date.now(), ...(source === 'probe' ? { binding: 'probe' } : {}) };
    list.push(fact);
    this.facts.set(port, list);
    return fact;
  }

  /** Remove an empty fact. Removing a port the task already dropped is a no-op
   *  so a duplicated ACK never corrupts the table. */
  forget(port, { taskId = null, leaseId = null } = {}) {
    const list = this.facts.get(port);
    if (!list) return false;
    const idx = list.findIndex((f) => f.taskId === taskId && f.leaseId === leaseId);
    if (idx === -1) return false;
    list.splice(idx, 1);
    if (list.length === 0) this.facts.delete(port);
    return true;
  }

  holders(port) {
    return [...(this.facts.get(port) ?? [])];
  }

  /** True when *any* fact, from any holder, blocks `port`. */
  isTaken(port) {
    const list = this.facts.get(port);
    return Boolean(list && list.length > 0);
  }

  isTakenByOther(port, { taskId, leaseId }) {
    return this.holders(port).some((f) => !(f.taskId === taskId && f.leaseId === leaseId));
  }

  /** The platform's probe is not a real holder: the port is "stale" if the only
   *  fact on it is an orphan probe. Such a port may be reused by a *fresh*
   *  binding once the caller proves the probe is gone — see `sweep`. */
  probePending(port) {
    return this.holders(port).some((f) => f.binding === 'probe');
  }

  /** Drop every probe fact on ports the caller claims to have inspected and on
   *  which `probe()` now reports "free". Orphans that still answer stay. */
  async sweep(ports) {
    let cleared = 0;
    for (const port of new Set(ports)) {
      const list = this.facts.get(port);
      if (!list || !list.some((f) => f.binding === 'probe')) continue;
      const reachable = await this.probe(port);
      if (reachable === false) {
        const left = list.filter((f) => f.binding !== 'probe');
        if (left.length === 0) this.facts.delete(port);
        else this.facts.set(port, left);
        cleared += 1;
      }
    }
    return cleared;
  }

  snapshot() {
    const out = {};
    for (const [port, list] of this.facts) out[port] = list.map((f) => ({ ...f }));
    return out;
  }
}
