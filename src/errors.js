/** Typed, serialisable errors. Every error carries a stable `code` so the CLI,
 *  the HTTP layer and the tests can branch on it without string matching. */
export class PortBrokerError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'PortBrokerError';
    this.code = code;
    Object.assign(this, details);
  }

  toJSON() {
    const { name, code, message, ...rest } = this;
    return { error: code, message, ...rest };
  }
}

export const ERR = {
  UNKNOWN_NODE: 'UNKNOWN_NODE',
  UNKNOWN_TASK: 'UNKNOWN_TASK',
  PORT_UNAVAILABLE: 'PORT_UNAVAILABLE',
  PORTS_EXHAUSTED: 'PORTS_EXHAUSTED',
  ALLOCATION_DENIED: 'ALLOCATION_DENIED',
  LEASE_NOT_ACTIVE: 'LEASE_NOT_ACTIVE',
  LEASE_REKINDLED: 'LEASE_REKINDLED',
  REPORT_STALE: 'REPORT_STALE',
  REPORT_ON_UNKNOWN_LEG: 'REPORT_ON_UNKNOWN_LEG',
  REPORT_DUPLICATE: 'REPORT_DUPLICATE',
  NOT_CLAIMED: 'NOT_CLAIMED',
  BAD_REQUEST: 'BAD_REQUEST',
  INVALID_PORTS: 'INVALID_PORTS',
  LINK_ACK_LOST: 'LINK_ACK_LOST',
};

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Deterministic PRNG so simulated timelines are reproducible in tests. */
export function mulberry32(seed) {
  let a = seed >>> 0;
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
