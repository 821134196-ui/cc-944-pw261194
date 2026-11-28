import { PortBrokerError, ERR, sleep } from './errors.js';

/**
 * Delivery seam. The simulation uses an in-memory link; the tests can drop,
 * duplicate, delay or reorder acknowledgements through it. The HTTP wrapper
 * swaps this for real `fetch` without the controller noticing.
 */
export class Link {
  /** @param {(req: object) => Promise<object>} deliver */
  constructor(deliver) {
    this.deliver = deliver;
    this.sent = 0;
    this.acked = 0;
    this.dropped = 0;
  }

  /** Exchange one RPC. `dropAck` delivers but withholds the reply — the exact
   *  failure mode where the node acts on a request the control plane believes
   *  never arrived. */
  async rpc(req, { dropAck = false, delayMs = 0 } = {}) {
    this.sent += 1;
    if (delayMs > 0) await sleep(delayMs);
    const reply = await this.deliver(req);
    if (dropAck) {
      this.dropped += 1;
      throw new PortBrokerError(ERR.LINK_ACK_LOST, 'reply was lost on the wire', {
        taskId: req.taskId,
        op: req.op,
      });
    }
    this.acked += 1;
    return reply;
  }
}

export const OPS = {
  REQUEST: 'REQUEST',
  STATUS: 'STATUS',
  PROBE: 'PROBE',
  LEASE_EXPIRY: 'LEASE_EXPIRY',
  REVOKE: 'REVOKE',
  RECONCILE: 'RECONCILE',
  UNBIND: 'UNBIND',
  INVENTORY: 'INVENTORY',
};

export function assertOp(req, op) {
  if (!req || typeof req !== 'object') {
    throw new PortBrokerError(ERR.BAD_REQUEST, 'request must be an object');
  }
  if (req.op !== op) {
    throw new PortBrokerError(ERR.BAD_REQUEST, `expected op ${op}, got ${req.op}`);
  }
}
