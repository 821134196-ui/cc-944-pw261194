import http from 'node:http';
import { createBroker, LEASE_STATE } from './lease.js';
import { SimNode } from './sim-node.js';
import { Link } from './link.js';
import { PortBrokerError, ERR } from './errors.js';
import { normalizeRange } from './ports.js';

const STATUS_BY_CODE = {
  [ERR.BAD_REQUEST]: 400,
  [ERR.INVALID_PORTS]: 400,
  [ERR.UNKNOWN_NODE]: 404,
  [ERR.UNKNOWN_TASK]: 404,
  [ERR.PORT_UNAVAILABLE]: 409,
  [ERR.PORTS_EXHAUSTED]: 409,
  [ERR.LEASE_NOT_ACTIVE]: 409,
  [ERR.REPORT_STALE]: 409,
  [ERR.REPORT_DUPLICATE]: 409,
  [ERR.REPORT_ON_UNKNOWN_LEG]: 409,
  [ERR.NOT_CLAIMED]: 409,
  [ERR.ALLOCATION_DENIED]: 503,
};

const MAX_BODY = 64 * 1024;

/** HTTP façade over a PortBroker. Hosts are simulated in-process; swapping
 *  `sim` for a real agent RPC would not change any of the routes. */
export function createServer({ seed = 0x1234 } = {}) {
  const broker = createBroker({ seed });
  const sims = new Map(); // nodeId -> { node, connected }
  const stats = { requests: 0, errors: 0 };

  function linkTo(nodeId) {
    return new Link(async (req) => {
      const sim = sims.get(nodeId);
      if (!sim || !sim.connected) throw new PortBrokerError(ERR.ALLOCATION_DENIED, 'node unreachable');
      return sim.node.handle(req);
    });
  }

  function register({ nodeId, ports, orphans = [] }) {
    if (typeof nodeId !== 'string' || nodeId.length === 0) {
      throw new PortBrokerError(ERR.BAD_REQUEST, 'nodeId must be a non-empty string');
    }
    if (broker.nodes.has(nodeId)) {
      // Reject before touching the sim map: replacing the SimNode behind a
      // live link would let an existing kernel keep a bind the ledger just
      // closed, which is exactly the double-allocation this service forbids.
      throw new PortBrokerError(ERR.BAD_REQUEST, `node already registered: ${nodeId}`);
    }
    const node = new SimNode({ nodeId, ports: normalizeRange(ports), orphans });
    const rec = broker.registerNode({ nodeId, ports, link: linkTo(nodeId) });
    sims.set(nodeId, { node, connected: true });
    return { nodeId: rec.nodeId, ports: rec.ports, bootId: node.bootId };
  }

  function disconnect(nodeId, reason) {
    const sim = need(nodeId);
    sim.connected = false;
    return broker.disconnect(nodeId, reason);
  }

  function reboot(nodeId) {
    const sim = need(nodeId);
    const before = sim.node.reboot();
    sim.connected = false;
    broker.disconnect(nodeId, 'rebooting');
    return { nodeId, before, bootId: sim.node.bootId };
  }

  async function reconnect(nodeId, { policy = 'observe' } = {}) {
    const sim = need(nodeId);
    sim.connected = true;
    return broker.reconnect(nodeId, linkTo(nodeId), { policy });
  }

  function need(nodeId) {
    const sim = sims.get(nodeId);
    if (!sim) throw new PortBrokerError(ERR.UNKNOWN_NODE, `unknown node: ${nodeId}`, { nodeId });
    return sim;
  }

  const routes = [
    ['POST', /^\/nodes$/, async (_, body) => ({ status: 201, body: register(body) })],
    ['GET', /^\/nodes\/([^/]+)$/, async (m) => ({ status: 200, body: broker.nodeView(decodeURIComponent(m[1])) })],
    ['POST', /^\/nodes\/([^/]+)\/disconnect$/, async (m, body) => ({
      status: 200,
      body: shapeNode(disconnect(decodeURIComponent(m[1]), body?.reason ?? 'operator')),
    })],
    ['POST', /^\/nodes\/([^/]+)\/reboot$/, async (m) => ({ status: 200, body: reboot(decodeURIComponent(m[1])) })],
    ['POST', /^\/nodes\/([^/]+)\/reconnect$/, async (m, body) => ({
      status: 200,
      body: await reconnect(decodeURIComponent(m[1]), { policy: body?.policy }),
    })],
    ['POST', /^\/nodes\/([^/]+)\/sweep$/, async (m, body) => ({
      status: 200,
      body: { nodeId: m[1], cleared: await broker.sweepPorts(decodeURIComponent(m[1]), body?.ports ?? null) },
    })],
    ['POST', /^\/allocations$/, async (_, body) => {
      if (!body || typeof body.taskId !== 'string') {
        throw new PortBrokerError(ERR.BAD_REQUEST, 'taskId is required');
      }
      const lease = await broker.reserve({
        taskId: body.taskId,
        nodeId: body.nodeId ?? null,
        preferredPort: body.preferredPort ?? null,
        ...(body.ttlMs !== undefined ? { ttlMs: body.ttlMs } : {}),
        ...(body.ackTimeoutMs !== undefined ? { ackTimeoutMs: body.ackTimeoutMs } : {}),
        dropAck: body.dropAck === true,
      });
      // A lost ack is not a client error: the reservation exists. 202 says
      // "accepted, outcome unconfirmed" and carries the lease id to reconcile.
      const status = lease.state === LEASE_STATE.PENDING ? 202 : 201;
      return {
        status,
        body: { ...broker.leaseView(lease.leaseId), nodeId: lease.nodeId },
        headers: { 'x-lease-id': lease.leaseId },
      };
    }],
    ['GET', /^\/allocations\/([^/]+)$/, async (m) => ({
      status: 200,
      body: broker.leaseView(decodeURIComponent(m[1])),
    })],
    ['POST', /^\/allocations\/([^/]+)\/release$/, async (m) => {
      const lease = await broker.release(decodeURIComponent(m[1]));
      return { status: lease.state === LEASE_STATE.CLOSED ? 200 : 202, body: broker.leaseView(lease.leaseId) };
    }],
    ['POST', /^\/allocations\/([^/]+)\/adopt$/, async (m, body) => ({
      status: 200,
      body: broker.leaseView(broker.adopt(decodeURIComponent(m[1]), { ttlMs: body?.ttlMs }).leaseId),
    })],
    ['GET', /^\/health$/, async () => ({
      status: 200,
      body: { ok: true, nodes: broker.nodes.size, leases: broker.leases.size },
    })],
    ['GET', /^\/events$/, async () => ({ status: 200, body: broker.events.slice(-200) })],
  ];

  const server = http.createServer(async (req, res) => {
    stats.requests += 1;
    const started = Date.now();
    let status = 500;
    let payload;
    try {
      let url;
      try {
        url = new URL(req.url, 'http://localhost');
      } catch {
        throw new PortBrokerError(ERR.BAD_REQUEST, `invalid request target: ${req.url}`);
      }
      const route = routes.find(([method, re]) => method === req.method && re.test(url.pathname));
      if (!route) {
        throw new PortBrokerError(ERR.BAD_REQUEST, `no route for ${req.method} ${url.pathname}`);
      }
      const body = req.method === 'POST' ? await readJson(req) : null;
      const match = url.pathname.match(route[1]);
      let out;
      try {
        out = await route[2](match, body);
      } catch (err) {
        if (err instanceof URIError) {
          throw new PortBrokerError(ERR.BAD_REQUEST, 'malformed percent-encoding in path');
        }
        throw err;
      }
      status = out.status;
      payload = out.body;
      if (out.headers) for (const [k, v] of Object.entries(out.headers)) res.setHeader(k, v);
    } catch (err) {
      stats.errors += 1;
      if (err instanceof PortBrokerError) {
        status = STATUS_BY_CODE[err.code] ?? 400;
        payload = err.toJSON();
        if (err.leaseId) res.setHeader('x-lease-id', err.leaseId);
      } else {
        status = 500;
        payload = { error: 'INTERNAL', message: err.message };
      }
    }
    res.statusCode = status;
    res.setHeader('content-type', 'application/json; charset=utf-8');
    res.setHeader('x-response-ms', String(Date.now() - started));
    res.end(JSON.stringify(payload));
  });

  server.broker = broker;
  server.sims = sims;
  server.stats = stats;
  return server;
}

function shapeNode(node) {
  return { nodeId: node.nodeId, status: node.status, offlineReason: node.offlineReason };
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY) {
        reject(new PortBrokerError(ERR.BAD_REQUEST, 'request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          throw new Error('body must be a JSON object');
        }
        return resolve(parsed);
      } catch (err) {
        reject(new PortBrokerError(ERR.BAD_REQUEST, `invalid JSON body: ${err.message}`));
      }
    });
    req.on('error', reject);
  });
}

export async function listen(options = {}) {
  const server = createServer(options);
  const port = options.port ?? 0;
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, options.host ?? '127.0.0.1', resolve);
  });
  return server;
}
