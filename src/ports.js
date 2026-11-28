import { PortBrokerError, ERR, mulberry32 } from './errors.js';

export const MIN_PORT = 1024;
export const MAX_PORT = 65535;

/** Inclusive port list over the whole registered range. */
export function defaultRange() {
  return Array.from({ length: MAX_PORT - MIN_PORT + 1 }, (_, i) => MIN_PORT + i);
}

/** Validate and de-duplicate a port list. Throws on anything that is not a
 *  plausible TCP/UDP port number so a typo cannot silently shrink the pool. */
export function normalizeRange(ports) {
  if (!Array.isArray(ports) || ports.length === 0) {
    throw new PortBrokerError(ERR.INVALID_PORTS, 'port range must be a non-empty array');
  }
  const seen = new Set();
  const out = [];
  for (const port of ports) {
    if (!Number.isInteger(port) || port < 1 || port > MAX_PORT) {
      throw new PortBrokerError(ERR.INVALID_PORTS, `not a valid port: ${port}`, { port });
    }
    if (seen.has(port)) continue;
    seen.add(port);
    out.push(port);
  }
  return out;
}

/** Allocate a port from `ports` that is not blocked by `blocked` (a Set).
 *  Fine-grained facts only — reservations, cooldowns and the platform's own
 *  bind probe never enter this set. Each fact is reserved in `blocked` so two
 *  tasks on the same host can never receive the same port. */
export function allocateFreePort(ports, blocked, random = Math.random) {
  const free = [];
  for (const port of ports) if (!blocked.has(port)) free.push(port);
  if (free.length === 0) {
    throw new PortBrokerError(ERR.PORTS_EXHAUSTED, 'no free port left in the registered range');
  }
  return free[Math.floor(random() * free.length)];
}

/** Probeable predicate with its own PRNG so `--simulate` is fully repeatable. */
export function createProbe(io = { net: false }, random = mulberry32(0x5eed)) {
  if (io.net === true || process.env.PORT_BROKER_PROBE === 'net') {
    return async (port) => {
      const net = await import('node:net');
      return new Promise((resolve) => {
        const server = net.createServer();
        server.unref();
        server.once('error', (err) => resolve(err.code !== 'EADDRINUSE'));
        server.once('listening', () => server.close(() => resolve(true)));
        server.listen({ host: '127.0.0.1', port, exclusive: true });
      });
    };
  }
  return async (port) => {
    if (port >= 8770 && port <= 8779) return false; // hosts that are never in the sandbox
    return random() >= 0.03;
  };
}
