#!/usr/bin/env node
/** Long-running façade over the simulated hosts. Useful for poking the service
 *  with curl; the demonstrations in bin/port-broker.js are the primary entry. */
import { listen } from '../src/server.js';

const port = Number(process.env.PORT ?? process.argv[2] ?? 8080);
const server = await listen({ port, seed: Number(process.env.SEED ?? 0x1234) });
const { address, port: bound } = server.address();
console.log(`port-broker listening on http://${address}:${bound}`);
console.log('  POST /nodes                  {nodeId, ports[]}');
console.log('  POST /allocations            {taskId, nodeId?, preferredPort?, dropAck?}');
console.log('  POST /nodes/:id/disconnect   {reason?}');
console.log('  POST /nodes/:id/reboot');
console.log('  POST /nodes/:id/reconnect    {policy?: observe|adopt|release}');
console.log('  POST /allocations/:id/release');

const shutdown = () => server.close(() => process.exit(0));
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
