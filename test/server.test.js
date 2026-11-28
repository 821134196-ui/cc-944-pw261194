import { test } from 'node:test';
import assert from 'node:assert/strict';
import { listen } from '../src/server.js';

async function withServer(fn) {
  const server = await listen({ port: 0, seed: 3 });
  const { port } = server.address();
  const base = `http://127.0.0.1:${port}`;
  const call = async (method, path, body) => {
    const res = await fetch(base + path, {
      method,
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    return { status: res.status, body: JSON.parse(text), headers: res.headers };
  };
  try {
    await fn(call, server);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

test('allocation over HTTP reports an unconfirmed dispatch as 202', async () => {
  await withServer(async (call) => {
    let r = await call('POST', '/nodes', { nodeId: 'h1', ports: [8000, 8001] });
    assert.equal(r.status, 201);

    r = await call('POST', '/allocations', { taskId: 't1', nodeId: 'h1', preferredPort: 8000, dropAck: true });
    assert.equal(r.status, 202);
    assert.equal(r.body.state, 'pending');
    assert.equal(r.body.port, 8000);
    assert.equal(r.headers.get('x-lease-id'), r.body.leaseId);

    r = await call('POST', '/allocations', { taskId: 't2', nodeId: 'h1', preferredPort: 8000 });
    assert.equal(r.status, 409);
    assert.equal(r.body.error, 'PORT_UNAVAILABLE');
  });
});

test('disconnect, reboot and reconnect are visible through the HTTP surface', async () => {
  await withServer(async (call) => {
    await call('POST', '/nodes', { nodeId: 'h1', ports: [8100, 8101] });
    const lease = (await call('POST', '/allocations', { taskId: 't', nodeId: 'h1', preferredPort: 8100 })).body;
    assert.equal(lease.state, 'in_force');

    let r = await call('POST', '/nodes/h1/disconnect', { reason: 'partition' });
    assert.equal(r.body.status, 'offline');
    r = await call('POST', '/allocations', { taskId: 't2', nodeId: 'h1', preferredPort: 8101 });
    assert.equal(r.status, 503);
    assert.equal(r.body.error, 'ALLOCATION_DENIED');

    r = await call('POST', '/nodes/h1/reboot');
    assert.ok(r.body.bootId);
    r = await call('POST', '/nodes/h1/reconnect', { policy: 'observe' });
    assert.equal(r.status, 200);
    assert.equal(r.body.dispositions[0].state, 'closed');
    assert.equal(r.body.dispositions[0].observed, 'absent');

    r = await call('POST', '/allocations', { taskId: 't3', nodeId: 'h1', preferredPort: 8100 });
    assert.equal(r.status, 201);
    assert.equal(r.body.port, 8100);
  });
});

test('malformed requests are rejected with a structured error', async () => {
  await withServer(async (call) => {
    let r = await call('POST', '/allocations', { nodeId: 'nobody' });
    assert.equal(r.status, 400);
    assert.equal(r.body.error, 'BAD_REQUEST');

    r = await call('POST', '/nodes', { nodeId: 'h', ports: [70000] });
    assert.equal(r.status, 400);
    assert.equal(r.body.error, 'INVALID_PORTS');

    r = await call('GET', '/nodes/ghost');
    assert.equal(r.status, 404);
    assert.equal(r.body.error, 'UNKNOWN_NODE');
  });
});
