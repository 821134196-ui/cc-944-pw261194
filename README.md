# cluster-port-broker

A host-port allocator for cluster jobs.

The hard part of this problem is not picking a free number. It is that
**"the lease expired" and "the port is free" are different statements**, and the
gap between them is exactly where a scheduler hands out a port that a process
on an unreachable host is still listening on.

This service therefore follows three rules:

1. **A port is reserved by its lease until the host confirms the bind is gone.**
   An expired lease is not a release. A lease that expired while its host was
   unreachable becomes `unresolved` and keeps blocking the port.
2. **A missing acknowledgement is not a failure.** If the bind request may have
   reached the host, the port stays reserved and the lease stays `pending` /
   `unresolved` until the host reports what it actually binds.
3. **Reconciliation is positive evidence.** Ports are freed only from a node's
   inventory (or an explicit release ack). A host that never reports keeps every
   port it previously claimed blocked forever; that is the safe direction.

## Run it

```sh
node bin/port-broker.js simulate                 # all three scenarios
node bin/port-broker.js simulate repeated-ack-loss
node bin/port-broker.js json                     # machine-readable, pure JSON
node bin/port-broker.js list

node --test test/*.test.js                       # 30 tests
node bin/serve.js 8080                           # HTTP façade for curl
```

No dependencies, Node 20+.

## The three demonstrations

### `repeated-ack-loss` — 申请成功但回执丢失

The bind request reaches the host, the host binds the port, the reply is lost.
The control plane refuses to guess: the lease is `pending`, then `unresolved`
after the ack deadline. A second task on the same host receives a different
port. On reconnect the inventory shows the bind survived, so the lease is
`held`, then adopted back into `in_force`. A retry of the *same* request
(`redispatch`) is idempotent on the host — it returns the original pid rather
than binding twice.

### `node-restart` — 节点重启后旧进程消失

A host has a legacy process on port 3001 that the platform never registered.
Allocation probes the host and refuses 3001. Two tasks take the other ports,
the host then disappears, both leases expire into `unresolved`. The machine
power-cycles: every process is gone. On reconnect the inventory is empty, the
leases close (`observed: absent`), and only then is port reuse permitted —
with a new epoch.

### `control-plane-recovery` — 控制面恢复

The control plane snapshots and restarts with a bind dispatch in flight. The
in-flight lease comes back `unresolved`; nothing is freed by the restart. Every
node is offline, so allocation is refused. Nodes reconnect one at a time; each
one is inventoried before its ports are touched. Surviving binds are adopted,
not reallocated.

Every scenario ends with `verifyHosts()`: the ledger and each simulated
kernel's bind table must agree, and `Demo.result()` throws if two active leases
ever point at the same `host:port`.

## Model

```
PortBroker ──leases──► (nodeId, port, epoch, state)
     │
     ├──occupancy──► per-host facts: { holder, taskId, leaseId, source }
     │                        sources: ack | leg | orphan | probe
     └──Link──► SimNode (kernel-of-record: legs + orphan processes)
```

A port on a host is allocatable only if **no blocking lease** and **no occupancy
fact** mentions it.

Lease states (only `closed` stops blocking):

| state        | meaning                                                        |
|--------------|----------------------------------------------------------------|
| `pending`    | dispatched, no ack; the bind may or may not have landed         |
| `in_force`   | acked, within TTL                                               |
| `expiring`   | TTL passed, release sent or queued, not yet confirmed           |
| `unresolved` | expired / ack lost with no confirmation from the host           |
| `held`       | inventory confirms the bind survived; release not decided       |
| `closed`     | the host positively reported the bind is gone                   |

The node's inventory is authoritative **for that host only**. A port omitted
from an inventory is free there; a port that appears in it stays blocked, even
if its lease "expired" long ago.

## Files

- `src/lease.js` — the ledger and every state transition
- `src/occupancy.js` — what is bound per host, from acks / inventory / probes
- `src/sim-node.js` — simulated host: legs, orphan processes, reboot
- `src/link.js` — RPC seam; can drop acks
- `src/server.js` — HTTP façade (`202` = accepted but unconfirmed)
- `bin/port-broker.js` — scenarios; `bin/serve.js` — long-running server
- `test/*.test.js` — invariants, one failure mode per test (17) plus
  regression tests for the review findings (13)
