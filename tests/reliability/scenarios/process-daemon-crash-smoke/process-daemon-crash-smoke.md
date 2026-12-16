# process-daemon-crash-smoke

## Purpose

Exercise the native Process driver's SIGKILL recovery path without Docker, Kubernetes, or port-forwarding. This is the short form of [process-daemon-crash-soak](../process-daemon-crash-soak/process-daemon-crash-soak.md).

## What this test proves

A pass requires a verified SIGKILL and recovery of each voter, including a confirmed graph Raft leader, exact readback of all acknowledged data, and zero unresolved commits. It does not prove uninterrupted availability.

## Topology

Three owned daemon children, each with private data and pinned loopback listeners. Both the system group and the single graph partition are replicated to all three voters.

```mermaid
flowchart LR
  Workload --> Voter0
  Workload --> Voter1
  Workload --> Voter2
  Voter0 <--> Voter1
  Voter1 <--> Voter2
  Voter2 <--> Voter0
```

## Scenario phases

Warm up, run a four-minute fault window, then observe steady-state workload and reconcile the graph. Before another fault, each voter must report current client, read, and write readiness without blockers, apply the fixed post-crash Raft fence, and serve fresh reads and writes. An unverified fault or incomplete recovery stops subsequent faults.

## Actors

Three graph writers and three readers, with one of each on every direct TLS route.

## Tunable parameters

The fault-phase duration, minimum spacing after recovery, and per-fault recovery deadline are configurable in a scenario file. See the longer soak guide.

## Evidence and artifacts

Read `events.jsonl` for the process generations, signal/reap evidence, fixed post-crash Raft fence and route progress; `oracle/process-crash-graph.json` for exact inventory; and `environment/post-run-cleanup.json` for cleanup.

After the actors stop and before final reconciliation, the harness queries `GetCommitOutcome` once for each of up to 32 ambiguous commits, with a four-second budget per target. It logs in as the original actor on the same pinned TLS endpoint and uses the original transaction ID, idempotency key, space and domain. `diagnostics/process-commit-outcome.json` reports sanitized outcomes and any omissions. Only a matching `COMMITTED` receipt adds the original operation to the expected graph; it does not count as a client acknowledgement or substitute for exact inventory. `UNKNOWN`, missing evidence, and RPC errors leave the write unresolved. Lab never replays a write.

If the strict verdict fails with unresolved commits, `diagnostics/process-crash-node-readback.json` separately checks exact IDs, labels, properties and payloads in the create-only fixture. It uses fresh same-principal credentials on each original TLS route. It separates acknowledged, receipt-confirmed, tracked unresolved and unexpected nodes. A node is reported absent only after a complete bounded scan with stable strong-read metadata; untracked attempts and incomplete reads are not absence evidence. This is observational, not a write fence, and does not change the verdict.

## Common failure modes

An unverified exit, changed data directory or listener lease, failed replacement readiness, stale Raft fence, or unresolved commit fails the smoke. No PID from scenario input is ever signaled.

## When to run

Run before the longer native soak, on an isolated test host. The dry run only validates the plan. Supply a trusted daemon binary built for this host.

```sh
mycel-lab run scenario process-daemon-crash-smoke --dry-run
mycel-lab run scenario process-daemon-crash-smoke \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```
