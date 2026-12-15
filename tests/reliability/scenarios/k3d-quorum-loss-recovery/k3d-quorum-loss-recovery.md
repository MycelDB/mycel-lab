# k3d-quorum-loss-recovery

## Purpose

Qualify bounded quorum loss and same-volume recovery on a newly created disposable three-voter k3d cluster.

## What this test proves

A passing run shows that scaling the disposable voter StatefulSet from three replicas to one removes quorum, scaling back to three rejoins the original retained disposable PVCs, all expected Raft groups return to healthy stable leadership, shared cluster identity is preserved, graph state converges, and no acknowledged graph transaction is lost.

It does not establish production availability, latency, throughput, capacity, or recovery-time objectives.

## Topology

Disposable k3d, three full-placement voters, eight graph partitions, and newly created scenario-owned PVCs.

```mermaid
flowchart LR
  Actors --> Pod0
  Actors --> Pod1
  Actors --> Pod2
  Pod0 <--> Pod1
  Pod1 <--> Pod2
  Pod2 <--> Pod0
```

## Scenario phases

The scenario warms the workload, scales to one replica without waiting for readiness, holds the quorum-loss interval, scales back to three replicas, recovers direct endpoint forwards, reduces actor rates to a quiescent qualification floor, and requires stable exact-group health and non-rollback progress before final graph reconciliation.

## Actors

Three graph writers and three readers use direct per-node endpoints. Expected errors are bounded to the declared degraded phases.

## Tunable parameters

The warmup, quorum-loss hold, convergence timeout, partition count, and actor rates may be adjusted in a copied scenario. Keep three voters and newly created disposable PVCs for this qualification contract.

## Evidence and artifacts

Inspect `events.jsonl`, `oracle/final-report.json`, Kubernetes state, pod logs, the resolved scenario, and the redaction scan. The `statefulSetScale` event evidence records the replica target, readiness policy, and endpoint-recovery policy without exposing credentials.

## Safety boundary

Run only with `--confirm-destructive`. The scenario creates and deletes its own temporary k3d cluster and may scale only the scenario-owned `myceld` StatefulSet. It must not target an existing cluster or retained volume.

## Common failure modes

Watch for a scale command targeting a non-owned environment, failed direct-endpoint recovery, persistent Raft apply lag, cluster identity divergence, unresolved acknowledged writes, or failed cleanup.

## When to run

Run after a dry run and source/image provenance checks on an isolated test host.

```sh
mycel-lab run scenario k3d-quorum-loss-recovery --dry-run
mycel-lab run scenario k3d-quorum-loss-recovery --confirm-destructive
```
