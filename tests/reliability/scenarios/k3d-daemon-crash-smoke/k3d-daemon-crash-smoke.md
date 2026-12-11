# k3d-daemon-crash-smoke

## Purpose

Short form of [k3d-daemon-crash-soak](../k3d-daemon-crash-soak/k3d-daemon-crash-soak.md) for checking abrupt recovery under graph load.

## What this test proves

A passing run covers a verified SIGKILL and recovery of every voter, including a graph leader, and matches every acknowledged graph record after the faults. A client channel already connected to the killed voter through its direct managed forward must lose that transport and later complete an authenticated read on the same channel. This is not Kubernetes Service routing coverage.

## Topology

Disposable k3d, three full-placement voters, one graph partition, retained PVCs.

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

Warm up, run a four-minute fault window, then observe steady-state workload and reconcile the graph. A missed recovery deadline stops later faults.

## Actors

Three graph writers and three readers. Each pod is the direct endpoint for a writer and a reader throughout the run.

## Tunable parameters

The fault phase duration, crash spacing, and per-crash recovery deadline are configurable. See the soak guide for custom scenario-file runs.

## Evidence and artifacts

Read `events.jsonl` for fault and recovery observations and `oracle/k3d-crash-graph.json` for strict inventory checks.

## Common failure modes

Watch for a signal dispatch failure, an unverified container replacement, a missed Raft fence, or unresolved writes. See the soak guide for k3d prerequisites.

## When to run

Run before the longer soak to validate the fault path. Use an isolated test host for the live command. The dry run does not exercise recovery.

```sh
mycel-lab run scenario k3d-daemon-crash-smoke --dry-run
mycel-lab run scenario k3d-daemon-crash-smoke --confirm-destructive
```
