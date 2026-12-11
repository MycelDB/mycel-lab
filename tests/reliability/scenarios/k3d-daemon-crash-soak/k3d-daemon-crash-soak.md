# k3d-daemon-crash-soak

## Purpose

Exercise repeated SIGKILL of one Mycel daemon at a time while disposable k3d clients are reading and writing. This is not a release gate.

## What this test proves

A passing run confirms crashes of all three daemons, including the graph leader, and verifies recovery and exact acknowledged graph readback. This is not a zero-interruption test.

## Topology

Three full-placement StatefulSet voters with one graph partition, so the workload's graph leader is unambiguous. Each daemon uses its own PVC. Lab signals the pinned containerd task from its owned k3d node, not from inside the pod's PID namespace. It does not delete the pod or PVC.

```mermaid
flowchart LR
  Actor0 --> Pod0
  Actor1 --> Pod1
  Actor2 --> Pod2
  Pod0 <--> Pod1
  Pod1 <--> Pod2
  Pod2 <--> Pod0
```

## Scenario phases

1. Warm up and require successful writes and reads on all direct routes.
2. Prefer the graph leader for the first crash, then rotate voters. Before each SIGKILL, log in as the target route's original writer, verify the principal, and make an authenticated `GetSpace` on a gRPC channel held open across that fault. Bind the read to the transport actually used and check it and the forward again immediately before signalling. Require the original transport to end after the signal attempt and before Lab requests a forward refresh. After verifying the container replacement in the same Pod with the same PVC, require a new port-forward generation and the existing independent authenticated `GetSpace` on that same route. Before another fault, require all three voters to apply the fixed post-crash Raft fence and fresh successful reads and writes through every direct route. Also require an authenticated `GetSpace` on a new transport of the original gRPC channel, still on the verified replacement forward. All these checks share the existing per-fault recovery budget.
3. Exercise steady-state workload and stop the actors. Before final readback, make a bounded, read-only `GetCommitOutcome` lookup for each recorded ambiguous attempt (up to 32, one lookup with a four-second deadline per attempt including login). Authenticate independently as the original writer and require the same ready managed pod forward throughout the lookup. Do not retry the write or probe another route. Only a `COMMITTED` receipt matching the original request moves that attempt into the expected inventory, separately from client acknowledgements. `UNKNOWN`, unmatched receipts, failed or omitted lookups, and missing evidence still fail the strict oracle.
4. Log in again as each original writer on its assigned route for final counts and exact graph ID and payload verification. Both oracles include the original operations of any receipt-confirmed write. Probes and final readers do not share the workload's rotating refresh tokens.

## Actors

One graph writer and one reader per direct pod route. Writers create one uniquely identified node per transaction. Lab keeps scheduling the same actors through crashes, with the existing per-operation client behavior and same-identity commit retries. The independent gRPC probe retains its channel across one fault at a time. It does not travel through a ClusterIP Service or prove uninterrupted availability.

## Tunable parameters

To customize timing, edit the `crash-soak` phase's `duration` and the event's `target.minSpacing` and `target.recoveryTimeout` in a copy of the scenario. Run it with `mycel-lab run scenario-file <file> --confirm-destructive` from the Lab checkout. Keep cluster and actor profiles resolvable. Provisioning, the warmup, final checks, and cleanup are outside the 30-minute window. Default spacing leaves time between crashes of the same pod so kubelet restart backoff is less likely to dominate.

## Evidence and artifacts

- `events.jsonl`: `daemon-crash-observation` records contain the verified generations, timing, and per-route progress. `endpointRecovery` records the port-forward generations and status separately from the gRPC probe stage, canonical code, and attempt count, including when the probe fails. Survivor timing is an observed post-signal completion interval, not proof the replacement was still down or that service was uninterrupted.
- In each `daemon-crash-observation`, `directChannel` reports same-channel evidence separately from `endpointRecovery`: transport ordinals, when the original transport ended, canonical stage/code, and recovery read attempts. A successful fresh probe without loss and recovery of the original channel does not pass. Socket addresses and credentials are not included.
- `diagnostics/k3d-commit-outcome.json`: bounded lookup dispositions (route ordinal, stage, status and RPC code), any omitted targets, and the number of matching receipts. No original attempt IDs, credentials, endpoints or payloads reach this report.
- `oracle/k3d-crash-graph.json`: strict graph inventory counts and hashes, without records or payloads.
- `oracle/final-report.json`: counts and unresolved commit assertions, with receipt-confirmed commits reported separately from client acknowledgements.

## Common failure modes

Fail closed if the signal dispatch is ambiguous, the parent pod or claim changes, the exit is not a matching SIGKILL, or recovery does not finish by the deadline. Confirm the k3d node image provides `/bin/ctr` and k3s containerd at `/run/k3s/containerd/containerd.sock`. Do not use this test for bare-metal SIGKILL, host failure, pod recreation, or PVC loss; those are separate paths.

## When to run

Start with [k3d-daemon-crash-smoke](../k3d-daemon-crash-smoke/k3d-daemon-crash-smoke.md). Run the longer soak for changes to Raft recovery or graph durability. Live runs require an isolated test host. The default daemon image is `myceldb/mycel:v0.26.2`; use `--image` to test a different compatible build.

```sh
mycel-lab run scenario k3d-daemon-crash-soak --dry-run
mycel-lab run scenario k3d-daemon-crash-soak --confirm-destructive
```
