# process-daemon-crash-soak

## Purpose

Check durability and recovery under repeated abrupt daemon loss without a container or Kubernetes runtime.

## What this test proves

Lab verifies death from SIGKILL and reap of the original child, then verifies a distinct generation serving on the original trusted listeners with the same private data directory and admitted voter identity. A pass requires fault coverage of all three voters, including the observed graph leader, followed by exact reconciliation and zero unresolved commits.

## Topology

One isolated Process allocation on a native test host. Each of three owned children serves the fully replicated system group and one fully replicated graph partition, with TLS and distinct private data and listeners.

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

Fifteen seconds of warmup, a 30-minute fault window, and ten seconds of steady-state workload before final reconciliation. Lab rechecks the graph role just before each kill, waits for the replacement, and verifies current application readiness and a fixed post-crash commit fence on all voters. It then requires fresh reads and writes through every direct route before proceeding.

## Actors

Three graph writers and three readers exercise the three pinned TLS endpoints. Graph writes use distinct IDs and deterministic payloads. The actors may see transient errors; successful recovery does not imply uninterrupted service.

## Tunable parameters

Use `run scenario-file` with a copy of the YAML to adjust the fault phase `duration`, event `target.minSpacing` (default `3m30s` after recovery) and `target.recoveryTimeout` (default `2m`). The phase must leave room for three complete recovery budgets and two spacings. Lab does not start a fault without a full remaining recovery budget. Keep the event exclusive to its phase and retain the required assertions.

## Evidence and artifacts

`events.jsonl` contains `daemon-crash-observation` records with a `processReceipt`: original and replacement generations, SIGKILL dispatch/reap, and readiness on the original route. Survivor completion timing starts at observed reap; it does not prove the replacement was still down. `oracle/process-crash-graph.json` compares IDs, labels, properties and payloads but exports only counts and hashes; `oracle/final-report.json` includes the count oracle and required assertions. Check `environment/post-run-cleanup.json` for verified absence of the owned allocation.

For final graph counts and exact inventory, Lab logs in again as each original writer on its pinned TLS route and verifies the principal. It does not reuse the workload's rotating refresh tokens or fall back to another principal or route. A login or read authorization failure leaves inventory unverified and fails the run.

As in the short smoke, final reconciliation includes the original operations of ambiguous commits only when a same-actor, same-route `GetCommitOutcome` lookup returns a matching `COMMITTED` receipt. Receipt-confirmed writes are reported separately from client acknowledgements. Missing evidence and outcomes other than a matching receipt remain unresolved. After a completed strict-oracle failure with unresolved commits, the [advisory node readback](../process-daemon-crash-smoke/process-daemon-crash-smoke.md#evidence-and-artifacts) may verify acknowledged records without treating absent nodes as terminal outcomes.

## Common failure modes

A changed graph role or ambiguous signal stops the run without a retry. A foreign listener is never evicted and a failed recovery is never followed by another fault. A commit with unknown outcome fails the run; it is not proof of data loss, and Lab does not replay it under a new identity.

## When to run

Use a trusted native `myceld` binary for the host. Run the [short smoke](../process-daemon-crash-smoke/process-daemon-crash-smoke.md) first. This opt-in scenario is not part of the release gate and does not exercise k3d Service routing.

```sh
mycel-lab run scenario process-daemon-crash-soak --dry-run
mycel-lab run scenario process-daemon-crash-soak \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```
