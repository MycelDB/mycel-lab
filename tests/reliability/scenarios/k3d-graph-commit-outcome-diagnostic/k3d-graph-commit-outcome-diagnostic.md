# k3d graph commit outcome diagnostic

## Purpose

Observe the read-only `TransactionService.GetCommitOutcome` RPC from Mycel #427
after the canonical graph and rolling-restart workload records its strict
verdict. This standalone diagnostic cannot run in a suite or replace release
acceptance.

## What this test proves

A matching receipt proves the exact write committed, not that the client
received an acknowledgement. The probe checks a non-ingress path; it does
not prove the original transaction home was offline when queried. A run
without an ambiguous commit does not exercise the RPC.

## Topology

A disposable local k3d cluster with three Raft daemons, a local replica of
every partition on every daemon, and private per-node endpoints. The fixture
uses `local-import` for the pinned daemon image.

```mermaid
flowchart LR
  Actors[Graph actors] --> Cluster[Three Raft replicas]
  Actors --> Oracle[Strict final oracle]
  Oracle --> Probe[Post-oracle outcome observer]
  Probe --> Peer[Replica other than write ingress]
  Peer --> Cluster
```

## Scenario phases

The seed, three workload phases, rolling restart and strict assertions match
`k3d-cluster-validation`. The extra observer runs only after both final-oracle
reports have been written, before scenario cleanup. It does not insert a wait
or extra calls during the restart workload.

## Actors

Three graph writers and three GQL readers use the same profiles and rates as
`k3d-cluster-validation`. After workload shutdown, the observer uses a fresh
login for the original actor on a peer other than the write ingress. It checks
the login principal and exact transaction ID, key, space, domain, and, when
known, operation ID. It never retries the write or substitutes an admin.

## Tunable parameters

Use the checked-in workload as-is. The outcome probe is bounded to eight
captured targets, two distinct peers per target, two seconds per peer (including
login), and seven seconds for probing. A timed-out probe cannot block cleanup
beyond the observer's eight-second outer budget.

## Evidence and artifacts

`diagnostics/graph-commit-outcome.json` records `committed`, `unknown`,
`rpc-error` with a gRPC status code, `invalid-response`, or `not-queried`. It
contains no receipt, key, token, identity, endpoint, or error message. A clean
run with no captured ambiguity emits `not-observed`. The existing change-stream
probe is separate. Neither probe changes the strict verdict, SDK retries, or
the integer-zero unresolved requirement.

## Common failure modes

`UNKNOWN`, no quorum, authorization failures, and `UNIMPLEMENTED` must not be
interpreted as a failed write. Early failure before the oracle can leave no
artifact. A dry run plans the workload without dialing a daemon and cannot
produce runtime outcome evidence.

## When to run

Use a dry run first:

```sh
mycel-lab run scenario-file \
  tests/reliability/scenarios/k3d-graph-commit-outcome-diagnostic/k3d-graph-commit-outcome-diagnostic.yaml \
  --dry-run --artifact-root <private-directory>
```

A live run needs a separately approved, standalone hermetic bundle, a cached
upgraded image implementing this RPC, and an isolated k3d allocation. Do not
use numbered, protected acceptance, or publication bundles. This fixture does
not authorize pulling images or replacing an existing environment.
