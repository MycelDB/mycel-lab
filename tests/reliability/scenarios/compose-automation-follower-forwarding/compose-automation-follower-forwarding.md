# compose-automation-follower-forwarding

## Purpose

Exercise graph automation reconciliation through a non-leader node, reproducing
Mycel #482 without CommonFolio or external provider credentials.

## What this test proves

- The test runs a three-node, one-partition cluster with all three nodes as replicas.
- It reads live Raft group diagnostics from each daemon and chooses a healthy
  follower rather than assuming which node is leader.
- Reconciliation Start and Get are sent directly to that follower. The test
  fails rather than retrying the request on the leader if follower ingress fails.
- A repeated Start with the same idempotency key returns the original operation.
- The same operation reaches a successful terminal state and the deterministic
  provider emulator observes exactly two target invocations.
- Sanitized event evidence records the ingress and partition leader node IDs,
  and proves they differ.

## Scenario phases

1. Wait for healthy, zero-lag recovery across all three nodes.
2. Create two graph targets before configuring the reconciliation binding.
3. Provision the deterministic procedure-inference resources and binding.
4. Discover the current partition leader and start reconciliation through a follower.
5. Repeat Start through a follower with the same idempotency key, then poll Get through a follower.
6. Require two successful emulator invocations and record the ingress/leader IDs.

## Actors

| Actor group | Profile | Count | Role |
| --- | --- | ---: | --- |
| `graph-writers` | `procedure-inference-writer` | 1 | Owns the fixture targets. |
| `inference-auditors` | `procedure-inference-auditor` | 1 | Authenticates reconciliation Start/Get requests. |

## Tunable parameters

| Parameter | Value | Purpose |
| --- | --- | --- |
| `partitionCount` | `1` | Maps all spaces to the tested partition. |
| `replicaFactor` | `3` | Makes each node a replica in the RF3 test cluster. |
| `requestFromFollower` | `true` | Dynamically selects a non-leader for Start and Get; no leader fallback is allowed. |
| `idempotencyKey` | `mycel-lab-482-follower-start-v1` | Proves forwarded retries return the original operation. |

## Topology and provider

```mermaid
flowchart LR
  follower["authenticated client ingress on follower"] --> leader["one space partition, current Raft leader"]
  leader --> replicas["three RF3 replicas"]
  leader --> emulator["local deterministic provider emulator"]
```

This test uses the existing credential-free procedure-inference emulator. It
validates Mycel routing and reconciliation behavior; it does not require a live
LLM provider or CommonFolio image.

## Run

First use the Lab dry-run to validate scenario resolution. For a destructive
local Compose execution, use a disposable environment and the Mycel image under
test, for example:

```sh
go run ./cmd/mycel-lab run suite-file tests/reliability/suites/compose-automation-follower-forwarding.yaml --dry-run

go run ./cmd/mycel-lab run suite-file tests/reliability/suites/compose-automation-follower-forwarding.yaml \
  --image local/mycel:482-971e118 --confirm-destructive
```

The successful run must include `followerForwardingProved: true` with distinct
`reconciliationIngressNodeId` and `reconciliationLeaderNodeId` values for Start
and Get. A baseline daemon without the forwarding fix should fail at follower
Start rather than silently falling back to the leader.

## Evidence and artifacts

A successful run includes `followerForwardingProved: true` and distinct ingress
and leader node IDs for both Start and Get. Artifacts retain bounded operation
counters and Raft node IDs; actor credentials, graph payloads, prompts, and
provider request bodies are not recorded.

## Common failure modes

- Raft diagnostics disagree about the leader or do not show one healthy partition.
- The selected ingress node equals the leader, the topology is not RF3, or a node is unavailable.
- Start from the follower fails, the repeated idempotency key returns a different operation, or follower Get cannot reach the operation.
- The operation does not complete two targets or the emulator observes a count other than two.

## When to run

Run the dry-run during normal Lab validation. Use a destructive local Compose
execution against the Mycel image under test before merging the routing fix. The
scenario uses disposable Compose resources and a local emulator; it does not
read or write CommonFolio data or require external provider credentials.
