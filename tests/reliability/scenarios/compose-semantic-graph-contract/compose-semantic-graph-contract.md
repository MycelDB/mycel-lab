# Compose semantic graph-index contract

## Purpose

Provide the credential-free compose-first SGT3–SGT5 contract suite for Mycel Lab issue #46.

## What this test proves

The scenario proves:

- public-API semantic provisioning and bounded backfill;
- direct retrieval with deterministic order, scores, source-record identity, configured route provenance, pagination, and hard eligibility filtering;
- post-rule indexing, excluded-property stability, projected-property replacement, and deletion;
- rollback and failed-statement isolation;
- cross-space and authorization isolation;
- disabled-rule negative behavior and re-enable catch-up;
- distinct analyzed/fresh frontiers without unresolved gaps;
- immutable embedding-definition version roll-forward, stale-record rejection, pinned rebuild, and bounded delta catch-up.

## Topology

The suite uses the compose three-daemon Raft topology and two isolated semantic-controller actor groups. The default `deterministic-token-basis-v1` provider performs no network or credential access.

```mermaid
flowchart LR
  Lab[Mycel Lab] -->|Admin and Client gRPC| Daemon[Mycel daemon]
  Controller[semantic-controller] -->|target space/domain| Daemon
  Outsider[semantic-outsider] -->|isolated space/domain| Daemon
  Daemon --> Graph[(graph state)]
  Daemon --> Semantic[(semantic records and reliability state)]
  Daemon --> Fixture[token-basis-v1 fixture]
```

## Scenario phases

1. Seed graph fixtures before creating the rule.
2. Create the deferred rule, force a pinned baseline backfill over any racing historical maintenance publication, and reach the Level 2/3 barrier.
3. Prove ranking, pagination, provenance, and filtering. Initial backfill results must carry the exact pinned target revision captured from the final pre-rule graph mutation; later incremental results remain bound to their own acknowledged mutation revisions.
4. Exercise post-rule create, excluded/projected update, transaction negatives, isolation, and deletion.
5. Capture the healthy generation/fresh frontier, disable the rule, commit a new node, and explicitly prove read-only disabled quiescence: exact disabled rule before/after status, unchanged old analyzed/fresh frontiers, exact acknowledged latest revision, no gaps, empty queues and clear background health. This does not claim indexing while disabled. Then roll forward to a new immutable version and require ordinary full-freshness indexing and provenance search.
6. Roll forward to an immutable embedding-definition version with the expanded projection, prove old records stale, create an eligible `Document` while the rebuild is running, then prove pinned baseline provenance plus the delta record's exact later revision, generation, and rebuild epoch.

## Actors

`semantic-controller` owns the target space/domain and performs graph and semantic control operations. `semantic-outsider` owns a distinct space/domain and supplies isolation and unauthorized-access negatives.

## Tunable parameters

The scenario fixes a positive 1-millisecond rule cooldown, bounded 30-second maintenance deadlines, a finite 45-second harness operation timeout, 100-millisecond polling, finite backfill/maintenance batches, explicit page sizes, and deterministic score tolerances. The operation timeout intentionally exceeds the maintenance deadline so the scenario can report its own bounded convergence result. Change these only with corresponding contract and artifact review.

## Evidence and artifacts

Required events emit graph transaction/revision evidence, maintenance observations, reliability frontiers, direct semantic results, record IDs, safe provenance, filter diagnostics, rebuild state, and cleanup outcomes. The initial full backfill forces publication and is evaluated against its graph snapshot revision rather than retaining the earlier mutation revision of a same-source record published by racing historical maintenance. Compose capture also requires a nonempty resolved image ID for each configured daemon service and records it in `environment/compose-images.jsonl`; missing or malformed image evidence fails the run. Final artifacts must pass the redaction scan. Dry-run output is planning evidence only.

## Common failure modes

- Missing Admin semantic reliability capability.
- Required resource/grant/policy not provisioned.
- Maintenance timeout, degraded state, unresolved gap, or rebuild-required marker.
- Stale/mismatched page token, record identity, generation, or configuration.
- Unexpected warning, fallback, unauthorized disclosure, or redaction finding.

## When to run

Run dry-run on every scenario/schema change. Run the real environment-mutating compose suite before accepting SGT3–SGT5 or a compatible release, with explicit operator approval.

```sh
go run ./cmd/mycel-lab run scenario-file \
  tests/reliability/scenarios/compose-semantic-graph-contract/compose-semantic-graph-contract.yaml \
  --provider-profile tests/reliability/provider-profiles/deterministic-token-basis-v1.yaml \
  --image local/mycel:<exact-head> \
  --dry-run
```
