# Semantic refactoring Phase 0 Lab inventory

Status: baseline inventory for `refactor_semantic` at Lab revision
`5710bb13daa4024d9a1ceb8d91829127678b4167`, with approved operational follow-up
through `7dddddfee89833741aa5c79e0b73b1fef5309d32`.

This inventory supports Technical Design Baseline 2.0. It records reusable
harness machinery and legacy semantic ownership; it does not transfer acceptance
from an earlier daemon/API contract to the replacement retrieval architecture.
The machine-readable source and validation baseline is
`tests/reliability/baselines/semantic-refactoring-phase-0-v1.json`. Operational
restart, disruption, scaling and backup/restore suites were first resolved
without environment mutation in
`tests/reliability/baselines/semantic-refactoring-phase-0-operational-dry-run-v1.json`.
Approved digest-pinned execution reports, findings, checksums and sanitized
review artifacts are recorded in
`tests/reliability/baselines/semantic-refactoring-phase-0-operational-execution-v1.json`
and its evidence directory. The target runner, dataset, protocol and
release-gate contract is
`tests/reliability/benchmarks/semantic-refactoring-qualification-v1.json`.

## Current harness ownership

Mycel Lab currently provides:

- deterministic Compose and k3d environment drivers;
- bounded scenario/suite execution and cleanup;
- local OpenAI-compatible provider emulation and fault injection;
- exact source, image, bundle and artifact provenance controls;
- redaction and residual-resource checks;
- semantic graph-index contract, recovery, provider-failure, live-provider and
  scaling suites;
- procedure-inference and Commonfolio-like disruption/recovery scenarios.

At the baseline revision there are 16 suite definitions and 26 scenario
directories whose names directly reference semantic, lexical, inference or
Commonfolio behavior. Four actor profiles directly own semantic/inference work:
`semantic-controller`, `procedure-inference-writer`,
`procedure-inference-auditor` and `commonfolio-graph-committer`.

The current provisioning implementation under
`internal/reliability/provision/semantic.go` creates legacy semantic rules,
vector-store resources and old inference bindings. Existing event/oracle logic
under `internal/reliability/events`, `oracle`, `semanticbench` and `report`
asserts the legacy result and maintenance models.

## Existing suites

The following suites are inventory inputs, not replacement qualification:

- `semantic-graph-index-contract`
- `semantic-graph-index-protocol`
- `semantic-graph-index-recovery`
- `semantic-graph-index-release-gate`
- `semantic-provider-failure-matrix`
- `semantic-search-scaling`
- `semantic-graph-index-live`
- `semantic-live-provider`
- `compose-semantic-graph-contract`
- `compose-lexical-replay-frontier`
- `compose-procedure-inference-control-emulator`
- `k3d-procedure-inference-recovery`
- `k3d-procedure-inference-backup-restore`
- `k3d-commonfolio-stale-replay-recovery`
- `k3d-commonfolio-procedure-replay-recovery`
- `k3d-commonfolio-upgrade-replay`

The historical Issue #46 acceptance report remains valid only for its pinned
v0.21.4 inputs and declared scope. It cannot satisfy a replacement scenario.

## Replacement scenario IDs

Every replacement scenario must retain its ID in reports and release evidence.
An existing scenario may supply mechanics or data, but a new run against exact
replacement source/image identities is mandatory.

| Replacement ID | Target responsibility | Legacy inputs to inspect | Owning phase |
|---|---|---|---|
| `SR-CATALOG-001` | Catalog, schema-plan and inference-resource lifecycle/version fencing | semantic graph contract, procedure inference control | 3 |
| `SR-SET-001` | Managed/external embedding-set publication, resume, atomicity and failover | semantic graph recovery, pending restart, out-of-order | 4 |
| `SR-VECTOR-EXACT-001` | Exact vector reference, coverage limits and evidence | semantic graph contract, search scaling | 5 |
| `SR-SECURITY-001` | Mixed-ACL fail-closed behavior, authorization races and erasure | semantic domain isolation | 5 |
| `SR-VECTOR-ANN-001` | ANN recall, population isolation and generation rebuild | semantic search scaling | 6 |
| `SR-LEXICAL-001` | Lexical flush/merge/recovery and snapshot-complete catch-up | lexical replay frontier | 7–8 |
| `SR-GQL-001` | Typed parameters, structural `SEARCH`, resource limits and cache invalidation | graph/semantic query actors | 9 |
| `SR-PROFILE-001` | Search Profile versioning, hybrid fusion and provenance | semantic graph contract, Commonfolio-like inputs | 10 |
| `SR-MANAGED-001` | Managed generation, budget/attempt accounting and provider failures | provider failure matrix, OpenAI emulator | 11 |
| `SR-EXTERNAL-001` | External discovery/publication/reconciliation and source races | semantic protocol and recovery | 11 |
| `SR-STORAGE-001` | Inspect/plan/apply, interrupted operations and reset safety | model migration and retained restart | 11–12 |
| `SR-BACKUP-001` | Three-node backup/restore with authoritative vectors and rebuilt indexes | procedure inference backup/restore | 11–13 |
| `SR-QUAL-AMD64-001` | Pinned AMD64 correctness/performance qualification | semantic search scaling | 13 |
| `SR-QUAL-ARM64-001` | Pinned ARM64 correctness/performance qualification | semantic search scaling | 13 |
| `SR-QUAL-CLUSTER-001` | Pinned three-node durability/disruption qualification | semantic release gate and k3d recovery suites | 13 |

## Provenance findings

- The captured source baseline used `github.com/myceldb/mycel-go-sdk v0.25.0`.
  The Phase 0 follow-up branch now pins released module `v0.26.0`; replacement
  runs must additionally record its exact module checksum and generated API
  source.
- Existing draft release bundles and qualified reports pin older daemon images;
  they must not be relabeled for the refactor.
- The original Phase 0 source baseline intentionally contains no image digest.
  The separate operational execution manifest now records the exact ARM64 and
  multiarch daemon digests, provider-emulator digest, helper-image digests and
  release-bundle hashes used after explicit authorization.
- Existing semantic test data is classified as `legacy-baseline`. Target
  runner and dataset identities now have deterministic checksums, and daemon
  reference fixtures cover Float32, BM25F, GQL `SEARCH`, RRF and coverage
  boundaries. Large materialized benchmark artifacts are not checked in; every
  qualification report must record its verified content SHA-256 and generator
  revision.

## Phase 3 non-destructive contract coverage

The Phase 3 client-operability, recovery, and migration matrix is now captured in
`tests/reliability/contracts/semantic-refactoring-phase-3-client-operability-v1.json`.
It reserves four stable scenario identities and validates SDK pagination/opaque
evidence, Console capability and write-only secret behavior, catalog/schema
recovery, watch resumption, and fail-closed legacy migration blockers. The
allowlisted `mycel-lab phase3 run` and `run-all` drivers now execute those four
stable IDs across the API contracts, daemon in-process qualification tests, both
SDKs, Console, and Lab. Reports bind exact Git revisions, command-output digests,
completed checks, and redaction results; `--require-clean` fails before execution
when a participating checkout is dirty. This remains credential-free,
non-destructive source evidence only and does not claim an approved Compose or
k3d execution run.

## Phase 0 follow-up

1. Add benchmark materializers and pinned BEIR/MS MARCO and LDBC selection
   manifests before the first large qualification run.
2. Add replacement suite/scenario definitions under the IDs above without
   deleting legacy inputs before differential review.
3. Extend dry-run validation to reject old RPC/resource symbols as each owning
   API phase lands.
4. Continue to run destructive scenarios only with explicit approval and a
   digest-pinned daemon/provider configuration. The Phase 0 operational tranche
   satisfied this requirement; later replacement and release qualification runs
   require fresh approval and evidence.
