# Mycel Lab

[![License](https://img.shields.io/github/license/MycelDB/mycel-lab)](LICENSE)

Mycel Lab is a deterministic reliability and benchmarking system for designing,
running, observing, and comparing long-running MycelDB cluster experiments.

## Documents

- [Changelog](CHANGELOG.md)
- [Structured reliability harness design](docs/design/reliability-harness.md)
- [Mycel Lab model](docs/design/model.md)
- [Environment driver abstraction design](docs/design/environment-drivers.md)
- [Provider profiles, budgets, and artifact safety](docs/design/provider-profiles.md)
- [Semantic graph-index reliability suites](docs/design/semantic-graph-index-reliability-suites.md)
- [Report-only semantic search scaling benchmark](docs/semantic-search-scaling.md)
- [Semantic suite implementation and validation](docs/implementation/semantic-graph-index-reliability-suites-plan.md)
- [Hermetic release execution bundles](docs/design/release-execution-bundles.md)
- [Structured reliability harness implementation plan](docs/implementation/reliability-harness-implementation-plan.md)
- [Environment driver abstraction implementation plan](docs/implementation/environment-driver-abstraction-plan.md)
- [MycelDB system integration migration plan](docs/implementation/system-integration-migration-plan.md)
- [MycelDB system integration migration inventory](docs/implementation/system-integration-migration-inventory.md)
- [Native wrapper transition inventory](docs/implementation/native-wrapper-transition-inventory.md)
- [Operations guide](docs/operations.md)
- [CI and protected reliability execution](docs/operations/ci-release-integration.md)

## Branch integration

New work targets `develop`; release promotion goes from `develop` to `main`.
If a release fix lands directly on `main`, merge `main` back into `develop` through
a reviewed merge PR, preserving both histories and testing the combined tree.
Do not reset either branch or squash away the back-merge ancestry. Check that
`git merge-base --is-ancestor origin/main origin/develop` succeeds after syncing.
Branch synchronization does not transfer runtime evidence or authorize a release.

## v0.27 coordinated source candidate

Lab v0.27's coordinated release gate is compatible only with the daemon/API
0.27 line. `.release/mycel-compatibility.json` records that gate boundary, and
`.release/coordinated-source-pins.json` records the finalized API, daemon, SDK,
and Console source commits and trees used to prepare qualification. The Lab
binary retains the published Go SDK v0.26.0 dependency for legacy harness code
that uses RPCs preserved by this gate; removed retrieval and catalog surfaces
are qualified directly from the exact v0.27 SDK source rather than executed by
legacy runtime scenarios.

The Lab entry records the exact pre-metadata candidate base because a Git commit
cannot contain its own final identity. The final clean Lab commit and tree must
be captured with the other five sources by the hermetic release execution
bundle before any qualification environment is provisioned.

The v0.25 and v0.26 lines are not compatible with the v0.27 replacement
retrieval, managed-catalog, and obsolete-surface-removal contracts. Historical
Phase 13 evidence remains useful correctness evidence, but it does not accept a
new metadata-promoted source candidate. Tags, publication, Docker tag movement,
Console release assets, and Homebrew updates remain separate approval-bound
actions.

## Current commands

```sh
make test
make build-mycel-lab

mycel-lab import --dry-run tests/reliability/
# Execute credential-free, non-destructive Phase 3 contract scenarios against
# clean sibling source checkouts. No Compose or k3d environment is created.
mycel-lab phase3 list
mycel-lab phase3 run SR-CATALOG-001 --workspace-root .. --require-clean
mycel-lab phase3 run-all --workspace-root .. --require-clean
# Equivalent repository target:
make phase3-contracts
# Execute credential-free, non-destructive Phase 4 embedding-set contract
# scenarios. Destructive failover/backup/compaction remains separately gated.
mycel-lab phase4 list
mycel-lab phase4 run SR-EMBEDDING-LIFECYCLE-001 --workspace-root .. --require-clean
mycel-lab phase4 run-all --workspace-root .. --require-clean
make phase4-contracts
# Execute credential-free, non-destructive Phase 5 exact-retrieval, index,
# continuation, SDK, and Console contract scenarios.
mycel-lab phase5 list
mycel-lab phase5 run SR-RETRIEVAL-EXECUTION-001 --workspace-root .. --require-clean
mycel-lab phase5 run-all --workspace-root .. --require-clean
make phase5-contracts
# Execute credential-free, non-destructive Phase 6 HNSW, approximate/AUTO
# retrieval, adaptive-generation, SDK, and Console contract scenarios.
mycel-lab phase6 list
mycel-lab phase6 run SR-ANN-EXECUTION-001 --workspace-root .. --require-clean
mycel-lab phase6 run-all --workspace-root .. --require-clean
make phase6-contracts
# Execute credential-free, non-destructive Phase 7A-7H target-segment, exact
# ranking, generation/recovery, and shadow-qualification scenarios. Target
# generations remain non-serving and legacy lexical authority is unchanged.
mycel-lab phase7 list
mycel-lab phase7 run SR-LEXICAL-EXACT-RANKING-001 --workspace-root .. --require-clean
mycel-lab phase7 run-all --workspace-root .. --require-clean
make phase7-contracts
# Execute credential-free, non-destructive Phase 8 exact DAAT, typed retrieval,
# controlled cutover, SDK, and Console source-contract scenarios.
mycel-lab phase8 list
mycel-lab phase8 run SR-LEXICAL-TYPED-RETRIEVAL-001 --workspace-root .. --require-clean
mycel-lab phase8 run-all --workspace-root .. --require-clean
make phase8-contracts
# Execute credential-free, non-destructive Phase 9 shared query/retrieval,
# typed GQL SEARCH, cache/cursor, SDK, and Console source-contract scenarios.
mycel-lab phase9 list
mycel-lab phase9 run SR-GQL-SEARCH-001 --workspace-root .. --require-clean
mycel-lab phase9 run-all --workspace-root .. --require-clean
make phase9-contracts
# Execute credential-free, non-destructive Phase 10 Search Profile catalog,
# profile/composed/GQL equivalence, resilience, SDK, and Console scenarios.
mycel-lab phase10 list
mycel-lab phase10 run SR-PROFILE-EXECUTION-001 --workspace-root .. --require-clean
mycel-lab phase10 run-all --workspace-root .. --require-clean
make phase10-contracts
# Execute credential-free, non-destructive Phase 11 managed/external generation,
# replacement maintenance, guarded retrieval-storage, SDK, and Console contracts.
mycel-lab phase11 list
mycel-lab phase11 run SR-STORAGE-GUARDS-001 --workspace-root .. --require-clean
mycel-lab phase11 run-all --workspace-root .. --require-clean
make phase11-contracts
# Execute credential-free, non-destructive Phase 12 API/daemon/SDK/Console
# removed-surface absence and fail-closed legacy archive contracts.
mycel-lab phase12 list
mycel-lab phase12 run SR-PHASE12-REMOVED-SURFACES-001 --workspace-root .. --require-clean
mycel-lab phase12 run-all --workspace-root .. --require-clean
make phase12-contracts
# Run the non-destructive Phase 13 release-evidence, bounded-metrics,
# deterministic retrieval workload, Go/Rust interoperability, and Console Playwright replacement contracts. Chromium must already
# be installed in mycel-console with `npx playwright install chromium`.
make phase13-contracts
# Validate a strict Phase 13 coordinated release-evidence manifest. The
# validator rejects dirty/mixed source identities, floating images, archived
# legacy scenarios, unredacted artifacts, unauthorized destructive/performance
# profiles, correctness-CI latency claims, and closed ANN claims.
make validate-semantic-refactor-evidence EVIDENCE=<phase13-release-evidence.json>
# Run only the clean-source 100k × 768 stress/manifold/clustered tuning evidence.
make phase6h1-tuning
# Qualify atomic segmented storage and the 25k × 768 construction-memory gate.
make phase6h4-storage
# Qualify bounded concurrent segmented ANN execution, merge, reranking and budgets.
make phase6h5-execution
# Verify the pinned clean-source 100k finalist evidence and opt-in runtime policy.
make phase6h6-matrix
# Qualify non-destructive segmented restart, corruption, promotion, revocation,
# erasure, cleanup, predecessor and race recovery behavior.
make phase6h7-recovery
# Build and qualify the clean-source 100k stress packed-global signed-int8/256
# candidate at efforts 200/400/800/1600. This is credential-free and local.
make phase6h8a-global-matrix
# Run the full-dimensional M=16 topology upper bound with a 64-candidate upper
# layer beam before considering a denser global topology.
make phase6h8a-global-topology
# Only after the M=16 upper-beam control fails, run the final full-dimensional
# M=32, M0=64, efConstruction=400 topology upper bound.
make phase6h8a-global-dense
# After accepting Technical Design Baseline 2.1, run the qualification-only
# full-dimensional Vamana R=64, construction-L=200 stress upper bound.
make phase6h8b-vamana
# Only after the construction-L=200 Vamana control fails, run the final
# construction-L=400 quality upper bound.
make phase6h8b-vamana-dense
# After both Vamana controls fail, run the full-dimensional IVF-Flat routing
# upper bound. This does not train or select PQ codebooks.
make phase6h8b-ivf
# If exact IVF routing passes recall and candidate gates but misses scan latency,
# run the deterministic residual-PQ upper bound.
make phase6h8b-ivf-pq
# Screen a denser list configuration for million-vector candidate-ledger safety.
make phase6h8b-ivf-pq-scale
# If augmented-L2 routing remains candidate-dominated, run the final spherical
# inner-product routing control.
make phase6h8b-ivf-pq-spherical
# Validate the qualification-only checksummed companion format and fail-closed
# recovery behavior before any million-vector run.
make phase6h8b-ivf-pq-format
# On a reviewed quiet host only: build the million-vector stress aggregate once
# and compare bounded progressive 8/12-segment deepening with 2,048/10,000 exact
# filter thresholds. This cold diagnostic must qualify before another full run.
MYCEL_ANN_RELEASE_ISOLATED_HOST=1 make phase6h8-corrective-diagnostic
# After a corrective cold strategy is selected and frozen, run the strict
# 32 GiB/20 GiB/12 h/load preflight, 2 m warm-up, 10 m measurement, five
# repetitions and concurrency 1/8/32. The stress release dataset is the default.
MYCEL_ANN_RELEASE_ISOLATED_HOST=1 make phase6-release-finalist
# Representative release datasets are selected explicitly after stress passes.
MYCEL_ANN_RELEASE_ISOLATED_HOST=1 \
  MYCEL_ANN_RELEASE_DATASET=ann-representative-manifold-1m-768-v1 \
  make phase6-release-finalist
mycel-lab run scenario example --dry-run
mycel-lab run scenario-file tests/reliability/scenarios/example/example.yaml --dry-run
mycel-lab run scenario-file tests/reliability/scenarios/example/example.yaml --dry-run \
  --provider-profile tests/reliability/provider-profiles/deterministic-token-basis-v1.yaml
mycel-lab run suite-file tests/reliability/suites/raft-baseline.yaml --dry-run
# Capture and validate a release bundle from a maintained draft placed above clean source checkouts.
mycel-lab release-bundle build /candidate/release-bundle-draft.yaml /candidate/release-bundle.yaml \
  --daemon-image 'docker.io/myceldb/mycel@sha256:<64-hex-digest>' --candidate-id '<approved-id>'
mycel-lab release-bundle validate /candidate/release-bundle.yaml
# Non-dry runs require local k3d + kubectl and create disposable clusters.
mycel-lab run scenario actor-noop --confirm-destructive
mycel-lab run scenario graph-actor-smoke --confirm-destructive
mycel-lab run scenario graph-convergence-smoke --confirm-destructive
mycel-lab run scenario fifty-user-read-write --confirm-destructive --console-endpoints
mycel-lab run scenario three-node-short-outage --confirm-destructive
mycel-lab run scenario compose-smoke --dry-run
mycel-lab run suite compose-cluster-validation --dry-run
mycel-lab run suite k3d-cluster-validation --dry-run
mycel-lab run suite k3d-graph-commit-restart-qualification --dry-run
mycel-lab run suite k3d-raft-disruption --dry-run
mycel-lab run suite compose-user-backup-operations --dry-run
mycel-lab run suite compose-user-backup-restore --dry-run
mycel-lab run suite compose-cluster-repository-backup --dry-run
mycel-lab run suite k3d-system-backup-restore --dry-run
mycel-lab run suite k3d-cluster-repository-restore --dry-run
mycel-lab run suite k3d-raft-snapshot-pvc-rejoin --dry-run
mycel-lab run suite k3d-commonfolio-stale-replay-recovery --dry-run
mycel-lab run suite k3d-commonfolio-procedure-replay-recovery --dry-run
mycel-lab run suite semantic-graph-index-release-gate --dry-run
mycel-lab run suite semantic-graph-index-live --dry-run
mycel-lab run scenario compose-semantic-pending-restart --dry-run
mycel-lab run suite compose-procedure-inference-control-emulator --dry-run
mycel-lab run suite k3d-procedure-inference-recovery --dry-run
mycel-lab run suite k3d-procedure-inference-backup-restore --dry-run
mycel-lab run suite compose-cluster-soak --dry-run
mycel-lab run suite cluster-release-gate --dry-run
# Compose runs require Docker Compose and a local mycel image compatible with the fixture.
mycel-lab run scenario compose-smoke --confirm-destructive
mycel-lab run suite compose-cluster-validation --confirm-destructive
mycel-lab run suite k3d-cluster-validation --confirm-destructive
# Run the qualification suite three consecutive times against one reviewed digest before assigning a candidate number.
# Set this to the complete docker.io/...@sha256:<64-hex-digest> identity under qualification.
MYCEL_QUALIFICATION_IMAGE='docker.io/myceldb/mycel@sha256:<64-hex-digest>'
(
  set -eu
  for run in 1 2 3; do
    mycel-lab run suite k3d-graph-commit-restart-qualification --confirm-destructive \
      --image "$MYCEL_QUALIFICATION_IMAGE" \
      --artifact-root "/tmp/mycel-qualification/run-$run"
  done
)
mycel-lab run suite k3d-raft-disruption --confirm-destructive
mycel-lab run suite k3d-raft-snapshot-pvc-rejoin --confirm-destructive
# Override the scenario's baseline image for candidate validation.
mycel-lab run suite k3d-commonfolio-stale-replay-recovery --confirm-destructive --image myceldb/mycel:v0.20.0
mycel-lab run suite k3d-commonfolio-procedure-replay-recovery --confirm-destructive --keep-environment-on-failure
mycel-lab run suite compose-cluster-soak --confirm-destructive
mycel-lab run suite raft-reliability-baseline --dry-run
```

Canonical semantic scenarios now default to the immutable **v0.21.4** daemon
image. Recovery includes a [controlled pending-work restart case](tests/reliability/scenarios/compose-semantic-pending-restart/compose-semantic-pending-restart.md),
with read-only work-identity/generation checks before normal maintenance resumes.
The expanded 16-scenario / 65-phase aggregate adds controlled out-of-order
publication, nine protocol-failure cases, same-space domain isolation, and independent
configured model/dimension/vector-space migration. It requires fresh approved execution; the
previous v0.21.3 pass is not qualification for this new baseline. Dry-runs do not
authorize destructive or hosted-provider execution.

Phase 3 contract scenarios execute allowlisted unit/contract test commands in
`mycel-api`, `mycel`, both SDKs, Console, and Lab. They record exact Git source
revisions, command-output digests, bounded redacted logs, completed contract
checks, and a machine-readable report under
`artifacts/phase3-contract/` by default. `--require-clean` fails before executing
checks if any participating repository has uncommitted changes. These drivers are
non-destructive source qualification and do not authorize Compose, k3d, or
hosted-provider runs.

Phase 4 contract scenarios cover authoritative set lifecycle/idempotency,
source-stale publication rejection, restart/replay, bounded snapshot/rejoin, and
Go/Rust/Console client operability. They record exact clean-source revisions,
`not_applicable_no_environment_created` image provenance for these source-only
runs, output digests, bounded redacted logs, and completed checks under
`artifacts/phase4-contract/`. They never create Compose or k3d environments;
destructive multi-node failover, backup/restore, and compaction still require
separate approval and `--confirm-destructive`.

Phase 5 contract scenarios cover authoritative logical indexes and rebuildable
flat generations, exact retrieval policy/security behavior, read-write early
rejection, provider-once retained pagination, continuation restart/corruption,
structured errors, maintenance controls, and Go/Rust/Console operability. They
use the same clean-source, bounded-output, redaction, and provenance controls and
write reports under `artifacts/phase5-contract/`. They are source-only and do not
authorize destructive Compose or k3d qualification.

Phase 6 contract scenarios cover deterministic `MYCLHNW1` artifacts, fixed-seed
recall, authoritative ANN reranking, bounded concurrent segmented search,
execution-wide candidate and memory budgets, deadline cancellation,
`APPROXIMATE`/`AUTO` evidence, current security exclusion, adaptive generation
hysteresis, promoted-replica rebuild, segmented restart/search, aggregate
corruption fencing, replacement rollback, traversal-time revocation/erasure
scoring fences, cancellation cleanup, and Go/Rust/Console operability. The Phase
6H.1 tuning scenario additionally
runs the pinned 100,000 × 768 random-inner-product stress, normalized-manifold,
and clustered-semantic datasets against 100-query exact Top-100 ground truth.
It records clean-source hardware, memory, storage, latency, candidate, recall and
artifact evidence without treating a diagnostic run as an accepted production
threshold. The release-finalist target is separate from ordinary Phase 6
contracts and cannot run without an explicit isolated-host acknowledgement. It
uses only the frozen finalist, release-scale 100-query ground truth, strict host
preflight, bounded samples and the required warm-up/repetition/concurrency
protocol; the legacy five-query monolithic run is diagnostic only. Source
scenario reports are written under `artifacts/phase6-contract/`. The release
target emits one bounded JSON evidence record that must be retained in the
approved release artifact root and redaction-scanned before acceptance.
Production adaptive thresholds remain
blocked, and these source-only runs do not authorize destructive Compose or k3d
qualification.

The Phase 13 source contract is
`tests/reliability/contracts/semantic-refactoring-phase-13-hardening-evidence-v1.json`.
It defines five credential-free, non-destructive scenarios for release-evidence
binding, bounded daemon metrics, deterministic retrieval reference/workload
contracts, Go/Rust continuation and structured-error interoperability, and
deterministic Console browser replacement surfaces. The workload
schema is `tests/reliability/workloads/semantic-refactoring-phase13-retrieval-workload-v1.schema.json`
and binds the daemon reference fixture by SHA-256. Every scenario records and rechecks all six coordinated source
revisions and trees. These scenarios create no Compose/k3d environment, run no
dedicated performance benchmark, make no ANN claim, and do not qualify live Tauri/daemon
mappings or release publication.

Phase 13 release evidence uses
`tests/reliability/release-evidence/v1.schema.json` plus the semantic validator in
`internal/reliability/releaseevidence`. A valid manifest binds all six clean Git
sources, exact API pins, coordinated daemon/SDK/Console package lines,
immutable images where required, checksummed datasets, fresh Phase 13
replacement scenarios, verified report/artifact file hashes, report-internal
scenario/source/tree/clean/stability/redaction evidence, redaction-clean
artifacts, one evidence profile
and only claims authorized by that profile. Correctness CI cannot establish
latency or throughput, dedicated performance profiles require the accepted
isolated five-run protocol and explicit authorization, destructive profiles
require separate authorization, and Phase 6-closed ANN claims fail unless marked
`not_applicable`.

The Phase 12 obsolete-surface-removal contract verifies API descriptor absence,
daemon registration and CLI absence, direct Go and Rust replacement clients,
Console route/Tauri-command/role-capability removal, and fail-closed restore of
archives containing non-default legacy semantic modes. Reports are written
under `artifacts/phase12-contract/`. The scenarios are credential-free and do
not create an environment or authorize archive, reset, retained-volume,
Compose, or k3d execution. Compatibility metadata remains on the last qualified
release until coordinated Phase 12 exit review.

The Phase 11 managed-generation and retrieval-storage contract pins authoritative
`MYCEL_MANAGED`, `EXTERNAL`, and `EITHER` origin arbitration, provider attempt
and budget fencing, replacement maintenance operations, redacted read-only
storage inspection, digest-bound planning, exact confirmation, and the first
qualified subsystem-owned derived rebuild executor. Reports are written under
`artifacts/phase11-contract/`. Ambiguous archive, authoritative embedding reset,
three-node leader-change, retained-volume restart, and destructive Compose/k3d
cutover remain explicitly approval-bound, unauthorized by source-contract
results, and require `--confirm-destructive` in their operational harnesses.

The Phase 10 Search Profile contract and source-only runner pin immutable
profile versions and dependency fingerprints, bounded validation evidence,
explicit lifecycle transitions, graph-assisted lexical/vector execution,
weighted reciprocal-rank fusion, profile/composed/GQL plan equivalence,
security-rechecked daemon-local continuations, and coordinated Go, Rust, and
Console delivery. Reports are written under `artifacts/phase10-contract/`.
Flat/exact remains the only production-vetted vector family. ANN advancement,
managed-inference replacement, and destructive Compose/k3d qualification remain
closed without separate architecture review and approval.

The Phase 9 shared-retrieval contract and source-only runner pin typed GQL
`SEARCH`, one execution-wide resource tracker, immutable version binding,
value-free bounded plan templates, principal/security/snapshot-bound cursors,
provider-free continuation, and coordinated Go, Rust, and Console delivery.
Reports are written under `artifacts/phase9-contract/`. Flat/exact remains the
only production-vetted vector family; Search Profiles, graph assistance,
replacement hybrid fusion, and destructive qualification remain deferred.

The Phase 8 lexical-serving contract and source-only runner pin exact DAAT,
typed Execute/Explain, continuation binding, legacy translation, CAS-bound
cutover, legacy-write disablement, SDK helpers, and the qualified Console typed
retrieval route. Reports are written under `artifacts/phase8-contract/`. The
cutover scenario includes system-Raft all-member promotion/rollback, blocked
transition and member recovery, leader change, and real-daemon restart evidence.
Destructive Compose and k3d environments remain separately approval-bound and
are not implied by these source-contract results.

The Phase 7 lexical contract and source-only runner pin Phases 7A-7H: the
isolated `search/lexical-target` root, deterministic `MYCLLEX1` segments, exact
BM25/BM25F and structured-expression evaluation, incremental statistics,
replica-local encrypted generation manifests, pinning/reclamation/recovery,
scheduler-bounded snapshot-plus-journal builds, and bounded redacted shadow
comparison. Reports are written under `artifacts/phase7-contract/`. The negative
boundary remains explicit: target generations are non-serving; there is no
retrieval-service branch, legacy SearchService cutover, GQL `SEARCH`, Search
Profile, hybrid fusion, destructive qualification, or reopened ANN work. Serving
cutover remains Phase 8.

Catalog commands require Postgres via `--database-url`, `MYCEL_LAB_DATABASE_URL`,
`MYCEL_RELIABILITY_DATABASE_URL`, or `DATABASE_URL`:

```sh
mycel-lab db migrate
mycel-lab db status
mycel-lab import tests/reliability/
mycel-lab list scenario
mycel-lab export scenario example --version latest
```

## License

Mycel Lab is licensed under the [Apache License 2.0](LICENSE).
