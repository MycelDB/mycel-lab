# Mycel Lab operations

Mycel Lab runs deterministic reliability scenarios for MycelDB clusters. The
current implementation supports local dry-run execution, catalog persistence in
Postgres, filesystem artifacts, baseline scenarios, metrics summaries, and run
listing/show/compare commands.

CI, protected hosted-provider execution, exact-candidate release gating, artifact
upload controls, and credential incident response are documented in
[CI and protected reliability execution](operations/ci-release-integration.md).

## Database setup

Catalog and run history commands require Postgres. Provide the database URL with
one of:

```sh
export MYCEL_LAB_DATABASE_URL='postgres://user:pass@localhost:5432/mycel_lab?sslmode=disable'
# or pass --database-url on each command
```

Apply migrations and check status:

```sh
mycel-lab db migrate
mycel-lab db status
```

Integration tests use `MYCEL_RELIABILITY_TEST_DATABASE_URL` or
`MYCEL_LAB_TEST_DATABASE_URL` and skip when neither is set.

## Import and export

Definitions are authored as YAML under `tests/reliability/` and imported into
Postgres for operational use:

```sh
mycel-lab import --dry-run tests/reliability/
mycel-lab import tests/reliability/
mycel-lab list scenario
mycel-lab export scenario one-node-graph-smoke --version latest > scenario.yaml
```

Definition lifecycle rules:

- supported definitions include cluster, actor, provider, scenario, and suite profiles;
- new definitions create version `1`;
- unchanged imports are no-ops;
- changed latest definitions update in place until used by a run;
- after a definition is used by a run, changed imports create the next version;
- only unused definition versions can be deleted.

## Running scenarios

Run a scenario by file path:

```sh
mycel-lab run scenario-file tests/reliability/scenarios/one-node-graph-smoke/one-node-graph-smoke.yaml --dry-run
```

Scenarios live in same-named directories with a YAML spec and Markdown guide:

```text
tests/reliability/scenarios/<name>/<name>.yaml
tests/reliability/scenarios/<name>/<name>.md
```

Run a baseline scenario by name from `tests/reliability/scenarios/`:

```sh
mycel-lab run scenario one-node-graph-smoke --confirm-destructive
```

The [native process driver](design/native-process-environment-driver.md) runs
graph workloads with one or three local `myceld` voters on Linux or macOS. Preview
the native topology without an installed daemon:

```sh
mycel-lab run scenario one-node-graph-smoke --environment-driver process --dry-run
```

Inspect `environment/process-plan.json`. Dry runs do not start a daemon or
allocate ports. Use a trusted host build of `myceld`. v0.26.1 is the
single-voter compatibility reference:

```sh
mycel-lab run scenario one-node-graph-smoke --environment-driver process \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```

Three-voter smoke needs a build containing the [Mycel peer TLS fix](https://github.com/MycelDB/mycel/pull/438)
(`develop` at `33d82ef3` or a later build that includes it). v0.26.1 does not
support this topology with TLS:

```sh
mycel-lab run scenario three-node-graph-smoke --environment-driver process \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```

Lab stages the executable in a private run directory. It allocates all loopback
ports before launching any voter, verifies all voters belong to the same admitted
cluster, and pins each actor connection to its assigned voter's certificate.
The daemon does not inherit credentials or settings from your environment.
If startup or the scenario fails,
`--keep-environment-on-failure` retains private daemon data on disk, not a
running daemon. The local command prints the retained data path; do not share
that directory. `environment/process-terminal.json` and
`environment/process-cleanup.json` record readiness, shutdown, and cleanup
without raw daemon logs or private paths. A forced reap does not turn a failed
graceful shutdown into a pass.

For a graceful restart, run `one-node-graph-restart` or
`three-node-graph-follower-restart` with the same binary and confirmation flags.
Both quiesce the writer, verify the original node reapplies its Raft commit
fences, and compare the exact acknowledged graph before and after. The
three-voter case selects one observed follower of the system group and records
bounded strong-read samples through the surviving voters while it is stopped.
The availability report is separate from durability and does not exercise
writes during the restart. Other graceful restart actions and five-voter
native execution remain unsupported.

For opt-in SIGKILL testing under live graph workload, start with
[`process-daemon-crash-smoke`](../tests/reliability/scenarios/process-daemon-crash-smoke/process-daemon-crash-smoke.md)
for three Lab-owned native processes, or
[`k3d-daemon-crash-smoke`](../tests/reliability/scenarios/k3d-daemon-crash-smoke/k3d-daemon-crash-smoke.md)
for a disposable StatefulSet. Each links to its 30-minute soak profile. Both
check direct voter routes; the k3d profile does not exercise Kubernetes Service
routing or long-lived client reconnection. Neither profile is a release gate.

Native runs are local diagnostics, not release qualification. Use Compose and
k3d for deployment and release validation. The native driver rejects image
and release bundle overrides.

Semantic scenarios may set `providerProfileRef`. Override only the provider selection with a name or path:

```sh
mycel-lab run scenario-file tests/reliability/scenarios/example/example.yaml \
  --dry-run \
  --provider-profile tests/reliability/provider-profiles/deterministic-token-basis-v1.yaml
```

Live profiles resolve credentials only for non-dry-runs. Required provider-owned limits must have enforcement sources advertised by daemon/provider preflight; operators cannot turn an unavailable capability into enforced state with a CLI assertion.

The resolved redacted profile and exact source SHA-256 are written under `provider/`. Finalization always writes `redaction-scan.json`; any prohibited-value finding or scan failure fails the run. See [Provider profiles, budgets, and artifact safety](design/provider-profiles.md).

Release-candidate gates consume one hermetic bundle instead of independent image, profile, or environment overrides. Start from a maintained draft template located above the clean `mycel-lab` and `mycel` source directories, build the harness outside those checkouts, capture exact identities without provisioning, validate an unnumbered credential-free qualification bundle before candidate numbering, then create the numbered protected-acceptance bundle from the unchanged inputs:

```sh
mycel-lab release-bundle build /candidate/release-bundle-draft.yaml /candidate/qualification-bundle.yaml \
  --daemon-image 'docker.io/myceldb/mycel@sha256:<64-hex-digest>' \
  --candidate-id 'qual-<short-identity>' \
  --lifecycle-phase qualification \
  --approval-scope credential-free-qualification \
  --approval-id '<operator-or-ticket-id>' \
  --approval-reason '<non-secret approval reason>'
mycel-lab release-bundle validate /candidate/qualification-bundle.yaml
QUALIFICATION_BUNDLE_SHA256=$(sha256sum /candidate/qualification-bundle.yaml | awk '{print $1}')
mycel-lab release-bundle build /candidate/release-bundle-draft.yaml /candidate/release-execution-bundle.yaml \
  --daemon-image 'docker.io/myceldb/mycel@sha256:<64-hex-digest>' \
  --candidate-id '<approved-candidate-id>' \
  --lifecycle-phase protected-acceptance \
  --qualified-bundle-sha256 "$QUALIFICATION_BUNDLE_SHA256" \
  --approval-scope protected-release-gate \
  --approval-id '<protected-run-id>' \
  --approval-reason '<non-secret approval reason>'
mycel-lab release-bundle validate /candidate/release-execution-bundle.yaml
mycel-lab run suite k3d-procedure-inference-recovery \
  --release-bundle /candidate/release-execution-bundle.yaml \
  --confirm-destructive \
  --artifact-root /candidate/evidence/recovery
```

The canonical schema, construction lifecycle, approval scopes, image rules, and fail-closed checks are documented in [Hermetic release execution bundles](design/release-execution-bundles.md). The coordinated candidate/publication state machine and release-manifest contract are documented in [Coordinated release candidate lifecycle](design/release-candidate-lifecycle.md). Canonical procedure-inference candidate suites reject their former `:dev` provider-emulator default before any environment use.

Finalization is fail-closed and bounded. The runner records actor shutdown,
provider-observation capture when enabled, cluster assertions, the final graph
oracle, scenario cleanup, and explicit port-forward shutdown in
`environment/finalization-stages.json`. K3d forwarding remains active through
scenario cleanup. Stage supervision is independent of an operation's
context-cancellation behavior; cluster status/health probes and individual
graph-assignment oracle reads are independently supervised as well. After actor
shutdown begins, late actor recording is disabled; timed-out artifact-producing
work loses write access before terminal redaction, and an in-flight scenario
cleanup is isolated rather than retried concurrently. A
timed-out stage fails the run and enters bounded failure capture and mandatory
cleanup; completed phases never substitute for a missing final oracle.
Operators should preserve the stage record, cluster report, cleanup evidence,
result, and redaction scan together.

Mycel Lab supports three initial environment drivers:

- `dry-run` — validate planning, rendering, phases, actors, and artifacts without external mutation;
- `k3d` — create a disposable local k3d/Kubernetes cluster;
- `compose` — create/reset a local Docker Compose project.

A run request can override the scenario default without editing YAML:

```sh
mycel-lab run scenario-file tests/reliability/scenarios/compose-smoke/compose-smoke.yaml \
  --dry-run \
  --environment-driver compose \
  --environment-option composeFiles=../mycel/tests/compose/cluster/compose.yml,tests/compose/ports.yml
```

Non-dry-run execution for `environment.driver: k3d` creates a disposable k3d
cluster, polls the read-only Kubernetes `/readyz` endpoint to a finite deadline,
applies the rendered MycelDB Kubernetes manifests exactly once, waits for the
StatefulSet pods to become ready, runs phase events through the environment
driver, captures Kubernetes state/log artifacts, and deletes the cluster during
cleanup. API-readiness probes may repeat; manifest application is never
retried. The rendered daemons run in `MYCELD_MODE=mesh` with recognized raft
node addresses and per-pod raft local node IDs derived from StatefulSet
ordinals.

Use `--console-endpoints` to expose every daemon node as a stable local Mycel
Console endpoint for the duration of a run. For `k3d`, the lab renders one
Kubernetes service per pod (`myceld-0-client`, `myceld-1-client`, ...), starts
`kubectl port-forward` processes, prints the connection table, and writes
`environment/console-endpoints.json` into the run artifacts. For `compose`, the
driver uses the configured/published host ports. The default local ports start
at `19091`; override the base with `--console-port-base` where supported.

```sh
mycel-lab run scenario raft-3-node-short-outage \
  --confirm-destructive \
  --console-endpoints
```

For a three-node scenario, connect Mycel Console to:

```text
myceld-0  127.0.0.1:19091
myceld-1  127.0.0.1:19092
myceld-2  127.0.0.1:19093
```

Lab clusters use fixed local-only bootstrap credentials so each endpoint can be
monitored consistently:

```text
username: admin
password: admin-password
```

Required local tools for `k3d`:

```sh
k3d version
kubectl version --client=true
```

Required local tool for `compose`:

```sh
docker compose version
```

A Compose-backed smoke scenario is available for planning and local destructive
validation:

```sh
mycel-lab run scenario compose-smoke --dry-run
mycel-lab run scenario compose-smoke --confirm-destructive
```

Migrated system-integration validation suites are available for Compose and
k3d-backed local clusters:

```sh
mycel-lab run suite compose-cluster-validation --dry-run
mycel-lab run suite k3d-cluster-validation --dry-run

mycel-lab run suite compose-cluster-validation --confirm-destructive
mycel-lab run suite k3d-cluster-validation --confirm-destructive
```

These suites validate shared cluster identity/health, graph data-plane behavior,
and rolling restart recovery. Additional migrated suites cover disruption,
backup/restore, and soak/release-gate entrypoints:

```sh
mycel-lab run suite k3d-raft-disruption --dry-run
mycel-lab run suite k3d-raft-sensitive-gate --dry-run
mycel-lab run suite k3d-graph-commit-restart-qualification --dry-run
mycel-lab run suite compose-user-backup-operations --dry-run
mycel-lab run suite compose-user-backup-restore --dry-run
mycel-lab run suite compose-cluster-repository-backup --dry-run
mycel-lab run suite k3d-system-backup-restore --dry-run
mycel-lab run suite k3d-cluster-repository-restore --dry-run
mycel-lab run suite k3d-graph-usage-upgrade --dry-run
mycel-lab run suite k3d-raft-snapshot-pvc-rejoin --dry-run
mycel-lab run suite k3d-commonfolio-stale-replay-recovery --dry-run
mycel-lab run suite k3d-semantic-graph-index-recovery --dry-run
mycel-lab run suite semantic-protocol-emulator --dry-run
mycel-lab run suite semantic-advanced-matrix --dry-run
mycel-lab run suite compose-procedure-inference-control-emulator --dry-run
mycel-lab run suite k3d-procedure-inference-recovery --dry-run
mycel-lab run suite k3d-procedure-inference-backup-restore --dry-run
mycel-lab run suite compose-cluster-soak --dry-run
mycel-lab run suite cluster-release-gate --dry-run
```

Destructive/operator variants use the same suite names with
`--confirm-destructive`. For the v0.25-to-v0.26 graph usage upgrade, follow the
[two-image scenario instructions](../tests/reliability/scenarios/k3d-graph-usage-upgrade/k3d-graph-usage-upgrade.md)
and retain its evidence separately from the single-image cluster release gate.
Before assigning a release-candidate number, freeze the
reviewed Lab and daemon source identities and run the complete credential-free
qualification bundle, including `k3d-graph-commit-restart-qualification` where
required, against the same immutable daemon digest supplied as a complete named
`@sha256` reference. Historical graph-commit release work required three
consecutive approved destructive members with separate artifact roots and fresh
clusters; the same no-transfer rule still applies to any repeated qualification
sequence. The suite rejects mutable or malformed image identities and requires
clean daemon and harness provenance. Every member must have zero unresolved
ambiguous graph commits and pass the authoritative final graph oracle, cleanup,
and redaction checks. A source, workflow, image, or qualification-harness change
resets all qualification members. Qualification is an entry criterion only: its
results and approvals do not transfer to candidate acceptance gates. Numbered
candidate/protected bundles must record the qualifying bundle SHA-256 in
`lifecycle.qualifiedBundleSHA256` and consume a fresh one-shot approval scope.

Procedure-inference suites are credential-free but still modify disposable
Compose/k3d state; issue #50 requires fresh approval before each real run.
Before a destructive SGT7 or procedure-inference emulator run,
build or supply the exact emulator image declared by the scenarios. Acceptance
runs use revision-labelled images and a built Lab binary so artifacts bind the
executables to clean full source revisions:

```sh
LAB_REVISION=$(git rev-parse HEAD)
LAB_CONTEXT_DIGEST=$(git ls-files -s | shasum -a 256 | awk '{print $1}')
EMULATOR_IMAGE="local/mycel-provider-emulator:${LAB_REVISION%%????????????????????????????????}"
docker build --platform linux/arm64 -f Dockerfile.emulator \
  --build-arg SOURCE_REVISION="$LAB_REVISION" \
  --build-arg SOURCE_DIRTY=false \
  --build-arg BUILD_CONTEXT_DIGEST="$LAB_CONTEXT_DIGEST" \
  --build-arg BUILD_IDENTITY=docker-buildx-local-linux-arm64-emulator \
  -t "$EMULATOR_IMAGE" .
go build -trimpath -o ./bin/mycel-lab ./cmd/mycel-lab
./bin/mycel-lab run suite compose-procedure-inference-control-emulator \
  --confirm-destructive \
  --environment-option providerEmulatorImage="$EMULATOR_IMAGE"
```

Daemon acceptance images are built from the common repository root, with the
Mycel and API trees included in the context digest:

```sh
DAEMON_REVISION=$(git -C mycel rev-parse HEAD)
DAEMON_CONTEXT_DIGEST=$({ git -C mycel ls-files -s; git -C mycel-api ls-files -s; } | shasum -a 256 | awk '{print $1}')
docker build --platform linux/arm64 -f mycel/Dockerfile \
  --build-arg SOURCE_REVISION="$DAEMON_REVISION" \
  --build-arg SOURCE_DIRTY=false \
  --build-arg BUILD_CONTEXT_DIGEST="$DAEMON_CONTEXT_DIGEST" \
  --build-arg BUILD_IDENTITY=docker-buildx-local-linux-arm64 \
  -t local/mycel:"${DAEMON_REVISION%%????????????????????????????????}" .
```

Do not set `SOURCE_DIRTY=false` unless each included source tree is clean.
Non-dry-run procedure-inference scenarios fail closed before provisioning unless
the Lab executable reports a clean full Git revision. They fail before actor or
provider work unless the daemon and emulator images expose complete clean
revision, context-digest, source, and build-identity labels. Pass the same
`--environment-option providerEmulatorImage="$EMULATOR_IMAGE"` override to each
approved k3d procedure-inference suite; the scenarios' `:dev` default is for
non-acceptance development only.
Legacy development-only emulator builds may still use:

```sh
make build-provider-emulator PROVIDER_EMULATOR_IMAGE=local/mycel-provider-emulator:dev
```

Restart-soak suites are native Mycel Lab k3d scenarios
with repeated rotating `node-restart` events. `compose-user-backup-operations`
is a native Compose smoke suite for `user-backup-export`,
`user-backup-validate`, and `user-backup-import` operations through the
environment driver. `compose-user-backup-restore` is the full native Compose
backup/restore suite with fixture creation, archive staging across a fresh reset,
restored-data checks, and safety assertions. `k3d-system-backup-restore` is the
native k3d repository-backed full-system backup/restore suite with external
repository metadata checks, PVC replacement evidence, per-ordinal
`restore-repository-local` helper execution, and restored workload verification.
`k3d-raft-snapshot-pvc-rejoin` is the native k3d forced-snapshot
same-raft-ID PVC replacement drill: it forces raft snapshots on active quorum
nodes, deletes and recreates the highest ordinal PVC, validates graph/data-plane
recovery, and fails if the rejoined node reports any raft group with a zero
`snapshot_index`. The completed wrapper transition is tracked in the [native
wrapper transition inventory](implementation/native-wrapper-transition-inventory.md).

## Running suites

Run a suite by file path or by name from `tests/reliability/suites/`:

```sh
mycel-lab run suite-file tests/reliability/suites/raft-reliability-baseline.yaml --dry-run
mycel-lab run suite raft-reliability-baseline --dry-run
```

Suites execute scenarios sequentially and honor `stopOnFailure`. The canonical semantic graph-index suites for #46 are:

- `semantic-graph-index-contract` — contract/lifecycle convergence, same-space
  domain isolation, and configured model/dimension/vector-space migration (three scenarios).
- `semantic-graph-index-recovery` — Tranche B restart persistence, rebuild,
  delta catch-up, controlled retained pending-work resumption, and true controlled
  out-of-order publication (three scenarios).
- `semantic-graph-index-protocol` — Tranche C OpenAI-compatible provider
  protocol success plus nine finite failure cases with sanitized evidence
  (ten scenarios).
- `semantic-graph-index-live` — Tranche D manually gated live-provider
  coverage with bounded budgets and invariant-based ranking.
- `semantic-graph-index-release-gate` — Tranche E credential-free aggregate of
  contract, recovery, pending-work restart, controlled out-of-order completion,
  domain isolation, configured migration, and protocol success/failure definitions
  (16 scenarios / 67 phases; fresh
  environment-backed acceptance required).
- `semantic-provider-failure-matrix` — nine cases: 429/Retry-After, 503, real
  connection drop, malformed/truncated JSON, incorrect dimensions, refusal,
  deadline, and controlled cancellation.

Canonical semantic scenarios now default to the immutable **v0.21.4** index
`docker.io/myceldb/mycel@sha256:0973cddd9c282abff40d8edeb2e8f7a801e58d40bfbab4c8507ce2d9daae2dd7`.
This is a target selection, not a transferred qualification result. The earlier
clean v0.21.3 three-scenario pass does not qualify this expanded aggregate.

The [pending-work restart scenario](../tests/reliability/scenarios/compose-semantic-pending-restart/compose-semantic-pending-restart.md)
uses deliberately disabled background scheduling to capture durable pending work.
Post-restart `semantic-work-assert` comparisons are read-only and cannot analyze
or reconstruct a missing queue; normal public maintenance resumes only after the
preserved work ID, generation, revision range, and attempts are verified. This is
not automatic/in-flight provider recovery or out-of-order completion proof.

For pinned v0.21.4, `rebuild_required` is also true for unresolved backlog. A
pending/failure witness must pair that flag with positive gaps, stale freshness,
healthy bounded capacity, and an explicit idle/completed rebuild status. It does
not authorize a repair rebuild. Required/running/failed/unknown rebuild states
remain rejected. Completion still requires zero gaps and a false flag. Safe
reliability scalars and fixed rejection reasons are retained before validation;
unpopulated zeros must not be interpreted as a daemon capability response.

The approved clean `6615c17` aggregate stopped at the old pending-capture guard
after contract/recovery passed; thirteen later cases were not run. The separately
approved clean `574e690` run passed contract, then failed recovery's second restart
at the first degraded maintenance observation; fourteen later cases were not run.
A third approved clean `cbc4274` invocation then failed the disabled-rule wait:
160 healthy, empty-queue observations kept analyzed/fresh frontiers at 7 after
revision 8 committed while the rule was disabled. Fifteen later cases were not
run. All three approvals are consumed. A corrected harness needs a new frozen
identity and fresh approval, not an automatic rerun.

The [v0.21.4 maintenance-health contract](design/semantic-maintenance-health.md)
separates entry-node background history from the owner/scoped reliability proof.
Only exact bounded ownership/startup reasons may wait; the node's degraded bit
must still clear before passing. Unknown/persistent errors, unsafe current scope,
generation drift and false freshness fail closed. Once current work is certified,
health-refresh polls are read-only. Safe cause classes, counters, timestamps and
current reliability evidence are retained without raw error/provider text.

Default maintenance completion remains `indexed` and requires full freshness.
The intentional disabled-rule negative control alone uses explicit
`completion: disabled-quiescent`, with captured generation/pre-disable fresh
revision and the later acknowledged commit. Authenticated rule reads must prove
the exact rule disabled before/after status; its old frontiers must be unchanged,
with healthy scope, no gaps, empty queues and clear background health. The wait
is read-only and reports `freshnessProved: false`. It does not replace the following
disabled-search rejection or re-enable indexing/freshness assertions. Unknown modes,
missing captures, drift or actual enablement fail closed.

The new ordering/failure cases use finite request sequences and local emulator
controls. Standalone non-candidate suites accept a clean same-source emulator
image ID via `--environment-option providerEmulatorImage=<image-id>`; **the
release-candidate aggregate does not**. Its maintained
[`semantic-graph-index-release-gate.draft.yaml.tmpl`](../tests/reliability/release-bundles/semantic-graph-index-release-gate.draft.yaml.tmpl)
binds the 16 ordered cases, all referenced profiles and Compose overlays, exact
local emulator identity, daemon/MinIO images, tools, and finite bounds. Build the
emulator from the same clean Lab revision with the draft's explicit
`local/mycel-provider-emulator:issue46-reviewed` capture tag, correct source,
revision, clean, method and archive-digest labels. A tag is never sufficient:
`release-bundle build` captures the exact image/config ID and preflight checks
it again. A changed image, source, tool, profile, overlay or environment needs a
new bundle and review. The bundle must be outside its clean `mycel-lab`/`mycel`
source checkouts; only an exact registry daemon digest can be passed at build.
During preflight set `MINIO_IMAGE` and `MINIO_MC_IMAGE` to the template's exact
helper references. Inspect the fresh resource/port baseline first; the ordinary
Compose cases publish host gRPC 19091–19093 on all interfaces and the protocol
case uses 19791–19793. No destructive run, hosted-provider access or approval
is implied by building, validating or dry-running a bundle.

Compose scenarios explicitly declare the 16 partitions started by the three-node
Compose fixture (17 Raft groups including system); the reusable cluster profile
still defaults to 64 for other deployment shapes. Before a suite runs **any**
scenario, and before standalone scenario provisioning, the harness checks the
resolved node count, partition count, and replica factor against each named
Compose daemon's base/overlay environment. It reads the bound runtime files for
release bundles, evaluates supported local variable defaults, and fails closed
on missing, malformed, per-node divergent, or .env-supplied Raft settings.
Dry-run/CI exercise this pre-provisioning guard but are not runtime acceptance;
a new suite/fixture/bundle requires fresh review and destructive approval.

Every provider-backed runtime event also reserves a harness operation, even
when the event makes no provider call. The suite-wide preflight therefore
rejects an event's declared `target.timeout` if it reaches or exceeds the
selected profile's `requestTimeout`. The credential-free deterministic profile
allows the existing 60-second recovery oracle under a finite 75-second
operation bound; local emulator profiles preserve their finite request scripts,
retry/cancel witnesses, event waits, and total budgets while leaving room for
their already-declared 30- or 45-second waits. These source-only bounds do not
qualify pending-work retention or provider failure behavior at runtime.

A forced older backfill is held before a newer record is published and searched;
release must report superseded skip with unchanged newer record identity. Fault
cases require failure/gap/freshness evidence before normal or explicitly authorized
public retry; no rebuild/reset hides a failure. No arbitrary sleep proves ordering.

The deterministic [domain-isolation case](../tests/reliability/scenarios/compose-semantic-domain-isolation/compose-semantic-domain-isolation.md)
uses the same actor, principal, space, endpoint credentials, and node UUID in two domains.
Broad searches omit rule/binding selectors and verify both semantic isolation and hydrated
content, including after a peer-only update and retained-data restart.
The [configured-migration case](../tests/reliability/scenarios/compose-semantic-model-migration/compose-semantic-model-migration.md)
changes selected model identity, dimensions, and vector-space identity separately. Each
must prove a new generation, rebuild-required state, and a strict rebuild fence
(empty results with the explicit requires-rebuild warning or `FailedPrecondition`)
**before** an explicit authorized rebuild. This is not a malformed-vector test or repair
used to conceal a failed assertion. Extra inference resources remain tracked for cleanup;
the owning rule is removed before the selected alternate route.

[Provider-stage compositions](design/semantic-provider-composition.md) are planned
and capability-checked before deployment or secret lookup. The pinned v0.21.4 API
does not support native semantic enrichment; a compound request fails rather than
silently becoming embedding-only. See the [acceptance audit](implementation/semantic-graph-index-issue46-acceptance-audit.md).

They run Compose-backed deterministic, emulator, or manually gated live-provider scenarios:

```sh
mycel-lab run suite semantic-graph-index-contract --dry-run
mycel-lab run suite semantic-graph-index-contract \
  --confirm-destructive \
  --image myceldb/mycel:<candidate>

mycel-lab run suite semantic-graph-index-recovery --dry-run
mycel-lab run suite semantic-graph-index-recovery \
  --confirm-destructive \
  --image myceldb/mycel:<candidate>

mycel-lab run suite semantic-graph-index-protocol --dry-run
mycel-lab run suite semantic-graph-index-protocol \
  --confirm-destructive \
  --image myceldb/mycel:<candidate>

mycel-lab run suite semantic-graph-index-release-gate --dry-run
# For a separately reviewed, clean, exact-identity candidate only:
/candidate/bin/mycel-lab release-bundle build /candidate/semantic-draft.yaml \
  /candidate/semantic-bundle.yaml \
  --daemon-image docker.io/myceldb/mycel@sha256:<exact-64-hex-digest> \
  --candidate-id <unique-reviewed-id>
/candidate/bin/mycel-lab release-bundle validate /candidate/semantic-bundle.yaml
# Requires fresh explicit destructive approval; NOT an instruction to run now:
/candidate/bin/mycel-lab run suite semantic-graph-index-release-gate \
  --release-bundle /candidate/semantic-bundle.yaml \
  --confirm-destructive --artifact-root /candidate/unique-evidence-root

mycel-lab run suite semantic-graph-index-live --dry-run
# Separately protected and credentialed; uses its own exact live-provider bundle.
```

`semantic-graph-index-release-gate` is credential-free and intentionally excludes
live-provider credentials. Its destructive path now **requires a hermetic bundle**;
`--image` and independent environment/profile overrides are rejected before
provisioning, even with `--confirm-destructive`. `semantic-graph-index-live` is
manual-only: dry-run performs no credential lookup and no provider call;
destructive execution likewise needs its separate hermetic live-provider bundle,
approved daemon image, explicit operator approval, an approved outbound provider
route/budget, and an operator-provided live provider credential.

Use `--image` to replace every resolved scenario's daemon image while preserving
the rest of the scenario, which supports exact A/B candidate validation. For
example:

```sh
mycel-lab run suite k3d-commonfolio-stale-replay-recovery \
  --confirm-destructive \
  --image myceldb/mycel:v0.20.0
mycel-lab run suite k3d-commonfolio-procedure-replay-recovery \
  --confirm-destructive \
  --keep-environment-on-failure
```

## Interpreting results

Each run writes a filesystem artifact directory containing:

- `harness-build.json` — Go module and VCS build identity, when embedded by the build;
- `resolved-scenario.json` — full resolved scenario snapshot;
- `events.jsonl` — run, phase, actor, and pod lifecycle events;
- `metrics.jsonl` — metric samples such as commits and latency placeholders;
- `manifests/myceld.yaml` — rendered Kubernetes manifests;
- `environment/state.json` — captured environment state;
- `environment/capabilities.json` — selected driver capabilities;
- `environment/nodes.json` — logical daemon nodes discovered by the driver;
- `environment/endpoints.json` — per-node daemon endpoints discovered by the driver;
- `environment/console-endpoints.json` — per-node Console endpoints when `--console-endpoints` is enabled;
- `result.json` — terminal run status and phase status;
- `summary.md` — human-readable summary.

Persisted runs can be inspected when run storage is enabled:

```sh
mycel-lab runs list
mycel-lab runs show <run-id>
mycel-lab runs compare <run-a> <run-b>
```

## Retaining environments for debugging

Use `--keep-environment-on-failure` with scenario execution to preserve the
environment after a failed run. Destructive environment operations require
`--confirm-destructive`; this prevents accidental mutation while preserving a
safe dry-run mode.

For `k3d`, the generated cluster name starts with `mycel-lab-`, and the
Kubernetes context is `k3d-<cluster-name>`. If a process is interrupted before
cleanup, inspect and remove clusters manually with:

```sh
k3d cluster list
k3d cluster delete <cluster-name>
```

For `compose`, the generated Compose project name starts with `mycel-lab-` by
default. If cleanup is interrupted, inspect and remove the project with:

```sh
docker compose -p <project-name> ps
docker compose -p <project-name> down --volumes --remove-orphans
```

## Safety notes

- Prefer `--dry-run` when validating YAML, profiles, suites, or generated
  manifests.
- Use disposable clusters and namespaces for destructive scenarios.
- Keep secrets in environment variables or local `.env` files; `.env*` files are
  ignored by git.
- Treat generated artifacts as local runtime output; `artifacts/` and `results/`
  are ignored by git.
