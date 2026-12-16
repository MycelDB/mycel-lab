# Native process environment driver implementation plan

## Status

Proposed for [mycel-lab#163](https://github.com/MycelDB/mycel-lab/issues/163).
Review the [design](../design/native-process-environment-driver.md) before
implementing. This plan was checked against Lab `develop` at `845edbe` and the
Mycel v0.26.1 source at `070f94d`. It does not describe shipped functionality or
measured results. Implement in small changes against `develop`; each tranche
has an exit check and leaves the existing backends usable.

The first implementation slice is the existing scenario runner with a native
process driver: one- and three-voter graph smoke, one bounded single-voter or
follower restart, and checked cleanup. These scenarios validate the driver;
they are not new deployment or release qualification suites. Leader disruption
under load and other native lifecycle actions are outside that slice.

## Reuse map and dependencies

| Existing surface | Reuse and planned seam |
| --- | --- |
| `spec`, `catalog`, `app` | Keep scenario and profile resolution, CLI overrides, and `--confirm-destructive`. Add the driver enum and typed options. Add process-only cancellation at the CLI entry; do not intercept signals for existing backends. |
| `env` and `runner.RunScenario` / `RunSuiteFile` | Select the driver, preflight the resolved case(s), and use the existing lifecycle. Add process deletion verification and a narrow retention/final-capture seam; do not fork the phase or finalization loops. |
| `executil` | Reuse synchronous command helpers where applicable, not its Unix group-kill cancellation or synchronous wait for owning a daemon. Implement a dedicated `env` child-owner component with platform shims. |
| `provision`, `actors`, `oracle` | Reuse bootstrap provisioning, the graph writer/GQL reader, actor rates and assignments, the acknowledgment ledger, and final graph read/convergence checks. Pass process credentials through existing `provision.Options` and runtime resources (including cleanup); retain existing defaults on other drivers. |
| `events` and `runner/cluster_assertions.go` | Reuse `DriverRuntime`, `cluster-recovery-wait`'s endpoint inspector and convergence evaluators. Add typed process lifecycle dispatch and an SDK status/health adapter for cluster assertions, not an implementation of arbitrary `Exec`. |
| `artifacts`, `provider.Redactor`, `metrics`, `report` | Reuse scoped sink writers, secret registration, timing/events and reports. Add only process-specific fields and projections. Use the existing safety checker on the sanitized output and keep retained data out of that tree. |

Mycel's ordinary config, Raft bootstrap, shared gRPC listener, signal handling,
HTTP health and authenticated SDK endpoints are the dependencies. Lab pins
`mycel-go-sdk` v0.25.0, and the new readiness signal is exposed via HTTP on the
reference daemon. No new daemon flag, source import, SDK pin, API endpoint, or
published image is planned. Later implementation must identify a concrete
blocker and open a separate upstream proposal if any assumption fails; no
fallback to weakened readiness, hard-coded sleeps or a test-only daemon patch.

## Tranche 1: resolve and reject unsupported plans before allocation

1. Add `process` to driver selection and spec validation. Parse a single native
   `binary` option into typed config and validate the supported runtime topology.
   Resolve option precedence once: existing backend-specific options do not
   become native options; unsupported keys or backend dependencies are errors,
   not silently dropped. Existing backend defaults and contract tests stay
   intact. Keep the live driver unavailable until tranche 2 proves safe cleanup.
2. Add process-specific scenario validation using the existing spec/event
   validators where possible. Check every phase event and its target against
   the native capability matrix, not just `capabilities.required`. Check
   supported actor behaviors and modes before a factory could silently choose
   a no-op. Require a valid, explicit group for dynamic targets, reject role
   lookup with conflicting node selectors, and require the endpoint-backed
   form of recovery. For suites, check effective cases before allocating the
   first process run, including mixed backend suites with a process override.
3. Enforce no native release bundle or image-qualification execution before
   invoking bundle image/tool preflight. Keep the Compose/k3d checks in place.
   Verify explicit `--image` rejection, normal shared-profile resolution, and
   dry-run precedence. Dry-run should not need an executable or port allocator.

**Exit check:** Go tests for CLI/scenario/suite resolution, legacy event
semantics, unsupported platform/options/requirements and no live side effects
on rejected plans. Test a later invalid suite case and an unsupported event
with no capability declaration. No live daemon needed in this tranche.

## Tranche 2: prove ownership and one-node startup/shutdown

1. Implement a private run handle, the single reaper and typed lifecycle
   operations, 1/3/5-node port planning and per-port locking, and private binary
   staging. Own every resource immediately after creation; on partial failure
   return a populated allocation for bounded capture and cleanup. Spawn directly
   with explicit descriptors and environment. Keep drainers for both streams
   alive even after capture caps are reached; bound retained bytes, close all
   descriptors, and record truncation rather than letting a full pipe stall
   shutdown. Put Linux/Darwin specifics behind build tags, with a diagnostic
   stub on unsupported systems.
2. Serialize signals, exit consumption and authority revocation. Validate
   `wait4` status behavior on both platforms, including stop/continue, `EINTR`,
   unexpected `ECHILD`, and simultaneous stop/exit/cancel. Set initial caps of
   30 s for cluster startup, 5 s for graceful-stop/reap and a separate 2 s for
   forced-kill/reap, all constrained by the enclosing operation/finalization
   deadline. Measure these limits on both platforms; they're failure bounds,
   not timing targets. For owner tests use a minimal test child only to force
   process edge cases; real regression scenarios use `myceld`. Do not use an
   installed daemon as an ownership test.
3. Wire native CLI interrupt-to-context cancellation. Integrate deletion and
   explicit absence proof with bounded runner finalization, including on mid-create
   failure and cancellation. Add a retain-on-failure finalizer that stops/reaps
   without deleting private data and a terminal evidence snapshot that survives
   directory cleanup. Absence evidence is based on observed reaps and released
   handles/leases, not a zero count inferred from existing container fields.
4. Attempt the first real-binary smoke with v0.26.1. Confirm bootstrap
   configuration, per-node addresses, authenticated startup/health and stable
   logical identity with one voter, and successful graceful exit. This is the
   compatibility checkpoint for `myceld` and the SDK before building more cases.
   Run through the normal Lab scenario path, not a permanent standalone script.

**Exit check:** On Linux and macOS, prove cleanup under concurrent runs,
startup/bind failure, invalid input, unexpected exit, a paused child, interrupt,
and a graceful timeout followed by a separately reported kill. Include a
same-host collision test with an unrelated listener or sentinel child that
remains untouched, and a stale-generation test where a delayed request cannot
signal the next instance. Verify retained runs keep only private state and no
live processes on successful finalization. Check that failed proof does not
report deletion success or remove data. At this point the one-node path is
useful even before adding cluster faults.

## Tranche 3: wire workload, restart and Raft recovery

1. Discover direct client/admin endpoints for provisioning and actor
   assignments. Apply the same private bootstrap credential to cluster
   assertions and existing recovery sessions without adding credentials to
   event targets or serialized metadata. Keep native-only lifecycle handled
   below scenario events; leave k3d generation/port-forward recovery as is.
2. Add the typed status/health observer to the existing final cluster
   assertions. Expose `/health/live` and `/health/ready` observations separately;
   compare authenticated status and exact group inventory to the desired
   topology. Reuse the recovery evaluator for fixed progress fences and stable
   bounded polling. Validate full-replica fixture configuration and failures
   such as partial admission, conflicting node/cluster identity, missing or
   unsupported probes, lagging or missing groups, and restarts that recover
   local state but fail to rejoin. Poll read-only RPCs; don't retry ambiguous
   session creation or bypass healthy-cluster assertions.
3. Wire `process-*`, graceful `node-restart`, and serial `rolling-restart`.
   Resolve group leader/follower at point of use, pin the selected logical node
   and its generation, and record safe role/term observations where available.
   Stage leader tests to observe election on surviving voters before restarting
   the targeted node. Require each roll step to verify convergence before
   moving on; retain workload continuity evidence separately from correctness.
4. Capture initial, event-time and terminal native artifacts; integrate with
   regular success and failure finalization. Test redaction for actual process
   output, argv/config, generated credentials, health errors, and private paths
   (including secrets across read chunks). Use safe structured summaries when
   text cannot be sanitized reliably. Verify that spools and retained data are
   outside the report root, and run `scripts/verifyArtifactSafety.py` against
   sanitized success and failure artifacts.

**Exit check:** Existing one- and three-node graph smoke scenarios work with
only the native driver/binary override. An explicit 5/5 fixture validates all
five live endpoints, Raft readiness, membership, and teardown. No changes to
existing profile placement or default scenario behavior. Cluster events
produce the same graph/cluster oracles, not a native substitute for them.

## Tranche 4: real-binary regression and operational handoff

Reuse the current smoke scenarios and actor/oracle definitions. Use only a
small lifecycle scenario/suite for cases not already expressible with an
existing neutral scenario; do not introduce a new harness. Arrange positive
write progress before disruptions and verify acknowledged graph writes after
recovery using both the existing count oracle and strong readback of known
fixture records. Record loss, unexplained extras and unresolved commits
separately; checks that were not run do not count as passes.

| #163 case | Minimum proof |
| --- | --- |
| One-node startup and graceful shutdown | App ready, authenticated expected identity, observed `SIGTERM` and clean reaped exit. |
| One-node write / graceful restart | Nonzero acknowledged writes before the stop; identical logical identity, paths and listeners after restart; strong reads confirm the writes. |
| One-node write / abrupt termination | `SIGKILL` observed and reaped; same data reopened and acknowledged writes recovered without reprovisioning or replaying under new IDs. |
| Three-node startup and graph workload | All expected nodes share admitted identity, have ready groups, and make real graph progress; authoritative final reads converge. |
| Leader graceful shutdown | Record group and target observed leader, stop it, observe a different leader on the surviving quorum, then rejoin the same target and verify durability. |
| Leader abrupt termination | Same election and rejoin proof, with reaped `SIGKILL` instead of graceful exit. |
| Follower restart | Record group and target follower; verify the new process reaches the required applied fence and post-rejoin reads converge. |
| Rolling restart under graph load | Evidence of one disrupted node at a time, rejoin before next step, nonzero workload progress, final acknowledged-write survival and zero unresolved commits. Outage counts remain advisory, not erased. |
| Repeated restart | Multiple generations of the same node, checked receipts/reads and recovery at every cycle, no duplicate listeners or leaked children. |
| Cleanup after failure | Preserve original failure, prove child/reaper/lease/path cleanup with no unrelated resource touched; separately exercise opt-in data-only retention. |

Run this matrix on Linux and macOS using an explicit binary and record its
checksum and revision; document actual host/arch coverage and gaps. Verify
success/failure exit status, raw/evidence directory separation, explicit
unsupported-platform errors, unchanged backend compatibility, and clear
ownership on interrupts. Keep the native live matrix opt-in with destructive
confirmation; do not put it in protected release workflows or change required
checks. Standard local/PR checks for the eventual implementation:

```sh
GOWORK=off go test -count=1 ./...
GOWORK=off go test -race -count=1 ./...
GOWORK=off go vet ./...
make check-docs check-workflows
```

Update the operations guide and driver overview with the locally supplied
binary command, supported topologies/platforms, teardown and retention
expectations, common ownership/readiness failures and where to find sanitized
evidence. Do not advertise the driver as released before these validations.

### Performance report

Measure on a suitable development host with a small, recorded fixture. Exclude
binary build time; report one-time staging separately. For each platform record
binary identity, OS/architecture, partition/replica counts, workload, sample
count, cold/warm conditions, median and range (or percentiles with enough runs).
Use monotonic durations from the same harness process; include failed or timed
out runs as such, not zero-duration successes.

| Objective | Timing boundary | Provisional target |
| --- | --- | --- |
| One-node startup | Spawn request to authenticated application readiness. | <2 s |
| Three-node startup | First spawn request to all three authenticated, expected, and application-ready. | <10 s |
| Healthy one-node restart | Stop request through reaped exit and verified ready replacement with persisted identity. | <5 s |
| Minimal lifecycle regression | CLI invocation through assertions, report and verified cleanup, with the binary already built. | <15 s |

Report local recovery and Raft rejoin latency separately from readiness. If the
numbers miss, report the measured bottleneck (election, probe cadence, auth,
workload, I/O or cleanup); do not change production Raft defaults, loosen
assertions or increase shared timeouts to satisfy the table.

## Review decisions before coding

- Confirm full placement for the initial fixtures and explicit rejection of
  partial placement, rather than weakening the workload readiness test.
- Confirm data-only retention on failure; preserving live processes would
  require a durable owner/supervisor and a separate operational contract.
- Confirm the direct-child wait/signal invariant and the bounded handling of
  unrelated port binders. The portability and cleanup tests are prerequisites
  to advertising `process` for live use.
- Confirm v0.26.1 as the initial compatibility reference, not a minimum-version
  guess or a reason to change release pinning.
