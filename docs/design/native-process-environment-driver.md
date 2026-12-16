# Native process environment driver

## Status and scope

Proposed for [mycel-lab#163](https://github.com/MycelDB/mycel-lab/issues/163).
See the [implementation plan](../implementation/native-process-environment-driver-plan.md).
This extends the [environment driver abstraction](environment-drivers.md); it
is not a second harness. The short feedback loop is the point: an engineer
with a local `myceld` should be able to distinguish a daemon shutdown or Raft
recovery problem from a container or deployment problem in one short run.
Compose and k3d remain the deployment and release-qualification backends, and
existing scenarios keep their default drivers.

The first implementation uses trusted, explicitly selected local binaries on
Linux and macOS. Live runs support one or three full-placement Raft voters and
existing graph workloads. Live lifecycle support is limited to one terminal
graceful restart of the single voter or of an observed follower in a three-voter
run. Five voters and other native lifecycle actions are planning-only. The
remaining sections describe the wider design, not advertised live capabilities.

The driver is not a sandbox for untrusted executables. Interactive management,
debuggers, random faults, replay, deterministic simulation, minimization,
network partitions, storage faults, generic oracle expansion, and release
policy changes are out of scope.

## Entry point and capability checks

Proposed CLI after implementation (no new command or flag):

```sh
mycel-lab run scenario one-node-graph-smoke \
  --environment-driver process \
  --environment-option binary=/absolute/path/to/myceld \
  --confirm-destructive
```

Register `process` in spec validation and `env.SelectDriver`. Topology comes
from the resolved cluster profile, not extra CLI flags. `binary` is a required
explicit path on live runs; there is no PATH fallback, arbitrary command,
shell, daemon environment passthrough, data-dir override, or image-to-binary
fallback. Reject explicit `--image`, release execution bundles, and release or
image-qualification scenarios with the native override. The default image field
in a shared cluster profile is inert for `process`, not a downloaded artifact
or runtime evidence. Do not relax any existing image/provenance check.

Validate the effective `process` options and declared capabilities, then check
resolved topology, workload and events before `Create` or Mycel provisioning.
Use a closed list for the native tranche: graph writers, GQL readers, or no
actors; native lifecycle events, neutral restarts, and the reviewed
endpoint-backed recovery event. Reject an unsupported actor instead of falling
back to a no-op. Declaring no required capabilities does not make a pod, volume,
object-store, emulator, arbitrary node command, or image upgrade event legal.
Apply the check to every effective native case in a suite before the first case
allocates anything. Dry-run still uses the existing dry-run driver, can describe
and validate the requested native plan, and neither opens the binary nor
allocates a run directory for daemon state, binds ports, or signals processes.

## Reuse and interface changes

| Boundary | Proposed change |
| --- | --- |
| `EnvironmentDriver` | Implement create, wait, node/endpoint discovery, restart/roll, capture, and delete. `Exec` is explicitly unsupported. Implement `EnvironmentDeletionVerifier`. |
| Native lifecycle events | Add an optional typed lifecycle interface for `process-start`, `process-stop`, `process-kill`, `process-pause`, `process-resume`, and `process-inspect`. Require the matching capability and validate the target before execution. Reuse `node-restart` and `rolling-restart`. |
| Existing stop spellings | Do not reinterpret `node-stop`, `pod-stop`, `pod-delete`, or `pod-restart` as process termination. They currently share the restart path. Keep other drivers unchanged and reject those spellings in native scenarios. |
| `runner`, `provision`, `actors` | Use the existing runner, direct discovered endpoints, provisioning, actor assignments, event recorder, metrics and reports. The driver lends verified endpoint sessions and trust roots; the runner adapts them to provisioning. The driver owns the sessions and owns shutdown even if private data is retained. No credentials in scenario YAML, `Environment.Metadata`, flags, or serialized options, and no k3d forwarding hooks on this backend. |
| Cluster assertions | Keep the current status/health evaluator and container command path. Native runs need a typed endpoint observation adapter: `runClusterNodeAssertion` currently shells out to an in-node `mycel` on a fixed address. Do not add a fake `Exec`, require a second executable, or skip those assertions. Reuse the endpoint-backed `cluster-recovery-wait` inspector and its exact-group/progress checks with runtime credentials. |

An event names a stable logical node by exact name or ordinal, or selects a
leader/follower for an explicit Raft group when the case calls for it. Reject
contradictory targets. Resolve a role from fresh authenticated group observations
and map the reported Raft local IDs to the expected nodes; never equate a fixed
ordinal or the identity of the system leader with the leader of a graph
partition. Require a consistent observation from the target and relevant peers
and record it immediately before signaling the chosen generation. A leadership
change between observation and signal is possible; report that as observed or
inconclusive, not as proof the intended leader was hit. Restart a previously
stopped node by its recorded identity, not by selecting the role again.

## Allocation and bootstrap

- Create a private run directory (mode `0700`) and per-node data, working and
  temporary directories under it. Keep operational state separate from the
  normal report/artifact tree. Refuse existing user data, escaping paths and
  symlinks at ownership/cleanup boundaries. Keep an in-memory allocation keyed
  by the run handle, not by a user-provided name, PID file, or port number.
- Launch the binary directly, with a minimal environment. Set node name, data
  path, server/health and advertised peer addresses, mesh mode, Raft node and
  partition settings, and local blob storage explicitly. Generate a per-run
  bootstrap admin password, peer token, and shared access-token signing secret
  so peer RPCs and actor authentication work across nodes. Reuse them across
  that run's generations. Do not inherit `MYCELD_*`, user config/home, cloud
  credentials or proxy settings, or copy the shared profiles' fixture secrets.
  Resolve the input executable and copy/hash its bytes into private run storage
  once, then launch the same staged bytes on every restart. Caller supplies a
  self-contained, host-compatible executable and grants trust to run it.
- Use numeric loopback addresses. Reserve one gRPC address (client, admin, and
  Raft backend share it in the current daemon) and one HTTP health address per
  node. Use a per-user lock per numeric port in a private local lock directory
  and hold the lock for the entire run, including periods when a node is down.
  Acquire locks without blocking and test-bind every address before handing it
  to a daemon, keeping reservation sockets until each listener's handoff. Do
  not instruct peers to rebind or relocate on restart. Lock files are stable
  slots, not a process discovery mechanism; a released lock is not a live lease.
- There is no atomic socket handoff to current `myceld`. The lock coordinates
  Lab runs; an unrelated binder or a run under another user can still win the
  close-to-bind gap. Treat bind/identity conflicts as allocation or restart
  failures. Do not kill a port owner, connect to an arbitrary existing cluster,
  or mutate via an endpoint unless it authenticates with fresh run credentials
  and reports the expected node identity/membership. Cleanup acts only on known
  direct children and never on whoever holds a port. The same-user host and
  loaded executable are trusted; loopback is not an isolation boundary for a
  hostile local user.
- Configure stable `myceld-<ordinal>` names, Raft local ID `ordinal + 1`, and
  one ordered peer-address map shared by all nodes. Start all peers before
  waiting for cluster-ready; waiting for one peer's quorum readiness before
  starting the rest can deadlock. Use the daemon's existing bootstrap and
  persisted membership. Do not wipe or rebootstrap a node during restart.
- The first graph diagnostic fixtures use full placement (1/1, 3/3, 5/5
  voters/replicas) and an explicitly selected partition count. With partial
  placement the current router may not serve every partition from every node;
  the full application probe will correctly refuse readiness there. Do not
  silently change the existing 5-node/3-replica profile, or reinterpret a failed
  probe as ready. Reject unsupported placement in the native tranche and use
  an explicit 5/5 fixture for five-node validation. A one-voter Raft cluster is
  sufficient for the single-node cases; non-Raft standalone mode is not needed.

## Ownership, signals, and reaping

A run owns a direct child only after successful spawn. Isolate it from the
CLI's foreground process group so terminal interrupts go through Lab's
cancellation and shutdown path, not directly to the daemon. Each start gets a
new generation; the data path, logical ID and listeners belong to the stable
node. Maintain `starting`, `running`, `paused`, `stopping`, `exited/reaped`, and
`ownership-unknown` states separately from database readiness. Evidence
identifies the run, ordinal and generation, with PID as diagnostic data only.

Use a small direct-child owner, not `executil.LocalRunner` or
`exec.CommandContext` (command cancellation is not a graceful daemon stop).
Proposed common Unix implementation: start a direct child with explicit file
descriptors; have a single reaper poll only the owned child via
`wait4(pid, WNOHANG, ...)` under the same short lock used by signal delivery.
Consume terminal status and revoke signal authority in that critical section
*before* another operation can signal a recycled PID. No other code may wait on
that child, configure automatic reaping, call a second `Wait`, or signal a PID
read from an artifact. `ECHILD` without a recorded terminal status revokes
ownership and fails cleanup proof; it is not an exit receipt. Validate the
platform behavior and signal/wait races before exposing the live driver. No
process-table scan, name-based kill, process-group kill, or PID adoption.

- Stop sends `SIGTERM` to the current owned generation and waits for a reaped,
  successful daemon exit within the operation budget. A timeout, failed signal,
  nonzero exit, or unrelated exit is not graceful success. Pause/resume use
  `SIGSTOP`/`SIGCONT` and report confirmed kernel state separately from signal
  delivery; resume a paused process explicitly before a graceful stop.
- Kill sends `SIGKILL` and requires a matching termination status and reap.
  Cleanup has its own bounded escalation and records it separately, so a
  cleanup kill never makes a timed-out stop or restart pass.
- `node-restart` is a graceful stop, followed only after confirmed exit by a
  new start of the same node and a bounded recovery check. Abrupt recovery is
  `process-kill` plus `process-start`, not a hidden restart mode. No deployment
  replacement, identity change, or re-provisioning is implied.
- A roll disrupts one owned node at a time. Before proceeding, require that
  node's identity, application readiness and Raft convergence to recover and
  verify the rest of the cohort. Check that expected surviving voters can form
  quorum for the group layout before each multi-node action; a one-node
  restart is an explicit outage. Report actual workload progress and stalls;
  neither readiness nor successful recovery implies uninterrupted service.

## Readiness, recovery, and provenance

Start with a host build of Mycel v0.26.1 as the single-voter reference binary.
Three-voter startup requires verified TLS on the daemon's peer connections
(Mycel #438). The voters trust only the run's public certificates; Lab pins
client and admin connections to the certificate of each individual voter.
These are compatibility targets, not an allowlist requiring releases for local
iterations. Use `debug/buildinfo.ReadFile` for embedded module version, Go
version, and available VCS revision/dirty metadata without executing the
binary as a version probe. Record unknown/development metadata as such. Record
the checksum of the staged bytes, selected path (redacted for export), host and
binary platform, effective allowlisted config, and redacted arguments. Do not
infer a release version from the filename or assume `myceld --version`.

Use bounded, distinct observations for each generation: process start, local
HTTP liveness, authenticated `GetClusterStatus` identity/admission and
`GetClusterHealth`, and successful `/health/ready` for application readiness.
Compare identity across the expected inventory and check exact Raft group
membership and progress with `ListRaftGroups` during recovery. Require a
rejoining node to apply a relevant pre-disruption progress fence and prove an
authoritative graph read in the scenario; do not substitute a local open
listener or a moving leader's latest index for a fixed fence. Poll read-only
observations; reuse authenticated sessions and do not blindly retry a
session-creating login on an ambiguous timeout. The existing pinned SDK supplies
the status, health, and groups RPCs. Use the HTTP probe for the newer application
readiness field; do not decode an unknown protobuf field or accept a weaker
probe as a substitute. Fail clearly on missing binary features. No daemon,
API, or SDK change is assumed; demonstrate compatibility before proposing any.

Verify actual graph workload progress, survival of acknowledged transactions
and converged strong reads with the existing oracles. Count convergence alone
is not an exact receipt or identity check: for restart durability cases read
back the seeded graph records at strong consistency using the existing actor
assignments and read path. Where the scenario requires it, require zero
unresolved commits. Preserve the meaning of
cancellation/`Unavailable`/unknown outcomes: observation gaps do not establish
commit effect or authorize replay under a fresh transaction identity.

## Finalization, retention, and evidence

Stop actors, finish assertions, and capture read-only state through the
existing runner before removing scenario resources. Account for startup
failures before readiness and for partial `Create`: once a resource exists,
return an owned handle on error so the same finalization can see it. Handle
operator `SIGINT`/`SIGTERM` as cancellation on the native CLI path and run
bounded cleanup on a fresh context. Keep operations serialized with deletion
and prevent new starts after teardown begins. Make deletion idempotent; confirm
all owned generations were reaped and their pipes, leases and working/data
paths are gone before claiming non-retained cleanup. Never delete a directory
if termination is unverified; preserve evidence and report cleanup failure.

`--keep-environment-on-failure` retains the native environment **on disk**:
owned node data only. It does not leave unattended children, open leases,
or private runtime material such as TLS keys. Stop/reap children and record intentional
retention and the paths privately; make the distinction in the runner, whose
current retention path skips driver deletion. There is no resume/adopt/stop
command for an old run. An uncatchable harness/host termination is not covered
by bounded finalization; never guess ownership on next start or clean up using
stale PIDs.

Capture bounded per-node/per-generation stdout and stderr, signal/exit and
monotonic duration evidence, cluster summaries and failure stages. Keep private
runtime data and raw capture outside the upload root. Export only allowlisted
config and structured state plus bounded, sanitized excerpts through the
existing sink; suppress output when it cannot be made safe. Register run
secrets with the redactor before logging, redact sensitive data paths and
identifiers in shareable reports, and verify the export with the existing
artifact-safety check. Finish capture on success as well as failure, including
shutdown/reap results; do not rely solely on the runner's initial snapshot.
Report spawn, readiness, graceful timeout, unexpected exit, local state recovery
and Raft rejoin failures separately; keep cleanup errors alongside the original
failure. Label the result native diagnostics, not release evidence.
