# CI and protected reliability execution

Mycel Lab SGT10 separates credential-free pull-request validation from explicitly approved destructive or hosted-provider runs. Repository workflows are execution controls, not authorization: protected GitHub environments must require the maintainers designated by the release process.

## Workflow tiers

| Workflow | Trigger | Capability tier | Credentials | Mutation |
| --- | --- | --- | --- | --- |
| `CI` | pull request; pushes to `develop` and `main` | Tier 0 unit/contract and Tier 1/live planning | none | dry-run only |
| `Protected semantic live acceptance` | `workflow_dispatch` | Tier 2 manual live | `semantic-live` environment | disposable Compose resources and bounded provider calls |
| `Protected cluster release gate` | `workflow_dispatch` | release gate | none | disposable Compose and k3d resources |

Default CI runs unit, race, vet, documentation, workflow-policy, and build checks. It also dry-runs the credential-free semantic graph-index release-gate aggregate, protocol-emulator procedure control, recovery, backup/restore, and live-profile plans. Dry-run evidence is uploaded only after every retained run reports a clean redaction scan.

The live and release-gate workflows share one non-cancelling concurrency group. They cannot overlap. The cluster gate's 360-minute job budget covers the suite preflight, all five scenario timeouts, all independently bounded finalization steps, and at least 20 minutes for job setup and artifact handling. The maintained draft totals 354 minutes including that reserve; changes to its bounds are checked against the job timeout in CI.

## Required repository configuration

Configure these GitHub environments outside the workflow files:

- `semantic-live`
  - require explicit maintainer approval;
  - allow only protected branches or reviewed release branches;
  - store `OPENAI_API_KEY` as an environment secret;
  - prevent self-review where organization policy supports it.
- `release-gate`
  - require explicit maintainer approval;
  - allow only protected branches or reviewed release branches;
  - do not configure hosted-provider credentials.

The protected semantic workflow uses the GitHub-hosted `ubuntu-24.04-arm` runner so the release candidate's `linux/arm64` image executes natively. Before checkout or credential use, it verifies that both the runner kernel and Docker server report ARM64. Do not substitute an x64 runner or rely on ambient emulation for an ARM64-only candidate.

The release-gate workflow uses GitHub-hosted `ubuntu-24.04` to execute the candidate's `linux/amd64` image natively. Before checkout or action use, it verifies that both the runner kernel and Docker server report AMD64. It installs the exact k3d v5.9.0 AMD64 binary only after validating its pinned SHA-256 checksum, then verifies Docker, Compose, k3d, kubectl, and the selected daemon image's `linux/amd64` identity before destructive execution. Do not substitute ARM emulation or a self-hosted runner with an ARM64 Docker server.

Repository workflow permissions remain `contents: read`. Checkout credentials are not persisted. Every referenced action is pinned to a full commit SHA.

## Exact candidate inputs

Protected workflows accept:

- a full 40-character daemon commit SHA;
- a pullable daemon image reference containing `@sha256:<64 lowercase hex>`;
- the SHA-256 of the unchanged unnumbered credential-free qualification bundle that permitted candidate numbering;
- an operator-supplied approval reason.

Before execution, the workflow verifies the checked-out daemon commit, qualification bundle SHA-256 syntax, and the image's clean-source OCI labels. The semantic workflow selects and verifies the ARM64 image while the cluster release gate selects and verifies the AMD64 image from the same immutable multiarch index. A tag-only image, missing required platform, dirty build, revision mismatch, missing source label, mutable daemon ref, or missing qualification SHA fails before the harness starts.

Both protected jobs also pull and preflight the exact object-store helper indexes before credential exposure or destructive execution:

- MinIO `docker.io/myceldb/mycel-minio-test-helper@sha256:f33b406adb70891f722e0465ec085056b036f8f5494e4eff33317a9612cf24ff`, rebuilt from upstream commit `07c3a429bfed433e49018cb0f78a52145d4bedeb` (`RELEASE.2025-09-07T16-13-09Z`);
- mc `docker.io/myceldb/mycel-mc-test-helper@sha256:9646d8b5d019fd20e8f4e1d782b29a56581d51c5a367e7c43156c0faac1a69f0`, rebuilt from upstream commit `7394ce0dd2a80935aded936b09fa12cbb3cb8096` (`RELEASE.2025-08-13T08-35-41Z`).

The preflight requires the native job architecture, clean-source labels, exact source revisions, and exact binary version output, then binds those same digest references into the protected harness step. Mutable tags, cached-only images, architecture mismatches, or provenance mismatches fail before any live-provider credential is exposed and before the canonical destructive command.

Workflow policy also locks the reviewed byte-exact contents of both protected workflow files. Any intentional workflow edit must update its reviewed SHA-256 lock together with structural policy and mutation coverage; unreviewed extra jobs, steps, or shell-equivalent executions fail closed.

The live workflow additionally verifies the locked OpenAI-compatible provider-profile hash and these hard ceilings:

- 128 requests and operations;
- 20,000 input tokens;
- five minutes total provider time;
- USD 1.00 estimated cost.

The credential is scoped to the single harness step. It is never supplied to pull-request jobs, dry-runs, artifact validation, or artifact upload.

## Artifact upload policy

`verifyArtifactSafety.py` fails closed unless it finds at least one terminal `result.json` and every run has a successful `redaction-scan.json` with zero findings. It also rejects symlinks, non-regular files, files above the 64 MiB safety bound, and common API-key, bearer-token, or PEM patterns added after harness finalization. Only evidence that passes these checks can reach `actions/upload-artifact`. The checker writes a SHA-256 inventory into the upload root.

A product or infrastructure failure may still be uploaded when its redaction scan is clean. Evidence is not uploaded when execution ends before a terminal redaction report or when any sensitive finding exists. GitHub job logs remain subject to GitHub secret masking and must not intentionally print environment values, provider headers, or request bodies.

### Unresolved graph commits

Each of the five canonical `cluster-release-gate` scenarios requires zero unresolved graph commits. The live suite also verifies exactly one passing live result and its final oracle report from each scenario in that invocation. It fails if required assertions were skipped or failed, or if `unresolvedGraphCommits` is absent, malformed, or anything other than an explicit integer zero. A green observation or converged aggregate counts cannot clear an unresolved commit. Advisory read failures during a planned restart do not fail this check; it uses `assertionsOk`, not the broader observation `ok`. Dry-runs remain planning only and do not satisfy the acceptance check.

Before running a live case's workload, Lab checks every daemon's running image against the bundle's image identity and clean source, revision, build context, and exact build method. It retains the result in `environment/compose-images.jsonl` or `environment/daemon-image.json`. A missing or mismatched identity fails the case; registry preflight alone does not prove which image ran. The build-method check recognizes `docker-buildx-qualification-multiarch` for local multiarch qualification without treating unrecognized labels as valid.

This rule applies to new runs with the reviewed harness and scenarios. It does not rewrite earlier evidence, accept an image based on a diagnostic, or authorize a retry. Apply the qualification sequence below when adopting the changed gate.

## Credential incident response

If a credential may have appeared in output or artifacts:

1. cancel queued jobs without deleting local evidence needed for diagnosis;
2. disable or rotate the environment secret immediately;
3. restrict or delete the affected GitHub artifact according to organization policy;
4. preserve non-sensitive run IDs, workflow identity, candidate commit/image digest, and timestamps;
5. inspect the redaction report and workflow logs without copying the suspected value;
6. file a security incident and correct the redactor or collection path through normal review;
7. do not retry the live run under the consumed approval;
8. require fresh candidate/gate approval when the correction changes execution identity.

## Pre-candidate qualification

Do not assign a new release-candidate number immediately after changing Lab, workflow, daemon, or qualification infrastructure. First freeze the reviewed source and image identities and require all of the following:

1. exact-head CI, including 100 consecutive deterministic committed-response-loss reconciliation tests where relevant to the release payload;
2. a credential-free dry-run of every suite in the release acceptance set;
3. an unnumbered release execution bundle with `lifecycle.phase: qualification`, `candidateNumbering: unnumbered`, and one-shot `credential-free-qualification` approval;
4. approved destructive execution of the complete credential-free acceptance set against the same immutable daemon digest, supplied as a complete named `@sha256` reference, each using fresh disposable resources and separate artifact roots;
5. zero unresolved ambiguous graph commits plus authoritative graph convergence, cleanup, redaction, and clean daemon/harness source-provenance success for every applicable member; and
6. independent review of the exact qualified heads and retained evidence.

The graph actor retries only the commit RPC after an ambiguous transport outcome. It reuses the original transaction ID and durable idempotency key; it never replays graph mutations as a new transaction. Exhaustion remains a failure and the final oracle remains authoritative.

Any source, workflow, image, harness, or qualification-policy change resets the qualification sequence and produces a new unnumbered qualification bundle SHA-256. Qualification evidence is only an entry criterion for candidate construction. It does not transfer a gate result, approval, or publication authorization to the later candidate identity. Numbered protected workflows require that qualifying bundle SHA-256 and stamp it into the candidate bundle as `lifecycle.qualifiedBundleSHA256` with one-shot `protected-release-gate` or `protected-live-provider` approval.

## Promotion policy

Tier 2 live execution is manual and non-gating by default. Promoting it to scheduled or required status needs a measured reliability window, documented provider quota, explicit maintainer approval, and unchanged hard ceilings. A provider outage remains a failure or separately classified infrastructure/protected-provider result; it must never be rewritten as product success.

Stable release tags and publication are outside these workflows. Passing SGT10, the semantic graph-index release-gate aggregate, or the cluster release gate does not itself authorize tagging, publication, issue closure, or Homebrew updates. Publication must use one reviewed coordinated release manifest, and any risk-accepted release must record the failed gate, failure domain, retained evidence, exact digests, release-note limitations, and whether the one-shot action is Git-tag-only or full publication.
