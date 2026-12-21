# Mycel Lab v0.27 managed-inference migration

Status: **blocking migration plan; not release evidence**

This document records the coordinated Lab/SDK work required before the Mycel
v0.27.2 daemon can enter release qualification. It intentionally does not
create a qualification bundle, candidate number, approval, or release
manifest.

## Current compatibility state

- Mycel daemon source is on `main` at merge commit
  `8852717202fcf4bc1c9a221e2c89f697d522b254`.
- The registry candidate image is
  `docker.io/myceldb/mycel:v0.27.2-candidate-8852717@sha256:c5e01f5825252576cad18d346b5b4b9e5300c8bc27a222977a5f102ede3f14dc`.
- The candidate has native `linux/amd64` and `linux/arm64` manifests and clean
  daemon provenance labels.
- This migration branch pins `github.com/myceldb/mycel-go-sdk v0.27.0` and
  records the v0.27 SDK checksums in `go.sum`.
- The v0.27 SDK/API line removes the legacy Semantic and Intelligence Access
  generated clients. All compiled Lab paths now use managed inference,
  embedding-definition, retrieval, and retrieval-maintenance services.

Before this branch, the protected release-gate dry-run failed during Lab
compilation, before image preflight or environment creation. Representative
errors were:

```text
undefined: adminv1.SemanticProviderBudgetPolicy
undefined: adminv1.SemanticGenerationRule
undefined: adminv1.UnimplementedAdminSemanticMaintenanceServiceServer
undefined: adminv1.AdminIntelligenceAccessGrantServiceCreateCredentialGrantRequest
```

The current credential-free release-gate dry-run compiles and passes. This is
implementation evidence only; it is not qualification, protected acceptance,
or publication approval.

## Branch progress

This branch pins `mycel-go-sdk v0.27.0` and migrates procedure-inference and
semantic fixture paths to managed versioned endpoint/model/capability
resources, embedding types/definitions, inference profiles/profile versions,
managed credentials, grants, authorization policies, retrieval execution, and
retrieval maintenance. Cleanup uses lifecycle-aware revoke/expire/delete/
retire operations. `GOWORK=off go test -p 1 ./...` and the credential-free
`cluster-release-gate --dry-run` pass on this branch. The PR remains draft and
no release evidence is created by this implementation update.

## Required migration

### 1. Pin the coordinated v0.27 SDK/API source

- Move Lab's SDK dependency to the published v0.27 SDK line generated from API
  commit `d11381b2524e63979a0dacb6bce637327b55d2d9`.
- Update `.release/coordinated-source-pins.json` and compatibility metadata with
  the exact SDK revision/tree used by the migration.
- Run Lab with `GOWORK=off` in CI and release-bundle construction so a local
  workspace replacement cannot conceal stale imports.

### 2. Migrate procedure inference provisioning

Replace the removed `AdminIntelligenceAccess*` clients with the v0.27 managed
services exposed by `mycel-go-sdk`:

- `AdminInferenceProfileService` for profiles and version activation;
- `AdminInferenceCredentialService` for credential lifecycle;
- `AdminInferenceAuthorizationService` for credential grants and authorization
  policies;
- versioned inference catalog resources for endpoint/model/capability
  identities.

All requests must retain returned immutable IDs, profile-version IDs,
fingerprints, opaque ETags, scope, readiness, and lifecycle evidence. The
migration must not recreate the old intelligence-access RPCs as compatibility
aliases.

### 3. Replace legacy semantic provisioning and maintenance

The following Lab paths are migrated on this branch; the replacement must not
recreate removed daemon surfaces as compatibility aliases:

- `internal/reliability/provision/semantic.go`
- `internal/reliability/provision/semantic_variants.go`
- legacy semantic maintenance and ordering events under
  `internal/reliability/events/`
- semantic mock servers and tests importing removed generated services

The v0.27 replacement binds semantic-search scenarios to the managed
inference catalog, embedding definitions/types, inference profiles/profile
versions, retrieval execution, and retrieval maintenance APIs. Assertions
preserve scope, retained identities, readiness, authorization, cleanup, and
fail-closed diagnostics. The remaining reliability event vocabulary is mapped
to managed retrieval operations rather than legacy Semantic RPCs.

### 4. Update scenario and contract coverage

- Convert procedure inference scenarios to the managed profile/credential/
authorization contract.
- Convert semantic search scenarios to Search Profile and retrieval contracts;
  retain explicit lexical/vector/semantic provenance checks.
- Replace old semantic gRPC mock servers with v0.27 service mocks.
- Update phase 12 removed-surface checks to assert absence of the old clients
  while testing the replacement services.
- Update release-bundle source pins and exact API/SDK tree checks.

## Acceptance sequence

1. Review and merge the Lab/SDK migration PRs.
2. Run Lab CI with `GOWORK=off` against the exact v0.27 API/SDK pins.
3. Re-run the credential-free release-gate dry-run and construct the unnumbered
   qualification bundle.
4. Obtain the one-shot qualification approval and execute the approved
   credential-free gate.
5. Construct a numbered protected-acceptance bundle, run the protected gate,
   and only then freeze a coordinated release manifest.
6. Tag and publish `v0.27.2` only through the protected publication workflow.

Until step 2 passes, the existing Docker candidate remains a test candidate,
not an accepted release artifact. No qualification SHA, release manifest SHA,
or stable tag is supplied by this document.
