# Semantic Refactoring Phase 5 Exact Retrieval Qualification

Mycel Lab provides a non-destructive source-qualification driver for the Phase 5
unified-index and exact-retrieval contract:

```sh
mycel-lab phase5 list
mycel-lab phase5 run SR-RETRIEVAL-EXECUTION-001 --workspace-root .. --require-clean
mycel-lab phase5 run-all --workspace-root .. --require-clean
```

The machine-readable contract is
`tests/reliability/contracts/semantic-refactoring-phase-5-exact-retrieval-v1.json`.
It fixes the accepted exact-vector-only scope, independent retrieval policies,
authorized-coverage behavior, continuation leases and bounds, structured errors,
SDK/Console evidence isolation, and logical-versus-physical index ownership.

The four scenarios qualify authoritative index lifecycle and Flat-generation
recovery, exact retrieval/security/coverage and continuation behavior,
restart/corruption/maintenance race safety, and Go SDK/Rust SDK/Console client
operability. The client scenario includes the complete maintenance helper surface
and Console inspect/validate/rebuild/compaction/reconciliation review boundary.

The driver executes only allowlisted `go`, `cargo`, `npm`, and `python3` contract
commands against sibling source repositories. It records exact source revisions,
output digests, bounded redacted logs, completed checks, and
`not_applicable_no_environment_created` image provenance under
`artifacts/phase5-contract/` by default. Forbidden sensitive tokens fail closed;
workspace paths are replaced with `[WORKSPACE]`. `--require-clean` fails before
running a scenario when a participating repository is dirty.

These scenarios do not create Compose or k3d environments and do not use hosted
provider credentials. Multi-node failover, backup/restore, and destructive
compaction qualification remains separately approval-bound and requires
`--confirm-destructive`.
