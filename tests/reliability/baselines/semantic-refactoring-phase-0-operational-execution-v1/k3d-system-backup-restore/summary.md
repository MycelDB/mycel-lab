# Mycel Lab Run k3d-system-backup-restore-20261201-173223

- Scenario: `k3d-system-backup-restore`
- Status: `passed`
- Dry run: `false`
- Started: `2026-12-01T17:32:23Z`
- Finished: `2026-12-01T17:36:17Z`


## Phases

| Phase | Status | Planned duration | Actual duration |
| --- | --- | --- | --- |
| create-workload-fixture | passed | 1s | 6.862s |
| configure-minio-repository | passed | 1s | 4.115s |
| capture-and-validate-backup | passed | 1s | 3.373s |
| restore-into-fresh-pvcs | passed | 1s | 2m1.826s |
| verify-restored-cluster | passed | 1s | 1.459s |

## Artifacts

- `artifacts/phase0-operational/k3d-backup-restore/k3d-system-backup-restore-20261201-173223/result.json`
