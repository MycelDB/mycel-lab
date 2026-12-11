# Mycel Lab Run compose-semantic-graph-recovery-20261201-160517

- Scenario: `compose-semantic-graph-recovery`
- Status: `passed`
- Dry run: `false`
- Started: `2026-12-01T16:05:17Z`
- Finished: `2026-12-01T16:06:03Z`


## Phases

| Phase | Status | Planned duration | Actual duration |
| --- | --- | --- | --- |
| seed-rule-backfill-and-capture-baseline | passed | 1ms | 1.213s |
| restart-and-prove-index-persistence | passed | 1ms | 9.829s |
| post-restart-catch-up | passed | 1ms | 1.486s |
| tombstone-delete-and-freshness-recovery | passed | 1ms | 856ms |
| rebuild-from-graph-truth-with-delta | passed | 1ms | 981ms |
| restart-after-rebuild-and-prove-persistence | passed | 1ms | 8.469s |
| local-baseline-loss-and-readiness-recovery | passed | 1ms | 6.295s |

## Artifacts

- `artifacts/phase0-operational/recovery-rerun/compose-semantic-graph-recovery-20261201-160517/result.json`
