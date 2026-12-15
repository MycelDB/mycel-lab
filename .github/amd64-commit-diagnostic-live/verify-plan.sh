#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
sha=(sha256sum)
if [[ $(uname -s) == Darwin ]]; then sha=(shasum -a 256); fi
live=.github/amd64-commit-diagnostic-live
dry=.github/amd64-commit-diagnostic
[[ "$APPROVED_PLAN_SHA256" =~ ^[0-9a-f]{64}$ && "$APPROVED_DRY_RECEIPT_SHA256" == d4a273c5d13306f40cd9c537ef09bb6bc4029360a72afd4eef1896e0ffe5ad01 ]]
test "$("${sha[@]}" "$live/plan.sha256" | cut -d ' ' -f1)" = "$APPROVED_PLAN_SHA256"
"${sha[@]}" -c "$live/plan.sha256" >/dev/null
test "$("${sha[@]}" "$live/verified-dry-receipt.json" | cut -d ' ' -f1)" = "$APPROVED_DRY_RECEIPT_SHA256"
test "$("${sha[@]}" "$dry/plan.sha256" | cut -d ' ' -f1)" = c10dac15e0a4a15bcb629e6f81b9c8426aac500528b160e0b68f5d8987a6c34d
"${sha[@]}" -c "$dry/plan.sha256" >/dev/null
jq -e '.runner.runId=="46272082667" and .runner.attempt==1 and .runner.class=="ubuntu-24.04" and
      .runner.imageVersion=="20261122.23.1" and .dryRun.hostPlatform=="linux/amd64" and .dryRun.labStatus=="passed" and
      .releaseAcceptance==false and .actorOperations==0 and .isolationUnchanged and .registry.runtimeHelpersVerified' \
      "$live/verified-dry-receipt.json" >/dev/null
