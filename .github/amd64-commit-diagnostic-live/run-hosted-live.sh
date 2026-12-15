#!/usr/bin/env bash
set -euo pipefail
umask 077
[[ $# == 0 ]]
root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
live="$root/.github/amd64-commit-diagnostic-live"
dry="$root/.github/amd64-commit-diagnostic"
receipt="$live/verified-dry-receipt.json"
[[ "$RUNNER_ENVIRONMENT/$RUNNER_OS/$RUNNER_ARCH" == github-hosted/Linux/X64 ]]
[[ "$GITHUB_REPOSITORY/$GITHUB_REF/$GITHUB_EVENT_NAME/$GITHUB_RUN_ATTEMPT" == MycelDB/mycel-lab/refs/heads/main/workflow_dispatch/1 ]]
[[ "$ImageOS/$ImageVersion" == ubuntu24/20261122.23.1 && "$(uname -sm)" == 'Linux x86_64' && -S /var/run/docker.sock ]]
[[ "$GITHUB_WORKFLOW_SHA" == "$GITHUB_SHA" && "$APPROVED_WORKFLOW_REVISION" == "$GITHUB_SHA" && "$GITHUB_SHA" =~ ^[0-9a-f]{40}$ && "$GITHUB_RUN_ID" =~ ^[0-9]+$ ]]
[[ "$APPROVED_PLAN_SHA256" == "$ENABLED_ENVIRONMENT_PLAN" && "$APPROVED_DISPATCH_INTENT_SHA256" =~ ^[0-9a-f]{64}$ && "$APPROVED_DISPATCH_INTENT_SHA256" == "$ENABLED_ENVIRONMENT_INTENT" && "$GITHUB_RUN_ID" == "$ENABLED_ENVIRONMENT_RUN_ID" ]]
(cd "$root" && test "$(git rev-parse HEAD)" = "$GITHUB_SHA" && test -z "$(git status --porcelain)")
/bin/bash "$live/verify-plan.sh"

out="$RUNNER_TEMP/amd64-commit-live-evidence"
mkdir -- "$out" # reserve a fresh attempt only, no resume
scratch=$(mktemp -d "$RUNNER_TEMP/amd64-commit-live.XXXXXX")
stage=private-setup
finish() {
  local status=$?
  trap - EXIT
  cd "$root"
  if ! rm -rf -- "$scratch" 2>/dev/null || [[ -e "$scratch" || -L "$scratch" ]]; then
    echo 'Private diagnostic scratch cleanup failed.' >&2
    exit 1
  fi
  if [[ "$status" == 0 ]]; then
    echo 'Protected AMD64 diagnostic completed; private scratch removed; not release acceptance.'
  else
    printf 'Protected AMD64 diagnostic did not pass at stage %s; no retry.\n' "$stage" >&2
  fi
  exit "$status"
}
trap finish EXIT
mkdir -- "$scratch/home" "$scratch/docker" "$scratch/tmp" "$scratch/modcache" "$scratch/gocache"
printf '%s\n' '{"auths":{}}' > "$scratch/docker/config.json"
printf '%s\n' '{"apiVersion":"v1","kind":"Config","clusters":[],"contexts":[],"users":[]}' > "$scratch/kubeconfig"
clean=(/usr/bin/env -i "PATH=$PATH" "HOME=$scratch/home" LC_ALL=C "TMPDIR=$scratch/tmp" "DOCKER_CONFIG=$scratch/docker" "KUBECONFIG=$scratch/kubeconfig" DOCKER_HOST=unix:///var/run/docker.sock)
build=("${clean[@]}" GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1
  "GOMODCACHE=$scratch/modcache" "GOCACHE=$scratch/gocache" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org)
proof=("${clean[@]}" python3 "$dry/hosted-evidence.py")
liveproof=("${clean[@]}" python3 "$live/live-evidence.py")
sha() { sha256sum "$1" | cut -d ' ' -f1; }
check_tools() {
  local kubectl docker tool key actual expected path go_version k3d_version
  go_version=$("${build[@]}" go version) || return 1
  k3d_version=$("${clean[@]}" k3d version) || return 1
  [[ "$go_version" == 'go version go1.25.5 linux/amd64' && "$k3d_version" == $'k3d version v5.9.0\nk3s version v1.35.5-k3s1 (default)' ]] || return 1
  kubectl=$("${clean[@]}" kubectl version --client=true --output=json | jq -er '.clientVersion | select(.platform=="linux/amd64") | .gitVersion') || return 1
  docker=$("${clean[@]}" docker version --format '{{.Server.Version}}') || return 1
  expected=$(jq -er '.runner.kubectlVersion + "/" + .runner.dockerVersion' "$receipt") || return 1
  [[ "$kubectl/$docker" == "$expected" ]] || return 1
  for tool in go k3d kubectl; do
    key="${tool}ToolSha256"
    path=$(command -v "$tool") || return 1
    actual=$(sha "$path") || return 1
    expected=$(jq -er --arg k "$key" '.runner[$k]' "$receipt") || return 1
    [[ "$actual" == "$expected" ]] || return 1
  done
}

stage=initial-isolation
# Do not change any Docker context; these checks bind to the explicit local socket.
"${proof[@]}" inventory "$scratch/initial.json"
"${liveproof[@]}" capacity "$receipt" "$scratch"
stage=tool-pins
check_tools
stage=harness-build
/bin/bash "$dry/prepare-source.sh" "$GITHUB_WORKSPACE/lab-base" "$scratch/source"
cd "$scratch/source"
timeout 240 "${build[@]}" go build -mod=readonly -modcacherw -trimpath -buildvcs=false -o "$scratch/harness" ./cmd/mycel-lab-commit-diagnostic > "$scratch/build.log" 2>&1
harness_sha=$(sha "$scratch/harness")
[[ "$harness_sha" == "$(jq -er '.runner.harnessSha256' "$receipt")" ]]
stage=fresh-runner-dry-preflight
timeout 60 "${clean[@]}" "$scratch/harness" --output "$scratch/fresh-dry.json" > "$scratch/dry.log" 2>&1
jq -e --slurpfile baseline "$receipt" '
  . as $run | $baseline[0].dryRun as $dry |
  all($dry | keys[]; . as $key | $run[$key] == $dry[$key]) and
  (.trace | .started==0 and .active==0 and .dropped==0 and .samples==[] and .probes==[])
' "$scratch/fresh-dry.json" >/dev/null

stage=anonymous-image-pins
# The verified manifest/config chain is checked anew; no credentialed fallback.
timeout 160 "${proof[@]}" registry "$dry/runtime-images.json" "$scratch/registry.json"
jq -e --slurpfile baseline "$receipt" '. == $baseline[0].registry and .runtimeHelpersVerified' "$scratch/registry.json" >/dev/null
"${proof[@]}" inventory "$scratch/before-pull.json"
cmp -s "$scratch/initial.json" "$scratch/before-pull.json"
stage=pinned-image-cache
timeout 210 "${liveproof[@]}" stage "$receipt" "$dry/runtime-images.json"
"${proof[@]}" inventory "$scratch/before.json"
jq -e --slurpfile initial "$scratch/initial.json" 'del(.dockerImageInventoryHash) == ($initial[0] | del(.dockerImageInventoryHash))' "$scratch/before.json" >/dev/null
"${liveproof[@]}" capacity "$receipt" "$scratch"

stage=one-live-attempt
status=0
"${clean[@]}" "$scratch/harness" --output "$scratch/trace.json" --confirm-destructive > "$scratch/run.log" 2>&1 || status=$?
stage=independent-postflight
isolated=false
if "${proof[@]}" inventory "$scratch/after.json" && cmp -s "$scratch/before.json" "$scratch/after.json" &&
  "${liveproof[@]}" verify "$receipt" "$dry/runtime-images.json" && check_tools; then
  isolated=true
fi
stage=trace-safety
trace_safe=false
if [[ -f "$scratch/trace.json" && ! -L "$scratch/trace.json" ]] && "${liveproof[@]}" trace "$receipt" "$scratch/trace.json"; then
  trace_safe=true
  cp -- "$scratch/trace.json" "$out/trace.json"
fi
if [[ "$trace_safe" == true ]]; then
  trace_sha=$(sha "$out/trace.json")
  verdict=$(jq -er '.verdict' "$out/trace.json")
else
  trace_sha=''
  verdict=inconclusive
fi
jq -n --arg run "$GITHUB_RUN_ID" --arg repo "$GITHUB_REPOSITORY" --arg revision "$GITHUB_SHA" --arg imageVersion "$ImageVersion" \
  --arg plan "$APPROVED_PLAN_SHA256" --arg receipt "$APPROVED_DRY_RECEIPT_SHA256" --arg approvedIntent "$APPROVED_DISPATCH_INTENT_SHA256" \
  --arg harness "$harness_sha" --arg traceSHA "$trace_sha" --arg verdict "$verdict" --argjson exitCode "$status" \
  --argjson isolated "$isolated" --argjson traceSafe "$trace_safe" --slurpfile registry "$scratch/registry.json" \
  --slurpfile host "$scratch/before.json" --slurpfile baseline "$receipt" \
  '{schemaVersion:1,scope:"github-native-amd64-commit-diagnostic-live",releaseAcceptance:false,repository:$repo,runId:$run,attempt:1,
    workflowRevision:$revision,runnerClass:"ubuntu-24.04",runnerImageVersion:$imageVersion,planSha256:$plan,dryReceiptSha256:$receipt,
    dispatchIntentSha256:$approvedIntent,harnessSha256:$harness,registry:$registry[0],preflight:$host[0],liveHarnessExit:$exitCode,
    pinnedTools:( $baseline[0].runner | {goVersion,goToolSha256,k3dToolSha256,kubectlToolSha256,kubectlVersion,dockerVersion,sourceInventorySha256} ),
    postflightVerified:$isolated,traceVerified:$traceSafe,traceSha256:$traceSHA,harnessVerdict:$verdict,
    verdict:(if $isolated and $traceSafe and $exitCode==0 then $verdict else "inconclusive" end)}' > "$out/receipt.json"
printf 'evidence_safe=true\n' >> "$GITHUB_OUTPUT"
stage=final-verdict
[[ "$isolated" == true && "$trace_safe" == true && "$status" == 0 && "$verdict" != inconclusive ]]
