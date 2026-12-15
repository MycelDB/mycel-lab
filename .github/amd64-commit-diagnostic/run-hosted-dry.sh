#!/usr/bin/env bash
set -euo pipefail
umask 077
[[ $# == 0 ]]
root=$(cd -- "$(dirname -- "$0")/../.." && pwd)
spec="$root/.github/amd64-commit-diagnostic"
manifest="$spec/plan.sha256"
[[ "$RUNNER_ENVIRONMENT/$RUNNER_OS/$RUNNER_ARCH" == github-hosted/Linux/X64 ]]
[[ "$GITHUB_REPOSITORY/$GITHUB_REF/$GITHUB_EVENT_NAME/$GITHUB_RUN_ATTEMPT" == MycelDB/mycel-lab/refs/heads/main/workflow_dispatch/1 ]]
[[ "$(uname -sm)" == 'Linux x86_64' && -S /var/run/docker.sock ]]
[[ "$GITHUB_WORKFLOW_SHA" == "$GITHUB_SHA" && "$APPROVED_WORKFLOW_REVISION" == "$GITHUB_SHA" && "$GITHUB_SHA" =~ ^[0-9a-f]{40}$ && "$GITHUB_RUN_ID" =~ ^[0-9]+$ ]]
[[ "$ImageOS" == ubuntu24 && "$ImageVersion" =~ ^[0-9.]+$ ]]
[[ "$APPROVED_PLAN_SHA256" =~ ^[0-9a-f]{64}$ && "$(sha256sum "$manifest" | cut -d ' ' -f1)" == "$APPROVED_PLAN_SHA256" ]]
(cd "$root" && sha256sum --check --strict "$manifest" >/dev/null && test "$(git rev-parse HEAD)" = "$GITHUB_SHA")

out="$RUNNER_TEMP/amd64-commit-diagnostic-evidence"
mkdir -- "$out"
scratch=$(mktemp -d "$RUNNER_TEMP/amd64-commit-dry.XXXXXX")
finish_dry_run() {
  local status=$?
  trap - EXIT
  if ! rm -rf -- "$scratch" 2>/dev/null || [[ -e "$scratch" || -L "$scratch" ]]; then
    echo 'Private diagnostic scratch cleanup failed.' >&2
    exit 1
  fi
  if [[ "$status" == 0 ]]; then
    printf '%s\n' 'Native AMD64 dry-run passed; private scratch removed; no cluster, container, image import, or release acceptance.'
  fi
  exit "$status"
}
trap finish_dry_run EXIT
mkdir -- "$scratch/home" "$scratch/docker" "$scratch/tmp" "$scratch/modcache" "$scratch/gocache"
printf '%s\n' '{"auths":{}}' > "$scratch/docker/config.json"
printf '%s\n' '{"apiVersion":"v1","kind":"Config","clusters":[],"contexts":[],"users":[]}' > "$scratch/kubeconfig"
clean=(/usr/bin/env -i "PATH=$PATH" "HOME=$scratch/home" LC_ALL=C "TMPDIR=$scratch/tmp" "DOCKER_CONFIG=$scratch/docker" "KUBECONFIG=$scratch/kubeconfig" DOCKER_HOST=unix:///var/run/docker.sock)
build=("${clean[@]}" GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1
  "GOMODCACHE=$scratch/modcache" "GOCACHE=$scratch/gocache" GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org)
proof=("${clean[@]}" python3 "$spec/hosted-evidence.py")
[[ "$("${build[@]}" go version)" == 'go version go1.25.5 linux/amd64' ]]
k3d_path=$(command -v k3d)
[[ "$(sha256sum "$k3d_path" | cut -d ' ' -f1)" == 06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0 ]]
[[ "$("${clean[@]}" k3d version)" == $'k3d version v5.9.0\nk3s version v1.35.5-k3s1 (default)' ]]
kubectl_ver=$("${clean[@]}" kubectl version --client=true --output=json | jq -er '.clientVersion | select(.platform=="linux/amd64") | .gitVersion')
docker_ver=$("${clean[@]}" docker version --format '{{.Server.Version}}')
[[ "$kubectl_ver" =~ ^v[0-9][0-9A-Za-z.+_-]*$ && "$docker_ver" =~ ^[0-9][0-9A-Za-z.+_-]*$ ]]
"${proof[@]}" inventory "$scratch/before.json"
"${proof[@]}" registry "$spec/runtime-images.json" "$scratch/registry.json"
/bin/bash "$spec/prepare-source.sh" "$GITHUB_WORKSPACE/lab-base" "$scratch/source"
cd "$scratch/source"
# Module directories must remain writable so this private cache can be removed.
if ! "${build[@]}" go build -mod=readonly -modcacherw -trimpath -buildvcs=false -o "$scratch/mycel-lab-commit-diagnostic" ./cmd/mycel-lab-commit-diagnostic > "$scratch/build.log" 2>&1; then
  echo 'Native diagnostic harness build failed.' >&2
  exit 1
fi
status=0
# No mode input is accepted. The only executable invocation here is dry-run.
"${clean[@]}" "$scratch/mycel-lab-commit-diagnostic" --output "$scratch/dry.json" > "$scratch/dry.log" 2>&1 || status=$?
"${proof[@]}" inventory "$scratch/after.json"
[[ "$status" == 0 ]] || { echo 'Native diagnostic dry-run failed.' >&2; exit 1; }
sha() { sha256sum "$1" | cut -d ' ' -f1; }
jq -n \
  --arg imageOS "$ImageOS" --arg imageVersion "$ImageVersion" --arg run "$GITHUB_RUN_ID" --arg rev "$GITHUB_SHA" \
  --arg plan "$APPROVED_PLAN_SHA256" --arg docker "$docker_ver" --arg kubectl "$kubectl_ver" \
  --arg goSHA "$(sha "$(command -v go)")" --arg k3dSHA "$(sha "$k3d_path")" --arg kubectlSHA "$(sha "$(command -v kubectl)")" \
  --arg workflowSHA "$(sha "$root/.github/workflows/amd64-commit-diagnostic-dry.yml")" \
  --arg harnessSHA "$(sha "$scratch/mycel-lab-commit-diagnostic")" --arg sourceManifestSHA "$(sha "$spec/source-files.sha256")" \
  '{class:"ubuntu-24.04",imageOS:$imageOS,imageVersion:$imageVersion,runId:$run,attempt:1,workflowRevision:$rev,
    planSha256:$plan,workflowFileSha256:$workflowSHA,harnessSha256:$harnessSHA,sourceInventorySha256:$sourceManifestSHA,
    goVersion:"1.25.5",goToolSha256:$goSHA,k3dToolSha256:$k3dSHA,kubectlToolSha256:$kubectlSHA,dockerVersion:$docker,kubectlVersion:$kubectl}' \
  > "$scratch/build.json"
"${proof[@]}" receipt "$scratch/registry.json" "$scratch/before.json" "$scratch/after.json" "$scratch/dry.json" "$scratch/build.json" "$out/receipt.json"
printf 'evidence_safe=true\n' >> "$GITHUB_OUTPUT"
if ! jq -e '.registry.runtimeHelpersVerified' "$out/receipt.json" >/dev/null; then
  echo 'Native dry-run passed; one or more anonymous runtime helper pins could not be verified. Live readiness is blocked.' >&2
  exit 1
fi
