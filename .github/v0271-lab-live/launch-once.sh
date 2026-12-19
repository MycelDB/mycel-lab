#!/usr/bin/env bash
set -euo pipefail
umask 077

[[ "$RUNNER_ENVIRONMENT/$RUNNER_OS/$RUNNER_ARCH" == github-hosted/Linux/X64 ]]
[[ $(uname -sm) == 'Linux x86_64' ]]
[[ "$GITHUB_REPOSITORY/$GITHUB_REF/$GITHUB_EVENT_NAME/$GITHUB_RUN_ATTEMPT" == MycelDB/mycel-lab/refs/heads/qualification/v0.27.1-a666ca6-lab-live/push/1 ]]
jq -e '.created and (.deleted | not) and (.forced | not)' "$GITHUB_EVENT_PATH" > /dev/null
[[ $(git -C control rev-parse HEAD) == "$GITHUB_SHA" ]]

controls="$PWD/control/.github/v0271-lab-live"
locked=da2c1f021c4f6d3dd959d6ceb7e129bb0a7c5fe512a1e4afd9830e690c8facc3
out="$RUNNER_TEMP/live-evidence"
owned="$RUNNER_TEMP/v0271-live-private"
lab="$RUNNER_TEMP/bin/mycel-lab"
[[ -d "$out" && ! -L "$out" && -O "$out" ]]
[[ -z $(ls -A "$out" | grep -vE '^(sources\.txt|harness-buildinfo\.txt|harness\.sha256|live-control-SHA256SUMS)$' || true) ]]
mkdir -m 700 "$owned" "$owned/home" "$owned/docker"
exec 9>"$owned/run.lock"
flock -n 9
printf '{}\n' > "$owned/docker/config.json"
printf 'apiVersion: v1\nkind: Config\nclusters: []\ncontexts: []\nusers: []\n' > "$owned/kubeconfig"
install -m 600 "$controls/qualification-bundle.yaml" "$PWD/qualification-bundle.yaml"
printf '%s  %s\n' "$locked" "$PWD/qualification-bundle.yaml" | sha256sum --check --strict
printf '%s  %s\n' 96c378e1ee2299d1d61696fd025916ff507718a4d5eaec73ad4f38e5b3793b55 "$lab" | sha256sum --check --strict
jq -e --arg sha "$locked" --arg image "$DAEMON_IMAGE" '
  .bundleSHA256 == $sha and .daemonImage == $image and .state == "DryRunPassed" and .liveExecuted == false and .candidateNumbering == "unnumbered"
' "$controls/dry-verdict.json" >/dev/null

# Nothing from the agent laptop or Actions authentication is inherited by Lab.
clean=(env -i "PATH=$PATH" "HOME=$owned/home" "TMPDIR=$owned" LANG=C.UTF-8
       DOCKER_HOST=unix:///var/run/docker.sock "DOCKER_CONFIG=$owned/docker"
       "KUBECONFIG=$owned/kubeconfig" "MINIO_IMAGE=$MINIO_IMAGE" "MINIO_MC_IMAGE=$MINIO_MC_IMAGE")
cmd() { "${clean[@]}" "$@"; }
[[ -S /var/run/docker.sock ]]
[[ $(cmd docker info --format '{{.Name}}') == "$(hostname)" ]]
[[ $(cmd docker version --format '{{.Server.Os}}/{{.Server.Arch}}') == linux/amd64 ]]
case "$(cmd docker info --format '{{.OSType}}/{{.Architecture}}')" in
    linux/x86_64|linux/amd64) ;;
    *) printf '%s\n' 'Docker runtime is not native Linux AMD64' >&2; exit 1 ;;
esac
engine() {
    local label=$1
    cmd docker ps -aq --no-trunc | LC_ALL=C sort > "$out/$label-containers.txt"
    cmd docker volume ls -q | LC_ALL=C sort > "$out/$label-volumes.txt"
    cmd docker network ls --no-trunc --format '{{.Name}} {{.ID}}' | LC_ALL=C sort > "$out/$label-networks.txt"
    cmd docker image ls -aq --no-trunc | LC_ALL=C sort -u > "$out/$label-images.txt"
    cmd k3d cluster list -o json | jq -ce 'if . == null or . == [] then [] else error("k3d cluster present") end' > "$out/$label-k3d.json"
    cmd kubectl config get-contexts -o name > "$out/$label-kube-contexts.txt"
}
no_workloads() {
    local label=$1
    test ! -s "$out/$label-containers.txt"
    test ! -s "$out/$label-volumes.txt"
    test ! -s "$out/$label-kube-contexts.txt"
    printf 'bridge\nhost\nnone\n' | cmp - <(cut -d' ' -f1 "$out/$label-networks.txt")
}
ports_available() {
    python3 -IB - <<'PY'
import socket
from contextlib import ExitStack
with ExitStack() as sockets:
    for base in (19091, 29191, 39191):
        for port in range(base, base + 3):
            for family, addr in [(socket.AF_INET, '0.0.0.0'), (socket.AF_INET6, '::')]:
                sock = sockets.enter_context(socket.socket(family, socket.SOCK_STREAM))
                if family == socket.AF_INET6:
                    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                sock.bind((addr, port))
PY
}
engine before
no_workloads before
ports_available

# The bundle validator rechecks exact tool binaries/version output, source
# trees, workflow/runtime files and anonymous image provenance before use.
cmd "$lab" release-bundle validate "$PWD/qualification-bundle.yaml" > "$out/live-bundle-preflight.json"
jq -e --arg sha "$locked" '.ok and .bundleSHA256 == $sha and .lifecycle.phase == "qualification" and .lifecycle.candidateNumbering == "unnumbered"' "$out/live-bundle-preflight.json" >/dev/null

# Capture running k3d image provenance against immutable host metadata. As in
# the protected gate, pull only the three pinned public refs on this VM. The
# cluster itself still uses the bundle's node-pull policy, not host import.
for image in "$DAEMON_IMAGE" "$MINIO_IMAGE" "$MINIO_MC_IMAGE"; do
    cmd docker pull "$image"
    [[ $(cmd docker image inspect "$image" --format '{{.Os}}/{{.Architecture}}') == linux/amd64 ]]
    [[ $(cmd docker image inspect "$image" --format '{{index .Config.Labels "io.myceldb.source.dirty"}}') == false ]]
done
[[ $(cmd docker image inspect "$DAEMON_IMAGE" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}') == "$DAEMON_REF" ]]
engine admitted
no_workloads admitted
cmp "$out/before-networks.txt" "$out/admitted-networks.txt"
test -z "$(LC_ALL=C comm -23 "$out/before-images.txt" "$out/admitted-images.txt")"
ports_available

jq -n --arg sha "$locked" --arg ref "$GITHUB_SHA" --arg run "$GITHUB_RUN_ID" --arg image "$DAEMON_IMAGE" \
  '{scope:"credential-free-qualification", consumption:"one-shot", qualificationBundleSHA256:$sha,
    controlCommit:$ref, runId:$run, daemonImage:$image, nativePlatform:"linux/amd64", freshOwnedHost:true}' \
  > "$out/live-admission.json"
cp "$PWD/qualification-bundle.yaml" "$out/qualification-bundle.yaml"
( set -o noclobber; printf '%s\n' "$GITHUB_RUN_ID $locked" > "$owned/live-invoked" )

# One canonical suite invocation, no fallback or retry. The canonical suite
# stops on failure and performs only its own bounded, attributable teardown.
status=0
( cd mycel-lab; cmd "$lab" run suite cluster-release-gate --confirm-destructive \
    --release-bundle ../qualification-bundle.yaml --artifact-root "$out" ) || status=$?
printf '%s\n' "$status" > "$out/live-exit-code.txt"
# Only inspect after failure; never delete independently or prune anything.
engine after
no_workloads after
cmp "$out/before-networks.txt" "$out/after-networks.txt"
test -z "$(LC_ALL=C comm -23 "$out/before-images.txt" "$out/after-images.txt")"
ports_available
if (( status != 0 )); then exit "$status"; fi
python3 -IB "$controls/verify-live.py" "$out" "$controls/dry-verdict.json" > "$out/live-verdict.json"
