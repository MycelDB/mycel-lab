#!/usr/bin/env python3
"""Bounded checkout-only evidence for the native hosted dry run."""
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

CANDIDATE = "docker.io/myceldb/mycel"
INDEX = "sha256:870cf59f3fefd461b26d4af682ee364a496f8612ddee9756c1e9adef2bb0b1e8"
MANIFEST = "sha256:132ec91bb7fecf4e95f82e8a29d361acf102d1d547aca74e8a0a6f82405eaba6"
CONFIG = "sha256:69fa2ed4f5ceda6f900aadf17bddf1d9907d5fa5949fc124c9bb55cff4fa247e"
WORKLOAD = "8d0137eecb8929e7834aa7f32dbaa7c69add88270b7bb4325e2bf66587bb5332"
DIAGNOSTIC = "ceb7d810b16387f4886371056a6335cd99a465055963d7f5d3c31c2a7ea9e9bf"
PORTS = (39611, 39612, 39613, 39619)


class Invalid(Exception):
    pass


def require(ok, why):
    if not ok:
        raise Invalid(why)


def read(*args, timeout=15):
    return subprocess.run(args, check=True, capture_output=True, timeout=timeout).stdout


def sha(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value) is not None


def manifest_pins(fetch, name, index):
    raw = fetch(f"{name}@{index}")
    require(sha(raw) == index, "oci-index-bytes-mismatch")
    platform = [x["digest"] for x in json.loads(raw)["manifests"]
                if x.get("platform", {}).get("os") == "linux" and x["platform"].get("architecture") == "amd64"]
    require(len(platform) == 1 and digest(platform[0]), "unique-amd64-manifest-missing")
    raw = fetch(f"{name}@{platform[0]}")
    require(sha(raw) == platform[0], "oci-manifest-bytes-mismatch")
    config = json.loads(raw)["config"]["digest"]
    require(digest(config), "native-config-digest-unavailable")
    return {"name": name, "index": index, "manifest": platform[0], "config": config}


def registry(settings):
    plugin = read("docker", "info", "--format", '{{range .ClientInfo.Plugins}}{{if eq .Name "buildx"}}{{.Path}}{{end}}{{end}}').decode().strip()
    require(plugin.startswith("/") and os.access(plugin, os.X_OK), "buildx-plugin-unavailable")
    fetch = lambda ref: read(plugin, "imagetools", "inspect", "--raw", ref, timeout=45)
    daemon = manifest_pins(fetch, CANDIDATE, INDEX)
    require(daemon["manifest"] == MANIFEST and daemon["config"] == CONFIG, "candidate-native-config-mismatch")
    helpers = []
    for setting in json.loads(settings.read_text()):
        name, index = setting["name"].rsplit(":", 1)[0], setting["index"]
        try:
            pinned = manifest_pins(fetch, name, index)
            helpers.append({**pinned, "verified": True})
        except (Invalid, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            helpers.append({"name": name, "index": index, "verified": False})
    return {"daemon": daemon, "anonymous": True, "runtimeHelpersVerified": len(helpers) == 3 and all(h["verified"] for h in helpers), "runtimeHelpers": helpers}


def inventory():
    arch = read("docker", "info", "--format", "{{.OSType}}/{{.Architecture}}").strip()
    require(arch == b"linux/x86_64", "not-native-amd64-docker")
    require(not read("docker", "ps", "-aq").strip(), "docker-containers-present")
    require(not read("docker", "volume", "ls", "-q").strip(), "docker-volumes-present")
    networks = read("docker", "network", "ls", "--format", "{{.Name}}").decode().splitlines()
    require(sorted(networks) == ["bridge", "host", "none"], "extra-docker-networks-present")
    require(json.loads(read("k3d", "cluster", "list", "-o", "json")) == [], "k3d-inventory-not-empty")
    for line in read("ss", "-H", "-ltn").decode().splitlines():
        columns = line.split()
        require(len(columns) >= 5 and columns[3].rsplit(":", 1)[-1] not in {str(p) for p in PORTS}, "reserved-port-unavailable")
    images = sorted(read("docker", "image", "ls", "-a", "--no-trunc", "--format", "{{.Repository}}:{{.Tag}}@{{.Digest}} {{.ID}}").splitlines())
    engine = read("docker", "info", "--format", "{{.ID}}").strip()
    require(engine, "docker-engine-identity-unavailable")
    return {"nativePlatform": "linux/amd64", "dockerEngineHash": sha(engine), "dockerImageInventoryHash": sha(b"\n".join(images)),
            "ports": PORTS, "diagnosticResourcesAbsent": True}


def bounded_label(label, pattern):
    require(isinstance(label, str) and re.fullmatch(pattern, label), "missing-or-invalid-runner-identity")
    return label


def assemble(registry_report, before, after, run, build):
    require(before == after and before.get("diagnosticResourcesAbsent") is True, "dry-run-inventory-changed")
    expected = {"dryRun": True, "hostPlatform": "linux/amd64", "targetPlatform": "linux/amd64", "labStatus": "passed", "verdict": "dry-run",
                "labArtifactSafetyPassed": True, "runtimeOptionsVerified": True, "releaseAcceptance": False,
                "scenarioDefinitionSha256": WORKLOAD, "recordedWorkloadSha256": DIAGNOSTIC,
                "imageIndex": INDEX}
    for key, value in expected.items():
        require(type(run.get(key)) is type(value) and run[key] == value, "native-dry-run-incomplete")
    trace = run["trace"]
    require(trace["started"] == trace["active"] == trace["dropped"] == 0 and trace["samples"] == trace["probes"] == [], "dry-run-ran-actors")
    require(build.get("attempt") == 1 and build.get("class") == "ubuntu-24.04" and build.get("imageOS") == "ubuntu24" and build.get("goVersion") == "1.25.5", "wrong-runner-class-or-attempt")
    runner = {"attempt": 1, "class": "ubuntu-24.04", "imageOS": "ubuntu24", "goVersion": "1.25.5"}
    for key, pattern in {"imageVersion": r"[0-9.]+", "runId": r"[0-9]+", "workflowRevision": r"[0-9a-f]{40}",
                         "dockerVersion": r"[0-9][0-9A-Za-z.+_-]*", "kubectlVersion": r"v[0-9][0-9A-Za-z.+_-]*"}.items():
        runner[key] = bounded_label(build.get(key), pattern)
    for key in ("planSha256", "workflowFileSha256", "harnessSha256", "sourceInventorySha256", "goToolSha256", "k3dToolSha256", "kubectlToolSha256"):
        runner[key] = bounded_label(build.get(key), r"[0-9a-f]{64}")
    return {"schemaVersion": 1, "scope": "github-native-amd64-commit-diagnostic-dry-run", "releaseAcceptance": False,
            "runner": runner, "dryRun": expected, "actorOperations": 0, "isolation": before,
            "isolationUnchanged": True, "registry": registry_report}


def load(path):
    return json.loads(path.read_text())


def main():
    mode, *args = sys.argv[1:]
    if mode == "inventory":
        report = inventory()
    elif mode == "registry":
        report = registry(Path(args[0]))
    elif mode == "receipt":
        report = assemble(*(load(Path(arg)) for arg in args[:-1]))
    else:
        raise Invalid("unknown-evidence-mode")
    with Path(args[-1]).open("x") as handle:
        json.dump(report, handle, indent=2, sort_keys=True)
        handle.write("\n")


if __name__ == "__main__":
    try:
        main()
    except Invalid as e:
        sys.exit("Hosted dry-run evidence blocked: " + str(e))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, subprocess.SubprocessError):
        sys.exit("Hosted dry-run evidence blocked: required read-only observation unavailable")
