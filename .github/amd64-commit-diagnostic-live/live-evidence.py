#!/usr/bin/env python3
"""Pinned ephemeral image-cache checks and content-free trace verification."""
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

MAX_TRACE_BYTES = 64 * 1024 * 1024


class Invalid(Exception):
    pass


def require(ok, reason):
    if not ok:
        raise Invalid(reason)


def docker(*args, timeout=20):
    return subprocess.run(["docker", *args], check=True, capture_output=True, timeout=timeout).stdout.decode().strip()


def inspect_image(ref, pins, candidate=False):
    raw = json.loads(docker("image", "inspect", "--format", "{{json .}}", ref))
    digests = set(raw.get("RepoDigests") or [])
    name = pins["name"]
    short = name.removeprefix("docker.io/")
    require(any(n + "@" + pins["index"] in digests for n in (name, short)), "cached-image-index-mismatch")
    require(raw["Os"] == "linux" and raw["Architecture"] == "amd64" and raw["Id"] in (pins["config"], pins["index"]), "cached-native-image-mismatch")
    if candidate:
        labels = raw["Config"]["Labels"]
        expected = {"org.opencontainers.image.source": "https://github.com/MycelDB/mycel",
                    "org.opencontainers.image.revision": "3c60f943ab0d0cbbb06cda3c35ce8efca1dedd1f",
                    "io.myceldb.source.dirty": "false",
                    "io.myceldb.build.context-digest": "6d8f1733a24f2cccfe6234cf8754520d271ada1e52f101e9299dc414e464cbb4"}
        require(all(labels.get(k) == v for k, v in expected.items()), "cached-daemon-source-mismatch")


def capacity(scratch):
    mem, cpus = docker("info", "--format", "{{.MemTotal}} {{.NCPU}}").split()
    require(int(mem) >= 7 * (1 << 30) and int(cpus) >= 2, "insufficient-native-engine-headroom")
    require(all(shutil.disk_usage(p).free >= 12 * (1 << 30) for p in ("/", "/var/lib/docker", scratch)), "insufficient-native-disk-headroom")


def stage_runtime(baseline, settings, stage):
    # Only the three reviewed helper aliases may be created locally. Existing
    # aliases are checked first and never overwritten, even on this runner.
    registry = baseline["registry"]
    helpers = {p["name"]: p for p in registry["runtimeHelpers"]}
    require(len(settings) == len(helpers) == 3 and registry["runtimeHelpersVerified"] is True, "missing-verified-helper-baseline")
    aliases = {}
    for entry in settings:
        alias = entry["name"]
        repo = alias.rsplit(":", 1)[0]
        require(repo in helpers and helpers[repo]["index"] == entry["index"], "unexpected-helper-pin")
        aliases[alias] = helpers[repo]
    require(len(aliases) == 3, "duplicate-helper-alias")
    present = {tag.removeprefix("docker.io/") for tag in docker("image", "ls", "--format", "{{.Repository}}:{{.Tag}}").splitlines()}
    for alias, pins in aliases.items():
        if alias in present or not stage:
            inspect_image(alias, pins)
    candidate = registry["daemon"]
    ref = candidate["name"] + "@" + candidate["index"]
    if stage:
        docker("pull", "--platform", "linux/amd64", ref, timeout=180)
        for alias, pins in aliases.items():
            if alias not in present:
                pinned = pins["name"] + "@" + pins["index"]
                docker("pull", "--platform", "linux/amd64", pinned, timeout=180)
                inspect_image(pinned, pins)
                docker("image", "tag", pinned, alias)
    inspect_image(ref, candidate, candidate=True)
    for alias, pins in aliases.items():
        inspect_image(alias, pins)


REPORT_FIELDS = """
    schemaVersion hostPlatform targetPlatform releaseAcceptance commitTransportSampleCount scenarioDefinitionSha256 recordedWorkloadSha256
    runtimeOptionsVerified imageIndex dryRun labStatus verdict labArtifactSafetyPassed cleanupVerified clusterHealthy requiredAssertionsPassed
    runtimeImageVerified oracleUnresolvedCommits acknowledgedCommits deadlineFingerprintMatches rollingOperations rollingCommitRPCs
    rollingRestartStart rollingRestartEnd committedEventMatches probeCoverageComplete phases trace
""".split()
OBJECT_FIELDS = {
    "": (REPORT_FIELDS, ()),
    "phases": ("name startedAt finishedAt".split(), ()),
    "trace": ("epoch started active dropped samples probeOverflow probes".split(), ()),
    "samples": ("sequence startUs budgetInUs budgetOutUs durationUs unresolved result stepOverflow steps transport transportOverflow".split(), ()),
    "steps": ("stage startUs durationUs remainingInUs remainingOutUs result".split(), ()),
    "result": ("kind grpcCode".split(), ()),
    "transport": ("offsetUs client milestone".split(), "connection rpc sdkAttempt method result".split()),
    "probes": ("sequence outcome checks".split(), ()),
    "checks": ("outcome result messages".split(), ()),
}
TRACE_LABELS = frozenset("""
    linux/amd64 passed not-passed inconclusive not-observed deadline-fingerprint-observed other-unresolved-observed
    bootstrap-and-write rolling-restart post-restart-validation ok context-deadline context-canceled grpc local-error
    dial-or-login session-open begin stage commit-window commit-rpc transaction-close session-close
    login refresh commit grpc-begin delayed-pick-complete out-header out-message in-header in-message in-trailer grpc-end transport-visible transport-ended
    identity-or-scope-unavailable committed-event-match login-failed stream-start-failed scan-limit stream-ended retained-history-gap
""".split()) | {""}
TIME_KEYS = frozenset(("rollingRestartStart", "rollingRestartEnd", "startedAt", "finishedAt", "epoch"))
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z")
LIST_BOUNDS = {"samples": 4096, "steps": 24, "transport": 192, "probes": 8, "checks": 3, "phases": 3}
STRING_KEYS = frozenset("hostPlatform targetPlatform imageIndex scenarioDefinitionSha256 recordedWorkloadSha256 labStatus verdict name kind stage method milestone outcome".split()) | TIME_KEYS
BOOL_KEYS = frozenset("releaseAcceptance runtimeOptionsVerified dryRun labArtifactSafetyPassed cleanupVerified clusterHealthy requiredAssertionsPassed runtimeImageVerified probeCoverageComplete unresolved stepOverflow transportOverflow".split())


def verify_trace(report, baseline):
    dry = baseline["dryRun"]
    require(type(report) is dict, "invalid-diagnostic-report")
    pinned = {k: dry[k] for k in ("hostPlatform", "targetPlatform", "imageIndex", "scenarioDefinitionSha256", "recordedWorkloadSha256")}
    require(all(report.get(k) == expected for k, expected in pinned.items() if k != "recordedWorkloadSha256"), "unexpected-live-trace-identity")
    require(report.get("recordedWorkloadSha256") in ("", pinned["recordedWorkloadSha256"]), "unexpected-recorded-workload-identity")
    require(report.get("schemaVersion") == 2 and report.get("dryRun") is False and report.get("releaseAcceptance") is False, "invalid-diagnostic-scope")
    require(report.get("verdict") in ("inconclusive", "not-observed", "deadline-fingerprint-observed", "other-unresolved-observed"), "invalid-diagnostic-verdict")

    def verify(key, val, is_element=False):
        if key in LIST_BOUNDS and not is_element:
            if val is None:  # Go marshals an empty nil slice as null.
                return
            require(type(val) is list and len(val) <= LIST_BOUNDS[key], "trace-list-exceeds-bound")
            for value in val:
                verify(key, value, is_element=True)
        elif key in OBJECT_FIELDS:
            required, optional = OBJECT_FIELDS[key]
            require(type(val) is dict and set(required) <= val.keys() <= set(required) | set(optional), "unexpected-trace-object-fields")
            for name, value in val.items():
                verify(name, value)
        elif key in STRING_KEYS:
            require(type(val) is str, "unexpected-trace-string-type")
            if key in TIME_KEYS:
                require(TIMESTAMP.fullmatch(val), "unexpected-trace-time")
            else:
                require(val in TRACE_LABELS or val == pinned.get(key), "unexpected-trace-string")
        elif key in BOOL_KEYS:
            require(type(val) is bool, "unexpected-trace-boolean-type")
        else:
            require(type(val) is int and -1 <= val <= 1000000000000, "unexpected-trace-number")

    verify("", report)
    if report["verdict"] != "inconclusive":
        require(report["labStatus"] == "passed" and report["recordedWorkloadSha256"] == pinned["recordedWorkloadSha256"] and
                all(report[k] is True for k in ("runtimeOptionsVerified", "labArtifactSafetyPassed", "cleanupVerified", "clusterHealthy",
                                               "requiredAssertionsPassed", "runtimeImageVerified", "probeCoverageComplete")) and
                report["rollingCommitRPCs"] > 0 and report["trace"]["started"] == len(report["trace"]["samples"]) and
                report["trace"]["active"] == report["trace"]["dropped"] == 0, "live-verdict-with-incomplete-evidence")


def unique_fields(pairs):
    result = dict(pairs)
    require(len(pairs) == len(result), "duplicate-json-field")
    return result


def load(path):
    return json.loads(Path(path).read_text(), object_pairs_hook=unique_fields)


def main():
    mode, baseline_path, *args = sys.argv[1:]
    baseline = load(baseline_path)
    if mode == "capacity":
        capacity(args[0])
    elif mode in ("stage", "verify"):
        stage_runtime(baseline, load(args[0]), mode == "stage")
    elif mode == "trace":
        p = Path(args[0]); data = p.read_bytes() if p.stat().st_size <= MAX_TRACE_BYTES else b""
        require(data, "trace-empty-or-too-large")
        verify_trace(json.loads(data, object_pairs_hook=unique_fields), baseline)
    else:
        raise Invalid("unknown-live-evidence-mode")


if __name__ == "__main__":
    try:
        main()
    except Invalid as e:
        sys.exit("Hosted diagnostic verification failed: " + str(e))
    except (OSError, TypeError, KeyError, AttributeError, ValueError, RecursionError, subprocess.SubprocessError):
        sys.exit("Hosted diagnostic verification failed: bounded observation unavailable")
