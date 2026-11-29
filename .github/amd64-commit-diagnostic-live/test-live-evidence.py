#!/usr/bin/env python3
import copy
import importlib.util
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("live_evidence", HERE / "live-evidence.py")
evidence = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(evidence)
BASELINE = evidence.load(HERE / "verified-dry-receipt.json")
SETTINGS = evidence.load(HERE.parent / "amd64-commit-diagnostic" / "runtime-images.json")


def sample_trace():
    dry = BASELINE["dryRun"]
    report = {k: dry[k] for k in ("hostPlatform", "targetPlatform", "imageIndex", "scenarioDefinitionSha256", "recordedWorkloadSha256")}
    stamp = "2026-11-29T14:18:21.123456789Z"
    report.update(schemaVersion=2, dryRun=False, releaseAcceptance=False, labStatus="not-passed", verdict="inconclusive",
                  phases=None, trace={"epoch": stamp, "started": 1, "active": 0, "dropped": 0, "probeOverflow": 0, "probes": None,
                                      "samples": [{"sequence": 1, "startUs": 0, "budgetInUs": 30000000, "budgetOutUs": 0,
                                                   "durationUs": 30000000, "unresolved": True, "steps": None, "stepOverflow": False,
                                                   "transport": [{"offsetUs": 1000, "client": 1, "method": "commit",
                                                                  "milestone": "grpc-end", "rpc": 1, "sdkAttempt": 1,
                                                                  "result": {"kind": "grpc", "grpcCode": 4}}], "transportOverflow": False,
                                                   "result": {"kind": "context-deadline", "grpcCode": -1}}]},
                  rollingRestartStart=stamp, rollingRestartEnd="0001-01-01T00:00:00Z")
    for field in (evidence.BOOL_KEYS & set(evidence.REPORT_FIELDS)) - report.keys():
        report[field] = False
    for field in set(evidence.REPORT_FIELDS) - report.keys():
        report[field] = 0
    return report


class LiveEvidenceTest(unittest.TestCase):
    def test_sanitized_inconclusive_trace_can_be_retained(self):
        evidence.verify_trace(sample_trace(), BASELINE)

    def test_raw_strings_and_unlisted_fields_are_rejected(self):
        for field, value in (("milestone", "127.0.0.1:39611"), ("payload", "example"), ("transport", "arbitrary text")):
            with self.subTest(field=field), self.assertRaises(evidence.Invalid):
                report = sample_trace()
                report["trace"]["samples"][0]["transport"][0][field] = value
                evidence.verify_trace(report, BASELINE)

    def test_duplicate_and_oversized_fields_are_rejected(self):
        with self.assertRaises(evidence.Invalid):
            json.loads('{"kind":"hidden value","kind":"ok"}', object_pairs_hook=evidence.unique_fields)
        report = sample_trace()
        report["trace"]["samples"][0]["transport"] *= 193
        with self.assertRaises(evidence.Invalid):
            evidence.verify_trace(report, BASELINE)

    def test_mismatched_scope_and_false_success_are_rejected(self):
        for field, value in (("dryRun", True), ("releaseAcceptance", True), ("imageIndex", "unexpected"), ("verdict", "not-observed")):
            with self.subTest(field=field), self.assertRaises(evidence.Invalid):
                report = sample_trace()
                report[field] = value
                evidence.verify_trace(report, BASELINE)

    def test_wrong_preexisting_helper_stops_before_any_pull(self):
        alias = SETTINGS[0]["name"]
        with patch.object(evidence, "docker", side_effect=(alias, json.dumps({"RepoDigests": ["bad"]}))) as docker:
            with self.assertRaisesRegex(evidence.Invalid, "cached-image-index-mismatch"):
                evidence.stage_runtime(BASELINE, SETTINGS, True)
            self.assertEqual([call.args[:2] for call in docker.call_args_list], [("image", "ls"), ("image", "inspect")])

    def test_staging_is_exact_native_pulls_and_only_new_helper_aliases(self):
        baseline = BASELINE["registry"]
        candidate = baseline["daemon"]
        helpers = baseline["runtimeHelpers"]
        aliases = SETTINGS[0]["name"]  # exact pre-existing pinned helper, do not re-tag
        sources = {p["name"] + "@" + p["index"]: p for p in [candidate] + helpers}
        sources.update({entry["name"]: pin for entry, pin in zip(SETTINGS, helpers)})

        def fake_docker(*args, **_):
            if args[:2] == ("image", "ls"):
                return aliases
            if args[:2] == ("image", "inspect"):
                pin = sources[args[-1]]
                return json.dumps({"Id": pin["config"], "RepoDigests": [pin["name"] + "@" + pin["index"]],
                                   "Os": "linux", "Architecture": "amd64", "Config": {"Labels": {
                                       "org.opencontainers.image.source": "https://github.com/MycelDB/mycel",
                                       "org.opencontainers.image.revision": "3c60f943ab0d0cbbb06cda3c35ce8efca1dedd1f",
                                       "io.myceldb.source.dirty": "false",
                                       "io.myceldb.build.context-digest": "6d8f1733a24f2cccfe6234cf8754520d271ada1e52f101e9299dc414e464cbb4"}}})
            return ""

        with patch.object(evidence, "docker", side_effect=fake_docker) as docker:
            evidence.stage_runtime(BASELINE, SETTINGS, True)
            pulls = [call.args for call in docker.call_args_list if call.args[0] == "pull"]
            self.assertEqual(pulls, [("pull", "--platform", "linux/amd64", p["name"] + "@" + p["index"])
                                     for p in [candidate] + helpers[1:]])
            tags = [call.args for call in docker.call_args_list if call.args[:2] == ("image", "tag")]
            self.assertEqual(tags, [("image", "tag", p["name"] + "@" + p["index"], s["name"])
                                    for p, s in zip(helpers[1:], SETTINGS[1:])])
        wrong = copy.deepcopy(SETTINGS)
        wrong[1]["index"] = candidate["index"]
        with self.assertRaisesRegex(evidence.Invalid, "unexpected-helper-pin"):
            evidence.stage_runtime(BASELINE, wrong, True)


def check_previous_report(path):
    # Exercise the actual structural shape without confusing ARM64 data with
    # an AMD64 result. This transformed sample is used only inside this test.
    report = evidence.load(path)
    for k in ("hostPlatform", "targetPlatform", "recordedWorkloadSha256"):
        report[k] = BASELINE["dryRun"][k]
    report.update(schemaVersion=2, releaseAcceptance=False, commitTransportSampleCount=0)
    for sample in report["trace"]["samples"]:
        sample.update(transport=None, transportOverflow=False)
    evidence.verify_trace(report, BASELINE)


if __name__ == "__main__":
    if len(sys.argv) == 2 and not sys.argv[1].startswith("-"):
        check_previous_report(sys.argv.pop())
    unittest.main()
