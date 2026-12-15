#!/usr/bin/env python3
"""Offline evidence-contract checks; no Docker, registry, or GitHub calls."""
import copy
import importlib.util
import json
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location("hosted", Path(__file__).with_name("hosted-evidence.py"))
hosted = importlib.util.module_from_spec(spec)
spec.loader.exec_module(hosted)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.run = {"dryRun": True, "hostPlatform": "linux/amd64", "targetPlatform": "linux/amd64", "labStatus": "passed",
                    "verdict": "dry-run", "labArtifactSafetyPassed": True, "runtimeOptionsVerified": True, "releaseAcceptance": False,
                    "scenarioDefinitionSha256": hosted.WORKLOAD, "recordedWorkloadSha256": hosted.DIAGNOSTIC, "imageIndex": hosted.INDEX,
                    "trace": {"started": 0, "active": 0, "dropped": 0, "samples": [], "probes": []}}
        self.inventory = {"nativePlatform": "linux/amd64", "diagnosticResourcesAbsent": True}
        self.runner = {"class": "ubuntu-24.04", "imageOS": "ubuntu24", "imageVersion": "20260101.1.1", "runId": "1", "attempt": 1,
                       "goVersion": "1.25.5", "workflowRevision": "a" * 40, "dockerVersion": "28.5.1", "kubectlVersion": "v1.34.0"}
        for key in ("planSha256", "workflowFileSha256", "harnessSha256", "sourceInventorySha256", "goToolSha256", "k3dToolSha256", "kubectlToolSha256"):
            self.runner[key] = "b" * 64

    def receipt(self, run=None, after=None):
        return hosted.assemble({"runtimeHelpersVerified": False}, self.inventory, after or self.inventory, run or self.run, self.runner)

    def test_only_native_no_op_dry_run_can_produce_a_receipt(self):
        self.runner["mustNotAppearInReceipt"] = "secret-synthetic-data"
        rec = self.receipt()
        self.assertFalse(rec["releaseAcceptance"])
        self.assertFalse(rec["registry"]["runtimeHelpersVerified"])
        self.assertNotIn("secret-synthetic-data", json.dumps(rec))
        for field, wrong in (("hostPlatform", "darwin/arm64"), ("dryRun", False), ("labArtifactSafetyPassed", False), ("releaseAcceptance", True)):
            with self.subTest(field=field), self.assertRaises(hosted.Invalid):
                self.receipt(run={**self.run, field: wrong})
        bad = copy.deepcopy(self.run)
        bad["trace"]["started"] = 1
        with self.assertRaises(hosted.Invalid):
            self.receipt(run=bad)
        with self.assertRaises(hosted.Invalid):
            self.receipt(after={**self.inventory, "dockerImageInventoryHash": "changed"})

    def test_manifest_bytes_and_unique_platform_are_required(self):
        config = "sha256:" + "a" * 64
        mf = json.dumps({"config": {"digest": config}}).encode()
        arch = {"platform": {"os": "linux", "architecture": "amd64"}, "digest": hosted.sha(mf)}
        index = json.dumps({"manifests": [arch]}).encode()
        refs = {"repo@" + hosted.sha(index): index, "repo@" + hosted.sha(mf): mf}
        ans = hosted.manifest_pins(refs.__getitem__, "repo", hosted.sha(index))
        self.assertEqual(ans["config"], config)
        for broken in (lambda _: b"{}", lambda ref: refs[ref] + b"\n"):
            with self.assertRaises(hosted.Invalid):
                hosted.manifest_pins(broken, "repo", hosted.sha(index))
        duplicate = json.dumps({"manifests": [arch, arch]}).encode()
        with self.assertRaises(hosted.Invalid):
            hosted.manifest_pins(lambda _: duplicate, "repo", hosted.sha(duplicate))


if __name__ == "__main__":
    unittest.main()
