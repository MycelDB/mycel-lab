#!/usr/bin/env python3
"""Generate the deterministic semantic-refactoring benchmark qualification manifest."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "tests" / "reliability" / "benchmarks" / "semantic-refactoring-qualification-v1.json"


def digest_identity(identity: dict) -> str:
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def dataset(name: str, kind: str, identity: dict, seed: int) -> dict:
    return {
        "name": name,
        "kind": kind,
        "seed": seed,
        "identity": identity,
        "identityDigest": digest_identity(identity),
        "materialization": {
            "format": identity["format"],
            "requireContentSha256InReport": True,
            "requireGeneratorRevisionInReport": True,
        },
    }


def build() -> dict:
    profiles = [
        {
            "id": "linux-correctness-ci",
            "purpose": "correctness-only",
            "architectures": ["amd64", "arm64"],
            "operatingSystem": "Ubuntu 24.04.3 LTS",
            "kernel": "6.8.0-79-generic",
            "goVersion": "1.25.5",
            "cpuMode": "host",
            "minimumCores": 4,
            "minimumMemoryBytes": 17179869184,
            "storage": {"kind": "local-ssd", "minimumBytes": 107374182400},
            "swap": "disabled",
            "exclusiveRunner": False,
            "latencyClaimsAllowed": False,
        },
        {
            "id": "amd64-avx2-engine",
            "purpose": "controlled-engine-performance",
            "architectures": ["amd64"],
            "operatingSystem": "Ubuntu 24.04.3 LTS",
            "kernel": "6.8.0-79-generic",
            "goVersion": "1.25.5",
            "cpuMode": "host-avx2-required",
            "minimumCores": 16,
            "minimumMemoryBytes": 68719476736,
            "storage": {"kind": "local-nvme", "minimumBytes": 1073741824000},
            "swap": "disabled",
            "exclusiveRunner": True,
            "latencyClaimsAllowed": True,
        },
        {
            "id": "arm64-neon-engine",
            "purpose": "controlled-engine-performance",
            "architectures": ["arm64"],
            "operatingSystem": "Ubuntu 24.04.3 LTS",
            "kernel": "6.8.0-79-generic",
            "goVersion": "1.25.5",
            "cpuMode": "host-neon-required",
            "minimumCores": 16,
            "minimumMemoryBytes": 68719476736,
            "storage": {"kind": "local-nvme", "minimumBytes": 1073741824000},
            "swap": "disabled",
            "exclusiveRunner": True,
            "latencyClaimsAllowed": True,
        },
        {
            "id": "three-node-distributed",
            "purpose": "distributed-correctness-and-performance",
            "architectures": ["amd64"],
            "operatingSystem": "Ubuntu 24.04.3 LTS",
            "kernel": "6.8.0-79-generic",
            "goVersion": "1.25.5",
            "cpuMode": "host",
            "nodes": 3,
            "minimumCoresPerNode": 8,
            "minimumMemoryBytesPerNode": 34359738368,
            "storage": {"kind": "local-ssd", "minimumBytesPerNode": 268435456000},
            "minimumNetworkBitsPerSecond": 10000000000,
            "swap": "disabled",
            "exclusiveRunner": True,
            "latencyClaimsAllowed": False,
        },
    ]

    datasets = [
        dataset("exact-vectors-100k-1536-v1", "exact-vector", {
            "format": "myceldb.synthetic.float32-le.v1",
            "generator": "xoshiro256starstar-float32-v1",
            "vectors": 100000,
            "dimensions": 1536,
            "normalization": "NONE",
            "metrics": ["INNER_PRODUCT", "COSINE", "SQUARED_L2"],
            "queries": 1000,
        }, 9042001),
        dataset("ann-vectors-1m-768-v1", "ann-vector", {
            "format": "myceldb.synthetic.float32-le.v1",
            "generator": "xoshiro256starstar-float32-v1",
            "vectors": 1000000,
            "dimensions": 768,
            "normalization": "UNIT_L2",
            "metric": "COSINE",
            "queries": 10000,
            "filterSelectivities": [0.001, 0.01, 0.1, 1],
            "groundTruth": "canonical-exhaustive-top100-v1",
        }, 9042002),
        dataset("ann-stress-random-ip-100k-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "STRESS",
            "scale": "TUNING",
            "generator": "random-inner-product-v1",
            "datasetSeed": "0x6a09e667f3bcc909",
            "querySeed": "0xbb67ae8584caa73b",
            "vectors": 100000,
            "dimensions": 768,
            "metric": "INNER_PRODUCT",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "b68ce6d28d9761ef0accb1a1967e1a467415ba83bdfe48354e3fc74ab6ff765b",
            "groundTruthSHA256": "3481c0697ed24178bc649eb26c7bb1a09139ef40823fdc94243ad42f525ef549",
        }, 9042101),
        dataset("ann-stress-random-ip-1m-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "STRESS",
            "scale": "RELEASE",
            "generator": "random-inner-product-v1",
            "datasetSeed": "0x6a09e667f3bcc909",
            "querySeed": "0xbb67ae8584caa73b",
            "vectors": 1000000,
            "dimensions": 768,
            "metric": "INNER_PRODUCT",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "72f0be8a81c7daf39449492b5f7e9121d3af1693c987068e934d11f301dfbd47",
            "groundTruthSHA256": "c94ce0d22b1a0d722d7672295017c6eacef60e20c55f83ecfaf13bd37d81d3ae",
        }, 9042102),
        dataset("ann-representative-manifold-100k-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "REPRESENTATIVE",
            "scale": "TUNING",
            "generator": "normalized-manifold-v1",
            "datasetSeed": "0x510e527fade682d1",
            "querySeed": "0x9b05688c2b3e6c1f",
            "vectors": 100000,
            "dimensions": 768,
            "metric": "COSINE",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "818b7ec304ac8aa55a5ec52c83b0a07ad19e4b10450ac971026ae56ad4bdf5a6",
            "groundTruthSHA256": "0a72c59e53bc564433dada9137b5dbf2be0228584eb9e8b32eaa50b9479f590b",
        }, 9042103),
        dataset("ann-representative-manifold-1m-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "REPRESENTATIVE",
            "scale": "RELEASE",
            "generator": "normalized-manifold-v1",
            "datasetSeed": "0x510e527fade682d1",
            "querySeed": "0x9b05688c2b3e6c1f",
            "vectors": 1000000,
            "dimensions": 768,
            "metric": "COSINE",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "7779c3ae03d51137530722681e286798af650050162617966c6eea43af775daf",
            "groundTruthSHA256": "1e9544f6cfda1361a0131caf1413fd0b36b4ff06f73e4802015f2437b7ec3604",
        }, 9042104),
        dataset("ann-representative-clustered-100k-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "REPRESENTATIVE",
            "scale": "TUNING",
            "generator": "clustered-semantic-v1",
            "datasetSeed": "0x1f83d9abfb41bd6b",
            "querySeed": "0x5be0cd19137e2179",
            "vectors": 100000,
            "dimensions": 768,
            "metric": "COSINE",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "a556945583321763c32598416d0235555593e7a4f9e57294d5b40e13983874c8",
            "groundTruthSHA256": "fd0354a680f850804bf094a3a783f3ff9f5dc4c3f285e0485f352617ec344eb9",
        }, 9042105),
        dataset("ann-representative-clustered-1m-768-v1", "ann-vector", {
            "format": "myceldb.ann-qualification.v1",
            "contractId": "myceldb-ann-qualification-v1",
            "class": "REPRESENTATIVE",
            "scale": "RELEASE",
            "generator": "clustered-semantic-v1",
            "datasetSeed": "0x1f83d9abfb41bd6b",
            "querySeed": "0x5be0cd19137e2179",
            "vectors": 1000000,
            "dimensions": 768,
            "metric": "COSINE",
            "queries": 100,
            "topK": [1, 10, 100],
            "filterSelectivityBasisPoints": [10000, 1000, 100, 10],
            "datasetSHA256": "1e3dfc20dadcb1365b21724b6b03eb497b86236fbc3ebd4c354a5f5a1a39c88f",
            "groundTruthSHA256": "a3dd2349738aabbf6007e48da9b4e415b2db7c8b1012143765a8c1d7d46c73cf",
        }, 9042106),
        dataset("lexical-beir-msmarco-subsets-v1", "lexical", {
            "format": "myceldb.lexical-jsonl.v1",
            "source": "BEIR-2.0.0-and-MS-MARCO-passage-v1",
            "selection": "sha256-order-first-100000-documents-and-10000-queries-v1",
            "documents": 100000,
            "queries": 10000,
            "languages": ["en"],
            "expected": "canonical-bm25-bm25f-boolean-phrase-v1",
        }, 9042003),
        dataset("ldbc-sf1-v1", "graph", {
            "format": "ldbc-snb-bi-csv-v1",
            "generator": "ldbc_snb_datagen_hadoop-0.5.0",
            "scaleFactor": 1,
            "expected": "ldbc-snb-bi-reference-results-v1",
        }, 9042004),
        dataset("ldbc-sf10-v1", "graph", {
            "format": "ldbc-snb-bi-csv-v1",
            "generator": "ldbc_snb_datagen_hadoop-0.5.0",
            "scaleFactor": 10,
            "expected": "ldbc-snb-bi-reference-results-v1",
        }, 9042005),
        dataset("generic-portfolio-hybrid-100k-v1", "hybrid", {
            "format": "myceldb.synthetic.hybrid-jsonl-f32.v1",
            "generator": "generic-portfolio-hybrid-v1",
            "entities": 100000,
            "vectorDimensions": 1536,
            "languages": ["en", "fr", "es", "de", "ja"],
            "rareEventRate": 0.001,
            "aclPopulations": ["public", "team-a", "team-b"],
            "expected": "canonical-weighted-rrf-graph-filter-v1",
        }, 9042006),
    ]

    return {
        "$schema": "./semantic-refactoring-qualification-v1.schema.json",
        "apiVersion": "myceldb.io/semantic-refactoring-qualification/v1",
        "kind": "SemanticRefactoringQualification",
        "designBaseline": "2.0",
        "profiles": profiles,
        "datasets": datasets,
        "protocol": {
            "cacheStates": ["cold", "warm"],
            "concurrency": [1, 8, 32],
            "warmupSeconds": 120,
            "measurementSeconds": 600,
            "repetitions": 5,
            "reportPercentiles": [50, 95, 99],
            "requiredProvenance": [
                "source_revision",
                "source_tree",
                "api_revision",
                "sdk_revision",
                "daemon_image_digest",
                "daemon_configuration_sha256",
                "dataset_identity_digest",
                "dataset_content_sha256",
                "dataset_seed",
                "runner_profile",
                "hardware",
                "operating_system",
                "kernel",
                "go_version",
                "cache_state"
            ],
        },
        "gates": {
            "exactReferenceCorrectness": 1.0,
            "snapshotCompletenessCorrectness": 1.0,
            "securityExclusionCorrectness": 1.0,
            "minimumAnnRecallAt10": 0.95,
            "warmP95Milliseconds": {
                "lexical": 20,
                "exactVector": 50,
                "annDiscovery": 50,
                "hybridAfterEmbedding": 200
            },
            "relativeRegression": {
                "confirmedComparisons": 2,
                "latencyOrThroughputPercent": 10,
                "memoryOrStoragePercent": 15,
                "latencyNoiseFloorMilliseconds": 2
            }
        }
    }


def encoded() -> str:
    return json.dumps(build(), indent=2) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    expected = encoded()
    if args.check:
        actual = OUTPUT.read_text(encoding="utf-8")
        if actual != expected:
            raise SystemExit("semantic benchmark manifest is stale")
        print("semantic benchmark qualification manifest is current")
        return
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(expected, encoding="utf-8")
    print(f"wrote {OUTPUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
