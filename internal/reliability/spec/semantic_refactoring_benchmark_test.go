package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func TestSemanticRefactoringBenchmarkQualificationManifest(t *testing.T) {
	root := semanticRefactoringBenchmarkRoot(t)
	schema := compileSemanticSchema(t, filepath.Join(root, "semantic-refactoring-qualification-v1.schema.json"))
	instance := readJSONValue(t, filepath.Join(root, "semantic-refactoring-qualification-v1.json"))
	if err := schema.Validate(instance); err != nil {
		t.Fatalf("validate semantic qualification manifest: %v", err)
	}
	manifest := instance.(map[string]any)
	assertQualificationProfiles(t, manifest["profiles"].([]any))
	assertQualificationDatasets(t, manifest["datasets"].([]any))
	assertQualificationProtocol(t, manifest["protocol"].(map[string]any))
	assertNoFloatingQualificationIdentity(t, instance, "manifest")
}

func assertQualificationProfiles(t *testing.T, rawProfiles []any) {
	t.Helper()
	want := []string{"amd64-avx2-engine", "arm64-neon-engine", "linux-correctness-ci", "three-node-distributed"}
	got := make([]string, 0, len(rawProfiles))
	for _, raw := range rawProfiles {
		profile := raw.(map[string]any)
		id := profile["id"].(string)
		got = append(got, id)
		claims := profile["latencyClaimsAllowed"].(bool)
		if claims != (id == "amd64-avx2-engine" || id == "arm64-neon-engine") {
			t.Fatalf("profile %s latencyClaimsAllowed=%v", id, claims)
		}
		if profile["swap"] != "disabled" {
			t.Fatalf("profile %s does not disable swap", id)
		}
	}
	sort.Strings(got)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("qualification profiles = %v, want %v", got, want)
	}
}

func assertQualificationDatasets(t *testing.T, rawDatasets []any) {
	t.Helper()
	wantNames := map[string]bool{
		"exact-vectors-100k-1536-v1":               true,
		"ann-vectors-1m-768-v1":                    true,
		"ann-stress-random-ip-100k-768-v1":         true,
		"ann-stress-random-ip-1m-768-v1":           true,
		"ann-representative-manifold-100k-768-v1":  true,
		"ann-representative-manifold-1m-768-v1":    true,
		"ann-representative-clustered-100k-768-v1": true,
		"ann-representative-clustered-1m-768-v1":   true,
		"lexical-beir-msmarco-subsets-v1":          true,
		"ldbc-sf1-v1":                              true,
		"ldbc-sf10-v1":                             true,
		"generic-portfolio-hybrid-100k-v1":         true,
	}
	seenSeeds := make(map[float64]bool, len(rawDatasets))
	for _, raw := range rawDatasets {
		dataset := raw.(map[string]any)
		name := dataset["name"].(string)
		if !wantNames[name] {
			t.Fatalf("unexpected qualification dataset %q", name)
		}
		delete(wantNames, name)
		seed := dataset["seed"].(float64)
		if seenSeeds[seed] {
			t.Fatalf("duplicate qualification seed %.0f", seed)
		}
		seenSeeds[seed] = true
		identity := dataset["identity"].(map[string]any)
		encoded, err := json.Marshal(identity)
		if err != nil {
			t.Fatalf("encode identity %s: %v", name, err)
		}
		digest := sha256.Sum256(encoded)
		wantDigest := "sha256:" + hex.EncodeToString(digest[:])
		if got := dataset["identityDigest"].(string); got != wantDigest {
			t.Fatalf("dataset %s identity digest = %s, want %s", name, got, wantDigest)
		}
		materialization := dataset["materialization"].(map[string]any)
		if materialization["requireContentSha256InReport"] != true || materialization["requireGeneratorRevisionInReport"] != true {
			t.Fatalf("dataset %s does not require materialized provenance", name)
		}
	}
	if len(wantNames) != 0 {
		t.Fatalf("missing qualification datasets: %v", wantNames)
	}
}

func assertQualificationProtocol(t *testing.T, protocol map[string]any) {
	t.Helper()
	if protocol["warmupSeconds"] != float64(120) || protocol["measurementSeconds"] != float64(600) || protocol["repetitions"] != float64(5) {
		t.Fatalf("qualification timing protocol changed: %+v", protocol)
	}
	provenance := make(map[string]bool)
	for _, value := range protocol["requiredProvenance"].([]any) {
		provenance[value.(string)] = true
	}
	for _, required := range []string{"source_revision", "source_tree", "daemon_image_digest", "daemon_configuration_sha256", "dataset_identity_digest", "dataset_content_sha256", "dataset_seed", "runner_profile", "hardware", "operating_system", "kernel", "go_version", "cache_state"} {
		if !provenance[required] {
			t.Fatalf("qualification protocol is missing provenance %q", required)
		}
	}
}

func assertNoFloatingQualificationIdentity(t *testing.T, value any, path string) {
	t.Helper()
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			assertNoFloatingQualificationIdentity(t, item, path+"."+key)
		}
	case []any:
		for index, item := range typed {
			assertNoFloatingQualificationIdentity(t, item, path+"["+strconv.Itoa(index)+"]")
		}
	case string:
		lower := strings.ToLower(typed)
		if strings.Contains(lower, ":latest") || lower == "main" || lower == "master" || lower == "develop" || lower == "head" {
			t.Fatalf("floating qualification identity at %s: %q", path, typed)
		}
	}
}

func semanticRefactoringBenchmarkRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", "tests", "reliability", "benchmarks"))
	if err != nil {
		t.Fatalf("resolve semantic benchmark root: %v", err)
	}
	return root
}
