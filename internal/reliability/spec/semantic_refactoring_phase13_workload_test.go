package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type phase13WorkloadFixture struct {
	Contract  string `json:"contract"`
	Phase     int    `json:"phase"`
	Seed      int64  `json:"seed"`
	Reference struct {
		Repository string `json:"repository"`
		Path       string `json:"path"`
		SHA256     string `json:"sha256"`
	} `json:"reference"`
	Datasets []struct {
		ID             string `json:"id"`
		Generator      string `json:"generator"`
		Seed           int64  `json:"seed"`
		EntityCount    int    `json:"entityCount"`
		Dimensions     int    `json:"vectorDimensions"`
		MutationPhases []struct {
			Name      string `json:"name"`
			Operation string `json:"operation"`
			Count     int    `json:"count"`
		} `json:"mutationPhases"`
	} `json:"datasets"`
	Workloads []struct {
		ID                     string   `json:"id"`
		DatasetID              string   `json:"datasetId"`
		Mode                   string   `json:"mode"`
		ReferenceCase          string   `json:"referenceCase"`
		ExpectedResultIDs      []string `json:"expectedResultIds"`
		ExpectedScoreTolerance float64  `json:"expectedScoreTolerance"`
		TieBreak               []string `json:"tieBreak"`
		CacheStates            []string `json:"cacheStates"`
		Continuation           struct {
			PageSize            int        `json:"pageSize"`
			StableExpectedPages [][]string `json:"stableExpectedPages"`
			InvalidTokenCases   []string   `json:"invalidTokenCases"`
		} `json:"continuation"`
		SecurityRevisionChurn struct {
			Enabled         bool   `json:"enabled"`
			InjectAfterPage int    `json:"injectAfterPage"`
			ExpectedReason  string `json:"expectedReason"`
		} `json:"securityRevisionChurn"`
	} `json:"workloads"`
	Claims struct {
		CorrectnessOnly      bool   `json:"correctnessOnly"`
		ProductionLatency    bool   `json:"productionLatency"`
		ProductionThroughput bool   `json:"productionThroughput"`
		ProductionCapacity   bool   `json:"productionCapacity"`
		ANNAdvancement       string `json:"annAdvancement"`
	} `json:"claims"`
}

func TestSemanticRefactoringPhase13RetrievalWorkloadSchemaAndReference(t *testing.T) {
	labRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	workloadRoot := filepath.Join(labRoot, "tests", "reliability", "workloads")
	schemaPath := filepath.Join(workloadRoot, "semantic-refactoring-phase13-retrieval-workload-v1.schema.json")
	fixturePath := filepath.Join(workloadRoot, "semantic-refactoring-phase13-retrieval-workload-v1.json")
	schema, err := jsonschema.NewCompiler().Compile(schemaPath)
	if err != nil {
		t.Fatalf("compile workload schema: %v", err)
	}
	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	var document any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(document); err != nil {
		t.Fatalf("validate workload fixture: %v", err)
	}
	var fixture phase13WorkloadFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	validatePhase13WorkloadSemantics(t, fixture)
	validatePhase13ReferenceBinding(t, labRoot, fixture)

	root := document.(map[string]any)
	root["unexpected"] = true
	if err := schema.Validate(root); err == nil {
		t.Fatal("workload schema accepted an unknown root field")
	}
}

func validatePhase13WorkloadSemantics(t *testing.T, fixture phase13WorkloadFixture) {
	t.Helper()
	if fixture.Contract != "semantic-refactoring-phase13-retrieval-workload-v1" || fixture.Phase != 13 || fixture.Seed <= 0 {
		t.Fatal("invalid Phase 13 workload identity")
	}
	if !fixture.Claims.CorrectnessOnly || fixture.Claims.ProductionLatency || fixture.Claims.ProductionThroughput || fixture.Claims.ProductionCapacity || fixture.Claims.ANNAdvancement != "not_applicable" {
		t.Fatal("workload claims exceed correctness-only Phase 13 authority")
	}
	datasetIDs := map[string]struct{}{}
	requiredMutations := []string{"load", "insert", "update", "delete", "security_revision"}
	for _, dataset := range fixture.Datasets {
		if _, duplicate := datasetIDs[dataset.ID]; duplicate {
			t.Fatalf("duplicate dataset %q", dataset.ID)
		}
		datasetIDs[dataset.ID] = struct{}{}
		if dataset.Generator != "deterministic-reference" || dataset.Seed <= 0 || dataset.EntityCount <= 0 || dataset.Dimensions <= 0 {
			t.Fatalf("invalid deterministic dataset %+v", dataset)
		}
		operations := make([]string, len(dataset.MutationPhases))
		for index, phase := range dataset.MutationPhases {
			operations[index] = phase.Operation
			if phase.Name == "" || phase.Count <= 0 {
				t.Fatalf("invalid mutation phase %+v", phase)
			}
		}
		if !reflect.DeepEqual(operations, requiredMutations) {
			t.Fatalf("mutation operations=%v want=%v", operations, requiredMutations)
		}
	}
	requiredModes := []string{"exact_vector", "graph_assisted", "hybrid_weighted_rrf", "lexical", "mixed"}
	modes := make([]string, 0, len(fixture.Workloads))
	workloadIDs := map[string]struct{}{}
	invalidTokens := []string{"cross_query", "cross_scope", "expired", "tampered"}
	for _, workload := range fixture.Workloads {
		if _, duplicate := workloadIDs[workload.ID]; duplicate {
			t.Fatalf("duplicate workload %q", workload.ID)
		}
		workloadIDs[workload.ID] = struct{}{}
		if _, ok := datasetIDs[workload.DatasetID]; !ok {
			t.Fatalf("workload %q references unknown dataset %q", workload.ID, workload.DatasetID)
		}
		modes = append(modes, workload.Mode)
		if workload.ExpectedScoreTolerance <= 0 || !reflect.DeepEqual(workload.TieBreak, []string{"score_desc", "identity_asc"}) || !reflect.DeepEqual(workload.CacheStates, []string{"cold", "warm"}) {
			t.Fatalf("workload %q has nondeterministic ranking/cache contract", workload.ID)
		}
		var flattened []string
		for pageIndex, page := range workload.Continuation.StableExpectedPages {
			if len(page) == 0 || len(page) > workload.Continuation.PageSize || pageIndex+1 < len(workload.Continuation.StableExpectedPages) && len(page) != workload.Continuation.PageSize {
				t.Fatalf("workload %q has invalid continuation page %d", workload.ID, pageIndex)
			}
			flattened = append(flattened, page...)
		}
		if !reflect.DeepEqual(flattened, workload.ExpectedResultIDs) {
			t.Fatalf("workload %q continuation=%v expected=%v", workload.ID, flattened, workload.ExpectedResultIDs)
		}
		gotTokens := append([]string(nil), workload.Continuation.InvalidTokenCases...)
		sort.Strings(gotTokens)
		if !reflect.DeepEqual(gotTokens, invalidTokens) {
			t.Fatalf("workload %q invalid-token cases=%v", workload.ID, gotTokens)
		}
		if !workload.SecurityRevisionChurn.Enabled || workload.SecurityRevisionChurn.InjectAfterPage <= 0 || workload.SecurityRevisionChurn.ExpectedReason != "AUTHORIZATION_CHANGED" {
			t.Fatalf("workload %q lacks fail-closed security-revision churn", workload.ID)
		}
	}
	sort.Strings(modes)
	if !reflect.DeepEqual(modes, requiredModes) {
		t.Fatalf("workload modes=%v want=%v", modes, requiredModes)
	}
}

func validatePhase13ReferenceBinding(t *testing.T, labRoot string, fixture phase13WorkloadFixture) {
	t.Helper()
	if fixture.Reference.Repository != "mycel" || filepath.IsAbs(fixture.Reference.Path) || strings.Contains(filepath.Clean(fixture.Reference.Path), "..") {
		t.Fatal("unsafe Phase 13 reference binding")
	}
	referencePath := filepath.Join(filepath.Dir(labRoot), fixture.Reference.Repository, filepath.FromSlash(fixture.Reference.Path))
	raw, err := os.ReadFile(referencePath)
	if os.IsNotExist(err) {
		t.Logf("coordinated mycel source is not present; external reference binding deferred: %s", referencePath)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	if got := hex.EncodeToString(digest[:]); got != fixture.Reference.SHA256 {
		t.Fatalf("reference sha256=%s want=%s", got, fixture.Reference.SHA256)
	}
	var reference struct {
		VectorCases []struct {
			Name          string   `json:"name"`
			ExpectedOrder []string `json:"expected_order"`
		} `json:"vector_cases"`
		BM25 struct {
			ExpectedOrder []string `json:"expected_order"`
		} `json:"bm25"`
		GraphFiltering struct {
			Cases []struct {
				Name        string   `json:"name"`
				ExpectedIDs []string `json:"expected_ids"`
			} `json:"cases"`
		} `json:"graph_filtering"`
		RRF struct {
			ExpectedOrder []string `json:"expected_order"`
		} `json:"rrf"`
		Mixed struct {
			Name          string   `json:"name"`
			ExpectedOrder []string `json:"expected_order"`
		} `json:"mixed"`
	}
	if err := json.Unmarshal(raw, &reference); err != nil {
		t.Fatal(err)
	}
	cases := map[string][]string{
		"lexical:bm25":                  reference.BM25.ExpectedOrder,
		"hybrid:weighted_rrf":           reference.RRF.ExpectedOrder,
		"mixed:" + reference.Mixed.Name: reference.Mixed.ExpectedOrder,
	}
	for _, value := range reference.VectorCases {
		cases["vector:"+value.Name] = value.ExpectedOrder
	}
	for _, value := range reference.GraphFiltering.Cases {
		cases["graph:"+value.Name] = value.ExpectedIDs
	}
	for _, workload := range fixture.Workloads {
		expected, ok := cases[workload.ReferenceCase]
		if !ok {
			t.Fatalf("workload %q references absent case %q", workload.ID, workload.ReferenceCase)
		}
		if !reflect.DeepEqual(workload.ExpectedResultIDs, expected) {
			t.Fatalf("workload %q expected ids=%v reference=%v", workload.ID, workload.ExpectedResultIDs, expected)
		}
	}
}
