package spec

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

const (
	v027LabCompatibilitySource = "760c7be94d8fdea57f20ea6361f50b7dd164f789"
	v027GoSDKRevision          = "973dd96b86d87eb61658c10b28771b35a097b3f1"
	labBuildGoSDKVersion       = "v0.26.0"
)

type releaseCompatibilityV1 struct {
	SchemaVersion              int                     `json:"schema_version"`
	Component                  string                  `json:"component"`
	ComponentRelease           string                  `json:"component_release"`
	SourceRevision             string                  `json:"source_revision"`
	MycelAPILine               string                  `json:"mycel_api_line"`
	SupportedDaemonAPILines    []string                `json:"supported_daemon_api_lines"`
	IncompatibleDaemonAPILines []incompatibleAPILineV1 `json:"incompatible_daemon_api_lines"`
	PublishedAt                string                  `json:"published_at"`
}

type incompatibleAPILineV1 struct {
	Line      string   `json:"line"`
	Contracts []string `json:"contracts"`
}

type coordinatedSourcePinsV1 struct {
	SchemaVersion                             int                 `json:"schema_version"`
	Release                                   string              `json:"release"`
	APILine                                   string              `json:"api_line"`
	Sources                                   []coordinatedSource `json:"sources"`
	LabBuildGoSDKVersion                      string              `json:"lab_build_go_sdk_version"`
	LabBuildDependencyScope                   string              `json:"lab_build_dependency_scope"`
	FinalLabIdentity                          string              `json:"final_lab_identity"`
	QualificationRequiresExactSixSourceBundle bool                `json:"qualification_requires_exact_six_source_bundle"`
}

type coordinatedSource struct {
	Component  string `json:"component"`
	Repository string `json:"repository"`
	Revision   string `json:"revision"`
	Tree       string `json:"tree"`
	Identity   string `json:"identity"`
}

func TestV027ReleaseMetadata(t *testing.T) {
	root := filepath.Join("..", "..", "..")

	var compatibility releaseCompatibilityV1
	decodeStrictReleaseJSON(t, filepath.Join(root, ".release", "mycel-compatibility.json"), &compatibility)
	if compatibility.SchemaVersion != 1 || compatibility.Component != "mycel-lab" || compatibility.ComponentRelease != "v0.27.0" {
		t.Fatalf("unexpected compatibility identity: %+v", compatibility)
	}
	if compatibility.SourceRevision != v027LabCompatibilitySource {
		t.Fatalf("compatibility source = %q, want %q", compatibility.SourceRevision, v027LabCompatibilitySource)
	}
	if compatibility.MycelAPILine != "0.27" || !reflect.DeepEqual(compatibility.SupportedDaemonAPILines, []string{"0.27"}) {
		t.Fatalf("unexpected supported API lines: api=%q daemon=%v", compatibility.MycelAPILine, compatibility.SupportedDaemonAPILines)
	}
	incompatible := map[string][]string{}
	for _, line := range compatibility.IncompatibleDaemonAPILines {
		if _, exists := incompatible[line.Line]; exists {
			t.Fatalf("duplicate incompatible daemon/API line %q", line.Line)
		}
		incompatible[line.Line] = line.Contracts
	}
	for _, line := range []string{"0.25", "0.26"} {
		if !reflect.DeepEqual(incompatible[line], []string{"retrieval-service-v1", "managed-catalog-v1", "obsolete-semantic-surface-removal-v1"}) {
			t.Fatalf("incompatible line %s contracts = %v", line, incompatible[line])
		}
	}

	var pins coordinatedSourcePinsV1
	decodeStrictReleaseJSON(t, filepath.Join(root, ".release", "coordinated-source-pins.json"), &pins)
	if pins.SchemaVersion != 1 || pins.Release != "v0.27.0" || pins.APILine != "0.27" {
		t.Fatalf("unexpected coordinated source identity: %+v", pins)
	}
	if !pins.QualificationRequiresExactSixSourceBundle || pins.FinalLabIdentity != "capture-current-clean-head-in-release-execution-bundle" {
		t.Fatalf("final Lab identity is not delegated to the hermetic bundle: %+v", pins)
	}
	if pins.LabBuildGoSDKVersion != labBuildGoSDKVersion || pins.LabBuildDependencyScope != "legacy-harness-preserved-rpcs-only" {
		t.Fatalf("unexpected Lab build dependency declaration: version=%q scope=%q", pins.LabBuildGoSDKVersion, pins.LabBuildDependencyScope)
	}

	expected := map[string]coordinatedSource{
		"mycel-api":      {Revision: "d11381b2524e63979a0dacb6bce637327b55d2d9", Tree: "c4f1d4615f02b5fdb77a9d2fd7817b6bfbf57bcc", Identity: "final-main-source"},
		"mycel":          {Revision: "8f1b91dfb172e0a5886caaadb678a5e74aa15d91", Tree: "aa2733fe4bbde624f66bedf7802c76ea2c3ad532", Identity: "final-main-source"},
		"mycel-go-sdk":   {Revision: v027GoSDKRevision, Tree: "11166d6bc9478c5d6391e4cbf5f5cb2a9a825f6e", Identity: "final-main-source"},
		"mycel-rust-sdk": {Revision: "f35b3b2bb4d4858dccf53c9ac545139095e7b2c8", Tree: "a19702a400083a24edb7062c3f863b394509a3df", Identity: "final-main-source"},
		"mycel-console":  {Revision: "27d30e94591e08667db69e35269c38457e443c61", Tree: "aefeca9661a02ff851ac44189a233007094564d5", Identity: "final-main-source"},
		"mycel-lab":      {Revision: v027LabCompatibilitySource, Tree: "ae23b55ad81de023e24fa317b213abb07f1fa93c", Identity: "candidate-base-before-release-metadata"},
	}
	if len(pins.Sources) != len(expected) {
		t.Fatalf("source count = %d, want %d", len(pins.Sources), len(expected))
	}
	hex40 := regexp.MustCompile(`^[0-9a-f]{40}$`)
	seen := map[string]bool{}
	for _, source := range pins.Sources {
		if seen[source.Component] {
			t.Fatalf("duplicate source %q", source.Component)
		}
		seen[source.Component] = true
		want, ok := expected[source.Component]
		if !ok {
			t.Fatalf("unexpected source %q", source.Component)
		}
		if source.Repository != "https://github.com/MycelDB/"+source.Component {
			t.Fatalf("source %s repository = %q", source.Component, source.Repository)
		}
		if !hex40.MatchString(source.Revision) || !hex40.MatchString(source.Tree) {
			t.Fatalf("source %s has non-exact Git identity", source.Component)
		}
		if source.Revision != want.Revision || source.Tree != want.Tree || source.Identity != want.Identity {
			t.Fatalf("source %s = %+v, want revision=%s tree=%s identity=%s", source.Component, source, want.Revision, want.Tree, want.Identity)
		}
	}

	goMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	dependency := "github.com/myceldb/mycel-go-sdk " + labBuildGoSDKVersion
	if !strings.Contains(string(goMod), dependency) {
		t.Fatalf("go.mod does not retain declared legacy harness dependency %q", labBuildGoSDKVersion)
	}
}

func decodeStrictReleaseJSON(t *testing.T, path string, target any) {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(contents))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		t.Fatalf("decode %s trailing content: %v", path, err)
	}
}
