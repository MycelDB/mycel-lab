package env

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
)

func qualificationDaemonPin() releasebundle.ImageIdentity {
	index := "sha256:" + strings.Repeat("a", 64)
	return releasebundle.ImageIdentity{
		Reference: "docker.io/myceldb/mycel@" + index, IndexDigest: index,
		Platforms: []releasebundle.PlatformIdentity{{
			OS: "linux", Architecture: "amd64",
			ManifestDigest: "sha256:" + strings.Repeat("b", 64),
			ConfigDigest:   "sha256:" + strings.Repeat("c", 64),
		}},
		Provenance: releasebundle.ProvenanceIdentity{
			Source: "https://github.com/MycelDB/mycel", Revision: strings.Repeat("d", 40),
			BuildMethod: "docker-buildx-qualification-multiarch", BuildContextSHA256: strings.Repeat("e", 64),
		},
	}
}

func qualificationImageLabels(provenance releasebundle.ProvenanceIdentity) string {
	return fmt.Sprintf(`{"org.opencontainers.image.source":%q,"org.opencontainers.image.revision":%q,"io.myceldb.source.dirty":%q,"io.myceldb.build.context-digest":%q,"io.myceldb.build.command":%q}`,
		provenance.Source, provenance.Revision, fmt.Sprint(provenance.Dirty), provenance.BuildContextSHA256, provenance.BuildMethod)
}

func TestComposeCaptureStateEnforcesBoundDaemonImage(t *testing.T) {
	pin := qualificationDaemonPin()
	for _, tc := range []struct {
		name       string
		id         string
		platform   string
		reference  string
		editLabels func(*releasebundle.ProvenanceIdentity)
		want       string
	}{
		{name: "qualification config artifact", want: "completed"},
		{name: "bare full config ID", id: strings.TrimPrefix(pin.Platforms[0].ConfigDigest, "sha256:"), want: "completed"},
		{name: "containerd index", id: pin.IndexDigest, platform: "linux/amd64", want: "completed"},
		{name: "containerd platform manifest", id: pin.Platforms[0].ManifestDigest, platform: "linux/amd64", want: "completed"},
		{name: "index without platform", id: pin.IndexDigest, want: bundleImageMismatch},
		{name: "manifest with wrong platform", id: pin.Platforms[0].ManifestDigest, platform: "linux/arm64", want: bundleImageMismatch},
		{name: "truncated image ID", id: pin.Platforms[0].ConfigDigest[:19], want: bundleImageMismatch},
		{name: "mutable reference", reference: "docker.io/myceldb/mycel:latest", want: bundleImageMismatch},
		{name: "different recognized method", editLabels: func(p *releasebundle.ProvenanceIdentity) { p.BuildMethod = "github-actions-buildx-multiarch" }, want: bundleImageMismatch},
		{name: "unrecognized method", editLabels: func(p *releasebundle.ProvenanceIdentity) { p.BuildMethod += "-unrecognized" }, want: bundleImageMismatch},
		{name: "dirty revision", editLabels: func(p *releasebundle.ProvenanceIdentity) { p.Dirty = true }, want: bundleImageMismatch},
		{name: "different source revision", editLabels: func(p *releasebundle.ProvenanceIdentity) { p.Revision = strings.Repeat("1", 40) }, want: bundleImageMismatch},
		{name: "different context", editLabels: func(p *releasebundle.ProvenanceIdentity) { p.BuildContextSHA256 = strings.Repeat("1", 64) }, want: bundleImageMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, ref := tc.id, tc.reference
			if id == "" {
				id = pin.Platforms[0].ConfigDigest
			}
			if ref == "" {
				ref = pin.Reference
			}
			labels := pin.Provenance
			if tc.editLabels != nil {
				tc.editLabels(&labels)
			}
			driver := ComposeDriver{Runner: &composeCaptureRunner{
				inspectOutput: qualificationImageLabels(labels),
				imageOutput:   fmt.Sprintf(`[{"ID":%q,"ContainerName":"lab-myceld-a-1","Platform":%q}]`, id, tc.platform),
			}}
			environment := Environment{Driver: "compose", BoundDaemonImage: &pin, Metadata: map[string]string{
				"composeFile": "compose.yml", "projectName": "lab", "serviceNames": "myceld-a", "imageOverride": ref,
			}}
			assertBoundImageCapture(t, driver, environment, "compose-images.jsonl", tc.want)
		})
	}
}

func TestK3DCaptureStateEnforcesBoundDaemonImage(t *testing.T) {
	pin := qualificationDaemonPin()
	platform := pin.Platforms[0]
	other := "sha256:" + strings.Repeat("1", 64)
	for _, tc := range []struct {
		name     string
		rawIDs   []string
		configID string
		method   string
		want     string
	}{
		{name: "candidate index reported by EC2", rawIDs: []string{pin.IndexDigest, pin.IndexDigest, pin.IndexDigest}, want: "completed"},
		{name: "platform manifest", rawIDs: []string{platform.ManifestDigest, platform.ManifestDigest, platform.ManifestDigest}, want: "completed"},
		{name: "config IDs", rawIDs: []string{platform.ConfigDigest, platform.ConfigDigest, platform.ConfigDigest}, want: "completed"},
		{name: "different runtime alias", rawIDs: []string{other, other, other}, want: bundleImageMismatch},
		{name: "wrong configured platform config", rawIDs: []string{pin.IndexDigest, pin.IndexDigest, pin.IndexDigest}, configID: other, want: bundleImageMismatch},
		{name: "heterogeneous IDs", rawIDs: []string{pin.IndexDigest, pin.IndexDigest, other}, want: "runtime-identity-heterogeneous"},
		{name: "missing instance", rawIDs: []string{pin.IndexDigest, pin.IndexDigest}, want: "instance-count-mismatch"},
		{name: "malformed ID cannot satisfy instance count", rawIDs: []string{pin.IndexDigest, pin.IndexDigest, "malformed"}, want: "runtime-identity-invalid"},
		{name: "wrong build method", rawIDs: []string{pin.IndexDigest, pin.IndexDigest, pin.IndexDigest}, method: "github-actions-buildx-multiarch", want: bundleImageMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configID := tc.configID
			if configID == "" {
				configID = platform.ConfigDigest
			}
			labels := pin.Provenance
			if tc.method != "" {
				labels.BuildMethod = tc.method
			}
			// Include an extra Docker alias that is not in the bundle. Matching
			// the configured image's aliases alone must not pass the gate.
			driver := K3DDriver{Runner: &composeCaptureRunner{
				inspectOutput: qualificationImageLabels(labels),
				inspectIdentityOutput: fmt.Sprintf(`{"id":%q,"os":"linux","architecture":"amd64","repoDigests":[%q,%q,%q]}`,
					configID, pin.Reference, "docker.io/myceldb/mycel@"+platform.ManifestDigest, "docker.io/myceldb/mycel@"+other),
				k3dDaemonImageIDs: "containerd://" + strings.Join(tc.rawIDs, "\ncontainerd://") + "\n",
			}}
			environment := Environment{Name: "lab", Driver: "k3d", Namespace: "test", Context: "k3d-lab", BoundDaemonImage: &pin,
				Metadata: map[string]string{"imageOverride": pin.Reference, "nodeCount": "3"}}
			assertBoundImageCapture(t, driver, environment, "daemon-image.json", tc.want)
		})
	}
}

func assertBoundImageCapture(t *testing.T, driver EnvironmentDriver, environment Environment, artifact, want string) {
	t.Helper()
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	captureErr := driver.CaptureState(context.Background(), environment, sink)
	if want == "completed" && captureErr != nil || want != "completed" && (captureErr == nil || !strings.Contains(captureErr.Error(), "does not match the release bundle")) {
		t.Fatalf("capture error = %v for expected resolution %q", captureErr, want)
	}
	data, err := os.ReadFile(filepath.Join(sink.Root(), "environment", artifact))
	if err != nil {
		t.Fatalf("read retained image evidence: %v", err)
	}
	if !strings.Contains(strings.ReplaceAll(string(data), `": "`, `":"`), `"resolutionStatus":"`+want+`"`) || strings.Contains(string(data), "-unrecognized") {
		t.Fatalf("missing or unsafe retained image evidence: %s", data)
	}
}
