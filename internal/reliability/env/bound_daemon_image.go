package env

import (
	"strings"

	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
)

const bundleImageMismatch = "bundle-identity-mismatch"

func matchesBoundDaemonProvenance(image composeImageEvidence, pin releasebundle.ImageIdentity) bool {
	actual, expected := image.Provenance, pin.Provenance
	return image.ImageOverride == pin.Reference && !expected.Dirty &&
		validImageProvenance(actual, "https://github.com/MycelDB/mycel") &&
		actual.Source == expected.Source && actual.Revision == expected.Revision &&
		actual.ContextDigest == expected.BuildContextSHA256 && actual.BuildCommand == expected.BuildMethod
}

func boundComposeDaemonImageStatus(image composeImageEvidence, pin releasebundle.ImageIdentity) string {
	if matchesBoundDaemonProvenance(image, pin) {
		// Docker Compose traditionally reports the container image config ID,
		// sometimes without its sha256: prefix. With Docker's containerd image
		// store it can instead report the immutable index or selected platform
		// manifest. Accept those representations only when Compose also reports
		// the exact bound platform; provenance must still match every bundle
		// label before any digest representation is considered.
		for _, platform := range pin.Platforms {
			if image.ID == platform.ConfigDigest || image.ID == strings.TrimPrefix(platform.ConfigDigest, "sha256:") {
				return "completed"
			}
			if image.Platform == platform.OS+"/"+platform.Architecture &&
				(image.ID == pin.IndexDigest || image.ID == platform.ManifestDigest) {
				return "completed"
			}
		}
	}
	return bundleImageMismatch
}

// The caller already requires all expected pods and resolves the observed k3d
// identity against the configured image. Bind that evidence to the verified
// platform config and accept the index, platform manifest, or config imageID
// representations used by k3d/containerd.
func boundK3DDaemonImageStatus(image composeImageEvidence, rawImageIDs string, pin releasebundle.ImageIdentity) string {
	for _, raw := range nonEmptyLines(rawImageIDs) {
		if canonicalImageDigest(raw) == "" {
			return "runtime-identity-invalid"
		}
	}
	if matchesBoundDaemonProvenance(image, pin) {
		for _, platform := range pin.Platforms {
			if image.Platform != platform.OS+"/"+platform.Architecture {
				continue
			}
			if image.ConfiguredImageID != platform.ConfigDigest && image.ConfiguredConfigDigest != platform.ConfigDigest {
				continue
			}
			if image.ID == pin.IndexDigest || image.ID == platform.ManifestDigest || image.ID == platform.ConfigDigest {
				return "completed"
			}
			// A containerd import can have a different manifest representation;
			// accept it only with a runtime content lookup for the exact config.
			if len(image.RunningConfigDigests) == 1 && image.RunningConfigDigests[0] == platform.ConfigDigest {
				return "completed"
			}
		}
	}
	return bundleImageMismatch
}
