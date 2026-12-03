package releasebundle

// RecognizedImageBuildMethod identifies the build methods whose labels may be
// retained as runtime provenance. It does not prove that an image matches a
// bundle: the actual label and image identity must also match the pinned values.
func RecognizedImageBuildMethod(method string) bool {
	switch method {
	case "docker-buildx-local-linux-amd64", "docker-buildx-local-linux-arm64", "docker-buildx-local-linux-arm64-emulator",
		"docker-buildx-local-multiarch", "docker-buildx-qualification-multiarch", "github-actions-buildx-multiarch":
		return true
	default:
		return false
	}
}
