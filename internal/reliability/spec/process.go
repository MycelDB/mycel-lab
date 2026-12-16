package spec

const ProcessEnvironmentDriver = "process"

func IsProcessLifecycleEvent(event string) bool {
	switch event {
	case "process-start", "process-stop", "process-kill", "process-pause", "process-resume", "process-inspect":
		return true
	default:
		return false
	}
}
