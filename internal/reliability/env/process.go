package env

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

type processOptions struct {
	binary        string
	semanticDebug bool
}

func parseProcessOptions(options map[string]any) (processOptions, error) {
	var out processOptions
	for key := range options {
		if key != "binary" && key != "semanticDebug" {
			return out, fmt.Errorf("process: unsupported environment option %q", key)
		}
	}
	if value, exists := options["binary"]; exists {
		// The plan targets Unix even when the CLI doing the planning is not.
		binary, ok := value.(string)
		if !ok || !path.IsAbs(binary) || strings.IndexByte(binary, 0) >= 0 {
			return out, errors.New("process: environment option binary must be an absolute executable path")
		}
		out.binary = binary
	}
	if value, exists := options["semanticDebug"]; exists {
		semanticDebug, ok := value.(bool)
		if !ok || !semanticDebug {
			return out, errors.New("process: semanticDebug must be true when specified")
		}
		out.semanticDebug = true
	}
	return out, nil
}

// ProcessPlanningCapabilities describe supported scenario intent. They are not
// advertised by DryRunDriver and do not imply a live driver is registered.
func ProcessPlanningCapabilities() CapabilitySet {
	return NewCapabilitySet(CapabilityPlanning, CapabilityArtifacts, CapabilityLogs, CapabilityPerNodeEndpoints,
		CapabilityNodeRestart, CapabilityRollingRestart, "process-start", "process-stop", "process-kill",
		"process-pause", "process-resume", "process-inspect", "cluster-recovery-wait")
}

func validateProcessEnvironment(environment spec.EnvironmentSpec, dryRun bool, goos string) error {
	options, err := parseProcessOptions(environment.Options)
	if err != nil {
		return err
	}
	if missing := ProcessPlanningCapabilities().Missing(environment.Capabilities.Required); len(missing) > 0 {
		return fmt.Errorf("process: %w: %s", ErrUnsupportedCapability, strings.Join(missing, ", "))
	}
	if dryRun {
		return nil
	}
	if goos != "linux" && goos != "darwin" {
		return fmt.Errorf("process: unsupported platform %s (supported: Linux and macOS)", goos)
	}
	if options.binary == "" {
		return errors.New("process: live execution requires --environment-option binary=/absolute/path/to/myceld")
	}
	return ValidateLiveProcessCapabilities(0, environment.Capabilities.Required)
}
