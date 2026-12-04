package env

import (
	"errors"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func TestProcessEnvironmentValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		os   string
		dry  bool
		opts map[string]any
		caps []string
		want string
	}{
		{"no-binary-for-plan", "windows", true, nil, []string{"node-restart", "process-stop"}, ""},
		{"no-inspection-for-plan", "darwin", true, map[string]any{"binary": "/nonexistent/daemon"}, nil, ""},
		{"unknown-option", "linux", true, map[string]any{"composeFile": "compose.yml"}, nil, "unsupported environment option"},
		{"bare-executable", "linux", true, map[string]any{"binary": "myceld"}, nil, "absolute executable path"},
		{"implicit-capability", "linux", true, nil, []string{"node-exec", "image-upgrade"}, "unsupported environment capability"},
		{"unsupported-platform", "windows", false, map[string]any{"binary": "/nonexistent/daemon"}, nil, "unsupported platform"},
		{"missing-live-binary", "linux", false, nil, nil, "requires --environment-option binary="},
		{"linux-live-disabled", "linux", false, map[string]any{"binary": "/nonexistent/daemon"}, nil, ErrProcessRuntimeUnavailable.Error()},
		{"macos-live-disabled", "darwin", false, map[string]any{"binary": "/nonexistent/daemon"}, nil, ErrProcessRuntimeUnavailable.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requirements := spec.CapabilityRequirements{Required: tc.caps}
			err := validateProcessEnvironment(spec.EnvironmentSpec{Driver: "process", Options: tc.opts, Capabilities: requirements}, tc.dry, tc.os)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("err=%v, want %q", err, tc.want)
			}
		})
	}
}

func TestSelectProcessNeverReturnsLiveDriver(t *testing.T) {
	specification := spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": "/nonexistent/daemon"}}
	driver, selected, err := SelectDriver(specification, DriverSelectionOptions{DryRun: true})
	if err != nil || driver.Name() != "dry-run" || selected.Driver != "dry-run" || driver.Capabilities().Has("process-stop") {
		t.Fatalf("unexpected selection: driver=%T selected=%s err=%v", driver, selected.Driver, err)
	}
	driver, _, err = SelectDriver(specification, DriverSelectionOptions{ConfirmDestructive: true})
	if driver != nil || err == nil || (!errors.Is(err, ErrProcessRuntimeUnavailable) && !strings.Contains(err.Error(), "unsupported platform")) {
		t.Fatalf("selected a live driver: %T, %v", driver, err)
	}
}
