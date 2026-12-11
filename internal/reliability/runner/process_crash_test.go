package runner

import (
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func TestProcessCrashPlanIsExplicitAndStrict(t *testing.T) {
	s := resolveProcessSmoke(t, "process-daemon-crash-smoke")
	plan, err := validateCrashScenario(s, Options{DryRun: true})
	if err != nil || plan == nil || plan.Driver != spec.ProcessEnvironmentDriver || plan.Phase != "crash-smoke" {
		t.Fatalf("native crash plan missing: %+v, %v", plan, err)
	}
	if phase, err := validateLiveProcessRestart(s, Options{}); err != nil || phase != "" {
		t.Fatalf("native SIGKILL must not enter the single graceful restart path: phase=%q err=%v", phase, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*spec.ResolvedScenario)
	}{
		{"wrong-driver", func(s *spec.ResolvedScenario) { s.Environment.Driver = "k3d" }},
		{"wrong-event", func(s *spec.ResolvedScenario) { s.Phases[1].Events[0].Type = spec.K3DCrashSoakEvent }},
		{"multiple-partitions", func(s *spec.ResolvedScenario) { s.Cluster.Raft.PartitionCount = 2 }},
		{"combined-with-graceful-restart", func(s *spec.ResolvedScenario) {
			s.Phases[2].Events = []spec.EventSpec{{Type: "node-restart"}}
		}},
		{"missing-unresolved-commit-assertion", func(s *spec.ResolvedScenario) {
			delete(s.Assertions["final"].(map[string]any), "requireNoUnresolvedGraphCommits")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := resolveProcessSmoke(t, "process-daemon-crash-smoke")
			tc.change(&s)
			if _, err := validateCrashScenario(s, Options{DryRun: true}); err == nil {
				t.Fatal("unsupported native crash plan was accepted")
			}
		})
	}
	if _, err := validateProcessPlan(s, Options{}); err == nil || !strings.Contains(err.Error(), "--confirm-destructive") {
		t.Fatalf("native crash requires live destructive confirmation before launch: %v", err)
	}
}
