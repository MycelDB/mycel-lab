package runner

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/catalog"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func TestProcessDryRunUsesExistingGraphSmokePlans(t *testing.T) {
	for _, name := range []string{"one-node-graph-smoke", "three-node-graph-smoke"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			binary := filepath.Join(root, "nonexistent-myceld-private-path")
			driver := &recordingDriver{}
			scenario := resolveProcessSmoke(t, name)
			result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: root, EnvironmentDriver: driver,
				EnvironmentOverride: &spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": binary}}})
			if err != nil || result.Status != RunPassed {
				t.Fatalf("status=%s, err=%v", result.Status, err)
			}
			if len(driver.order) != 0 {
				t.Fatal("native planning used an injected live driver")
			}
			var plan processPlan
			readProcessJSON(t, result.ArtifactRoot, "environment/process-plan.json", &plan)
			if plan.RequestedDriver != "process" || plan.Nodes != scenario.Cluster.Nodes || plan.ReplicaFactor != scenario.Cluster.Nodes || !plan.BinarySpecified {
				t.Fatalf("unexpected native plan: %+v", plan)
			}
			var state env.Environment
			readProcessJSON(t, result.ArtifactRoot, "environment/state.json", &state)
			if state.Driver != "dry-run" {
				t.Fatalf("planned with %q instead of dry-run", state.Driver)
			}
			if _, err := os.Stat(filepath.Join(result.ArtifactRoot, "manifests/myceld.yaml")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("native plan should not render a Kubernetes manifest: %v", err)
			}
			err = filepath.WalkDir(result.ArtifactRoot, func(path string, entry os.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				data, err := os.ReadFile(path)
				if strings.Contains(string(data), binary) || strings.Contains(string(data), "MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64") {
					t.Errorf("native plan exported runtime input in %s", entry.Name())
				}
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestProcessDryRunPlansLifecycleWithoutActors(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "lifecycle.yaml")
	if err := os.WriteFile(path, []byte(`apiVersion: myceldb.io/reliability/v1
kind: Scenario
metadata: {name: native-lifecycle}
seed: 1
clusterRef: raft-5-node
clusterOverrides: {raft: {replicaFactor: 5}}
environment: {driver: process}
phases:
  - name: cycle
    duration: 1s
    events:
      - {type: process-stop, target: {role: leader, groupId: system}}
      - {type: process-start, target: {ordinal: 0}}
      - {type: cluster-recovery-wait, target: {reuseEndpointSessions: true}}
      - {type: rolling-restart, target: {scope: cluster}}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	scenario, err := catalog.ResolveScenarioFile(path, catalog.ResolveOptions{ProfileDirs: []string{processScenarioProfiles()}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: root})
	if err != nil || result.Status != RunPassed {
		t.Fatalf("status=%s, err=%v", result.Status, err)
	}
	var plan processPlan
	readProcessJSON(t, result.ArtifactRoot, "environment/process-plan.json", &plan)
	if plan.Nodes != 5 || plan.ReplicaFactor != 5 || plan.BinarySpecified {
		t.Fatalf("unexpected native plan: %+v", plan)
	}
}

func TestProcessPlanRejectsUnsupportedIntentBeforeDriverUse(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		change     func(*spec.ResolvedScenario, *Options)
	}{
		{"partial-placement", "full Raft placement", func(s *spec.ResolvedScenario, _ *Options) { s.Cluster.Raft.ReplicaFactor-- }},
		{"unsupported-actor", "gql-read behavior", func(s *spec.ResolvedScenario, _ *Options) {
			s.ActorGroups[0].Profile.Behavior["type"] = "import-journal"
		}},
		{"unsupported-mode", "rate mode", func(s *spec.ResolvedScenario, _ *Options) { s.ActorGroups[0].Rate.Mode = "unknown" }},
		{"unassigned-reader", "requires a prior graph writer target group", func(s *spec.ResolvedScenario, _ *Options) { s.ActorGroups[1].Target = nil }},
		{"legacy-node-stop", "unsupported environment capability", processTestEvent("node-stop", map[string]any{"ordinal": 0})},
		{"host-command", "unsupported environment capability", processTestEvent("host-command", map[string]any{"command": []string{"false"}})},
		{"conflicting-target", "role selector takes only", processTestEvent("process-stop", map[string]any{"ordinal": 0, "role": "leader", "groupId": "system"})},
		{"no-group", "groupId", processTestEvent("process-kill", map[string]any{"role": "leader"})},
		{"no-endpoint-recovery", "reuseEndpointSessions", processTestEvent("cluster-recovery-wait", map[string]any{"reuseEndpointSessions": false})},
		{"explicit-image", "does not support --image", func(_ *spec.ResolvedScenario, o *Options) { o.ImageOverride = "invalid:tag" }},
		{"qualification", "not supported for release bundles or image qualification", func(s *spec.ResolvedScenario, _ *Options) { s.Metadata.Name = "k3d-graph-commit-restart-qualification" }},
		{"bundle", "process is not supported for release bundles", func(_ *spec.ResolvedScenario, o *Options) { o.ReleaseBundle = &releasebundle.Bundle{} }},
		{"non-native-process-event", "requires environment driver process", func(s *spec.ResolvedScenario, o *Options) {
			s.Environment.Driver = "compose"
			processTestEvent("process-stop", map[string]any{"ordinal": 0})(s, o)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario := resolveProcessSmoke(t, "three-node-graph-smoke")
			scenario.Environment.Driver = "process"
			driver := &recordingDriver{}
			opts := Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver}
			tc.change(&scenario, &opts)
			_, err := RunScenario(context.Background(), scenario, opts)
			if err == nil || !strings.Contains(err.Error(), tc.want) || len(driver.order) != 0 {
				t.Fatalf("err=%v, want %q with no driver use; order=%v", err, tc.want, driver.order)
			}
		})
	}
}

func TestLiveProcessScenarioRejectsUnconfirmedRunAndCleansFailedStaging(t *testing.T) {
	scenario := resolveProcessSmoke(t, "one-node-graph-smoke")
	scenario.Environment = spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": "/nonexistent/myceld"}}
	driver := &recordingDriver{}
	opts := Options{ArtifactRoot: t.TempDir(), EnvironmentDriver: driver}
	_, err := RunScenario(context.Background(), scenario, opts)
	if err == nil || !strings.Contains(err.Error(), "--confirm-destructive") {
		t.Fatalf("expected confirmation refusal, got %v", err)
	}
	opts.ConfirmDestructive = true
	opts.ArtifactRoot = t.TempDir()
	result, err := RunScenario(context.Background(), scenario, opts)
	if err != nil && strings.Contains(err.Error(), "unsupported platform") {
		return
	}
	if err == nil || !strings.Contains(err.Error(), "regular executable") || len(driver.order) != 0 {
		t.Fatalf("staging refusal or lack of injected driver use not established: err=%v, order=%v", err, driver.order)
	}
	var cleanup struct{ PortsReleased, ScratchAbsent, VerifiedAbsent bool }
	readProcessJSON(t, result.ArtifactRoot, "environment/process-cleanup.json", &cleanup)
	if !cleanup.PortsReleased || !cleanup.ScratchAbsent || !cleanup.VerifiedAbsent {
		t.Fatalf("staging failure lacked verified cleanup: %+v", cleanup)
	}
}

func TestLiveProcessRejectsUnsupportedTopologyAndLifecycleBeforeAllocation(t *testing.T) {
	for _, tc := range []struct {
		name, event, want string
		voters            int
	}{
		{"one-node-graph-smoke", "process-stop", "lifecycle events are planning-only", 1},
		{"three-node-graph-smoke", "node-restart", "requires an observed follower and explicit groupId", 3},
		{"three-node-graph-smoke", "", "one or three full-placement Raft voters", 5},
	} {
		scenario := resolveProcessSmoke(t, tc.name)
		scenario.Environment = spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": "/nonexistent/myceld"}}
		scenario.Cluster.Nodes, scenario.Cluster.Raft.NodeCount, scenario.Cluster.Raft.ReplicaFactor = tc.voters, tc.voters, tc.voters
		if tc.event != "" {
			processTestEvent(tc.event, map[string]any{"ordinal": 0})(&scenario, nil)
		}
		result, err := RunScenario(context.Background(), scenario, Options{ConfirmDestructive: true, ArtifactRoot: t.TempDir()})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err=%v want %s", tc.name, err, tc.want)
		}
		if _, err := os.Stat(filepath.Join(result.ArtifactRoot, "environment/process-cleanup.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: native allocation occurred: %v", tc.name, err)
		}
	}
}

func TestProcessSuitePrechecksLaterNativeCaseBeforeAnyRun(t *testing.T) {
	root := t.TempDir()
	for name, config := range map[string]string{
		"first": "  driver: compose\n",
		"later": "  driver: process\n",
	} {
		body := "apiVersion: myceldb.io/reliability/v1\nkind: Scenario\nmetadata: {name: " + name + "}\nseed: 1\nclusterRef: single-node\nenvironment:\n" + config +
			"actorGroups: [{name: writers, profileRef: graph-committer, count: 1, rate: {commitsPerSecond: 1}}]\nphases:\n  - name: warmup\n    duration: 1s\n"
		if name == "later" {
			body += "    events: [{type: pod-stop, target: {pod: myceld-0}}]\n"
		}
		if err := os.WriteFile(filepath.Join(root, name+".yaml"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(root, "suite.yaml")
	if err := os.WriteFile(path, []byte("apiVersion: myceldb.io/reliability/v1\nkind: Suite\nmetadata: {name: mixed}\nscenarios: [{path: first.yaml}, {path: later.yaml}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	driver := &recordingDriver{}
	out, err := RunSuiteFile(context.Background(), path, Options{
		ArtifactRoot: filepath.Join(root, "artifacts"), ConfirmDestructive: true, EnvironmentDriver: driver,
		ProfileDirs: []string{processScenarioProfiles()},
	})
	if !errors.Is(err, env.ErrUnsupportedCapability) || !strings.Contains(err.Error(), "later") || len(driver.order) != 0 || len(out.Results) != 0 {
		t.Fatalf("suite did not reject before running first case: err=%v, order=%v, runs=%d", err, driver.order, len(out.Results))
	}
}

func TestLiveProcessThreeVoterGraphSmoke(t *testing.T) {
	binary := os.Getenv("MYCEL_LAB_TEST_PROCESS_PEER_TLS_BINARY")
	if binary == "" {
		t.Skip("set MYCEL_LAB_TEST_PROCESS_PEER_TLS_BINARY to an absolute path to a peer-TLS capable myceld")
	}
	scenario := resolveProcessSmoke(t, "three-node-graph-smoke")
	scenario.Environment = spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": binary}}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	result, err := RunScenario(ctx, scenario, Options{ConfirmDestructive: true, ArtifactRoot: t.TempDir()})
	if err != nil || result.Status != RunPassed {
		t.Fatalf("status=%s err=%v", result.Status, err)
	}
	var report struct {
		OK, AssertionsOK, AssertionsSkipped bool
		AcknowledgedTransactions            int
		UnresolvedGraphCommits              *int
		LiveChecks                          []finalOracleLiveCheck
	}
	readProcessJSON(t, result.ArtifactRoot, "oracle/final-report.json", &report)
	if !report.OK || !report.AssertionsOK || report.AssertionsSkipped || report.AcknowledgedTransactions <= 0 || report.UnresolvedGraphCommits == nil || *report.UnresolvedGraphCommits != 0 || len(report.LiveChecks) != 2 {
		t.Fatal("three-voter smoke lacked nonvacuous acknowledged-write or final oracle evidence")
	}
	for _, check := range report.LiveChecks {
		if !check.OK || check.Expected != check.Actual {
			t.Fatal("authoritative graph counts did not match")
		}
	}
	var state struct {
		Nodes []struct {
			NodeHash               string `json:"nodeIdHash"`
			ClusterHash            string `json:"clusterIdHash"`
			RaftGroups, Generation int
			Authenticated          bool
		}
	}
	readProcessJSON(t, result.ArtifactRoot, "environment/process-state.json", &state)
	if len(state.Nodes) != 3 || state.Nodes[0].ClusterHash == "" {
		t.Fatal("three-voter state did not record the full admitted cluster")
	}
	seen := map[string]bool{}
	for _, n := range state.Nodes {
		if !n.Authenticated || n.Generation != 1 || n.RaftGroups != 65 || n.ClusterHash != state.Nodes[0].ClusterHash || n.NodeHash == "" || seen[n.NodeHash] {
			t.Fatal("three-voter state did not prove distinct identities and full placement")
		}
		seen[n.NodeHash] = true
	}
	var cluster clusterAssertionReport
	readProcessJSON(t, result.ArtifactRoot, "oracle/cluster-report.json", &cluster)
	if !cluster.OK || cluster.Skipped || len(cluster.Nodes) != 3 {
		t.Fatal("three-voter final cluster assertion did not pass live")
	}
	var cleanup struct {
		PortsReleased, ScratchAbsent, VerifiedAbsent bool
		Nodes                                        []struct{ Child processowner.Cleanup }
	}
	readProcessJSON(t, result.ArtifactRoot, "environment/process-cleanup.json", &cleanup)
	if !cleanup.PortsReleased || !cleanup.ScratchAbsent || !cleanup.VerifiedAbsent || len(cleanup.Nodes) != 3 {
		t.Fatal("three-voter cleanup did not prove absence")
	}
	for _, n := range cleanup.Nodes {
		child := n.Child
		if child.Graceful == nil || child.Graceful.Signal != processowner.Term || child.Graceful.Error != "" || child.Forced != nil || child.Final.State != processowner.Reaped || child.Final.Exit == nil || child.Final.Exit.Code != 0 || !child.Final.StreamsClosed {
			t.Fatal("three-voter cleanup did not prove graceful direct-child reap")
		}
	}
}

func TestLiveProcessGraphSmoke(t *testing.T) {
	binary := os.Getenv("MYCEL_LAB_TEST_PROCESS_BINARY")
	if binary == "" {
		t.Skip("set MYCEL_LAB_TEST_PROCESS_BINARY to an absolute path to a compatible myceld")
	}
	ambient := filepath.Join(t.TempDir(), "must-not-be-created")
	t.Setenv("MYCELD_DATA_DIR", ambient)
	t.Setenv("MYCELD_BOOTSTRAP_ADMIN_PASSWORD", "not-the-native-password")
	t.Setenv("MYCELD_GRPC_ADDR", "host-that-must-not-be-used.invalid:9091")
	scenario := resolveProcessSmoke(t, "one-node-graph-smoke")
	scenario.Environment = spec.EnvironmentSpec{Driver: "process", Options: map[string]any{"binary": binary}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := RunScenario(ctx, scenario, Options{ConfirmDestructive: true, ArtifactRoot: t.TempDir()})
	if err != nil || result.Status != RunPassed {
		t.Fatalf("status=%s err=%v", result.Status, err)
	}
	var report struct {
		AssertionsOK, OK         bool
		AcknowledgedTransactions int
		UnresolvedGraphCommits   *int
	}
	readProcessJSON(t, result.ArtifactRoot, "oracle/final-report.json", &report)
	if !report.AssertionsOK || !report.OK || report.AcknowledgedTransactions <= 0 || report.UnresolvedGraphCommits == nil || *report.UnresolvedGraphCommits != 0 {
		t.Fatalf("missing passing live workload evidence: %+v", report)
	}
	var cluster struct{ OK, Skipped bool }
	readProcessJSON(t, result.ArtifactRoot, "oracle/cluster-report.json", &cluster)
	if !cluster.OK || cluster.Skipped {
		t.Fatalf("cluster assertion did not pass live: %+v", cluster)
	}
	var cleanup struct {
		Child                                        processowner.Cleanup
		PortsReleased, ScratchAbsent, VerifiedAbsent bool
	}
	readProcessJSON(t, result.ArtifactRoot, "environment/process-cleanup.json", &cleanup)
	graceful := cleanup.Child.Graceful
	if !cleanup.PortsReleased || !cleanup.ScratchAbsent || !cleanup.VerifiedAbsent || graceful == nil || graceful.Error != "" || graceful.Signal != processowner.Term || graceful.Final.Exit == nil || graceful.Final.Exit.Code != 0 || cleanup.Child.Forced != nil || !cleanup.Child.Final.StreamsClosed {
		t.Fatal("native smoke lacks verified graceful shutdown and disposal")
	}
	if _, err := os.Lstat(ambient); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("native smoke created files in the ambient daemon data directory")
	}
}

func TestLiveProcessRestartPreflight(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*spec.ResolvedScenario)
	}{
		{"repeated-restart", func(s *spec.ResolvedScenario) { s.Phases[1].Events[0].Repeat = 2 }},
		{"later-workload", func(s *spec.ResolvedScenario) { s.Phases = append(s.Phases, spec.PhaseSpec{Name: "later"}) }},
		{"no-workload", func(s *spec.ResolvedScenario) { s.ActorGroups = nil }},
		{"no-unresolved-assertion", func(s *spec.ResolvedScenario) {
			delete(s.Assertions["final"].(map[string]any), "requireNoUnresolvedGraphCommits")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := resolveProcessSmoke(t, "one-node-graph-restart")
			s.Environment.Options = map[string]any{"binary": "/nonexistent/myceld"}
			tc.change(&s)
			if _, err := validateProcessPlan(s, Options{ConfirmDestructive: true}); err == nil || strings.Contains(err.Error(), "regular executable") {
				t.Fatalf("unsupported restart intent passed preflight: %v", err)
			}
		})
	}
}

func TestLiveProcessGraphRestart(t *testing.T) {
	for _, tc := range []struct{ scenario, binaryEnv string }{
		{"one-node-graph-restart", "MYCEL_LAB_TEST_PROCESS_BINARY"},
		{"three-node-graph-follower-restart", "MYCEL_LAB_TEST_PROCESS_PEER_TLS_BINARY"},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			binary := os.Getenv(tc.binaryEnv)
			if binary == "" {
				t.Skipf("set %s to an absolute path to a compatible myceld", tc.binaryEnv)
			}
			verifyLiveProcessGraphRestart(t, tc.scenario, binary)
		})
	}
}

func verifyLiveProcessGraphRestart(t *testing.T, name, binary string) {
	t.Helper()
	scenario := resolveProcessSmoke(t, name)
	scenario.Environment.Options = map[string]any{"binary": binary}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	result, err := RunScenario(ctx, scenario, Options{ConfirmDestructive: true, ArtifactRoot: t.TempDir()})
	if err != nil || result.Status != RunPassed {
		t.Fatalf("status=%s err=%v", result.Status, err)
	}
	var oracleReport processRestartGraphReport
	readProcessJSON(t, result.ArtifactRoot, "oracle/process-restart-graph.json", &oracleReport)
	if !oracleReport.OK || oracleReport.AcknowledgedBeforeRestart == 0 || oracleReport.VerifiedAfterRestart != oracleReport.AcknowledgedBeforeRestart || oracleReport.UnresolvedGraphCommits != 0 || oracleReport.Before == nil || oracleReport.After == nil || *oracleReport.Before != *oracleReport.After {
		t.Fatalf("missing nonvacuous graph restart proof: %+v", oracleReport)
	}
	type generation struct {
		Node                      string
		Generation                int
		ClusterIDHash, NodeIDHash string
		AppliedFence              map[string]uint64
		Child                     processowner.Snapshot
	}
	var restart struct {
		Before, After    generation
		GracefulStop     processowner.Action
		CommitFence      map[string]uint64
		OK               bool
		ObservedFollower *struct {
			GroupID                        string
			RaftNodeID, LeaderNodeID, Term uint64
			Generation                     int
			RecheckedAt                    time.Time
		}
	}
	readProcessJSON(t, result.ArtifactRoot, "environment/process-restart.json", &restart)
	if !restart.OK || restart.Before.Generation != 1 || restart.After.Generation != 2 || restart.Before.ClusterIDHash == "" || restart.Before.ClusterIDHash != restart.After.ClusterIDHash || restart.Before.NodeIDHash == "" || restart.Before.NodeIDHash != restart.After.NodeIDHash || restart.GracefulStop.Final.State != processowner.Reaped || restart.GracefulStop.Final.Exit == nil || restart.GracefulStop.Final.Exit.Code != 0 || !restart.GracefulStop.Final.StreamsClosed {
		t.Fatalf("missing identity continuity or graceful generation transition: %+v", restart)
	}
	if oracleReport.ReadbackNode != restart.Before.Node || restart.After.Node != restart.Before.Node || !restart.After.Child.StartedAt.After(restart.GracefulStop.CompletedAt) {
		t.Fatal("readback was not through the same voter after confirmed reap")
	}
	if scenario.Cluster.Nodes == 3 {
		role := restart.ObservedFollower
		if role == nil || role.GroupID != "system" || role.Term == 0 || role.Generation != 1 || role.RaftNodeID == 0 || role.RaftNodeID > 3 ||
			role.LeaderNodeID == 0 || role.LeaderNodeID > 3 || role.RaftNodeID == role.LeaderNodeID || role.RecheckedAt.IsZero() || role.RecheckedAt.After(restart.GracefulStop.RequestedAt) {
			t.Fatal("restart lacked a rechecked follower observation")
		}
		var availability struct {
			StoppedNode          string
			StoppedGeneration    int
			GraphWritesExercised *bool
			Samples              []struct {
				Node                  string
				StartedAt, FinishedAt time.Time
				StrongReadOK          bool
				Failure               string
			}
		}
		readProcessJSON(t, result.ArtifactRoot, "environment/process-restart-availability.json", &availability)
		if availability.StoppedNode != restart.Before.Node || availability.StoppedGeneration != 1 || availability.GraphWritesExercised == nil || *availability.GraphWritesExercised || len(availability.Samples) != 2 {
			t.Fatal("restart lacked a separate survivor read report")
		}
		seen := map[string]bool{restart.Before.Node: true}
		for _, sample := range availability.Samples {
			if sample.Node == "" || seen[sample.Node] || sample.StartedAt.Before(restart.GracefulStop.CompletedAt) || sample.FinishedAt.After(restart.After.Child.StartedAt) || sample.StrongReadOK != (sample.Failure == "") {
				t.Fatal("survivor sample was not observed while only the two original peers were running")
			}
			seen[sample.Node] = true
		}
	}
	if len(restart.CommitFence) != scenario.Cluster.Raft.PartitionCount+1 || len(restart.After.AppliedFence) != len(restart.CommitFence) {
		t.Fatal("incomplete Raft fence evidence")
	}
	for group, index := range restart.CommitFence {
		if index == 0 || restart.After.AppliedFence[group] < index {
			t.Fatal("pre-stop Raft fence was not observed applied")
		}
	}
	var cleanup struct{ PortsReleased, ScratchAbsent, VerifiedAbsent bool }
	readProcessJSON(t, result.ArtifactRoot, "environment/process-cleanup.json", &cleanup)
	if !cleanup.PortsReleased || !cleanup.ScratchAbsent || !cleanup.VerifiedAbsent {
		t.Fatal("restart run lacked verified cleanup")
	}
}

func processTestEvent(name string, target map[string]any) func(*spec.ResolvedScenario, *Options) {
	return func(s *spec.ResolvedScenario, _ *Options) {
		s.Phases[0].Events = []spec.EventSpec{{Type: name, Target: target}}
	}
}

func resolveProcessSmoke(t *testing.T, name string) spec.ResolvedScenario {
	t.Helper()
	path := filepath.Join(processScenarioProfiles(), "scenarios", name, name+".yaml")
	scenario, err := catalog.ResolveScenarioFile(path, catalog.ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return scenario
}

func processScenarioProfiles() string {
	return filepath.Join("..", "..", "..", "tests", "reliability")
}

func readProcessJSON(t *testing.T, root, name string, dst any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatal(err)
	}
}
