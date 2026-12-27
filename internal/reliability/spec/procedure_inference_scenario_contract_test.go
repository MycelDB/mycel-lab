package spec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestProcedureInferenceScenarioContractsValidate(t *testing.T) {
	root := filepath.Join("..", "..", "..", "tests", "reliability", "scenarios")
	paths := []string{
		filepath.Join(root, "compose-procedure-inference-control-emulator", "compose-procedure-inference-control-emulator.yaml"),
		filepath.Join(root, "k3d-procedure-inference-recovery", "k3d-procedure-inference-recovery.yaml"),
		filepath.Join(root, "k3d-procedure-inference-backup-restore", "k3d-procedure-inference-backup-restore.yaml"),
		filepath.Join(root, "compose-automation-follower-forwarding", "compose-automation-follower-forwarding.yaml"),
	}
	for _, path := range paths {
		t.Run(filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			loaded, err := LoadFile(path)
			if err != nil {
				t.Fatalf("LoadFile() error = %v", err)
			}
			scenario, ok := loaded.(Scenario)
			if !ok || scenario.ProcedureInference == nil {
				t.Fatalf("loaded=%T procedureInference=%+v", loaded, scenario.ProcedureInference)
			}
			if scenario.ProviderProfileRef != "openai-compatible-procedure-emulator" || scenario.ProcedureInference.TargetActorGroup != "graph-writers" || scenario.ProcedureInference.AuditActorGroup != "inference-auditors" {
				t.Fatalf("unexpected procedure inference contract: %+v", scenario.ProcedureInference)
			}
			if scenario.Environment.Driver == "compose" {
				files, ok := scenario.Environment.Options["composeFiles"].([]any)
				if !ok || len(files) == 0 {
					t.Fatal("compose scenario has no composeFiles")
				}
				for _, file := range files {
					name, ok := file.(string)
					if !ok {
						t.Fatalf("compose file is %T", file)
					}
					if _, err := os.Stat(filepath.Join("..", "..", "..", name)); err != nil {
						t.Fatalf("compose file %q: %v", name, err)
					}
				}
				initial := scenario.Phases[0].Events[0]
				if initial.Type != "cluster-recovery-wait" || initial.Target["timeout"] != "60s" || initial.Target["minimumStablePolls"] != 3 || initial.Target["requireZeroApplyLag"] != true || initial.Target["requireConsistentProgress"] != true || initial.Target["reuseEndpointSessions"] != true {
					t.Fatalf("compose initial recovery fence=%+v", initial)
				}
			}
		})
	}
}

func TestProcedureInferenceBackupRestoreScenarioRecoveryFences(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "scenarios", "k3d-procedure-inference-backup-restore", "k3d-procedure-inference-backup-restore.yaml")
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	scenario := loaded.(Scenario)
	phases := make(map[string]PhaseSpec, len(scenario.Phases))
	for _, phase := range scenario.Phases {
		phases[phase.Name] = phase
	}
	initial := phases["establish-backed-up-attempt"].Events[0]
	if initial.Type != "cluster-recovery-wait" || initial.Target["timeout"] != "2m" || initial.Target["minimumStablePolls"] != 3 || initial.Target["requireZeroApplyLag"] != true || initial.Target["requireConsistentProgress"] != true {
		t.Fatalf("initial recovery fence=%+v", initial)
	}
	if _, legacy := initial.Target["reuseEndpointSessions"]; legacy {
		t.Fatal("initial recovery fence retains removed endpoint-session option")
	}
	negativeControl := phases["create-post-backup-negative-control"]
	if stable := negativeControl.Events[2].Target["stableFor"]; stable != "3s" {
		t.Fatalf("post-backup terminal stability=%v, want 3s", stable)
	}
	restore := phases["restore-fresh-pvcs"]
	if len(restore.Events) != 3 || restore.Events[0].Type != "cluster-restore-apply" || restore.Events[1].Type != "cluster-recovery-wait" || restore.Events[2].Type != "procedure-inference-emulator-assert" {
		t.Fatalf("restore events=%+v, want apply, stable recovery, zero-call assertion", restore.Events)
	}
	recovery := restore.Events[1].Target
	if recovery["timeout"] != "2m" || recovery["minimumStablePolls"] != 3 || recovery["requireZeroApplyLag"] != true || recovery["requireConsistentProgress"] != true {
		t.Fatalf("post-restore recovery fence=%+v", recovery)
	}
	expectedSequences := map[string]string{
		"capture-system-backup":                 "cluster-backup-repository-create,cluster-backup-create,cluster-backup-validate,procedure-inference-emulator-assert",
		"create-post-backup-negative-control":   "procedure-inference-control,procedure-inference-node-create,procedure-inference-await-terminal,procedure-inference-emulator-assert",
		"restore-fresh-pvcs":                    "cluster-restore-apply,cluster-recovery-wait,procedure-inference-emulator-assert",
		"verify-restored-ledger-and-watermarks": "cluster-restore-verify,procedure-inference-await-terminal,procedure-inference-control,procedure-inference-node-create,procedure-inference-await-terminal,procedure-inference-emulator-assert,procedure-inference-control,procedure-inference-emulator-assert,procedure-inference-node-create,procedure-inference-await-terminal,procedure-inference-emulator-assert,procedure-inference-capacity-diagnostics-assert,cluster-backup-repository-delete",
	}
	for phaseName, expected := range expectedSequences {
		events := phases[phaseName].Events
		types := make([]string, 0, len(events))
		for _, event := range events {
			types = append(types, event.Type)
		}
		if observed := strings.Join(types, ","); observed != expected {
			t.Fatalf("phase %s events=%s, want %s", phaseName, observed, expected)
		}
	}
	establish := phases["establish-backed-up-attempt"]
	if establish.Events[6].Target["checkpoint"] != "disabled-barrier" {
		t.Fatalf("disable barrier checkpoint=%v", establish.Events[6].Target)
	}
	final := phases["verify-restored-ledger-and-watermarks"]
	if final.Events[0].Target["expectedNodes"] != 3 || final.Events[0].Target["expectedEdges"] != 1 || final.Events[1].Target["compareCheckpoint"] != "backed-up-ledger" || final.Events[2].Target["compareCheckpoint"] != "disabled-barrier" {
		t.Fatalf("restored identity checkpoints are incomplete: %+v", final.Events[:3])
	}
	for _, index := range []int{5, 7} {
		if final.Events[index].Target["minimumRequests"] != 0 || final.Events[index].Target["maximumRequests"] != 0 {
			t.Fatalf("provider exclusion assertion at index %d is incomplete: %+v", index, final.Events[index])
		}
	}
	if final.Events[10].Target["minimumRequests"] != 1 || final.Events[10].Target["maximumRequests"] != 1 || final.Events[12].Type != "cluster-backup-repository-delete" {
		t.Fatalf("final provider and cleanup bounds are incomplete: %+v", final.Events[10:])
	}
	finalAssertions, _ := scenario.Assertions["final"].(map[string]any)
	if finalAssertions["requireConvergedCounts"] != true || finalAssertions["requireNoAcknowledgedGraphTransactionLoss"] == true {
		t.Fatalf("final assertions=%+v, want registered fixture convergence without generic transaction-loss claim", finalAssertions)
	}
}

func TestProcedureInferenceReconciliationScenarioContract(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "scenarios", "compose-automation-reconciliation-recovery", "compose-automation-reconciliation-recovery.yaml")
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	scenario := loaded.(Scenario)
	if scenario.ProcedureInference == nil || scenario.ProcedureInference.ProcedureID == "" || scenario.ProcedureInference.BindingID == "" {
		t.Fatalf("procedure inference contract=%+v", scenario.ProcedureInference)
	}
	var sawSetup, sawStart, sawRestart, sawResume bool
	for _, phase := range scenario.Phases {
		for _, event := range phase.Events {
			switch event.Type {
			case "procedure-inference-setup":
				sawSetup = event.Target["reconciliation"] == true
			case "procedure-inference-reconciliation-start":
				if event.Target["expectExisting"] == true {
					sawResume = true
				} else {
					sawStart = true
				}
			case "rolling-restart":
				sawRestart = true
			}
		}
	}
	if !sawSetup || !sawStart || !sawRestart || !sawResume {
		t.Fatalf("reconciliation scenario lacks setup/start/restart/resume: setup=%t start=%t restart=%t resume=%t", sawSetup, sawStart, sawRestart, sawResume)
	}
}

func TestAutomationFollowerForwardingScenarioContract(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "scenarios", "compose-automation-follower-forwarding", "compose-automation-follower-forwarding.yaml")
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	scenario := loaded.(Scenario)
	raft, ok := scenario.ClusterOverrides["raft"].(map[string]any)
	if !ok {
		t.Fatalf("cluster raft override=%T, want map", scenario.ClusterOverrides["raft"])
	}
	if count, ok := strictPositiveInteger(raft["partitionCount"], 0); !ok || count != 1 {
		t.Fatalf("partitionCount=%v, want one partition", raft["partitionCount"])
	}
	clusterEnv, ok := scenario.ClusterOverrides["env"].(map[string]any)
	if !ok || clusterEnv["MYCELD_AUTOMATION_WORKER_INTERVAL"] != "500ms" {
		t.Fatalf("scenario worker interval=%v, want 500ms", clusterEnv["MYCELD_AUTOMATION_WORKER_INTERVAL"])
	}
	overlayPath := filepath.Join("..", "..", "..", "tests", "compose", "automation-reconciliation-ports.yml")
	overlayBytes, err := os.ReadFile(overlayPath)
	if err != nil {
		t.Fatalf("read Compose worker overlay: %v", err)
	}
	var overlay struct {
		Services map[string]struct {
			Environment map[string]any `yaml:"environment"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(overlayBytes, &overlay); err != nil {
		t.Fatalf("parse Compose worker overlay: %v", err)
	}
	for _, service := range []string{"myceld-a", "myceld-b", "myceld-c"} {
		if got := overlay.Services[service].Environment["MYCELD_AUTOMATION_WORKER_INTERVAL"]; got != "500ms" {
			t.Fatalf("%s worker interval=%v, want 500ms", service, got)
		}
	}
	var followerStart, followerRepeat, followerGet bool
	for _, phase := range scenario.Phases {
		for _, event := range phase.Events {
			switch event.Type {
			case "procedure-inference-reconciliation-start":
				if event.Target["requestFromFollower"] != true {
					t.Fatalf("reconciliation start does not require follower ingress: %+v", event.Target)
				}
				if event.Target["expectExisting"] == true {
					followerRepeat = true
				} else {
					followerStart = true
				}
			case "procedure-inference-reconciliation-await-terminal":
				followerGet = event.Target["requestFromFollower"] == true
			}
		}
	}
	if !followerStart || !followerRepeat || !followerGet {
		t.Fatalf("scenario lacks follower Start/idempotent repeat/Get: start=%t repeat=%t get=%t", followerStart, followerRepeat, followerGet)
	}
}

func TestProcedureInferenceEventTargetsFailClosed(t *testing.T) {
	tests := []struct {
		name, event string
		target      map[string]any
		contains    string
	}{
		{name: "unknown field", event: "procedure-inference-setup", target: map[string]any{"timeout": "1s", "prompt": "unsafe"}, contains: "unsupported field"},
		{name: "unbounded text", event: "procedure-inference-node-create", target: map[string]any{"nodeId": "n", "text": strings.Repeat("x", 4097)}, contains: "1-4096"},
		{name: "invalid stable duration", event: "procedure-inference-await-terminal", target: map[string]any{"stableFor": "0s"}, contains: "positive duration"},
		{name: "unbounded attempts", event: "procedure-inference-await-terminal", target: map[string]any{"minimumAttempts": 1, "maximumAttempts": 257}, contains: "256"},
		{name: "unknown control", event: "procedure-inference-control", target: map[string]any{"action": "revoke-all"}, contains: "enable or disable"},
		{name: "unsafe control checkpoint", event: "procedure-inference-control", target: map[string]any{"action": "disable", "checkpoint": "../unsafe"}, contains: "safe checkpoint"},
		{name: "conflicting control checkpoints", event: "procedure-inference-control", target: map[string]any{"action": "disable", "checkpoint": "before", "compareCheckpoint": "after"}, contains: "cannot set"},
		{name: "emulator string boolean", event: "procedure-inference-emulator-assert", target: validEmulatorTarget(map[string]any{"requireSingleItem": "maybe"}), contains: "must be boolean"},
		{name: "emulator invalid outcome count", event: "procedure-inference-emulator-assert", target: validEmulatorTarget(map[string]any{"minimumOutcomes": map[string]any{"success": "nope"}}), contains: "bounded nonnegative integers"},
		{name: "emulator blank model", event: "procedure-inference-emulator-assert", target: validEmulatorTarget(map[string]any{"expectedModels": []any{""}}), contains: "nonempty string list"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateProcedureInferenceEventTarget(test.event, test.target)
			if err == nil || !strings.Contains(err.Error(), test.contains) {
				t.Fatalf("error=%v, want %q", err, test.contains)
			}
		})
	}
}

func TestProcedureInferenceEmulatorTargetAllowsExactZeroAfterNamespaceReset(t *testing.T) {
	target := map[string]any{"minimumRequests": 0, "maximumRequests": 0, "maximumBatchItems": 1, "maximumAttemptsPerInput": 1, "authorization": "absent"}
	if err := ValidateProcedureInferenceEventTarget("procedure-inference-emulator-assert", target); err != nil {
		t.Fatalf("zero-request emulator assertion error=%v", err)
	}
}

func validEmulatorTarget(overrides map[string]any) map[string]any {
	target := map[string]any{
		"minimumRequests": 1, "maximumRequests": 2, "requireSingleItem": true,
		"maximumBatchItems": 1, "maximumAttemptsPerInput": 2, "authorization": "absent",
		"expectedModels": []any{"model"}, "minimumOutcomes": map[string]any{"success": 1}, "minimumStatuses": map[string]any{"200": 1},
	}
	for key, value := range overrides {
		target[key] = value
	}
	return target
}

func TestProcedureInferenceRequestFromFollowerTargetValidation(t *testing.T) {
	for _, event := range []string{"procedure-inference-reconciliation-start", "procedure-inference-reconciliation-await-terminal"} {
		t.Run(event, func(t *testing.T) {
			if err := ValidateProcedureInferenceEventTarget(event, map[string]any{"requestFromFollower": true}); err != nil {
				t.Fatalf("boolean requestFromFollower rejected: %v", err)
			}
			if err := ValidateProcedureInferenceEventTarget(event, map[string]any{"requestFromFollower": "true"}); err == nil || !strings.Contains(err.Error(), "must be boolean") {
				t.Fatalf("string requestFromFollower error=%v, want boolean validation failure", err)
			}
		})
	}
}
