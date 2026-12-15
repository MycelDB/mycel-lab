package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSemanticBudgetRetainedScopeUsesAdvertisedPageSizeAndRejectsFilterViolations(t *testing.T) {
	if got := advertisedSemanticProviderBudgetPageSize(500); got != 500 {
		t.Fatalf("advertised page size=%d, want 500", got)
	}
	if got := advertisedSemanticProviderBudgetPageSize(0); got != 100 {
		t.Fatalf("fallback page size=%d, want 100", got)
	}
	now := time.Now().UTC()
	resources := &provision.SemanticResources{SpaceID: "space-a", SemanticRuleID: "rule-a", EmbeddingBindingKey: "search", ProviderBudgetScopeID: "scope-a", ExpectedProviderBudget: &adminv1.SemanticProviderBudgetPolicy{CorrelationId: "run-a"}}
	valid := &adminv1.SemanticProviderBudgetScopeReference{BudgetScopeId: "scope-a", SemanticRuleId: "rule-a", EmbeddingBindingKey: "search", CorrelationId: "run-a", CreatedAt: timestamppb.New(now), RetentionUntil: timestamppb.New(now.Add(time.Hour))}
	if err := validateRetainedSemanticProviderBudgetScope(valid, resources); err != nil {
		t.Fatalf("valid scope rejected: %v", err)
	}
	invalid := proto.Clone(valid).(*adminv1.SemanticProviderBudgetScopeReference)
	invalid.SemanticRuleId = "wrong-rule"
	if err := validateRetainedSemanticProviderBudgetScope(invalid, resources); err == nil {
		t.Fatal("retained scope filter violation was accepted")
	}
	invalidTimestamp := proto.Clone(valid).(*adminv1.SemanticProviderBudgetScopeReference)
	invalidTimestamp.RetentionUntil = &timestamppb.Timestamp{Seconds: 253402300800}
	if err := validateRetainedSemanticProviderBudgetScope(invalidTimestamp, resources); err == nil {
		t.Fatal("invalid retained scope timestamp was accepted")
	}
}

func TestSemanticBudgetSnapshotCannotChangeAfterLeadingEmptyPage(t *testing.T) {
	first := &adminv1.ListSemanticProviderBudgetAttemptEventsResponse{EarliestRetainedEventSequence: 4, SnapshotHighWaterSequence: 10, NextPageToken: "next"}
	var earliest, snapshot uint64
	if err := captureSemanticProviderBudgetSnapshot(0, first, &earliest, &snapshot); err != nil {
		t.Fatal(err)
	}
	if earliest != 4 || snapshot != 10 {
		t.Fatalf("snapshot capture earliest=%d high-water=%d", earliest, snapshot)
	}
	second := &adminv1.ListSemanticProviderBudgetAttemptEventsResponse{SnapshotHighWaterSequence: 11}
	if err := captureSemanticProviderBudgetSnapshot(1, second, &earliest, &snapshot); err == nil {
		t.Fatal("snapshot change after leading empty page was accepted")
	}
}

func TestSemanticBudgetEventTimestampsRejectMalformedEvidence(t *testing.T) {
	now := time.Now().UTC()
	valid := &adminv1.SemanticProviderBudgetAttemptEvent{RecordedAt: timestamppb.New(now), ReservedUntil: timestamppb.New(now.Add(time.Minute))}
	if !semanticBudgetEventTimestampsValid(valid) {
		t.Fatal("valid event timestamps were rejected")
	}
	invalidRecorded := proto.Clone(valid).(*adminv1.SemanticProviderBudgetAttemptEvent)
	invalidRecorded.RecordedAt = &timestamppb.Timestamp{Seconds: 253402300800}
	if semanticBudgetEventTimestampsValid(invalidRecorded) {
		t.Fatal("invalid recorded_at was accepted")
	}
	invalidReservation := proto.Clone(valid).(*adminv1.SemanticProviderBudgetAttemptEvent)
	invalidReservation.ReservedUntil = &timestamppb.Timestamp{Nanos: -1}
	if semanticBudgetEventTimestampsValid(invalidReservation) {
		t.Fatal("invalid reserved_until was accepted")
	}
}

func TestSemanticBudgetReconciliationRejectsUnknownEnumsAndOverflow(t *testing.T) {
	if knownSemanticBudgetScopeState(adminv1.SemanticProviderBudgetScopeState(99)) || knownSemanticBudgetDenialReason(adminv1.SemanticProviderBudgetDenialReason(99)) || knownSemanticBudgetAttemptState(adminv1.SemanticProviderBudgetAttemptState(99)) || knownSemanticBudgetOutcome(adminv1.SemanticProviderBudgetOutcomeCategory(99)) {
		t.Fatal("unknown semantic provider budget enum was accepted")
	}
	if !semanticBudgetTerminalOutcomeMatches(&adminv1.SemanticProviderBudgetAttemptEvent{State: adminv1.SemanticProviderBudgetAttemptState_SEMANTIC_PROVIDER_BUDGET_ATTEMPT_STATE_SUCCEEDED, OutcomeCategory: adminv1.SemanticProviderBudgetOutcomeCategory_SEMANTIC_PROVIDER_BUDGET_OUTCOME_CATEGORY_SUCCESS, OutcomeKnown: true}) {
		t.Fatal("valid terminal outcome pair was rejected")
	}
	if semanticBudgetTerminalOutcomeMatches(&adminv1.SemanticProviderBudgetAttemptEvent{State: adminv1.SemanticProviderBudgetAttemptState_SEMANTIC_PROVIDER_BUDGET_ATTEMPT_STATE_SUCCEEDED, OutcomeCategory: adminv1.SemanticProviderBudgetOutcomeCategory_SEMANTIC_PROVIDER_BUDGET_OUTCOME_CATEGORY_AMBIGUOUS}) {
		t.Fatal("contradictory terminal outcome pair was accepted")
	}
	ambiguous := &adminv1.SemanticProviderBudgetAttemptEvent{State: adminv1.SemanticProviderBudgetAttemptState_SEMANTIC_PROVIDER_BUDGET_ATTEMPT_STATE_FAILED, OutcomeCategory: adminv1.SemanticProviderBudgetOutcomeCategory_SEMANTIC_PROVIDER_BUDGET_OUTCOME_CATEGORY_AMBIGUOUS, ReservedInputTokens: 10, ChargedInputTokens: 10, ReservedProviderMillis: 20, ChargedProviderMillis: 20, ReservedCostMicros: 30, ChargedCostMicros: 30}
	if !semanticBudgetTerminalOutcomeMatches(ambiguous) || !semanticBudgetUnknownOutcomeIsConservative(ambiguous) {
		t.Fatal("conservative transport-ambiguous failed terminal was rejected")
	}
	canceledAmbiguous := &adminv1.SemanticProviderBudgetAttemptEvent{State: adminv1.SemanticProviderBudgetAttemptState_SEMANTIC_PROVIDER_BUDGET_ATTEMPT_STATE_CANCELED, OutcomeCategory: adminv1.SemanticProviderBudgetOutcomeCategory_SEMANTIC_PROVIDER_BUDGET_OUTCOME_CATEGORY_AMBIGUOUS, ReservedInputTokens: 10, ChargedInputTokens: 10, ReservedProviderMillis: 20, ChargedProviderMillis: 20, ReservedCostMicros: 30, ChargedCostMicros: 30}
	if !semanticBudgetTerminalOutcomeMatches(canceledAmbiguous) || !semanticBudgetUnknownOutcomeIsConservative(canceledAmbiguous) {
		t.Fatal("conservative canceled-ambiguous terminal was rejected")
	}
	ambiguous.UsageKnown = true
	ambiguous.ChargedInputTokens = 1
	if semanticBudgetUnknownOutcomeIsConservative(ambiguous) {
		t.Fatal("undercharged ambiguous terminal was accepted")
	}
	if value, overflow := checkedSemanticBudgetSum(math.MaxInt64, 1, false); value != math.MaxInt64 || !overflow {
		t.Fatalf("checked sum=(%d,%t), want saturated overflow", value, overflow)
	}
}

func TestDriverRuntimeCleansSensitiveSystemBackupHostDirectories(t *testing.T) {
	if safeSystemBackupHostDir(string(os.PathSeparator)) {
		t.Fatal("filesystem root accepted as backup cleanup path")
	}
	hostDir := t.TempDir()
	archive := filepath.Join(hostDir, "system-backup.tar")
	if err := os.WriteFile(archive, []byte("sensitive"), 0o600); err != nil {
		t.Fatal(err)
	}
	runtime := NewDriverRuntime(nil, env.Environment{})
	runtime.systemBackups["default"] = SystemBackupOperationResult{HostDir: hostDir}
	if err := runtime.CleanupSensitiveHostArtifacts(); err != nil {
		t.Fatalf("CleanupSensitiveHostArtifacts() error=%v", err)
	}
	if _, err := os.Stat(hostDir); !os.IsNotExist(err) {
		t.Fatalf("host backup directory still exists: %v", err)
	}
	runtime.systemBackups["unsafe"] = SystemBackupOperationResult{HostDir: string(os.PathSeparator)}
	if err := runtime.CleanupSensitiveHostArtifacts(); err == nil {
		t.Fatal("unsafe sensitive cleanup path did not fail closed")
	}
}

func TestEventScheduleStartsAtPhaseBoundary(t *testing.T) {
	phase := spec.PhaseSpec{Name: "outage", Events: []spec.EventSpec{{Type: "pod-stop", Target: map[string]any{"pod": "myceld-1"}}}}
	recorder := &recordingEventRecorder{}
	if err := (LocalRuntime{}).ExecutePhaseEvents(context.Background(), phase, true, recorder); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	if len(recorder.records) != 2 {
		t.Fatalf("records=%d, want start+complete", len(recorder.records))
	}
	if recorder.records[0].Type != "event-started" || recorder.records[0].PhaseName != "outage" || recorder.records[0].EventType != "pod-stop" {
		t.Fatalf("first record not event-started at phase boundary: %+v", recorder.records[0])
	}
}

func TestLiveSemanticLocalRuntimeRedactsDryRunTargets(t *testing.T) {
	phase := spec.PhaseSpec{Name: "search", Events: []spec.EventSpec{{Type: "semantic-search-assert", Target: map[string]any{"query": "classification-sensitive-query", "expectedNodeIds": []string{"private-node-id"}, "limit": 1}}}}
	recorder := &recordingEventRecorder{}
	if err := (LocalRuntime{LiveSemanticProvider: true}).ExecutePhaseEvents(context.Background(), phase, true, recorder); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	encoded, err := json.Marshal(recorder.records)
	if err != nil {
		t.Fatal(err)
	}
	for _, sensitive := range []string{"classification-sensitive-query", "private-node-id", "expectedNodeIds"} {
		if strings.Contains(string(encoded), sensitive) {
			t.Fatalf("dry-run records leaked %q: %s", sensitive, encoded)
		}
	}
	if !strings.Contains(string(encoded), "sensitiveSemanticInputsRedacted") {
		t.Fatalf("dry-run records lack redaction marker: %s", encoded)
	}
}

func TestExpectedDegradationDoesNotMaskCorrectnessFailure(t *testing.T) {
	phase := spec.PhaseSpec{Name: "outage", Outcome: map[string]string{"availability": "expected-degradation"}}
	if !FailureIsMaskedByExpectedDegradation(phase, FailureUnavailable) {
		t.Fatal("unavailable failure should be expected degradation")
	}
	if FailureIsMaskedByExpectedDegradation(phase, FailureCorrectness) {
		t.Fatal("correctness failure must not be masked")
	}
	if !CorrectnessFailureFailsScenario(phase) {
		t.Fatal("correctness failure should fail scenario")
	}
}

func TestPodNameTargetingIsDeterministic(t *testing.T) {
	target := map[string]any{"pod": "myceld-2"}
	if PodName(target) != "myceld-2" || PodName(target) != "myceld-2" {
		t.Fatalf("pod targeting is not deterministic")
	}
}

func TestNodeRestartAcceptsOrdinalTarget(t *testing.T) {
	phase := spec.PhaseSpec{Name: "restart", Events: []spec.EventSpec{{Type: "node-restart", Target: map[string]any{"ordinal": 1}}}}
	if err := (LocalRuntime{}).ExecutePhaseEvents(context.Background(), phase, true, nil); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
}

func TestHostCommandRequiresCommandTarget(t *testing.T) {
	phase := spec.PhaseSpec{Name: "host", Events: []spec.EventSpec{{Type: "host-command", Target: map[string]any{}}}}
	if err := (LocalRuntime{}).ExecutePhaseEvents(context.Background(), phase, true, nil); err == nil {
		t.Fatal("ExecutePhaseEvents() error=nil, want missing command target")
	}
}

func TestUserBackupEventBuildsExportCommandFromActorAssignment(t *testing.T) {
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", Username: "mlab-writer"}}}
	cmd, actorID, username, err := userBackupCommand("user-backup-export", map[string]any{"actorId": "writer-0", "file": "/tmp/user.tar.zst", "compression": "zstd", "sourceLabel": "test"}, resources, "/tmp/user.tar.zst")
	if err != nil {
		t.Fatalf("userBackupCommand() error=%v", err)
	}
	joined := strings.Join(cmd, " ")
	for _, want := range []string{"admin user-backup export", "--source-username mlab-writer", "--file /tmp/user.tar.zst", "--compression zstd", "--source-label test"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("command %q missing %q", joined, want)
		}
	}
	if actorID != "writer-0" || username != "mlab-writer" {
		t.Fatalf("actorID=%q username=%q", actorID, username)
	}
}

func TestUserBackupImportBuildsCreateUserExecuteCommand(t *testing.T) {
	cmd, _, username, err := userBackupCommand("user-backup-import", map[string]any{"file": "/tmp/user.tar.zst", "targetUsername": "restored", "createUser": true, "execute": true, "domainImportMode": "append"}, nil, "/tmp/user.tar.zst")
	if err != nil {
		t.Fatalf("userBackupCommand() error=%v", err)
	}
	joined := strings.Join(cmd, " ")
	for _, want := range []string{"admin user-backup import", "--file /tmp/user.tar.zst", "--target-username restored", "--create-user", "--new-password", "--execute", "--domain-import-mode append"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("command %q missing %q", joined, want)
		}
	}
	if username != "restored" {
		t.Fatalf("username=%q, want restored", username)
	}
}

func TestDriverRuntimeRepeatsNodeRestartWithOrdinalSequence(t *testing.T) {
	driver := &recordingDriver{}
	runtime := NewDriverRuntime(driver, env.Environment{Name: "test", Driver: "test"})
	phase := spec.PhaseSpec{Name: "restart", Events: []spec.EventSpec{{Type: "node-restart", Target: map[string]any{"ordinalSequence": []any{0, 1, 2}}, Repeat: 5}}}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, nil); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	want := []int{0, 1, 2, 0, 1}
	if len(driver.restarted) != len(want) {
		t.Fatalf("restarted=%v, want %v", driver.restarted, want)
	}
	for i := range want {
		if driver.restarted[i] != want[i] {
			t.Fatalf("restarted=%v, want %v", driver.restarted, want)
		}
	}
}

func TestDriverRuntimeExecutesStatefulSetImageUpgrade(t *testing.T) {
	driver := &recordingDriver{}
	runtime := NewDriverRuntime(driver, env.Environment{Name: "test", Driver: "test"})
	phase := spec.PhaseSpec{Name: "upgrade", Events: []spec.EventSpec{{Type: "statefulset-image-upgrade", Target: map[string]any{"statefulSet": "myceld", "container": "myceld", "image": "myceldb/mycel:v0.19.3", "rolloutTimeout": "10m"}}}}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, nil); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	if driver.imageUpdate.Image != "myceldb/mycel:v0.19.3" || driver.imageUpdate.StatefulSet != "myceld" || driver.imageUpdate.Container != "myceld" || driver.imageUpdate.Timeout.String() != "10m0s" {
		t.Fatalf("imageUpdate=%+v", driver.imageUpdate)
	}
}

func TestStatefulSetImageUpgradeRequiresImage(t *testing.T) {
	phase := spec.PhaseSpec{Name: "upgrade", Events: []spec.EventSpec{{Type: "statefulset-image-upgrade", Target: map[string]any{}}}}
	if err := (LocalRuntime{}).ExecutePhaseEvents(context.Background(), phase, true, nil); err == nil {
		t.Fatal("ExecutePhaseEvents() error=nil, want missing image target")
	}
}

func TestDriverRuntimeAwaitsTerminalCommonFolioAutomationFixture(t *testing.T) {
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "automation runs") {
			return env.ExecResult{Stdout: `{"invocations":[{"id":"inv-1","status":"failed","claim_version":2,"updated_at":"2026-10-19T18:00:00Z"}]}`}, nil
		}
		return env.ExecResult{Stdout: `{}`}, nil
	}}
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "graph-writers-0", GroupName: "graph-writers", BehaviorType: "graph-transaction", SpaceID: "space-1", DomainID: "11111111-1111-4111-8111-111111111111", PrincipalID: "22222222-2222-4222-8222-222222222222"}}}
	runtime := NewDriverRuntimeWithResources(driver, env.Environment{Name: "test", Driver: "test"}, resources)
	phase := spec.PhaseSpec{Name: "fixture", Events: []spec.EventSpec{{Type: "commonfolio-automation-await-terminal", Target: map[string]any{"limit": 1, "timeout": "50ms", "interval": "1ms"}}}}
	recorder := &recordingEventRecorder{}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, recorder); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	if len(recorder.records) != 2 {
		t.Fatalf("records=%d, want start+complete", len(recorder.records))
	}
	payload, ok := recorder.records[1].Payload["commonfolioTerminalFixture"].(CommonFolioTerminalFixtureResult)
	if !ok || !payload.Ready || len(payload.Assignments) != 1 || len(payload.Assignments[0].TerminalInvocations) != 1 {
		t.Fatalf("terminal fixture payload=%+v", recorder.records[1].Payload)
	}
}

func TestCommonFolioTerminalFixtureTimeoutCancelsBlockedInspection(t *testing.T) {
	driver := &recordingDriver{execWithContext: func(ctx context.Context, _ string) (env.ExecResult, error) {
		<-ctx.Done()
		return env.ExecResult{Stderr: ctx.Err().Error()}, ctx.Err()
	}}
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "graph-writers-0", GroupName: "graph-writers", BehaviorType: "graph-transaction", SpaceID: "space-1", DomainID: "11111111-1111-4111-8111-111111111111", PrincipalID: "22222222-2222-4222-8222-222222222222"}}}
	runtime := NewDriverRuntimeWithResources(driver, env.Environment{Name: "test", Driver: "test"}, resources)
	phase := spec.PhaseSpec{Name: "fixture", Events: []spec.EventSpec{{Type: "commonfolio-automation-await-terminal", Target: map[string]any{"limit": 1, "timeout": "10ms", "interval": "1ms"}}}}
	started := time.Now()
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, &recordingEventRecorder{}); err == nil || !strings.Contains(err.Error(), "within 10ms") {
		t.Fatalf("ExecutePhaseEvents() error=%v, want bounded terminal fixture timeout", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("terminal fixture timeout elapsed=%s, want <=1s", elapsed)
	}
}

func TestDriverRuntimeWaitsForAllClusterRaftGroupLeaders(t *testing.T) {
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		if strings.Contains(command, "cluster raft-groups") {
			return env.ExecResult{Stdout: `{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy"},{"group_id":"space-partition-0","leader_node_id":2,"health":"healthy"}]}`}, nil
		}
		return env.ExecResult{Stdout: `{}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 1}}}
	runtime := NewDriverRuntimeWithScenario(driver, env.Environment{Name: "test", Driver: "test"}, scenario, nil)
	phase := spec.PhaseSpec{Name: "recovery", Events: []spec.EventSpec{{Type: "cluster-recovery-wait", Target: map[string]any{"ordinals": []any{0}, "timeout": "50ms", "interval": "1ms"}}}}
	recorder := &recordingEventRecorder{}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, recorder); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	payload, ok := recorder.records[1].Payload["clusterRecovery"].(ClusterRecoveryWaitResult)
	if !ok || !payload.Ready || payload.ExpectedGroups != 2 || len(payload.Nodes) != 1 || !payload.Nodes[0].RaftGroupsReady {
		t.Fatalf("cluster recovery payload=%+v", recorder.records[1].Payload)
	}
}

func TestClusterRecoveryRequiresExactRaftGroupIdentities(t *testing.T) {
	expected := requiredRaftGroupIDs(1)
	for _, tc := range []struct {
		name   string
		groups []clusterRaftGroup
		check  func(ClusterRecoveryNodeResult) bool
	}{
		{
			name:   "missing system replaced by extra group",
			groups: []clusterRaftGroup{{GroupID: "space-partition-0", LeaderNodeID: 1, Health: "healthy"}, {GroupID: "other", LeaderNodeID: 1, Health: "healthy"}},
			check: func(result ClusterRecoveryNodeResult) bool {
				return len(result.MissingGroups) == 1 && result.MissingGroups[0] == "system" && len(result.UnexpectedGroups) == 1 && result.UnexpectedGroups[0] == "other"
			},
		},
		{
			name:   "missing partition replaced by duplicate system",
			groups: []clusterRaftGroup{{GroupID: "system", LeaderNodeID: 1, Health: "healthy"}, {GroupID: "system", LeaderNodeID: 1, Health: "healthy"}},
			check: func(result ClusterRecoveryNodeResult) bool {
				return len(result.MissingGroups) == 1 && result.MissingGroups[0] == "space-partition-0" && len(result.DuplicateGroups) == 1 && result.DuplicateGroups[0] == "system"
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := ClusterRecoveryNodeResult{}
			evaluateClusterRaftGroups(&result, tc.groups, expected, false, false)
			if result.RaftGroupsReady || result.RaftGroupsError == "" || !tc.check(result) {
				t.Fatalf("result=%+v, want exact identity failure", result)
			}
		})
	}
}

func TestClusterRecoveryRejectsApplyLagWhenZeroLagRequired(t *testing.T) {
	result := ClusterRecoveryNodeResult{}
	evaluateClusterRaftGroups(&result, []clusterRaftGroup{{GroupID: "system", LeaderNodeID: 1, Health: "healthy", CommitIndex: recoveryUint64(10), AppliedIndex: recoveryUint64(9), LastIndex: 10}}, []string{"system"}, true, true)
	if result.RaftGroupsReady || len(result.LaggingGroups) != 1 || result.LaggingGroups[0] != "system:1" || !strings.Contains(result.RaftGroupsError, "apply lag") {
		t.Fatalf("result=%+v, want zero-lag rejection", result)
	}
}

func recoveryUint64(value uint64) *uint64 {
	return &value
}

func TestClusterRecoveryRejectsMissingCommittedProgressEvidence(t *testing.T) {
	result := ClusterRecoveryNodeResult{}
	evaluateClusterRaftGroups(&result, []clusterRaftGroup{{GroupID: "system", LeaderNodeID: 1, Health: "healthy"}}, []string{"system"}, true, true)
	if result.RaftGroupsReady || !reflect.DeepEqual(result.MissingProgressGroups, []string{"system"}) || !strings.Contains(result.RaftGroupsError, "missing committed progress") {
		t.Fatalf("result=%+v, want missing progress rejection", result)
	}
}

func TestClusterRecoveryFenceRejectsHealthyGroupsWithoutProgressFields(t *testing.T) {
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		return env.ExecResult{Stdout: `{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy"}]}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 0}}}
	result, err := executeClusterRecoveryWaitEvent(context.Background(), driver, env.Environment{Name: "test", Driver: "test"}, scenario, map[string]any{"ordinals": []any{0}, "timeout": "10ms", "interval": "1ms", "minimumStablePolls": 1, "requireZeroApplyLag": true, "requireConsistentProgress": true})
	if err == nil || result.Ready || result.RejectionCounts.ProgressMissing == 0 || result.LastRejectedPoll == nil || !reflect.DeepEqual(result.LastRejectedPoll.Nodes[0].Reasons, []string{"progress-missing"}) {
		t.Fatalf("result=%+v error=%v, want fail-closed missing progress fence", result, err)
	}
}

func TestClusterRecoveryRequiresConfiguredConsecutiveStablePolls(t *testing.T) {
	raftCalls := 0
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		if strings.Contains(command, "cluster raft-groups") {
			raftCalls++
			return env.ExecResult{Stdout: fmt.Sprintf(`{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy","commit_index":%d,"applied_index":%d,"last_index":%d}]}`, raftCalls, raftCalls, raftCalls)}, nil
		}
		return env.ExecResult{Stdout: `{}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 0}}}
	runtime := NewDriverRuntimeWithScenario(driver, env.Environment{Name: "test", Driver: "test"}, scenario, nil)
	phase := spec.PhaseSpec{Name: "recovery", Events: []spec.EventSpec{{Type: "cluster-recovery-wait", Target: map[string]any{"ordinals": []any{0}, "timeout": "100ms", "interval": "1ms", "minimumStablePolls": 3, "requireZeroApplyLag": true, "requireConsistentProgress": true}}}}
	recorder := &recordingEventRecorder{}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, recorder); err != nil {
		t.Fatal(err)
	}
	payload := recorder.records[1].Payload["clusterRecovery"].(ClusterRecoveryWaitResult)
	if payload.Attempts != 3 || payload.StablePolls != 3 || payload.MinimumStablePolls != 3 || !payload.RequireZeroApplyLag || !payload.RequireConsistentProgress {
		t.Fatalf("payload=%+v, want three consecutive stable polls", payload)
	}
}

func TestClusterRecoveryRejectsRegressingProgress(t *testing.T) {
	result := ClusterRecoveryNodeResult{RaftGroupsReady: true, progress: map[string]clusterRaftProgress{"system": {CommitIndex: 9, AppliedIndex: 9}}}
	enforceClusterProgressConsistency(&result, map[string]clusterRaftProgress{"system": {CommitIndex: 10, AppliedIndex: 10}})
	if result.RaftGroupsReady || len(result.RegressingGroups) != 1 || result.RegressingGroups[0] != "system" || !strings.Contains(result.RaftGroupsError, "regressing") {
		t.Fatalf("result=%+v, want committed progress regression rejection", result)
	}
}

func TestClusterRecoveryRegressionEvidencePreservesUint64Exactly(t *testing.T) {
	const high = uint64(9007199254740994)
	result := ClusterRecoveryNodeResult{RaftGroupsReady: true, progress: map[string]clusterRaftProgress{"system": {CommitIndex: high - 1, AppliedIndex: high - 2}}}
	enforceClusterProgressConsistency(&result, map[string]clusterRaftProgress{"system": {CommitIndex: high, AppliedIndex: high}})
	want := []ClusterRecoveryProgressRegression{{GroupID: "system", ObservedCommitIndex: "9007199254740993", HighWaterCommitIndex: "9007199254740994", ObservedAppliedIndex: "9007199254740992", HighWaterAppliedIndex: "9007199254740994"}}
	if !reflect.DeepEqual(result.ProgressRegressions, want) {
		t.Fatalf("regressions=%+v, want exact decimal evidence %+v", result.ProgressRegressions, want)
	}
}

func TestClusterRecoveryAllowsUncommittedLastIndexRegression(t *testing.T) {
	result := ClusterRecoveryNodeResult{}
	evaluateClusterRaftGroups(&result, []clusterRaftGroup{{GroupID: "system", LeaderNodeID: 1, Health: "healthy", CommitIndex: recoveryUint64(10), AppliedIndex: recoveryUint64(10), LastIndex: 9}}, []string{"system"}, true, true)
	enforceClusterProgressConsistency(&result, map[string]clusterRaftProgress{"system": {CommitIndex: 10, AppliedIndex: 10}})
	if !result.RaftGroupsReady || len(result.RegressingGroups) != 0 {
		t.Fatalf("result=%+v, want uncommitted last-index replacement retained as diagnostics only", result)
	}
}

func TestClusterRecoveryAllowsLastIndexReplacementAcrossPolls(t *testing.T) {
	raftCalls := 0
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		if strings.Contains(command, "cluster raft-groups") {
			raftCalls++
			lastIndex := 10
			if raftCalls > 1 {
				lastIndex = 9
			}
			return env.ExecResult{Stdout: fmt.Sprintf(`{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy","commit_index":10,"applied_index":10,"last_index":%d}]}`, lastIndex)}, nil
		}
		return env.ExecResult{Stdout: `{}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 0}}}
	result, err := executeClusterRecoveryWaitEvent(context.Background(), driver, env.Environment{Name: "test", Driver: "test"}, scenario, map[string]any{"ordinals": []any{0}, "timeout": "100ms", "interval": "1ms", "minimumStablePolls": 3, "requireZeroApplyLag": true, "requireConsistentProgress": true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Ready || result.Attempts != 3 || result.RejectedPolls != 0 {
		t.Fatalf("result=%+v, want last-index replacement to remain diagnostic only", result)
	}
}

func TestClusterRecoveryProgressHighWaterCannotBeForgotten(t *testing.T) {
	run := func(t *testing.T, sequence []int, timeout string) (ClusterRecoveryWaitResult, error) {
		t.Helper()
		raftCalls := 0
		driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
			if strings.Contains(command, "cluster readiness check") {
				return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
			}
			if strings.Contains(command, "cluster raft-groups") {
				index := raftCalls
				if index >= len(sequence) {
					index = len(sequence) - 1
				}
				raftCalls++
				value := sequence[index]
				return env.ExecResult{Stdout: fmt.Sprintf(`{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy","commit_index":%d,"applied_index":%d,"last_index":%d}]}`, value, value, value)}, nil
			}
			return env.ExecResult{Stdout: `{}`}, nil
		}}
		scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 0}}}
		return executeClusterRecoveryWaitEvent(context.Background(), driver, env.Environment{Name: "test", Driver: "test"}, scenario, map[string]any{"ordinals": []any{0}, "timeout": timeout, "interval": "1ms", "minimumStablePolls": 3, "requireConsistentProgress": true})
	}
	t.Run("regressed plateau times out", func(t *testing.T) {
		result, err := run(t, []int{10, 9}, "20ms")
		if err == nil || result.Ready {
			t.Fatalf("result=%+v error=%v, want retained high-water timeout", result, err)
		}
		if result.RejectedPolls == 0 || result.RejectionCounts.ProgressRollback == 0 || result.LastRejectedPoll == nil || result.LastRejectedPoll.Attempt > result.Attempts || len(result.LastRejectedPoll.Nodes) != 1 || !reflect.DeepEqual(result.LastRejectedPoll.Nodes[0].Reasons, []string{"progress-rollback"}) || !reflect.DeepEqual(result.LastRejectedPoll.Nodes[0].ProgressRegressions, []ClusterRecoveryProgressRegression{{GroupID: "system", ObservedCommitIndex: "9", HighWaterCommitIndex: "10", ObservedAppliedIndex: "9", HighWaterAppliedIndex: "10"}}) {
			t.Fatalf("result=%+v, want bounded prior-poll rollback evidence", result)
		}
	})
	t.Run("recovery to high water can stabilize", func(t *testing.T) {
		result, err := run(t, []int{10, 9, 10, 10, 10}, "100ms")
		if err != nil {
			t.Fatal(err)
		}
		if !result.Ready || result.Attempts != 5 || result.StablePolls != 3 {
			t.Fatalf("result=%+v, want three stable polls only after high-water recovery", result)
		}
	})
}

func TestDriverRuntimeRecordsPartialClusterRecoveryDiagnosticsOnFailure(t *testing.T) {
	driver := &recordingDriver{execResult: func(command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		if strings.Contains(command, "cluster raft-groups") {
			return env.ExecResult{Stdout: `{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy"}]}`}, nil
		}
		return env.ExecResult{Stdout: `{}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 1}}}
	runtime := NewDriverRuntimeWithScenario(driver, env.Environment{Name: "test", Driver: "test"}, scenario, nil)
	phase := spec.PhaseSpec{Name: "recovery", Events: []spec.EventSpec{{Type: "cluster-recovery-wait", Target: map[string]any{"ordinals": []any{0}, "timeout": "1ms", "interval": "1ms"}}}}
	recorder := &recordingEventRecorder{}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, recorder); err == nil {
		t.Fatal("ExecutePhaseEvents() error=nil, want recovery timeout")
	}
	if len(recorder.records) != 2 || recorder.records[1].Type != "event-failed" {
		t.Fatalf("records=%+v, want start+failed", recorder.records)
	}
	payload, ok := recorder.records[1].Payload["clusterRecovery"].(ClusterRecoveryWaitResult)
	if !ok || payload.Ready || len(payload.Nodes) != 1 || payload.Nodes[0].GroupCount != 1 || payload.Nodes[0].RaftGroupsError == "" {
		t.Fatalf("partial cluster recovery payload=%+v", recorder.records[1].Payload)
	}
}

func TestClusterRecoveryTimeoutCancelsBlockedInspection(t *testing.T) {
	driver := &recordingDriver{execWithContext: func(ctx context.Context, _ string) (env.ExecResult, error) {
		<-ctx.Done()
		return env.ExecResult{Stderr: ctx.Err().Error()}, ctx.Err()
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 1}}}
	runtime := NewDriverRuntimeWithScenario(driver, env.Environment{Name: "test", Driver: "test"}, scenario, nil)
	phase := spec.PhaseSpec{Name: "recovery", Events: []spec.EventSpec{{Type: "cluster-recovery-wait", Target: map[string]any{"ordinals": []any{0}, "timeout": "10ms", "interval": "1ms"}}}}
	started := time.Now()
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, &recordingEventRecorder{}); err == nil || !strings.Contains(err.Error(), "within 10ms") {
		t.Fatalf("ExecutePhaseEvents() error=%v, want bounded recovery timeout", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("recovery timeout elapsed=%s, want <=1s", elapsed)
	}
}

func TestClusterRecoveryRejectionEvidenceDistinguishesEmptyTopology(t *testing.T) {
	node := ClusterRecoveryNodeResult{ReadinessReady: true}
	evaluateClusterRaftGroups(&node, nil, []string{"system"}, true, true)
	result := ClusterRecoveryWaitResult{Attempts: 1, Nodes: []ClusterRecoveryNodeResult{node}}
	recordClusterRecoveryRejection(&result)
	if result.RejectionCounts.RaftInspection != 0 || result.RejectionCounts.Topology != 1 || result.LastRejectedPoll == nil || result.LastRejectedPoll.RejectedNodeCount != 1 || !reflect.DeepEqual(result.LastRejectedPoll.Nodes[0].Reasons, []string{"topology"}) {
		t.Fatalf("result=%+v, want decoded empty topology attributed only to topology", result)
	}
}

func TestClusterRecoveryLastRejectedPollBoundsNodeSummaries(t *testing.T) {
	result := ClusterRecoveryWaitResult{Attempts: 1, Nodes: make([]ClusterRecoveryNodeResult, 40)}
	for ordinal := range result.Nodes {
		result.Nodes[ordinal].Ordinal = ordinal
	}
	recordClusterRecoveryRejection(&result)
	if result.RejectionCounts.Readiness != 40 || result.LastRejectedPoll == nil || result.LastRejectedPoll.RejectedNodeCount != 40 || len(result.LastRejectedPoll.Nodes) != 32 || !result.LastRejectedPoll.NodesTruncated {
		t.Fatalf("result=%+v, want all counters and 32 bounded node summaries", result)
	}
}

func TestClusterRecoveryCannotSucceedAfterDeadline(t *testing.T) {
	driver := &recordingDriver{execWithContext: func(ctx context.Context, command string) (env.ExecResult, error) {
		if strings.Contains(command, "cluster readiness check") {
			<-ctx.Done()
			return env.ExecResult{Stdout: `{"client_ready":true}`}, nil
		}
		return env.ExecResult{Stdout: `{"groups":[{"group_id":"system","leader_node_id":1,"health":"healthy"}]}`}, nil
	}}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{PartitionCount: 0}}}
	result, err := executeClusterRecoveryWaitEvent(context.Background(), driver, env.Environment{Name: "test", Driver: "test"}, scenario, map[string]any{"ordinals": []any{0}, "timeout": "5ms", "interval": "1ms"})
	if err == nil || result.Ready || !strings.Contains(err.Error(), "within 5ms") {
		t.Fatalf("result=%+v error=%v, want timeout before accepting valid late output", result, err)
	}
}

func TestDriverRuntimeSeedsCommonFolioAutomation(t *testing.T) {
	driver := &recordingDriver{}
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "graph-writers-0", GroupName: "graph-writers", BehaviorType: "graph-transaction", SpaceID: "space-1", DomainID: "11111111-1111-4111-8111-111111111111", PrincipalID: "22222222-2222-4222-8222-222222222222"}}}
	runtime := NewDriverRuntimeWithResources(driver, env.Environment{Name: "test", Driver: "test"}, resources)
	phase := spec.PhaseSpec{Name: "seed", Events: []spec.EventSpec{{Type: "commonfolio-automation-seed", Target: map[string]any{"limit": 1}}}}
	if err := runtime.ExecutePhaseEvents(context.Background(), phase, false, nil); err != nil {
		t.Fatalf("ExecutePhaseEvents() error=%v", err)
	}
	joined := strings.Join(driver.execCommands, "\n")
	for _, want := range []string{"automation procedure put", "automation binding put", "commonfolio.page-summary.graph-writers-0", "11111111-1111-4111-8111-111111111111"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("commonfolio seed command missing %q in:\n%s", want, joined)
		}
	}
}

func TestCommonFolioAutomationJSONSupportsVersionedProcedureDefinitions(t *testing.T) {
	assignment := provision.ActorAssignment{ActorID: "graph-writers-0", SpaceID: "space-1", DomainID: "11111111-1111-4111-8111-111111111111", PrincipalID: "22222222-2222-4222-8222-222222222222"}
	procedureJSON, bindingJSON, err := commonFolioAutomationJSON(map[string]any{
		"procedureVersion": 2,
		"procedurePrompt":  "Return the updated CommonFolio page summary.",
	}, assignment)
	if err != nil {
		t.Fatalf("commonFolioAutomationJSON() error=%v", err)
	}
	var procedure map[string]any
	if err := json.Unmarshal([]byte(procedureJSON), &procedure); err != nil {
		t.Fatalf("decode procedure JSON: %v", err)
	}
	if procedure["version"] != float64(2) || procedure["prompt"] != "Return the updated CommonFolio page summary." {
		t.Fatalf("procedure=%v, want version 2 and updated prompt", procedure)
	}
	var binding map[string]any
	if err := json.Unmarshal([]byte(bindingJSON), &binding); err != nil {
		t.Fatalf("decode binding JSON: %v", err)
	}
	if binding["version"] != float64(2) || binding["procedure_version"] != float64(2) {
		t.Fatalf("binding=%v, want version 2 and procedure_version 2", binding)
	}
}

func TestExecuteHostCommandCapturesOutput(t *testing.T) {
	command := []any{"sh", "-c", "printf hello"}
	if runtime.GOOS == "windows" {
		command = []any{"cmd", "/c", "echo hello"}
	}
	result, err := ExecuteHostCommand(context.Background(), map[string]any{"command": command})
	if err != nil {
		t.Fatalf("ExecuteHostCommand() error=%v", err)
	}
	if !strings.Contains(result.Stdout, "hello") {
		t.Fatalf("stdout=%q, want hello", result.Stdout)
	}
}

func TestPodStopRequiresPodTarget(t *testing.T) {
	phase := spec.PhaseSpec{Name: "bad", Events: []spec.EventSpec{{Type: "pod-stop", Target: map[string]any{}}}}
	if err := (LocalRuntime{}).ExecutePhaseEvents(context.Background(), phase, true, nil); err == nil {
		t.Fatal("ExecutePhaseEvents() error=nil, want missing pod target")
	}
}

type recordingEventRecorder struct{ records []Record }

func (r *recordingEventRecorder) RecordRuntimeEvent(_ context.Context, record Record) error {
	r.records = append(r.records, record)
	return nil
}

func TestLiveSemanticResultSanitizerDropsIdentifiersAndOutputs(t *testing.T) {
	raw := SemanticSearchEvidence{Query: "query-secret", Results: []SemanticSearchResultItem{{NodeID: "node-secret"}}}
	sanitized := sanitizeLiveSemanticResult("semantic-search-assert", raw)
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "query-secret") || strings.Contains(string(encoded), "node-secret") {
		t.Fatalf("sanitized result leaked semantic identifiers: %s", encoded)
	}
}

func TestLiveSemanticAuthorizationResultRetainsSafeBudgetEvidence(t *testing.T) {
	raw := SemanticAuthorizationProbeResult{Stage: "negative-actor-authentication", ActorAuthenticated: false, SearchAttempted: false, RejectedCode: codes.Unauthenticated.String(), ProviderBudgetObserved: true, ProviderBudgetUnchanged: true, Requests: 4, Attempts: 4, BatchItems: 4, InputTokens: 32, EstimatedCostMicros: 1}
	sanitized := sanitizeLiveSemanticResult("semantic-unauthorized-search", raw)
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		t.Fatal(err)
	}
	text := string(encoded)
	for _, want := range []string{`"stage":"negative-actor-authentication"`, `"actorAuthenticated":false`, `"searchAttempted":false`, `"rejectedCode":"Unauthenticated"`, `"providerBudgetObserved":true`, `"providerBudgetUnchanged":true`, `"requests":4`, `"inputTokens":32`} {
		if !strings.Contains(text, want) {
			t.Fatalf("sanitized authorization evidence %s does not contain %s", text, want)
		}
	}
	for _, forbidden := range []string{"actor-secret", "space-secret", "query-secret", "credential-secret"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("sanitized authorization evidence leaked %q: %s", forbidden, text)
		}
	}
}

func TestLiveSemanticFailureCategoryPreservesSafeGRPCCode(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{fmt.Errorf("wrapped: %w", status.Error(codes.Unauthenticated, "secret detail")), "unauthenticated"},
		{status.Error(codes.PermissionDenied, "secret detail"), "permission_denied"},
		{status.Error(codes.FailedPrecondition, "secret detail"), "failed_precondition"},
		{errors.New("opaque failure"), "operation_failed"},
	}
	for _, test := range tests {
		if got := liveSemanticFailureCategory(test.err); got != test.want {
			t.Fatalf("liveSemanticFailureCategory(%v)=%q, want %q", test.err, got, test.want)
		}
	}
}

type recordingDriver struct {
	restarted       []int
	rollingRestarts int
	imageUpdate     env.StatefulSetImageUpdateRequest
	scaledSet       string
	scaledReplicas  int
	scaleWaitReady  bool
	execCommands    []string
	execResult      func(command string) (env.ExecResult, error)
	execWithContext func(context.Context, string) (env.ExecResult, error)
}

func (d *recordingDriver) Name() string { return "test" }
func (d *recordingDriver) Capabilities() env.CapabilitySet {
	return env.NewCapabilitySet(env.CapabilityNodeRestart)
}
func (d *recordingDriver) Validate(spec.EnvironmentSpec) error                   { return nil }
func (d *recordingDriver) Preflight(context.Context, spec.EnvironmentSpec) error { return nil }
func (d *recordingDriver) Create(context.Context, spec.ResolvedScenario, spec.EnvironmentSpec) (env.Environment, error) {
	return env.Environment{}, nil
}
func (d *recordingDriver) WaitReady(context.Context, env.Environment) error { return nil }
func (d *recordingDriver) Nodes(context.Context, env.Environment) ([]env.Node, error) {
	return nil, nil
}
func (d *recordingDriver) Endpoints(context.Context, env.Environment) ([]env.Endpoint, error) {
	return nil, nil
}
func (d *recordingDriver) Exec(ctx context.Context, _ env.Environment, _ env.NodeRef, req env.ExecRequest) (env.ExecResult, error) {
	command := strings.Join(req.Command, " ")
	d.execCommands = append(d.execCommands, command)
	if d.execWithContext != nil {
		return d.execWithContext(ctx, command)
	}
	if d.execResult != nil {
		return d.execResult(command)
	}
	return env.ExecResult{Stdout: "{}\n"}, nil
}
func (d *recordingDriver) RestartNode(_ context.Context, _ env.Environment, node env.NodeRef) error {
	d.restarted = append(d.restarted, node.Ordinal)
	return nil
}
func (d *recordingDriver) RollingRestart(context.Context, env.Environment) error {
	d.rollingRestarts++
	return nil
}
func (d *recordingDriver) UpdateStatefulSetImage(_ context.Context, _ env.Environment, req env.StatefulSetImageUpdateRequest) (env.ExecResult, error) {
	d.imageUpdate = req
	return env.ExecResult{Stdout: "updated\n"}, nil
}
func (d *recordingDriver) ScaleStatefulSetForDisruption(_ context.Context, _ env.Environment, statefulSet string, replicas int, waitReady bool) error {
	d.scaledSet = statefulSet
	d.scaledReplicas = replicas
	d.scaleWaitReady = waitReady
	return nil
}
func TestStatefulSetScaleDispatchesBoundedK3DDisruption(t *testing.T) {
	driver := &recordingDriver{}
	runtime := &DriverRuntime{Driver: driver, Environment: env.Environment{Driver: "k3d"}}
	payload, err := runtime.applyEvent(context.Background(), spec.EventSpec{Type: "statefulset-scale", Target: map[string]any{"replicas": 1, "waitReady": false, "recoverEndpoints": false}})
	if err != nil {
		t.Fatalf("applyEvent() error = %v", err)
	}
	if driver.scaledSet != "myceld" || driver.scaledReplicas != 1 || driver.scaleWaitReady {
		t.Fatalf("scale call = %q replicas=%d waitReady=%t", driver.scaledSet, driver.scaledReplicas, driver.scaleWaitReady)
	}
	if payload["statefulSetScale"] == nil {
		t.Fatalf("payload = %#v", payload)
	}
}

func TestStatefulSetScaleValidationFailsClosed(t *testing.T) {
	for _, replicas := range []int{-1, 65} {
		err := validateEvent(spec.EventSpec{Type: "statefulset-scale", Target: map[string]any{"replicas": replicas}})
		if err == nil {
			t.Fatalf("replicas=%d unexpectedly validated", replicas)
		}
	}
}

func (d *recordingDriver) CaptureState(context.Context, env.Environment, *artifacts.Sink) error {
	return nil
}
func (d *recordingDriver) Delete(context.Context, env.Environment) error { return nil }
