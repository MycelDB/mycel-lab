package events

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLiveSemanticTargetRedactsSensitiveValues(t *testing.T) {
	phase := spec.PhaseSpec{Name: "search", Events: []spec.EventSpec{{Type: "semantic-search-assert", Target: map[string]any{"query": "secret query", "expectedNodeIds": []string{"private-node"}, "limit": 1}}}}
	recorder := &recordingEventRecorder{}
	if err := (LocalRuntime{LiveSemanticProvider: true}).ExecutePhaseEvents(context.Background(), phase, true, recorder); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(recorder.records)
	if strings.Contains(string(encoded), "secret query") || strings.Contains(string(encoded), "private-node") {
		t.Fatalf("sensitive target leaked: %s", encoded)
	}
}

func TestSemanticFailureCategoryUsesSafeGRPCCode(t *testing.T) {
	if got := liveSemanticFailureCategory(status.Error(codes.PermissionDenied, "secret details")); got != "permission_denied" {
		t.Fatalf("category=%q", got)
	}
	if got := liveSemanticFailureCategory(nil); got != "operation_failed" {
		t.Fatalf("nil category=%q", got)
	}
}

type recordingEventRecorder struct{ records []Record }

func (r *recordingEventRecorder) RecordRuntimeEvent(_ context.Context, record Record) error {
	r.records = append(r.records, record)
	return nil
}

type recordingDriver struct {
	restarted       []int
	rollingRestarts int
	imageUpdate     env.StatefulSetImageUpdateRequest
	scaledSet       string
	scaledReplicas  int
	scaleWaitReady  bool
	execCommands    []string
	execResult      func(string) (env.ExecResult, error)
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
	return env.ExecResult{Stdout: "{}\\n"}, nil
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
	return env.ExecResult{Stdout: "updated\\n"}, nil
}
func (d *recordingDriver) ScaleStatefulSetForDisruption(_ context.Context, _ env.Environment, name string, replicas int, wait bool) error {
	d.scaledSet, d.scaledReplicas, d.scaleWaitReady = name, replicas, wait
	return nil
}
func (d *recordingDriver) CaptureState(context.Context, env.Environment, *artifacts.Sink) error {
	return nil
}
func (d *recordingDriver) Delete(context.Context, env.Environment) error { return nil }
