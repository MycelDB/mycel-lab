package events

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

type FailureClass string

const (
	FailureTransient   FailureClass = "transient"
	FailureUnavailable FailureClass = "unavailable"
	FailurePermanent   FailureClass = "permanent"
	FailureCorrectness FailureClass = "correctness"
)

type Record struct {
	Time      time.Time      `json:"time"`
	Type      string         `json:"type"`
	PhaseName string         `json:"phaseName"`
	EventType string         `json:"eventType"`
	Target    map[string]any `json:"target,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
}

type Recorder interface {
	RecordRuntimeEvent(ctx context.Context, record Record) error
}

type OperationBudgetRecorder interface {
	ReserveRuntimeOperation(ctx context.Context, phaseName, eventType string) (context.Context, func(), error)
}

type Runtime interface {
	ExecutePhaseEvents(ctx context.Context, phase spec.PhaseSpec, dryRun bool, recorder Recorder) error
}

type LocalRuntime struct{ LiveSemanticProvider bool }

func (r LocalRuntime) ExecutePhaseEvents(ctx context.Context, phase spec.PhaseSpec, dryRun bool, recorder Recorder) error {
	for _, event := range phase.Events {
		if err := executeOne(ctx, phase, event, dryRun, recorder, r.LiveSemanticProvider); err != nil {
			return err
		}
	}
	return nil
}

func executeOne(ctx context.Context, phase spec.PhaseSpec, event spec.EventSpec, dryRun bool, recorder Recorder, liveSemanticProvider bool) error {
	operationCtx, release, err := reserveRuntimeOperation(ctx, recorder, phase.Name, event.Type)
	if err != nil {
		return err
	}
	defer release()
	ctx = operationCtx
	target := evidenceSafeEventTarget(event)
	if liveSemanticProvider && strings.HasPrefix(event.Type, "semantic-") {
		target = evidenceSafeLiveSemanticEventTarget(event)
	}
	if recorder != nil {
		if err := recorder.RecordRuntimeEvent(ctx, Record{Time: time.Now().UTC(), Type: "event-started", PhaseName: phase.Name, EventType: event.Type, Target: target, Payload: map[string]any{"dryRun": dryRun}}); err != nil {
			return err
		}
	}
	if err := validateEvent(event); err != nil {
		if recorder != nil {
			_ = recorder.RecordRuntimeEvent(ctx, Record{Time: time.Now().UTC(), Type: "event-failed", PhaseName: phase.Name, EventType: event.Type, Target: target, Payload: map[string]any{"error": err.Error()}})
		}
		return err
	}
	if !dryRun && event.Duration.Duration > 0 {
		timer := time.NewTimer(event.Duration.Duration)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if recorder != nil {
		return recorder.RecordRuntimeEvent(ctx, Record{Time: time.Now().UTC(), Type: "event-completed", PhaseName: phase.Name, EventType: event.Type, Target: target, Payload: map[string]any{"dryRun": dryRun}})
	}
	return nil
}

func reserveRuntimeOperation(ctx context.Context, recorder Recorder, phaseName, eventType string) (context.Context, func(), error) {
	if limiter, ok := recorder.(OperationBudgetRecorder); ok {
		return limiter.ReserveRuntimeOperation(ctx, phaseName, eventType)
	}
	return ctx, func() {}, nil
}

func evidenceSafeEventTarget(event spec.EventSpec) map[string]any {
	if event.Type != "procedure-inference-node-create" && event.Type != "system-backup-fixture" && event.Type != "user-backup-fixture" {
		return event.Target
	}
	out := make(map[string]any, len(event.Target))
	for key, value := range event.Target {
		if key != "nodeId" && key != "text" && key != "blobPayload" {
			out[key] = value
		}
	}
	out["graphContentRedacted"] = true
	return out
}

func validateEvent(event spec.EventSpec) error {
	if spec.IsProcessLifecycleEvent(event.Type) {
		// Native plans validate topology and selectors before the dry-run event loop.
		return nil
	}
	if event.Type == spec.SemanticScalingEvent {
		_, err := spec.ParseSemanticScalingTarget(event.Target)
		return err
	}
	if strings.HasPrefix(event.Type, "semantic-") {
		return spec.ValidateSemanticEventTarget(event.Type, event.Target)
	}
	if strings.HasPrefix(event.Type, "procedure-inference-") {
		return spec.ValidateProcedureInferenceEventTarget(event.Type, event.Target)
	}
	switch event.Type {
	case spec.K3DCrashSoakEvent, spec.ProcessCrashSoakEvent:
		return nil // the runner validates phase timing and owns live dispatch
	case "pod-stop", "pod-restart", "pod-delete":
		if PodName(event.Target) == "" {
			return fmt.Errorf("%s requires target.pod", event.Type)
		}
	case "node-stop", "node-restart":
		if event.Type == "node-restart" && ProcessFollowerGroup(event.Target) != "" {
			return nil // the native planner and driver validate the exact group and role
		}
		if PodName(event.Target) == "" && nodeTargetName(event.Target) == "" && nodeTargetOrdinal(event.Target) < 0 && len(nodeTargetOrdinalSequence(event.Target)) == 0 {
			return fmt.Errorf("%s requires target.node, target.service, target.pod, target.ordinal, or target.ordinalSequence", event.Type)
		}
	case "rolling-restart", "environment-reset":
		return nil
	case "lexical-local-artifact-loss", "graph-change-notification-fault", "graph-change-notification-restore", "graph-raft-apply-storage-fault", "graph-raft-apply-storage-restore":
		if nodeTargetOrdinal(event.Target) < 0 && len(nodeTargetOrdinalSequence(event.Target)) == 0 && len(intSliceTarget(event.Target, "ordinals")) == 0 {
			return fmt.Errorf("%s requires target.ordinal, target.ordinalSequence, or target.ordinals", event.Type)
		}
		return nil
	case "statefulset-image-upgrade":
		if stringTarget(event.Target, "image") == "" {
			return fmt.Errorf("%s requires target.image", event.Type)
		}
	case "statefulset-scale":
		if replicas := intTarget(event.Target, "replicas", -1); replicas < 0 || replicas > 64 {
			return fmt.Errorf("%s requires target.replicas between 0 and 64", event.Type)
		}
	case "procedure-inference-setup", "procedure-inference-node-create", "procedure-inference-await-terminal", "procedure-inference-control", "procedure-inference-capacity-diagnostics-assert", "procedure-inference-reconciliation-start", "procedure-inference-reconciliation-await-terminal", "procedure-inference-emulator-assert", "commonfolio-automation-seed", "commonfolio-automation-await-terminal", "commonfolio-automation-diagnostics", "cluster-recovery-wait", "log-assert-absent", "log-assert", "revision-fence-assert", "semantic-node-create", "semantic-node-update", "semantic-node-delete", "semantic-transaction-negative", "semantic-rule-create", "semantic-backfill", "semantic-maintenance-await", "semantic-work-assert", "semantic-search-assert", "semantic-unauthorized-search", "semantic-rule-enable", "semantic-rule-version-rollforward", "semantic-reliability-assert", "semantic-rebuild", "semantic-provider-budget-reconcile":
		return nil
	case "graph-usage-check":
		_, err := spec.ParseGraphUsageTarget(event.Target)
		return err
	case "host-command":
		if len(hostCommandTarget(event.Target)) == 0 {
			return fmt.Errorf("%s requires target.command", event.Type)
		}
	case "user-backup-fixture":
		if stringTarget(event.Target, "actorId") == "" && stringTarget(event.Target, "sourceActorId") == "" {
			return fmt.Errorf("%s requires target.actorId or target.sourceActorId", event.Type)
		}
	case "blob-snapshot-recovery":
		if stringTarget(event.Target, "actorId") == "" && stringTarget(event.Target, "sourceActorId") == "" {
			return fmt.Errorf("%s requires target.actorId or target.sourceActorId", event.Type)
		}
	case "user-backup-export":
		if stringTarget(event.Target, "file") == "" {
			return fmt.Errorf("%s requires target.file", event.Type)
		}
		if stringTarget(event.Target, "actorId") == "" && stringTarget(event.Target, "sourceActorId") == "" && stringTarget(event.Target, "username") == "" && stringTarget(event.Target, "sourceUsername") == "" {
			return fmt.Errorf("%s requires target.actorId, target.sourceActorId, target.username, or target.sourceUsername", event.Type)
		}
	case "user-backup-validate", "user-backup-assert-safety":
		if stringTarget(event.Target, "file") == "" {
			return fmt.Errorf("%s requires target.file", event.Type)
		}
	case "user-backup-import":
		if stringTarget(event.Target, "file") == "" {
			return fmt.Errorf("%s requires target.file", event.Type)
		}
		if stringTarget(event.Target, "targetUsername") == "" && stringTarget(event.Target, "actorId") == "" && stringTarget(event.Target, "sourceActorId") == "" && stringTarget(event.Target, "username") == "" && stringTarget(event.Target, "sourceUsername") == "" {
			return fmt.Errorf("%s requires target.targetUsername or a source user target", event.Type)
		}
	case "user-backup-verify-restored":
		if stringTarget(event.Target, "file") == "" && stringTarget(event.Target, "backup") == "" && stringTarget(event.Target, "name") == "" {
			return fmt.Errorf("%s requires target.file, target.backup, or target.name", event.Type)
		}
	case "system-backup-fixture", "cluster-restore-verify":
		if stringTarget(event.Target, "actorId") == "" && stringTarget(event.Target, "sourceActorId") == "" {
			return fmt.Errorf("%s requires target.actorId or target.sourceActorId", event.Type)
		}
	case "cluster-backup-repository-create", "cluster-backup-create", "cluster-backup-validate", "cluster-backup-repository-assert", "cluster-backup-repository-delete", "cluster-restore-plan", "cluster-restore-start", "cluster-restore-apply", "cluster-backup-cleanup":
		return nil
	case "raft-snapshot-create", "raft-pvc-replace-node", "raft-snapshot-verify-rejoined", "identity-duplicate-principal-replay":
		return nil
	default:
		return fmt.Errorf("unsupported event type %q", event.Type)
	}
	return nil
}

func PodName(target map[string]any) string {
	pod, _ := target["pod"].(string)
	return pod
}

func nodeTargetName(target map[string]any) string {
	if node, _ := target["node"].(string); node != "" {
		return node
	}
	service, _ := target["service"].(string)
	return service
}

func nodeTargetOrdinal(target map[string]any) int {
	for _, key := range []string{"ordinal", "nodeOrdinal"} {
		switch v := target[key].(type) {
		case int:
			return v
		case int64:
			return int(v)
		case float64:
			return int(v)
		}
	}
	return -1
}

func nodeTargetOrdinalSequence(target map[string]any) []int {
	if target == nil {
		return nil
	}
	value, ok := target["ordinalSequence"]
	if !ok {
		value = target["ordinals"]
	}
	switch v := value.(type) {
	case []int:
		return append([]int(nil), v...)
	case []any:
		out := make([]int, 0, len(v))
		for _, item := range v {
			switch n := item.(type) {
			case int:
				out = append(out, n)
			case int64:
				out = append(out, int(n))
			case float64:
				out = append(out, int(n))
			}
		}
		return out
	default:
		return nil
	}
}

func hostCommandTarget(target map[string]any) []string {
	if target == nil {
		return nil
	}
	switch value := target["command"].(type) {
	case []string:
		return append([]string(nil), value...)
	case []any:
		out := make([]string, 0, len(value))
		for _, item := range value {
			part := strings.TrimSpace(fmt.Sprint(item))
			if part != "" {
				out = append(out, part)
			}
		}
		return out
	case string:
		if strings.TrimSpace(value) == "" {
			return nil
		}
		return []string{value}
	default:
		return nil
	}
}

type HostCommandResult struct {
	Command          string `json:"command"`
	WorkingDirectory string `json:"workingDirectory,omitempty"`
	Stdout           string `json:"stdout,omitempty"`
	Stderr           string `json:"stderr,omitempty"`
	Truncated        bool   `json:"truncated,omitempty"`
}

func ExecuteHostCommand(ctx context.Context, target map[string]any) (HostCommandResult, error) {
	command := hostCommandTarget(target)
	if len(command) == 0 {
		return HostCommandResult{}, fmt.Errorf("host-command requires target.command")
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	if cwd, _ := target["workingDirectory"].(string); strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	}
	if envMap, ok := target["env"].(map[string]any); ok && len(envMap) > 0 {
		env := os.Environ()
		for key, value := range envMap {
			if strings.TrimSpace(key) != "" {
				env = append(env, key+"="+fmt.Sprint(value))
			}
		}
		cmd.Env = env
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	result := HostCommandResult{Command: strings.Join(command, " "), WorkingDirectory: cmd.Dir}
	err := cmd.Run()
	result.Stdout, result.Stderr, result.Truncated = boundedOutput(stdout.String(), stderr.String(), 8192)
	if err != nil {
		return result, fmt.Errorf("host-command %s: %w", result.Command, err)
	}
	return result, nil
}

func boundedOutput(stdout, stderr string, limit int) (string, string, bool) {
	truncated := false
	if len(stdout) > limit {
		stdout = stdout[len(stdout)-limit:]
		truncated = true
	}
	if len(stderr) > limit {
		stderr = stderr[len(stderr)-limit:]
		truncated = true
	}
	return stdout, stderr, truncated
}

func IsExpectedDegradation(phase spec.PhaseSpec) bool {
	return phase.Outcome["availability"] == "expected-degradation"
}

func FailureIsMaskedByExpectedDegradation(phase spec.PhaseSpec, class FailureClass) bool {
	if !IsExpectedDegradation(phase) {
		return false
	}
	return class == FailureTransient || class == FailureUnavailable
}

func CorrectnessFailureFailsScenario(phase spec.PhaseSpec) bool {
	return !FailureIsMaskedByExpectedDegradation(phase, FailureCorrectness)
}

func ArtifactEvent(record Record) artifacts.Event {
	return artifacts.Event{Time: record.Time, Type: record.Type, PhaseName: record.PhaseName, Payload: map[string]any{"eventType": record.EventType, "target": record.Target, "payload": record.Payload}}
}
