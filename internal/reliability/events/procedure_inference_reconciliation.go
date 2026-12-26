package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

type procedureInferenceReconciliationOperation struct {
	OperationID       string `json:"operation_id"`
	Status            string `json:"status"`
	ScannedCount      int64  `json:"scanned_count"`
	ScheduledCount    int64  `json:"scheduled_count"`
	CompletedCount    int64  `json:"completed_count"`
	FreshSkipped      int64  `json:"fresh_skipped_count"`
	FailedCount       int64  `json:"failed_count"`
	FailureCode       string `json:"failure_code"`
	DiscoveryComplete bool   `json:"discovery_complete"`
}

func startProcedureInferenceReconciliation(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, resources *provision.ScenarioResources, checkpoints map[string]procedureInferenceCheckpoint, target map[string]any) (ProcedureInferenceResult, error) {
	configured, auditor, err := procedureInferenceReconciliationContext(resources)
	if err != nil {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-start"}, err
	}
	checkpoint := firstNonEmpty(stringTarget(target, "checkpoint"), "reconciliation")
	idempotencyKey := firstNonEmpty(stringTarget(target, "idempotencyKey"), "mycel-lab-reconciliation-v1")
	batchSize := intTarget(target, "batchSize", 1)
	maxConcurrency := intTarget(target, "maxConcurrency", 1)
	cmd := []string{
		"mycel", "--daemon-addr", "127.0.0.1:9091", "--username", auditor.Username, "--password", auditor.Password, "--output", "json",
		"automation", "reconciliation", "start", "--space-id", configured.SpaceID, "--domain-id", configured.DomainID,
		"--binding-id", configured.BindingID, "--idempotency-key", idempotencyKey,
		"--batch-size", strconv.Itoa(batchSize), "--max-concurrency", strconv.Itoa(maxConcurrency),
	}
	operationCtx, cancel := procedureInferenceTimeout(ctx, target, 30*time.Second)
	defer cancel()
	var res env.ExecResult
	var routeEvidence reconciliationFollowerRouteEvidence
	var execErr error
	if boolTarget(target, "requestFromFollower", false) {
		res, routeEvidence, execErr = execReconciliationCommandFromFollower(operationCtx, driver, environment, resources, cmd)
	} else {
		res, execErr = execReconciliationCommand(operationCtx, driver, environment, resources, cmd)
	}
	if execErr != nil {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-start"}, errors.New("start reconciliation command failed")
	}
	var operation procedureInferenceReconciliationOperation
	if err := json.Unmarshal([]byte(res.Stdout), &operation); err != nil || strings.TrimSpace(operation.OperationID) == "" {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-start"}, errors.New("start reconciliation response was incomplete")
	}
	if expectExisting, ok := target["expectExisting"].(bool); ok && expectExisting {
		previous := checkpoints[checkpoint].ReconciliationOperationID
		if previous == "" || previous != operation.OperationID {
			return withReconciliationFollowerRouteEvidence(ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-start", ReconciliationOperationID: operation.OperationID}, routeEvidence), errors.New("reconciliation idempotency did not return the original operation")
		}
	}
	checkpointState := checkpoints[checkpoint]
	checkpointState.ReconciliationOperationID = operation.OperationID
	checkpoints[checkpoint] = checkpointState
	return withReconciliationFollowerRouteEvidence(procedureInferenceReconciliationResult("procedure-inference-reconciliation-start", operation), routeEvidence), nil
}

func awaitProcedureInferenceReconciliation(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, resources *provision.ScenarioResources, checkpoints map[string]procedureInferenceCheckpoint, target map[string]any) (ProcedureInferenceResult, error) {
	configured, auditor, err := procedureInferenceReconciliationContext(resources)
	if err != nil {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-await-terminal"}, err
	}
	checkpoint := firstNonEmpty(stringTarget(target, "checkpoint"), "reconciliation")
	operationID := checkpoints[checkpoint].ReconciliationOperationID
	if operationID == "" {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-await-terminal"}, errors.New("reconciliation checkpoint is unavailable")
	}
	timeout, err := targetDuration(target, "timeout")
	if err != nil {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-await-terminal", ReconciliationOperationID: operationID}, err
	}
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	interval, err := targetDuration(target, "interval")
	if err != nil {
		return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-await-terminal", ReconciliationOperationID: operationID}, err
	}
	if interval <= 0 {
		interval = time.Second
	}
	requireCompleted := true
	if raw, ok := target["requireCompleted"]; ok {
		value, ok := raw.(bool)
		if !ok {
			return ProcedureInferenceResult{Operation: "procedure-inference-reconciliation-await-terminal", ReconciliationOperationID: operationID}, errors.New("requireCompleted must be boolean")
		}
		requireCompleted = value
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var last procedureInferenceReconciliationOperation
	var routeEvidence reconciliationFollowerRouteEvidence
	for {
		cmd := []string{
			"mycel", "--daemon-addr", "127.0.0.1:9091", "--username", auditor.Username, "--password", auditor.Password, "--output", "json",
			"automation", "reconciliation", "get", "--space-id", configured.SpaceID, operationID,
		}
		var res env.ExecResult
		var execErr error
		if boolTarget(target, "requestFromFollower", false) {
			var currentEvidence reconciliationFollowerRouteEvidence
			res, currentEvidence, execErr = execReconciliationCommandFromFollower(waitCtx, driver, environment, resources, cmd)
			if execErr == nil {
				routeEvidence = currentEvidence
			}
		} else {
			res, execErr = execReconciliationCommand(waitCtx, driver, environment, resources, cmd)
		}
		if execErr == nil {
			if err := json.Unmarshal([]byte(res.Stdout), &last); err == nil {
				if isTerminalReconciliationStatus(last.Status) {
					result := procedureInferenceReconciliationResult("procedure-inference-reconciliation-await-terminal", last)
					if last.FailedCount > 0 {
						result.PreProviderFailureCategories = reconciliationFailureCategories(waitCtx, driver, environment, configured, auditor)
					}
					if err := validateReconciliationProgress(last, target, requireCompleted); err != nil {
						return withReconciliationFollowerRouteEvidence(result, routeEvidence), err
					}
					return withReconciliationFollowerRouteEvidence(result, routeEvidence), nil
				}
			}
		}
		if waitCtx.Err() != nil {
			return withReconciliationFollowerRouteEvidence(procedureInferenceReconciliationResult("procedure-inference-reconciliation-await-terminal", last), routeEvidence), errors.New("reconciliation did not reach a valid terminal state within the bounded timeout")
		}
		if err := sleepContext(waitCtx, interval); err != nil {
			return withReconciliationFollowerRouteEvidence(procedureInferenceReconciliationResult("procedure-inference-reconciliation-await-terminal", last), routeEvidence), err
		}
	}
}

func execReconciliationCommand(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, resources *provision.ScenarioResources, command []string) (env.ExecResult, error) {
	ordinals := 1
	if resources != nil && len(resources.DaemonAddrs) > 0 {
		ordinals = len(resources.DaemonAddrs)
	}
	var last env.ExecResult
	var lastErr error
	for ordinal := 0; ordinal < ordinals; ordinal++ {
		last, lastErr = driver.Exec(ctx, environment, env.NodeRef{Ordinal: ordinal}, env.ExecRequest{Command: command})
		if lastErr == nil {
			return last, nil
		}
	}
	return last, lastErr
}

func procedureInferenceReconciliationContext(resources *provision.ScenarioResources) (*provision.ProcedureInferenceResources, provision.ActorAssignment, error) {
	if resources == nil || resources.ProcedureInference == nil {
		return nil, provision.ActorAssignment{}, errors.New("procedure inference resources are not provisioned")
	}
	configured := resources.ProcedureInference
	auditor, ok := procedureInferenceAssignment(resources, configured.AuditActorID)
	if !ok || strings.TrimSpace(auditor.Username) == "" || strings.TrimSpace(auditor.Password) == "" {
		return nil, provision.ActorAssignment{}, errors.New("procedure inference audit assignment is incomplete")
	}
	return configured, auditor, nil
}

func procedureInferenceReconciliationResult(operation string, value procedureInferenceReconciliationOperation) ProcedureInferenceResult {
	return ProcedureInferenceResult{
		Operation: operation, ReconciliationOperationID: value.OperationID, ReconciliationStatus: value.Status,
		ReconciliationScanned: value.ScannedCount, ReconciliationScheduled: value.ScheduledCount,
		ReconciliationCompleted: value.CompletedCount, ReconciliationFreshSkipped: value.FreshSkipped,
		ReconciliationFailed: value.FailedCount,
	}
}

func validateReconciliationProgress(operation procedureInferenceReconciliationOperation, target map[string]any, requireCompleted bool) error {
	if requireCompleted && operation.Status != "completed" && operation.Status != "completed_with_failures" {
		return fmt.Errorf("reconciliation reached unexpected terminal status")
	}
	if operation.Status == "failed" || operation.Status == "canceled" {
		return fmt.Errorf("reconciliation reached unexpected terminal status")
	}
	checks := []struct {
		name string
		got  int64
		want int
	}{
		{"scanned", operation.ScannedCount, intTarget(target, "minimumScanned", 0)},
		{"scheduled", operation.ScheduledCount, intTarget(target, "minimumScheduled", 0)},
		{"completed", operation.CompletedCount, intTarget(target, "minimumCompleted", 0)},
		{"fresh skipped", operation.FreshSkipped, intTarget(target, "minimumFreshSkipped", 0)},
	}
	for _, check := range checks {
		if check.got < int64(check.want) {
			return fmt.Errorf("reconciliation %s count below required bound", check.name)
		}
	}
	if operation.FailedCount > int64(intTarget(target, "maximumFailed", 0)) {
		return fmt.Errorf("reconciliation failure count exceeded bound")
	}
	return nil
}

func isTerminalReconciliationStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "completed_with_failures", "canceled", "cancelled", "failed":
		return true
	default:
		return false
	}
}

func reconciliationFailureCategories(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, configured *provision.ProcedureInferenceResources, auditor provision.ActorAssignment) []string {
	categories := map[string]struct{}{}
	listRaw, err := procedureInferenceCLIExec(ctx, driver, environment, auditor, []string{
		"automation", "inference-attempt", "list", "--space-id", configured.SpaceID,
		"--domain-id", configured.DomainID, "--procedure-id", configured.ProcedureID, "--page-size", "100",
	})
	if err != nil {
		categories["attempt_records_unavailable"] = struct{}{}
	} else {
		var list procedureInferenceList
		if decodeProcedureInferenceJSON(listRaw, &list) != nil {
			categories["attempt_records_unavailable"] = struct{}{}
		} else {
			for _, attempt := range list.Attempts {
				if attempt.OutcomeCategory != "failed_before_provider" || strings.TrimSpace(attempt.RunID) == "" {
					continue
				}
				runRaw, err := procedureInferenceCLIExec(ctx, driver, environment, auditor, []string{
					"automation", "run", "get", attempt.RunID, "--space-id", configured.SpaceID, "--domain-id", configured.DomainID,
				})
				if err != nil {
					categories["run_diagnostic_unavailable"] = struct{}{}
					continue
				}
				var run procedureInferenceRunResponse
				if decodeProcedureInferenceJSON(runRaw, &run) != nil {
					categories["run_diagnostic_unavailable"] = struct{}{}
					continue
				}
				var failure struct {
					Error string `json:"error"`
				}
				if json.Unmarshal([]byte(run.RunJSON), &failure) != nil || strings.TrimSpace(failure.Error) == "" {
					categories["failure_reason_unavailable"] = struct{}{}
					continue
				}
				categories[procedureInferenceFailureCategory(failure.Error)] = struct{}{}
			}
		}
	}
	invocationRaw, err := procedureInferenceCLIExec(ctx, driver, environment, auditor, []string{
		"automation", "runs", "--space-id", configured.SpaceID, "--domain-id", configured.DomainID, "--limit", "100",
	})
	if err != nil {
		categories["invocation_records_unavailable"] = struct{}{}
	} else {
		var invocations procedureInferenceInvocations
		if decodeProcedureInferenceJSON(invocationRaw, &invocations) != nil {
			categories["invocation_records_unavailable"] = struct{}{}
		} else {
			failedInvocations := 0
			for _, invocation := range invocations.Invocations {
				if invocation.ProcedureID != configured.ProcedureID || !strings.EqualFold(strings.TrimSpace(invocation.Status), "failed") {
					continue
				}
				failedInvocations++
				if strings.TrimSpace(invocation.SkipReason) == "" {
					categories["failure_reason_unavailable"] = struct{}{}
					continue
				}
				categories[procedureInferenceFailureCategory(invocation.SkipReason)] = struct{}{}
			}
			if failedInvocations == 0 && len(categories) == 0 {
				categories["failed_invocation_not_found"] = struct{}{}
			}
		}
	}
	if len(categories) == 0 {
		categories["pre_provider_failure_reason_not_found"] = struct{}{}
	}
	result := make([]string, 0, len(categories))
	for category := range categories {
		result = append(result, category)
	}
	sort.Strings(result)
	return result
}

func procedureInferenceFailureCategory(message string) string {
	message = strings.ToLower(strings.TrimSpace(message))
	switch {
	case message == "":
		return "failure_reason_unavailable"
	case strings.Contains(message, "ensure vector index") || strings.Contains(message, "vector index"):
		return "vector_index_readiness"
	case strings.Contains(message, "authorization") || strings.Contains(message, "permission") || strings.Contains(message, "denied"):
		return "authorization"
	case strings.Contains(message, "no leader") || strings.Contains(message, "leadership"):
		return "leadership_unavailable"
	case strings.Contains(message, "deadline exceeded") || strings.Contains(message, "timed out"):
		return "deadline_exceeded"
	case strings.Contains(message, "unavailable") || strings.Contains(message, "not ready"):
		return "dependency_unavailable"
	default:
		return "other_pre_provider_failure"
	}
}
