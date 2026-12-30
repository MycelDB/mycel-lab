package events

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	endpointRecoveryTimeout      = 2 * time.Minute
	endpointRecoveryBatchTimeout = 2 * time.Minute
	endpointAuthDiagnosticDelay  = time.Second
	endpointProbeRetryDelay      = 200 * time.Millisecond
	endpointProbeMaxAttempts     = int(endpointRecoveryTimeout/endpointProbeRetryDelay) + 1
)

type endpointAuthDiagnostic struct {
	DiagnosticOnly   bool   `json:"diagnosticOnly"`
	InitialReason    string `json:"initialReason"`
	FollowUpStatus   string `json:"followUpStatus"`
	FollowUpCode     string `json:"followUpCode"`
	FollowUpReason   string `json:"followUpReason,omitempty"`
	FollowUpStage    string `json:"followUpStage"`
	FollowUpAttempts int    `json:"followUpAttempts"`
	DelayMs          int    `json:"delayMs"`
}

type endpointProbeRetryCount struct {
	Code   string `json:"code"`
	Stage  string `json:"stage"`
	Reason string `json:"reason,omitempty"`
	Count  int    `json:"count"`
}

type endpointProbeObservation struct {
	Attempts          int                       `json:"attempts"`
	Code              string                    `json:"code"`
	Stage             string                    `json:"stage"`
	ElapsedMs         int64                     `json:"elapsedMs,omitempty"`
	RetryableFailures []endpointProbeRetryCount `json:"retryableFailures,omitempty"`
	AuthDiagnostic    *endpointAuthDiagnostic   `json:"authDiagnostic,omitempty"`
}

type endpointRecoveryResult struct {
	NodeName           string                    `json:"nodeName"`
	PreviousGeneration uint64                    `json:"previousGeneration"`
	RefreshGeneration  uint64                    `json:"refreshGeneration"`
	ReadyGeneration    uint64                    `json:"readyGeneration"`
	Reconnected        bool                      `json:"reconnected"`
	TransportStatus    string                    `json:"transportStatus"`
	GRPCProbeStatus    string                    `json:"grpcProbeStatus"`
	GRPCProbeCode      string                    `json:"grpcProbeCode"`
	GRPCProbeStage     string                    `json:"grpcProbeStage"`
	ProbeAttempts      int                       `json:"probeAttempts"`
	ProbeElapsedMs     int64                     `json:"probeElapsedMs"`
	RetryableFailures  []endpointProbeRetryCount `json:"retryableFailures,omitempty"`
	AuthDiagnostic     *endpointAuthDiagnostic   `json:"authDiagnostic,omitempty"`
}

func (r *DriverRuntime) restartNodeAndRecoverEndpoint(ctx context.Context, target map[string]any) (map[string]any, error) {
	node := nodeName(target)
	ordinal := nodeOrdinal(target)
	if node == "" && ordinal >= 0 {
		node = fmt.Sprintf("myceld-%d", ordinal)
	}
	var snapshot env.EndpointForwardSnapshot
	managed := false
	if r.EndpointRecovery != nil && node != "" {
		snapshot, managed = r.EndpointRecovery.SnapshotEndpoint(node)
	}
	if err := r.Driver.RestartNode(ctx, r.Environment, env.NodeRef{Name: node, Ordinal: ordinal}); err != nil {
		return nil, err
	}
	if !managed {
		return nil, nil
	}
	recoveryCtx, cancel := context.WithTimeout(ctx, endpointRecoveryTimeout)
	defer cancel()
	result, err := r.recoverEndpoint(recoveryCtx, snapshot)
	return map[string]any{"endpointRecovery": result}, err
}

func (r *DriverRuntime) rollingRestartAndRecoverEndpoints(ctx context.Context) (map[string]any, error) {
	snapshots := r.managedEndpointSnapshots()
	if err := r.Driver.RollingRestart(ctx, r.Environment); err != nil {
		return nil, err
	}
	if len(snapshots) == 0 {
		return nil, nil
	}
	recoveries, err := r.recoverEndpoints(ctx, snapshots)
	return map[string]any{"endpointRecoveries": recoveries}, err
}

func (r *DriverRuntime) managedEndpointSnapshots() []env.EndpointForwardSnapshot {
	if r.EndpointRecovery == nil {
		return nil
	}
	return r.EndpointRecovery.SnapshotEndpoints()
}

func (r *DriverRuntime) recoverNodeFromSnapshots(ctx context.Context, snapshots []env.EndpointForwardSnapshot, nodeName string) (endpointRecoveryResult, bool, error) {
	for _, snapshot := range snapshots {
		if snapshot.NodeName != nodeName {
			continue
		}
		recoveryCtx, cancel := context.WithTimeout(ctx, endpointRecoveryTimeout)
		defer cancel()
		result, err := r.recoverEndpoint(recoveryCtx, snapshot)
		return result, true, err
	}
	return endpointRecoveryResult{}, false, nil
}

func (r *DriverRuntime) recoverEndpoints(ctx context.Context, snapshots []env.EndpointForwardSnapshot) ([]endpointRecoveryResult, error) {
	recoveryCtx, cancel := context.WithTimeout(ctx, endpointRecoveryBatchTimeout)
	defer cancel()
	results := make([]endpointRecoveryResult, 0, len(snapshots))
	for _, snapshot := range snapshots {
		result, err := r.recoverEndpoint(recoveryCtx, snapshot)
		results = append(results, result)
		if err != nil {
			return results, err
		}
	}
	return results, nil
}

func (r *DriverRuntime) recoverEndpoint(ctx context.Context, snapshot env.EndpointForwardSnapshot) (endpointRecoveryResult, error) {
	probe := r.endpointProbe
	if probe == nil {
		probe = probeExternalGraphEndpoint
	}
	return r.recoverEndpointWithProbe(ctx, snapshot, func(ctx context.Context, transport env.EndpointRecoveryEvidence) (endpointProbeObservation, error) {
		return probe(ctx, r.Resources, transport.DaemonAddr)
	})
}

func (r *DriverRuntime) recoverEndpointWithProbe(ctx context.Context, snapshot env.EndpointForwardSnapshot,
	probe func(context.Context, env.EndpointRecoveryEvidence) (endpointProbeObservation, error),
) (endpointRecoveryResult, error) {
	failed := endpointRecoveryResult{NodeName: snapshot.NodeName, PreviousGeneration: snapshot.Generation, TransportStatus: "failed", GRPCProbeStatus: "not-started", GRPCProbeCode: "not-started", GRPCProbeStage: "transport"}
	transport, err := r.EndpointRecovery.RefreshAndAwaitEndpoint(ctx, snapshot.NodeName, snapshot.Generation)
	if err != nil {
		return failed, err
	}
	observation, err := probe(ctx, transport)
	result := endpointRecoveryResult{
		NodeName:           snapshot.NodeName,
		PreviousGeneration: snapshot.Generation,
		RefreshGeneration:  transport.RefreshGeneration,
		ReadyGeneration:    transport.ReadyGeneration,
		Reconnected:        transport.Reconnected,
		TransportStatus:    transport.Status,
		GRPCProbeStatus:    "completed",
		GRPCProbeCode:      canonicalProbeCodeName(observation.Code),
		GRPCProbeStage:     canonicalProbeStage(observation.Stage),
		ProbeAttempts:      observation.Attempts,
		ProbeElapsedMs:     canonicalProbeElapsedMs(observation.ElapsedMs),
		RetryableFailures:  canonicalRetryableFailures(observation.RetryableFailures),
		AuthDiagnostic:     observation.AuthDiagnostic,
	}
	if err != nil {
		result.GRPCProbeStatus = "failed"
		return result, errors.New("external endpoint did not become ready")
	}
	return result, nil
}

func probeExternalGraphEndpoint(ctx context.Context, resources *provision.ScenarioResources, daemonAddr string) (endpointProbeObservation, error) {
	assignment, ok := endpointProbeAssignment(resources, daemonAddr)
	if !ok {
		return endpointProbeObservation{Code: "configuration", Stage: "assignment"}, errors.New("external endpoint probe assignment is unavailable")
	}
	return probeGraphEndpoint(ctx, assignment.SpaceID, mycel.Config{Addr: daemonAddr, AccessToken: assignment.AccessToken, ClientName: "mycel-lab-endpoint-readiness"})
}

func probeGraphEndpoint(ctx context.Context, spaceID string, cfg mycel.Config, opts ...grpc.DialOption) (observation endpointProbeObservation, probeErr error) {
	started := time.Now()
	defer func() { observation.ElapsedMs = canonicalProbeElapsedMs(time.Since(started).Milliseconds()) }()
	observation = endpointProbeObservation{Code: "unknown", Stage: "dial"}
	for {
		if err := ctx.Err(); err != nil {
			return observation, err
		}
		observation.Attempts++
		stage, err := probeGraphEndpointOnce(ctx, spaceID, cfg, opts...)
		observation.Stage = canonicalProbeStage(stage)
		if err == nil {
			observation.Code = "ok"
			return observation, nil
		}
		code := status.Code(err)
		observation.Code = canonicalProbeCode(code)
		if code == codes.Unauthenticated {
			observation.AuthDiagnostic = delayedEndpointAuthDiagnostic(ctx, spaceID, cfg, err, opts...)
			return observation, errors.New("external endpoint readiness probe was rejected")
		}
		if !retryableEndpointReadinessCode(code) {
			return observation, errors.New("external endpoint readiness probe was rejected")
		}
		recordEndpointProbeRetry(&observation, code, stage, err)
		timer := time.NewTimer(endpointProbeRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return observation, ctx.Err()
		case <-timer.C:
		}
	}
}

func probeGraphEndpointOnce(ctx context.Context, spaceID string, cfg mycel.Config, opts ...grpc.DialOption) (string, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	client, err := mycel.Dial(attemptCtx, cfg, opts...)
	if err != nil {
		return "dial", err
	}
	defer client.Close()
	callCtx, callCancel := client.AuthCallContext(attemptCtx)
	defer callCancel()
	_, err = client.Space.GetSpace(callCtx, &clientv1.GetSpaceRequest{SpaceId: spaceID}, grpc.WaitForReady(true))
	return "get-space", err
}

// delayedEndpointAuthDiagnostic records one delayed same-token probe without allowing it to change the original fail-closed result.
func delayedEndpointAuthDiagnostic(ctx context.Context, spaceID string, cfg mycel.Config, initialErr error, opts ...grpc.DialOption) *endpointAuthDiagnostic {
	diagnostic := &endpointAuthDiagnostic{
		DiagnosticOnly: true,
		InitialReason:  canonicalAuthFailureReason(initialErr),
		FollowUpStatus: "not-started",
		FollowUpCode:   "not-run",
		FollowUpStage:  "delay",
		DelayMs:        int(endpointAuthDiagnosticDelay / time.Millisecond),
	}
	timer := time.NewTimer(endpointAuthDiagnosticDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		diagnostic.FollowUpStatus = "skipped"
		diagnostic.FollowUpCode = canonicalProbeCode(status.Code(ctx.Err()))
		diagnostic.FollowUpStage = "not-started"
		return diagnostic
	case <-timer.C:
	}

	diagnostic.FollowUpAttempts = 1
	followUpStage, followUpErr := probeGraphEndpointOnce(ctx, spaceID, cfg, opts...)
	diagnostic.FollowUpStage = canonicalProbeStage(followUpStage)
	if followUpErr == nil {
		diagnostic.FollowUpStatus = "succeeded"
		diagnostic.FollowUpCode = "ok"
		return diagnostic
	}
	diagnostic.FollowUpStatus = "failed"
	diagnostic.FollowUpCode = canonicalProbeCode(status.Code(followUpErr))
	if status.Code(followUpErr) == codes.Unauthenticated {
		diagnostic.FollowUpReason = canonicalAuthFailureReason(followUpErr)
	}
	return diagnostic
}

func canonicalAuthFailureReason(err error) string {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unauthenticated {
		return ""
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != "mycel.auth" {
			continue
		}
		switch info.GetReason() {
		case "authorization_token_invalid", "authorization_token_expired", "auth_session_revoked", "auth_session_expired":
			return info.GetReason()
		case "auth_session_invalid":
			switch info.GetMetadata()["auth_session_cause"] {
			case "claim_missing":
				return "auth_session_claim_missing"
			case "manager_unavailable":
				return "auth_session_manager_unavailable"
			case "lookup_failed":
				return "auth_session_lookup_failed"
			case "not_found":
				return "auth_session_not_found"
			case "record_invalid":
				return "auth_session_record_invalid"
			default:
				return info.GetReason()
			}
		}
	}
	return "unauthenticated_unclassified"
}

func recordEndpointProbeRetry(observation *endpointProbeObservation, code codes.Code, stage string, err error) {
	if observation == nil || !retryableEndpointReadinessCode(code) {
		return
	}
	count := endpointProbeRetryCount{Code: canonicalProbeCode(code), Stage: canonicalRetryStage(stage), Reason: canonicalRetryableFailureReason(err), Count: 1}
	for i := range observation.RetryableFailures {
		current := &observation.RetryableFailures[i]
		if current.Code == count.Code && current.Stage == count.Stage && current.Reason == count.Reason {
			current.Count++
			return
		}
	}
	observation.RetryableFailures = append(observation.RetryableFailures, count)
}

func canonicalRetryableFailures(in []endpointProbeRetryCount) []endpointProbeRetryCount {
	out := make([]endpointProbeRetryCount, 0, len(in))
	for _, count := range in {
		code, ok := allowlistedRetryableProbeCode(count.Code)
		if !ok || count.Count <= 0 {
			continue
		}
		if count.Count > endpointProbeMaxAttempts {
			count.Count = endpointProbeMaxAttempts
		}
		canonical := endpointProbeRetryCount{Code: code, Stage: canonicalRetryStage(count.Stage), Reason: allowlistedRetryableFailureReason(count.Reason), Count: count.Count}
		for i := range out {
			if out[i].Code == canonical.Code && out[i].Stage == canonical.Stage && out[i].Reason == canonical.Reason {
				if canonical.Count > endpointProbeMaxAttempts-out[i].Count {
					out[i].Count = endpointProbeMaxAttempts
				} else {
					out[i].Count += canonical.Count
				}
				canonical.Count = 0
				break
			}
		}
		if canonical.Count > endpointProbeMaxAttempts {
			canonical.Count = endpointProbeMaxAttempts
		}
		if canonical.Count > 0 {
			out = append(out, canonical)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func allowlistedRetryableProbeCode(code string) (string, bool) {
	switch code {
	case "canceled", "deadline-exceeded", "not-found", "resource-exhausted", "failed-precondition", "aborted", "internal", "unavailable", "unknown":
		return code, true
	default:
		return "", false
	}
}

func canonicalProbeStage(stage string) string {
	switch stage {
	case "assignment", "dial", "endpoint-identity", "get-space", "transport", "not-started", "delay":
		return stage
	default:
		return "unknown"
	}
}

func canonicalRetryStage(stage string) string {
	switch stage {
	case "dial", "get-space":
		return stage
	default:
		return "unknown"
	}
}

func canonicalProbeElapsedMs(elapsedMs int64) int64 {
	if elapsedMs < 0 {
		return 0
	}
	maxMs := int64(endpointRecoveryTimeout / time.Millisecond)
	if elapsedMs > maxMs {
		return maxMs
	}
	return elapsedMs
}

func canonicalRetryableFailureReason(err error) string {
	if status.Code(err) != codes.Unavailable {
		return ""
	}
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.GetDomain() == "mycel.auth" {
			return allowlistedRetryableFailureReason(info.GetReason())
		}
	}
	return ""
}

func allowlistedRetryableFailureReason(reason string) string {
	if reason == "auth_session_validation_unavailable" {
		return reason
	}
	return ""
}

func canonicalProbeCodeName(code string) string {
	switch code {
	case "ok", "configuration", "not-started", "not-run", "canceled", "unknown", "invalid-argument", "deadline-exceeded", "not-found", "already-exists", "permission-denied", "resource-exhausted", "failed-precondition", "aborted", "out-of-range", "unimplemented", "internal", "unavailable", "data-loss", "unauthenticated":
		return code
	default:
		return "unknown"
	}
}

func retryableEndpointReadinessCode(code codes.Code) bool {
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Aborted,
		codes.FailedPrecondition, codes.NotFound, codes.Internal, codes.Unknown,
		codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

func canonicalProbeCode(code codes.Code) string {
	switch code {
	case codes.OK:
		return "ok"
	case codes.Canceled:
		return "canceled"
	case codes.Unknown:
		return "unknown"
	case codes.InvalidArgument:
		return "invalid-argument"
	case codes.DeadlineExceeded:
		return "deadline-exceeded"
	case codes.NotFound:
		return "not-found"
	case codes.AlreadyExists:
		return "already-exists"
	case codes.PermissionDenied:
		return "permission-denied"
	case codes.ResourceExhausted:
		return "resource-exhausted"
	case codes.FailedPrecondition:
		return "failed-precondition"
	case codes.Aborted:
		return "aborted"
	case codes.OutOfRange:
		return "out-of-range"
	case codes.Unimplemented:
		return "unimplemented"
	case codes.Internal:
		return "internal"
	case codes.Unavailable:
		return "unavailable"
	case codes.DataLoss:
		return "data-loss"
	case codes.Unauthenticated:
		return "unauthenticated"
	default:
		return "unknown"
	}
}

func endpointProbeAssignment(resources *provision.ScenarioResources, daemonAddr string) (provision.ActorAssignment, bool) {
	if resources == nil || strings.TrimSpace(daemonAddr) == "" {
		return provision.ActorAssignment{}, false
	}
	var fallback provision.ActorAssignment
	for _, assignment := range resources.Assignments {
		if assignment.AccessToken == "" || assignment.SpaceID == "" {
			continue
		}
		if fallback.AccessToken == "" {
			fallback = assignment
		}
		if assignment.DaemonAddr == daemonAddr {
			return assignment, true
		}
	}
	return fallback, fallback.AccessToken != ""
}
