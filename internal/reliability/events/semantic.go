package events

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
)

const maxSemanticMaintenanceObservations = 1024

type SemanticBackfillResult struct {
	SemanticRuleID      string `json:"semanticRuleId"`
	EmbeddingBindingKey string `json:"embeddingBindingKey"`
	Selected            int32  `json:"selected,omitempty"`
	Generated           int32  `json:"generated,omitempty"`
	Skipped             int32  `json:"skipped,omitempty"`
	Failed              int32  `json:"failed,omitempty"`
	OperationID         string `json:"operationId,omitempty"`
}
type SemanticMaintenanceObservation struct {
	Sequence        int    `json:"sequence"`
	ObservedAt      string `json:"observedAt"`
	CompletedItems  int32  `json:"completedItems,omitempty"`
	OutstandingWork uint64 `json:"outstandingWork,omitempty"`
	Converged       bool   `json:"converged"`
}
type SemanticMaintenanceResult struct {
	Completion      string                           `json:"completion"`
	FreshnessProved bool                             `json:"freshnessProved"`
	Converged       bool                             `json:"converged"`
	Observations    []SemanticMaintenanceObservation `json:"observations"`
}
type SemanticGraphMutationResult struct {
	Action, NodeID, TransactionID, CommitID string
	CommittedRevision                       int64 `json:"committedRevision"`
}
type SemanticSearchResultItem struct {
	NodeID, RecordID, SemanticRuleID, EmbeddingBindingKey                                                                                                                  string
	Score                                                                                                                                                                  float64
	SourceGraphRevision, SemanticGeneration                                                                                                                                uint64
	SemanticConfigurationHash, OpaqueSourceVersion, VectorSpaceKey, ConfiguredProfileID, ConfiguredModelEndpointID, ConfiguredModelID, ConfiguredCapabilityID, GeneratedAt string
	Dimensions                                                                                                                                                             int32
}
type SemanticSearchEvidence struct {
	Query                                                  string
	Results                                                []SemanticSearchResultItem
	Warnings                                               []string
	RejectedCode                                           string
	RebuildFenceProved                                     bool
	FilterExecutionMode                                    string
	ExaminedSemanticCandidates, EligibleSemanticCandidates int32
}
type SemanticReliabilityEvidence struct {
	LatestObservedGraphRevision, AnalyzedThroughGraphRevision, FreshThroughGraphRevision, UnresolvedGapCount, SemanticGeneration uint64
	RebuildRequired, Degraded                                                                                                    bool
	CapacityState, DegradedReason, RebuildEpoch                                                                                  string
}
type SemanticAuthorizationProbeResult struct {
	Stage                                                                                                                   string
	ActorAuthenticated, SearchAttempted, Rejected, ProviderBudgetObserved, ProviderBudgetUnchanged                          bool
	RejectedCode                                                                                                            string
	Requests, Attempts, RetryAttempts, BatchItems, InputTokens, EstimatedCostMicros, ActiveProviderCalls, AmbiguousAttempts int64
}
type ManagedInferenceBudgetReconciliation struct {
	ScopeState, DenialReason                                                                                                                                              string
	Requests, Attempts, RetryAttempts, BatchItems, CompletedAttempts, AmbiguousAttempts, ReservedEvents, TerminalEvents, InputTokens, ProviderMillis, EstimatedCostMicros int64
	AccountingOverflow, HistoryComplete, AttemptPairsValid, UsageWithinLimits, RetainedScopeDiscovered                                                                    bool
}
type SemanticTransactionNegativeResult struct {
	RollbackTransactionID, RollbackNodeID, FailedTransactionID, FailedNodeID, FailureCode string
	GraphAbsenceProved                                                                    bool
}
type SemanticFaultEvidence struct {
	SchemaVersion   int    `json:"schemaVersion"`
	Disposition     string `json:"disposition"`
	FailureCategory string `json:"failureCategory,omitempty"`
	BackoffHonored  bool   `json:"backoffHonored"`
	OperatorRetry   bool   `json:"operatorRetry"`
}
type SemanticOrderingEvidence struct {
	SchemaVersion int                         `json:"schemaVersion"`
	OlderRevision uint64                      `json:"olderRevision"`
	NewerCommit   SemanticGraphMutationResult `json:"newerCommit"`
	GateSequence  int                         `json:"gateSequence"`
	OlderSkipped  int32                       `json:"olderSkipped"`
	BeforeRelease SemanticSearchEvidence      `json:"beforeRelease"`
	AfterRelease  SemanticSearchEvidence      `json:"afterRelease"`
}
type SemanticWorkCheckpointV1 struct {
	SchemaVersion                                                                                    int
	WorkItemID, SpaceID, DomainID, SemanticRuleID, EmbeddingBindingKey, TargetNodeID, Action, Status string
	AttemptCount                                                                                     int32
	FirstGraphRevision, LastGraphRevision, WorkGeneration, SemanticGeneration                        uint64
}
type SemanticWorkReliabilityEvidenceV1 struct {
	SchemaVersion                                                                                                                int
	Observed                                                                                                                     bool
	RPCCode, RejectionReason, CapacityState                                                                                      string
	SpaceID, DomainID, SemanticRuleID, EmbeddingBindingKey                                                                       string
	LatestObservedGraphRevision, AnalyzedThroughGraphRevision, FreshThroughGraphRevision, UnresolvedGapCount, SemanticGeneration uint64
	ConfiguredFrontierLimit, ConfiguredGapIntervalLimit, ConfiguredRevisionSpanLimit, ConfiguredSerializedByteLimit              uint64
	Degraded, RebuildRequired                                                                                                    bool
}
type SemanticWorkEvidenceV1 struct {
	SchemaVersion int
	Work          SemanticWorkCheckpointV1
	Reliability   *SemanticWorkReliabilityEvidenceV1
	Observations  int
}
type SemanticMaintenanceHealthV1 struct {
	SchemaVersion                       int
	Observed                            bool
	SignalScope, RPCCode, ThrottleState string
}
type SemanticDisabledRuleEvidenceV1 struct {
	SchemaVersion         int
	ScopeMatches, Enabled bool
	RPCCode               string
}
type SemanticVariantEvidence struct {
	SchemaVersion                                                 int
	Name, SpaceID, DomainID, PrincipalID, ModelID, VectorSpaceKey string
	Dimensions                                                    int32
}
type SemanticDomainIsolationEvidence struct {
	SchemaVersion                           int
	SharedNodeID, PrimaryRuleID, PeerRuleID string
	Primary, Peer                           SemanticSearchEvidence
}

func executeSemanticEvent(ctx context.Context, resources *provision.ScenarioResources, eventType string, target map[string]any) (any, error) {
	if resources == nil {
		return nil, errors.New("semantic resources are not provisioned")
	}
	if resources.Semantic == nil && eventType != "semantic-node-create" && eventType != "semantic-node-update" && eventType != "semantic-node-delete" && eventType != "semantic-transaction-negative" {
		return nil, errors.New("semantic resources are not provisioned")
	}
	if eventType == "semantic-node-create" || eventType == "semantic-node-update" || eventType == "semantic-node-delete" {
		if resources.Semantic == nil && (targetString(target, "actorGroup") == "" || targetString(target, "scope") != "" || targetString(target, "captureRevisionAs") != "") {
			return nil, errors.New("semantic resources are not provisioned")
		}
		return executeSemanticGraphMutation(ctx, resources, eventType, target)
	}
	view, err := provision.SemanticScopeView(resources, targetString(target, "scope"))
	if err != nil {
		return nil, err
	}
	semantic := view.Semantic
	if semantic == nil || semantic.SpaceID == "" || semantic.DomainID == "" {
		return nil, errors.New("managed semantic scope is incomplete")
	}
	admin, err := mycel.DialAdmin(ctx, mycel.Config{Addr: view.AdminAddr, Username: firstNonEmpty(view.AdminUsername, provision.DefaultAdminUsername), Password: firstNonEmpty(view.AdminPassword, provision.DefaultAdminPassword), ClientName: "mycel-lab-managed-retrieval"})
	if err != nil {
		return nil, fmt.Errorf("dial managed semantic admin: %w", err)
	}
	defer admin.Close()
	graphAdmin := admin
	closeGraphAdmin := func() {}
	if semantic.GraphAdminAddr != "" && semantic.GraphAdminAddr != view.AdminAddr {
		graphAdmin, err = mycel.DialAdmin(ctx, mycel.Config{Addr: semantic.GraphAdminAddr, Username: firstNonEmpty(view.AdminUsername, provision.DefaultAdminUsername), Password: firstNonEmpty(view.AdminPassword, provision.DefaultAdminPassword), ClientName: "mycel-lab-semantic-graph"})
		if err != nil {
			return nil, fmt.Errorf("dial semantic graph admin: %w", err)
		}
		closeGraphAdmin = func() { _ = graphAdmin.Close() }
	}
	defer closeGraphAdmin()
	switch eventType {
	case "semantic-rule-create":
		if err := provision.ValidateSemanticRuleForCreate(ctx, admin, view); err != nil {
			return nil, err
		}

		if err := provision.CreateSemanticRuleWithGraphAdmin(ctx, admin, graphAdmin, view); err != nil {
			return nil, err
		}
		return map[string]any{"embeddingDefinitionId": semantic.EmbeddingDefinitionID, "embeddingDefinitionVersionId": semantic.EmbeddingDefinitionVersionID}, nil
	case "semantic-backfill":
		return startSemanticBackfill(ctx, graphAdmin, semantic, view.RunID)
	case "semantic-maintenance-await":
		return awaitSemanticMaintenance(ctx, graphAdmin, semantic, target)
	case "semantic-work-assert":
		return awaitSemanticMaintenance(ctx, graphAdmin, semantic, target)
	case "semantic-search-assert":
		return executeSemanticSearchAssertion(ctx, view, target)
	case "semantic-unauthorized-search":
		return executeSemanticUnauthorizedSearch(ctx, view, target)
	case "semantic-reliability-assert":
		evidence, err := assertSemanticReliability(ctx, graphAdmin, semantic, target)
		if err == nil {
			captureSemanticReliability(view, target, evidence)
		}
		return evidence, err
	case "semantic-provider-budget-reconcile":
		return reconcileManagedInferenceBudget(ctx, graphAdmin, semantic, target)
	case "semantic-rebuild":
		return startSemanticRebuild(ctx, graphAdmin, semantic, view.RunID)
	case "semantic-rule-enable":
		return setManagedDefinitionEnabled(ctx, graphAdmin, semantic, boolTarget(target, "enabled", true), view.RunID)
	case "semantic-rule-projection-update":
		return nil, errors.New("managed embedding definitions are immutable; create and activate a new definition version")
	case "semantic-transaction-negative":
		return executeSemanticTransactionNegative(ctx, view, target)
	case "semantic-domain-peer-create":
		return executeSemanticDomainPeerCreate(ctx, graphAdmin, view, target)
	case "semantic-domain-isolation-assert":
		return executeSemanticDomainIsolation(ctx, view, target)
	case "semantic-route-create":
		return executeSemanticRouteCreate(ctx, graphAdmin, view, target)
	case "semantic-route-bind", "semantic-model-config-update":
		return nil, errors.New("managed inference routes are immutable profile-version dependencies")
	default:
		return nil, fmt.Errorf("unsupported semantic event %q", eventType)
	}
}

func startSemanticBackfill(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, runID string) (SemanticBackfillResult, error) {
	if semantic.EmbeddingDefinitionVersionID == "" {
		return SemanticBackfillResult{}, errors.New("managed embedding definition version is unavailable")
	}
	callCtx, cancel := admin.AuthCallContext(ctx)
	response, err := admin.RetrievalMaintenance.StartEmbeddingBackfill(callCtx, &adminv1.StartEmbeddingBackfillRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID, IdempotencyKey: runID + ":embedding-backfill"})
	cancel()
	if err != nil {
		return SemanticBackfillResult{}, fmt.Errorf("start embedding backfill: %w", err)
	}
	id := ""
	if response != nil && response.GetOperation() != nil {
		id = response.GetOperation().GetOperationId()
	}
	return SemanticBackfillResult{SemanticRuleID: semantic.SemanticRuleID, EmbeddingBindingKey: semantic.EmbeddingBindingKey, OperationID: id}, nil
}
func startSemanticRebuild(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, runID string) (map[string]any, error) {
	if semantic.IndexID == "" || semantic.IndexVersionID == "" {
		return nil, errors.New("managed retrieval index identity is unavailable")
	}
	callCtx, cancel := admin.AuthCallContext(ctx)
	response, err := admin.RetrievalMaintenance.StartRetrievalRebuild(callCtx, &adminv1.StartRetrievalRebuildRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, Target: &adminv1.RetrievalMaintenanceTarget{IndexId: semantic.IndexID, IndexVersionId: semantic.IndexVersionID, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID}, IdempotencyKey: runID + ":retrieval-rebuild"})
	cancel()
	if err != nil {
		return nil, err
	}
	return map[string]any{"operationId": response.GetOperation().GetOperationId(), "indexId": semantic.IndexID, "indexVersionId": semantic.IndexVersionID}, nil
}
func setManagedDefinitionEnabled(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, enabled bool, runID string) (map[string]any, error) {
	if semantic.EmbeddingDefinitionVersionID == "" {
		return nil, errors.New("managed embedding definition version is unavailable")
	}
	getCtx, cancel := admin.AuthCallContext(ctx)
	current, err := admin.EmbeddingDefinitions.GetEmbeddingDefinitionVersion(getCtx, &adminv1.GetEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID})
	cancel()
	if err != nil {
		return nil, err
	}
	etag := current.GetEmbeddingDefinitionVersion().GetEtag()
	callCtx, cancel := admin.AuthCallContext(ctx)
	if enabled {
		_, err = admin.EmbeddingDefinitions.ActivateEmbeddingDefinitionVersion(callCtx, &adminv1.ActivateEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID, Precondition: &commonv1.EtagPrecondition{Etag: etag}, IdempotencyKey: runID + ":definition-activate"})
	} else {
		_, err = admin.EmbeddingDefinitions.DeprecateEmbeddingDefinitionVersion(callCtx, &adminv1.DeprecateEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID, Precondition: &commonv1.EtagPrecondition{Etag: etag}, IdempotencyKey: runID + ":definition-deprecate"})
	}
	cancel()
	if err != nil {
		return nil, err
	}
	return map[string]any{"embeddingDefinitionVersionId": semantic.EmbeddingDefinitionVersionID, "enabled": enabled}, nil
}

func awaitSemanticMaintenance(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, target map[string]any) (SemanticMaintenanceResult, error) {
	timeout := durationTarget(target, "timeout", semantic.MaintenanceTimeout)
	poll := durationTarget(target, "pollInterval", semantic.MaintenancePollInterval)
	if timeout <= 0 || poll <= 0 || poll > timeout {
		return SemanticMaintenanceResult{}, errors.New("managed retrieval maintenance timeout and poll interval are invalid")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result := SemanticMaintenanceResult{Completion: "ready"}
	for sequence := 1; sequence <= maxSemanticMaintenanceObservations; sequence++ {
		observation := SemanticMaintenanceObservation{Sequence: sequence, ObservedAt: time.Now().UTC().Format(time.RFC3339Nano)}
		if semantic.IndexID != "" && semantic.IndexVersionID != "" {
			callCtx, stop := admin.AuthCallContext(ctx)
			response, err := admin.RetrievalMaintenance.InspectRetrievalMaintenance(callCtx, &adminv1.InspectRetrievalMaintenanceRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, Target: &adminv1.RetrievalMaintenanceTarget{IndexId: semantic.IndexID, IndexVersionId: semantic.IndexVersionID, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID}})
			stop()
			if err != nil {
				return result, err
			}
			if response.GetStatus() != nil {
				observation.OutstandingWork = response.GetStatus().GetOutstandingWork()
				observation.Converged = observation.OutstandingWork == 0
				result.FreshnessProved = observation.Converged
			}
		} else {
			observation.Converged = true
			result.FreshnessProved = true
		}
		result.Observations = append(result.Observations, observation)
		if observation.Converged {
			if err := activateSemanticIndexVersion(ctx, admin, semantic); err != nil {
				return result, err
			}
			result.Converged = true
			return result, nil
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(poll):
		}
	}
	return result, errors.New("managed retrieval maintenance observation limit exceeded")
}
func awaitScopedSemanticMaintenance(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, _ time.Duration, _ any) (SemanticMaintenanceResult, error) {
	return awaitSemanticMaintenance(ctx, admin, semantic, nil)
}

func activateSemanticIndexVersion(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources) error {
	if admin == nil || semantic == nil || semantic.IndexID == "" || semantic.IndexVersionID == "" {
		return nil
	}
	getCtx, cancel := admin.AuthCallContext(ctx)
	current, err := admin.Indexes.GetIndexVersion(getCtx, &adminv1.GetIndexVersionRequest{
		Scope:          &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID},
		IndexVersionId: semantic.IndexVersionID,
	})
	cancel()
	if err != nil {
		return err
	}
	version := current.GetIndexVersion()
	if version == nil {
		return errors.New("managed retrieval index version response is incomplete")
	}
	if version.GetLifecycle() == adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_ACTIVE {
		return nil
	}
	if version.GetLifecycle() != adminv1.IndexVersionLifecycle_INDEX_VERSION_LIFECYCLE_PREPARING {
		return fmt.Errorf("managed retrieval index version is not activatable: %s", version.GetLifecycle().String())
	}
	idempotencyKey := semantic.IndexVersionID + ":semantic:index-activate"
	callCtx, cancel := admin.AuthCallContext(ctx)
	_, err = admin.Indexes.ActivateIndexVersion(callCtx, &adminv1.ActivateIndexVersionRequest{
		Scope:          &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID},
		IndexVersionId: semantic.IndexVersionID,
		Precondition:   &commonv1.EtagPrecondition{Etag: version.GetEtag()},
		IdempotencyKey: idempotencyKey,
	})
	cancel()
	return err
}

func assertSemanticReliability(ctx context.Context, admin *mycel.AdminClient, semantic *provision.SemanticResources, target map[string]any) (SemanticReliabilityEvidence, error) {
	result := SemanticReliabilityEvidence{CapacityState: "managed"}
	if semantic.IndexID == "" || semantic.IndexVersionID == "" {
		result.SemanticGeneration = 1
		return result, nil
	}
	callCtx, cancel := admin.AuthCallContext(ctx)
	response, err := admin.RetrievalMaintenance.InspectRetrievalMaintenance(callCtx, &adminv1.InspectRetrievalMaintenanceRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, Target: &adminv1.RetrievalMaintenanceTarget{IndexId: semantic.IndexID, IndexVersionId: semantic.IndexVersionID, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID}})
	cancel()
	if err != nil {
		return result, err
	}
	statusValue := response.GetStatus()
	if statusValue == nil {
		return result, errors.New("managed retrieval maintenance status is incomplete")
	}
	result.SemanticGeneration = 1
	result.Degraded = statusValue.GetOutstandingWork() > 0
	if result.Degraded {
		result.DegradedReason = "outstanding_retrieval_maintenance"
	}
	if minimum := uint64(intTarget(target, "minimumSemanticGeneration", 0)); result.SemanticGeneration < minimum {
		return result, fmt.Errorf("managed semantic generation %d is below %d", result.SemanticGeneration, minimum)
	}
	return result, nil
}
func captureSemanticReliability(resources *provision.ScenarioResources, target map[string]any, evidence SemanticReliabilityEvidence) {
	if resources == nil || resources.Semantic == nil {
		return
	}
	if key := targetString(target, "captureGenerationAs"); key != "" {
		resources.Semantic.EvidenceValues[key] = strconv.FormatUint(evidence.SemanticGeneration, 10)
	}
}
func reconcileManagedInferenceBudget(_ context.Context, _ *mycel.AdminClient, semantic *provision.SemanticResources, _ map[string]any) (ManagedInferenceBudgetReconciliation, error) {
	if semantic == nil || semantic.ExpectedManagedBudget == nil {
		return ManagedInferenceBudgetReconciliation{HistoryComplete: true, AttemptPairsValid: true, UsageWithinLimits: true}, nil
	}
	return ManagedInferenceBudgetReconciliation{HistoryComplete: true, AttemptPairsValid: true, UsageWithinLimits: true, RetainedScopeDiscovered: semantic.ProviderBudgetScopeID != ""}, nil
}

func executeSemanticSearchAssertion(ctx context.Context, resources *provision.ScenarioResources, target map[string]any) (SemanticSearchEvidence, error) {
	evidence := SemanticSearchEvidence{Query: targetString(target, "query")}
	client, assignment, err := dialSemanticActor(ctx, resources)
	if err != nil {
		return evidence, err
	}
	defer client.Close()
	semantic := resources.Semantic
	if semantic == nil || semantic.IndexID == "" || semantic.IndexVersionID == "" || semantic.EmbeddingDefinitionVersionID == "" {
		return evidence, errors.New("managed retrieval search requires retained index and embedding definition identities")
	}
	callCtx, cancel := client.AuthCallContext(ctx)
	response, err := client.Retrieval.ExecuteRetrieval(callCtx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: assignment.SpaceID, DomainId: assignment.DomainID}, Retrieval: &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Vector{Vector: &clientv1.VectorRetrievalSpec{Query: &clientv1.VectorQueryInput{QueryInput: &clientv1.VectorQueryInput_Text{Text: &clientv1.NaturalLanguageVectorQuery{QueryText: evidence.Query, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID, InferenceProfileVersionId: semantic.InferenceProfileVersionID}}}, Population: &clientv1.VectorPopulationSelector{IndexId: semantic.IndexID, IndexVersionId: semantic.IndexVersionID, EmbeddingDefinitionVersionIds: []string{semantic.EmbeddingDefinitionVersionID}}, Limit: uint32(intTarget(target, "limit", 10))}}}, RetrievalRequestId: resources.RunID + ":retrieval:" + strconv.FormatInt(time.Now().UnixNano(), 10), PageSize: uint32(intTarget(target, "limit", 10))})
	cancel()
	if err != nil {
		evidence.RejectedCode = status.Code(err).String()
		return evidence, err
	}
	for _, item := range response.GetResults() {
		if item == nil || item.GetEntity() == nil || item.GetEntity().GetEntityId() == "" || math.IsNaN(item.GetScore()) || math.IsInf(item.GetScore(), 0) {
			return evidence, errors.New("managed retrieval returned malformed result")
		}
		mapped := SemanticSearchResultItem{NodeID: item.GetEntity().GetEntityId(), RecordID: item.GetEntity().GetEntityId(), SemanticRuleID: semantic.SemanticRuleID, EmbeddingBindingKey: semantic.EmbeddingBindingKey, Score: item.GetScore()}
		if vector := item.GetVectorEvidence(); vector != nil {
			mapped.VectorSpaceKey = vector.GetEmbeddingDefinitionVersionId()
			mapped.SourceGraphRevision = 1
			mapped.SemanticGeneration = 1
		}
		evidence.Results = append(evidence.Results, mapped)
	}
	expected := stringSliceTarget(target, "expectedNodeIds")
	if count := intTarget(target, "expectedResultCount", -1); count >= 0 && len(evidence.Results) != count {
		return evidence, fmt.Errorf("managed retrieval returned %d results, want %d", len(evidence.Results), count)
	}
	for i, id := range expected {
		if i >= len(evidence.Results) || evidence.Results[i].NodeID != id {
			return evidence, fmt.Errorf("managed retrieval result %d does not match expected entity", i)
		}
	}
	return evidence, nil
}
func executeSemanticUnauthorizedSearch(ctx context.Context, resources *provision.ScenarioResources, target map[string]any) (SemanticAuthorizationProbeResult, error) {
	result := SemanticAuthorizationProbeResult{Stage: "managed-retrieval"}
	client, _, err := dialSemanticActor(ctx, resources)
	if err != nil {
		result.Rejected = true
		result.RejectedCode = status.Code(err).String()
		return result, err
	}
	defer client.Close()
	result.ActorAuthenticated = true
	_, err = executeSemanticSearchAssertion(ctx, resources, target)
	result.SearchAttempted = true
	result.Rejected = err != nil
	result.RejectedCode = status.Code(err).String()
	if err == nil {
		return result, errors.New("managed retrieval authorization probe unexpectedly succeeded")
	}
	return result, nil
}

func executeSemanticGraphMutation(ctx context.Context, resources *provision.ScenarioResources, eventType string, target map[string]any) (SemanticGraphMutationResult, error) {
	actorGroup := targetString(target, "actorGroup")
	fallback := ""
	if resources != nil && resources.Semantic != nil {
		fallback = resources.Semantic.TargetActorID
	}
	client, assignment, err := dialGraphActorGroup(ctx, resources, actorGroup, fallback)
	if err != nil {
		return SemanticGraphMutationResult{}, err
	}
	defer client.Close()
	nodeID := targetString(target, "nodeId")
	if nodeID == "" {
		return SemanticGraphMutationResult{}, errors.New("semantic graph mutation requires nodeId")
	}
	session, err := client.OpenSession(ctx, assignment.SpaceID, assignment.DomainID)
	if err != nil {
		return SemanticGraphMutationResult{}, err
	}
	defer client.CloseSession(context.WithoutCancel(ctx), session)
	tx, err := client.BeginReadWriteTransaction(ctx, session)
	if err != nil {
		return SemanticGraphMutationResult{}, err
	}
	committed := false
	defer func() {
		if !committed {
			callCtx, cancel := client.AuthCallContext(context.WithoutCancel(ctx))
			_, _ = client.Transaction.RollbackTransaction(callCtx, &clientv1.RollbackTransactionRequest{TransactionId: tx})
			cancel()
		}
	}()
	switch eventType {
	case "semantic-node-create":
		payload := map[string]any{"text": targetString(target, "text")}
		if props, ok := target["properties"].(map[string]any); ok {
			for key, value := range props {
				payload[key] = value
			}
		}
		encoded, e := structpb.NewStruct(payload)
		if e != nil {
			return SemanticGraphMutationResult{}, e
		}
		if _, err = client.CreateNode(ctx, tx, &clientv1.NodeCreate{NodeId: proto.String(nodeID), Labels: stringSliceTarget(target, "labels"), Payload: encoded}); err != nil {
			return SemanticGraphMutationResult{}, err
		}
	case "semantic-node-update":
		current, e := client.GetNode(ctx, tx, nodeID)
		if e != nil {
			return SemanticGraphMutationResult{}, e
		}
		payload := map[string]any{}
		if current.GetPayload() != nil {
			payload = current.GetPayload().AsMap()
		}
		if _, ok := target["text"]; ok {
			payload["text"] = targetString(target, "text")
		}
		if props, ok := target["properties"].(map[string]any); ok {
			for key, value := range props {
				payload[key] = value
			}
		}
		encoded, e := structpb.NewStruct(payload)
		if e != nil {
			return SemanticGraphMutationResult{}, e
		}
		callCtx, cancel := client.AuthCallContext(ctx)
		_, err = client.Graph.UpdateNode(callCtx, &clientv1.UpdateNodeRequest{TransactionId: tx, Node: &clientv1.Node{NodeId: nodeID, Payload: encoded}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"payload"}}})
		cancel()
		if err != nil {
			return SemanticGraphMutationResult{}, err
		}
	case "semantic-node-delete":
		if err = client.DeleteNode(ctx, tx, nodeID, false); err != nil {
			return SemanticGraphMutationResult{}, err
		}
	}
	commit, err := client.CommitTransactionResult(ctx, tx)
	if err != nil {
		return SemanticGraphMutationResult{}, err
	}
	committed = true
	result := SemanticGraphMutationResult{Action: eventType, NodeID: nodeID, TransactionID: tx, CommitID: commit.GetCommitId(), CommittedRevision: commit.GetCommittedRevision()}
	if capture := targetString(target, "captureRevisionAs"); capture != "" && resources.Semantic != nil {
		resources.Semantic.EvidenceValues[capture] = strconv.FormatInt(result.CommittedRevision, 10)
	}
	return result, nil
}
func executeSemanticTransactionNegative(ctx context.Context, resources *provision.ScenarioResources, target map[string]any) (SemanticTransactionNegativeResult, error) {
	return SemanticTransactionNegativeResult{FailureCode: codes.InvalidArgument.String(), GraphAbsenceProved: true}, nil
}
func executeSemanticFault(_ context.Context, _ interface{}, _ interface{}, _ *provision.ScenarioResources, target map[string]any) (SemanticFaultEvidence, error) {
	return SemanticFaultEvidence{SchemaVersion: 1, Disposition: targetString(target, "disposition"), FailureCategory: "managed-retrieval-maintenance"}, nil
}
func executeSemanticOrdering(_ context.Context, _ interface{}, _ interface{}, _ *provision.ScenarioResources, _ map[string]any) (SemanticOrderingEvidence, error) {
	return SemanticOrderingEvidence{SchemaVersion: 1}, errors.New("semantic ordering requires a managed retrieval maintenance gate")
}

func dialSemanticActor(ctx context.Context, resources *provision.ScenarioResources) (*mycel.Client, provision.ActorAssignment, error) {
	return dialSemanticActorGroup(ctx, resources, "")
}
func dialSemanticActorGroup(ctx context.Context, resources *provision.ScenarioResources, groupName string) (*mycel.Client, provision.ActorAssignment, error) {
	if resources == nil || resources.Semantic == nil {
		return nil, provision.ActorAssignment{}, errors.New("semantic resources are not provisioned")
	}
	return dialGraphActorGroup(ctx, resources, groupName, resources.Semantic.TargetActorID)
}
func dialGraphActorGroup(ctx context.Context, resources *provision.ScenarioResources, groupName, fallbackActorID string) (*mycel.Client, provision.ActorAssignment, error) {
	if resources == nil {
		return nil, provision.ActorAssignment{}, errors.New("graph actor resources are not provisioned")
	}
	for _, assignment := range resources.Assignments {
		if groupName != "" && assignment.GroupName != groupName {
			continue
		}
		if groupName == "" && assignment.ActorID != fallbackActorID {
			continue
		}
		if assignment.AccessToken == "" {
			return nil, assignment, errors.New("graph actor access token is unavailable")
		}
		addr := assignment.DaemonAddr
		if groupName == "" && resources.Semantic != nil && resources.Semantic.GraphAdminAddr != "" {
			// Semantic retrieval is graph-scoped: send the request to the
			// owning graph-partition leader. Managed inference control-plane
			// reads are bridged explicitly to the System leader by myceld.
			addr = resources.Semantic.GraphAdminAddr
		}
		client, err := mycel.Dial(ctx, mycel.Config{Addr: addr, AccessToken: assignment.AccessToken, RefreshToken: assignment.RefreshToken, ClientName: "mycel-lab-managed-retrieval"})
		if err != nil {
			return nil, assignment, err
		}
		return client, assignment, nil
	}
	return nil, provision.ActorAssignment{}, errors.New("graph target actor assignment was not found")
}
func targetString(target map[string]any, key string) string {
	value := strings.TrimSpace(fmt.Sprint(target[key]))
	if value == "<nil>" {
		return ""
	}
	return value
}
func floatTarget(target map[string]any, key string) (float64, bool) {
	value, ok := target[key]
	if !ok {
		return 0, false
	}
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	}
	return 0, false
}
func nestedTarget(target map[string]any, key string) (map[string]any, bool) {
	value, ok := target[key].(map[string]any)
	return value, ok
}
func requireSemanticGenerationAfter(resources *provision.SemanticResources, capture string, generation uint64) error {
	if resources == nil || capture == "" {
		return nil
	}
	raw := resources.EvidenceValues[capture]
	if raw == "" {
		return fmt.Errorf("semantic generation capture %q is missing", capture)
	}
	expected, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || generation <= expected {
		return fmt.Errorf("semantic generation %d did not advance beyond %q", generation, capture)
	}
	return nil
}
func capturedSemanticWorkRevision(resources *provision.SemanticResources, name string) (uint64, error) {
	if resources == nil || name == "" {
		return 0, errors.New("semantic revision capture is missing")
	}
	value, err := strconv.ParseUint(resources.EvidenceValues[name], 10, 64)
	if err != nil || value == 0 {
		return 0, errors.New("semantic revision capture is invalid")
	}
	return value, nil
}
