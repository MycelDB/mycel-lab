package provision

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	mycel "github.com/myceldb/mycel-go-sdk"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func ValidateManagedProviderBudgetStatusIdentity(value *ManagedProviderBudgetStatus, resources *SemanticResources) error {
	if value == nil || resources == nil || resources.ExpectedManagedBudget == nil {
		return errors.New("semantic provider budget status identity is incomplete")
	}
	if value.SpaceID != resources.SpaceID || value.SemanticRuleID != resources.SemanticRuleID || value.EmbeddingBindingKey != resources.EmbeddingBindingKey || value.CorrelationID != resources.ExpectedManagedBudget.CorrelationID || value.BudgetScopeID == "" {
		return errors.New("semantic provider budget status identity differs from the requested scope")
	}
	if resources.ProviderBudgetScopeID != "" && value.BudgetScopeID != resources.ProviderBudgetScopeID {
		return errors.New("semantic provider budget status scope differs from the retained scope")
	}
	return nil
}

const managedGenerationActorPrincipalID = "6ba449d3-61a1-57e8-97a8-b053466f14ae"

type semanticDefinitionRequest struct {
	SpaceID                 string
	DomainID                string
	DefinitionID            string
	DefinitionVersionID     string
	EmbeddingTypeID         string
	ManagedProfileVersionID string
	QueryProfileVersionID   string
	Fields                  []*adminv1.EmbeddingFieldBinding
}

func provisionSemanticResources(ctx context.Context, admin *mycel.AdminClient, resources *ScenarioResources, opts Options) error {
	if resources == nil || resources.Semantic == nil || resources.semanticPlan == nil {
		return nil
	}
	semantic := resources.Semantic
	plan := resources.semanticPlan
	if semantic.SpaceID == "" || semantic.DomainID == "" {
		return errors.New("semantic target assignment is missing space or domain identity")
	}
	if plan.ProviderProfile != nil && plan.ProviderProfile.Profile.Mode == provider.ModeLive {
		if err := discoverAndAuthorizeLiveSemanticProvider(ctx, admin, resources, opts); err != nil {
			return semanticOperationFailed(semantic, "credential", err)
		}
	} else {
		setSemanticOperationStatus(semantic, "provider-budget-capability", "not-required", "")
	}
	catalogScope := &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}
	endpoint, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceEndpointResponse, error) {
		authType := commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE
		if plan.Secret != "" {
			authType = commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY
		}
		return admin.InferenceCatalog.CreateInferenceEndpoint(callCtx, &adminv1.CreateInferenceEndpointRequest{
			Scope: catalogScope, Key: semantic.EndpointKey, DisplayName: semantic.EndpointKey, IdempotencyKey: resources.RunID + ":semantic:endpoint",
			InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: strings.TrimSpace(plan.Capability.ConnectorType), EndpointUrl: strings.TrimSpace(plan.Capability.BaseURL), NetworkClass: semanticNetworkClass(plan.Capability.NetworkClass), PrivacyClass: semanticPrivacyClass(plan.Capability.PrivacyClass), CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{authType}},
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-endpoint", err)
	}
	if endpoint.GetInferenceEndpoint() == nil || endpoint.GetInitialVersion() == nil {
		return semanticOperationFailed(semantic, "inference-endpoint", errors.New("managed endpoint response is incomplete"))
	}
	semantic.EndpointID = endpoint.GetInferenceEndpoint().GetInferenceEndpointId()
	semantic.EndpointVersionID = endpoint.GetInitialVersion().GetInferenceCatalogVersionId()
	semanticOperationCompleted(semantic, "inference-endpoint")

	typeResponse, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateEmbeddingTypeResponse, error) {
		return admin.EmbeddingTypes.CreateEmbeddingType(callCtx, &adminv1.CreateEmbeddingTypeRequest{Key: semantic.ModelKey + ":embedding-type", DisplayName: semantic.ModelKey + " embedding type", SpaceId: semantic.SpaceID, Dimensions: uint32(plan.Capability.Dimensions), NumericalContract: &adminv1.EmbeddingNumericalContract{ComponentFormat: adminv1.EmbeddingComponentFormat_EMBEDDING_COMPONENT_FORMAT_FLOAT32, Metric: adminv1.EmbeddingMetric_EMBEDDING_METRIC_COSINE, Normalization: adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_NONE, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: resources.RunID + ":semantic:embedding-type"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "embedding-type", err)
	}
	if typeResponse.GetEmbeddingType() == nil || typeResponse.GetEmbeddingType().GetEmbeddingTypeId() == "" {
		return semanticOperationFailed(semantic, "embedding-type", errors.New("embedding type response is incomplete"))
	}
	semantic.EmbeddingTypeID = typeResponse.GetEmbeddingType().GetEmbeddingTypeId()
	semantic.EmbeddingTypeFingerprint = append([]byte(nil), typeResponse.GetEmbeddingType().GetStructuralFingerprint()...)
	semanticOperationCompleted(semantic, "embedding-type")

	model, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceModelResponse, error) {
		return admin.InferenceCatalog.CreateInferenceModel(callCtx, &adminv1.CreateInferenceModelRequest{Scope: catalogScope, Key: semantic.ModelKey, DisplayName: semantic.ModelKey, IdempotencyKey: resources.RunID + ":semantic:model", InitialVersion: &adminv1.InferenceModelVersion{Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING, ProviderModelName: firstNonEmpty(plan.Capability.ProviderModel, semantic.ModelKey), EmbeddingTypeId: semantic.EmbeddingTypeID, EmbeddingTypeFingerprint: semantic.EmbeddingTypeFingerprint, PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "mycel-lab-semantic", ContractVersion: 1, StructuralFingerprint: []byte("mycel-lab-semantic")}, OutputContract: &commonv1.InferenceOutputContract{EmbeddingTypeId: semantic.EmbeddingTypeID, EmbeddingTypeFingerprint: semantic.EmbeddingTypeFingerprint, StructuralFingerprint: []byte("mycel-lab-semantic-output")}}})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-model", err)
	}
	if model.GetInferenceModel() == nil || model.GetInitialVersion() == nil || model.GetInitialVersion().GetModel() == nil {
		return semanticOperationFailed(semantic, "inference-model", errors.New("managed model response is incomplete"))
	}
	semantic.ModelID = model.GetInferenceModel().GetInferenceModelId()
	semantic.ModelVersionID = model.GetInitialVersion().GetInferenceCatalogVersionId()
	semanticOperationCompleted(semantic, "inference-model")

	capability, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCapabilityResponse, error) {
		return admin.InferenceCatalog.CreateInferenceCapability(callCtx, &adminv1.CreateInferenceCapabilityRequest{Scope: catalogScope, Key: semantic.EndpointKey + ":embeddings", DisplayName: semantic.EndpointKey + ":embeddings", IdempotencyKey: resources.RunID + ":semantic:capability", InitialVersion: &adminv1.InferenceCapabilityVersion{EndpointVersionId: semantic.EndpointVersionID, ModelVersionId: semantic.ModelVersionID, Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE, MaximumBatchItems: 1}})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-capability", err)
	}
	if capability.GetInferenceCapability() == nil || capability.GetInitialVersion() == nil {
		return semanticOperationFailed(semantic, "inference-capability", errors.New("managed capability response is incomplete"))
	}
	semantic.CapabilityID = capability.GetInferenceCapability().GetInferenceCapabilityId()
	semantic.CapabilityVersionID = capability.GetInitialVersion().GetInferenceCatalogVersionId()
	semanticOperationCompleted(semantic, "inference-capability")

	credentialAuth := commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE
	if plan.Secret != "" {
		credentialAuth = commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY
	}
	credential, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCredentialResponse, error) {
		return admin.ManagedCredentials.CreateInferenceCredential(callCtx, &adminv1.CreateInferenceCredentialRequest{Scope: catalogScope, Key: semantic.CredentialKey, DisplayName: semantic.CredentialKey, EndpointId: semantic.EndpointID, AuthType: credentialAuth, SecretValue: []byte(plan.Secret), IdempotencyKey: resources.RunID + ":semantic:credential"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "credential", err)
	}
	if credential.GetCredential() == nil {
		return semanticOperationFailed(semantic, "credential", errors.New("managed credential response is incomplete"))
	}
	semantic.CredentialID = credential.GetCredential().GetInferenceCredentialId()
	semanticOperationCompleted(semantic, "credential")

	budgetPolicy, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceBudgetPolicyResponse, error) {
		return admin.InferenceBudgets.CreateInferenceBudgetPolicy(callCtx, &adminv1.CreateInferenceBudgetPolicyRequest{
			Scope: catalogScope, Key: semantic.IntelligenceProfileKey + ":budget", DisplayName: semantic.IntelligenceProfileKey + ":budget",
			IdempotencyKey: resources.RunID + ":semantic:budget-policy",
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-budget-policy", err)
	}
	if budgetPolicy.GetInferenceBudgetPolicy() == nil {
		return semanticOperationFailed(semantic, "inference-budget-policy", errors.New("managed budget policy response is incomplete"))
	}
	semantic.InferenceBudgetPolicyID = budgetPolicy.GetInferenceBudgetPolicy().GetInferenceBudgetPolicyId()
	semanticOperationCompleted(semantic, "inference-budget-policy")
	budgetVersion, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceBudgetPolicyVersionResponse, error) {
		return admin.InferenceBudgets.CreateInferenceBudgetPolicyVersion(callCtx, &adminv1.CreateInferenceBudgetPolicyVersionRequest{
			Scope: catalogScope, InferenceBudgetPolicyId: semantic.InferenceBudgetPolicyID,
			Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS},
			UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_MANAGED_GENERATION, commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_RETRIEVAL},
			Limits:     managedInferenceBudgetLimits(plan), PolicyPrecondition: &commonv1.EtagPrecondition{Etag: budgetPolicy.GetInferenceBudgetPolicy().GetEtag()},
			IdempotencyKey: resources.RunID + ":semantic:budget-version",
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-budget-policy-version", err)
	}
	if budgetVersion.GetInferenceBudgetPolicyVersion() == nil {
		return semanticOperationFailed(semantic, "inference-budget-policy-version", errors.New("managed budget policy version response is incomplete"))
	}
	semantic.InferenceBudgetPolicyVersionID = budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId()
	semanticOperationCompleted(semantic, "inference-budget-policy-version")
	_, err = withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.ActivateInferenceBudgetPolicyVersionResponse, error) {
		return admin.InferenceBudgets.ActivateInferenceBudgetPolicyVersion(callCtx, &adminv1.ActivateInferenceBudgetPolicyVersionRequest{
			Scope: catalogScope, InferenceBudgetPolicyVersionId: semantic.InferenceBudgetPolicyVersionID,
			Precondition: &commonv1.EtagPrecondition{Etag: budgetVersion.GetInferenceBudgetPolicyVersion().GetEtag()}, IdempotencyKey: resources.RunID + ":semantic:budget-activate",
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "inference-budget-policy-version", err)
	}

	profile, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceProfileResponse, error) {
		return admin.ManagedProfiles.CreateInferenceProfile(callCtx, &adminv1.CreateInferenceProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, Key: semantic.IntelligenceProfileKey, DisplayName: semantic.IntelligenceProfileKey, IdempotencyKey: resources.RunID + ":semantic:profile"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "intelligence-profile", err)
	}
	if profile.GetInferenceProfile() == nil {
		return semanticOperationFailed(semantic, "intelligence-profile", errors.New("managed profile response is incomplete"))
	}
	semantic.IntelligenceProfileID = profile.GetInferenceProfile().GetInferenceProfileId()
	semanticOperationCompleted(semantic, "intelligence-profile")
	profileETag := append([]byte(nil), profile.GetInferenceProfile().GetEtag()...)
	profileVersion, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceProfileVersionResponse, error) {
		return admin.ManagedProfiles.CreateInferenceProfileVersion(callCtx, &adminv1.CreateInferenceProfileVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, InferenceProfileId: semantic.IntelligenceProfileID, Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_MANAGED_GENERATION, commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_RETRIEVAL}, EmbeddingTypeId: semantic.EmbeddingTypeID, ModelVersionId: semantic.ModelVersionID, BudgetPolicyVersionId: semantic.InferenceBudgetPolicyVersionID, PreprocessingContract: model.GetInitialVersion().GetModel().GetPreprocessingContract(), OutputContract: model.GetInitialVersion().GetModel().GetOutputContract(), PrivacyRequirement: semanticPrivacyRequirement(plan.Capability.PrivacyClass), RoutePolicy: &commonv1.InferenceRoutePolicy{OrderedTargets: []*commonv1.InferenceRouteTarget{{EndpointVersionId: semantic.EndpointVersionID, ModelVersionId: semantic.ModelVersionID, CapabilityVersionId: semantic.CapabilityVersionID, CredentialId: semantic.CredentialID, Priority: 1}}, MaximumAttempts: 1}, ProfilePrecondition: &commonv1.EtagPrecondition{Etag: profileETag}, IdempotencyKey: resources.RunID + ":semantic:profile-version"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "intelligence-profile", err)
	}
	if profileVersion.GetInferenceProfileVersion() == nil {
		return semanticOperationFailed(semantic, "intelligence-profile", errors.New("managed profile version response is incomplete"))
	}
	semantic.InferenceProfileVersionID = profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId()
	semanticOperationCompleted(semantic, "inference-profile-version")
	_, err = withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.ActivateInferenceProfileVersionResponse, error) {
		return admin.ManagedProfiles.ActivateInferenceProfileVersion(callCtx, &adminv1.ActivateInferenceProfileVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, InferenceProfileVersionId: semantic.InferenceProfileVersionID, Precondition: &commonv1.EtagPrecondition{Etag: profileVersion.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: resources.RunID + ":semantic:profile-activate"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "intelligence-profile", err)
	}
	semanticOperationCompleted(semantic, "intelligence-profile")

	grant, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCredentialGrantResponse, error) {
		return admin.InferenceAuthorization.CreateInferenceCredentialGrant(callCtx, &adminv1.CreateInferenceCredentialGrantRequest{ResourceScope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, InferenceCredentialId: semantic.CredentialID, WorkloadScope: &commonv1.InferenceWorkloadScope{ResourceScope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}}, Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_MANAGED_GENERATION, commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_RETRIEVAL}, InferenceProfileVersionIds: []string{semantic.InferenceProfileVersionID}, CapabilityVersionIds: []string{semantic.CapabilityVersionID}, ActorPrincipalIds: []string{semantic.TargetPrincipalID, managedGenerationActorPrincipalID}, OnBehalfOfPrincipalIds: []string{semantic.TargetPrincipalID}, IdempotencyKey: resources.RunID + ":semantic:grant"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "credential-grant", err)
	}
	if grant.GetGrant() == nil {
		return semanticOperationFailed(semantic, "credential-grant", errors.New("managed grant response is incomplete"))
	}
	semantic.CredentialGrantID = grant.GetGrant().GetInferenceCredentialGrantId()
	semanticOperationCompleted(semantic, "credential-grant")
	policy, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceAuthorizationPolicyResponse, error) {
		return admin.InferenceAuthorization.CreateInferenceAuthorizationPolicy(callCtx, &adminv1.CreateInferenceAuthorizationPolicyRequest{ResourceScope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, WorkloadScope: &commonv1.InferenceWorkloadScope{ResourceScope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}}, Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_MANAGED_GENERATION, commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_RETRIEVAL}, InferenceProfileVersionIds: []string{semantic.InferenceProfileVersionID}, CapabilityVersionIds: []string{semantic.CapabilityVersionID}, Action: commonv1.InferencePolicyAction_INFERENCE_POLICY_ACTION_ALLOW, PrivacyRequirement: semanticPrivacyRequirement(plan.Capability.PrivacyClass), IdempotencyKey: resources.RunID + ":semantic:policy"})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "access-policy", err)
	}
	if policy.GetPolicy() == nil {
		return semanticOperationFailed(semantic, "access-policy", errors.New("managed policy response is incomplete"))
	}
	semantic.AccessPolicyID = policy.GetPolicy().GetInferenceAuthorizationPolicyId()
	semanticOperationCompleted(semantic, "access-policy")
	if plan.Spec.Rule.DeferProvisioning {
		setSemanticOperationStatus(semantic, "embedding-definition", "deferred", "")
		return nil
	}
	return CreateSemanticRule(ctx, admin, resources)
}

func ValidateSemanticRuleForCreate(_ context.Context, _ *mycel.AdminClient, resources *ScenarioResources) error {
	_, err := semanticRuleForCreate(resources)
	return err
}

func semanticRuleForCreate(resources *ScenarioResources) (*semanticDefinitionRequest, error) {
	if resources == nil || resources.Semantic == nil || resources.semanticPlan == nil {
		return nil, errors.New("semantic resources are incomplete")
	}
	semantic := resources.Semantic
	bindings := semanticFieldBindings(resources.semanticPlan.Spec.Rule.IncludeProperties)
	return &semanticDefinitionRequest{SpaceID: semantic.SpaceID, DomainID: semantic.DomainID, DefinitionID: semantic.EmbeddingDefinitionID, DefinitionVersionID: semantic.EmbeddingDefinitionVersionID, EmbeddingTypeID: semantic.EmbeddingTypeID, ManagedProfileVersionID: semantic.InferenceProfileVersionID, QueryProfileVersionID: semantic.InferenceProfileVersionID, Fields: bindings}, nil
}

func semanticFieldBindings(fields []string) []*adminv1.EmbeddingFieldBinding {
	bindings := make([]*adminv1.EmbeddingFieldBinding, 0, len(fields))
	for index, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		bindings = append(bindings, &adminv1.EmbeddingFieldBinding{BindingId: fmt.Sprintf("field-%d", index), OutputName: field, Order: uint32(index), Source: &adminv1.EmbeddingSourceSelector{ValueKind: adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH, DynamicPath: "payload." + field, Cardinality: adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE, Required: false}})
	}
	if len(bindings) == 0 {
		bindings = append(bindings, &adminv1.EmbeddingFieldBinding{BindingId: "field-0", OutputName: "text", Order: 0, Source: &adminv1.EmbeddingSourceSelector{ValueKind: adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH, DynamicPath: "payload.text", Cardinality: adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE, Required: false}})
	}
	return bindings
}

func CreateSemanticRule(ctx context.Context, admin *mycel.AdminClient, resources *ScenarioResources) error {
	return CreateSemanticRuleWithGraphAdmin(ctx, admin, admin, resources)
}

// RollForwardSemanticRule creates and activates a new immutable embedding
// definition version, then creates a preparing index version bound to it. The
// retrieval maintenance rebuild activates that index version after it has been
// populated; the old active index remains untouched until then.
func RollForwardSemanticRule(ctx context.Context, graphAdmin *mycel.AdminClient, resources *ScenarioResources, includeProperties []string, runID string) error {
	if graphAdmin == nil || resources == nil || resources.Semantic == nil {
		return errors.New("semantic roll-forward resources are incomplete")
	}
	semantic := resources.Semantic
	if semantic.SpaceID == "" || semantic.DomainID == "" || semantic.EmbeddingDefinitionID == "" || semantic.EmbeddingTypeID == "" || semantic.InferenceProfileVersionID == "" || semantic.IndexID == "" {
		return errors.New("semantic roll-forward identities are incomplete")
	}
	if strings.TrimSpace(runID) == "" {
		runID = resources.RunID
	}
	scope := &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}
	fields := semanticFieldBindings(includeProperties)
	version, err := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateEmbeddingDefinitionVersionResponse, error) {
		return graphAdmin.EmbeddingDefinitions.CreateEmbeddingDefinitionVersion(callCtx, &adminv1.CreateEmbeddingDefinitionVersionRequest{
			Scope: scope, EmbeddingDefinitionId: semantic.EmbeddingDefinitionID, EmbeddingTypeId: semantic.EmbeddingTypeID,
			GenerationMode: adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_MYCEL_MANAGED, FieldBindings: fields,
			ManagedGenerationProfileVersionId: semantic.InferenceProfileVersionID, QueryInferenceProfileVersionId: semantic.InferenceProfileVersionID,
			IdempotencyKey: runID + ":semantic:definition-version-rollforward:" + semantic.EmbeddingDefinitionVersionID,
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "embedding-definition", err)
	}
	if version.GetEmbeddingDefinitionVersion() == nil {
		return semanticOperationFailed(semantic, "embedding-definition", errors.New("rolled-forward embedding definition response is incomplete"))
	}
	newDefinitionVersionID := version.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId()
	_, callErr := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (struct{}, error) {
		_, activateErr := graphAdmin.EmbeddingDefinitions.ActivateEmbeddingDefinitionVersion(callCtx, &adminv1.ActivateEmbeddingDefinitionVersionRequest{
			Scope: scope, EmbeddingDefinitionVersionId: newDefinitionVersionID,
			Precondition:   &commonv1.EtagPrecondition{Etag: version.GetEmbeddingDefinitionVersion().GetEtag()},
			IdempotencyKey: runID + ":semantic:definition-rollforward-activate:" + newDefinitionVersionID,
		})
		return struct{}{}, activateErr
	})
	if callErr != nil {
		return semanticOperationFailed(semantic, "embedding-definition", callErr)
	}
	semantic.EmbeddingDefinitionVersionID = newDefinitionVersionID
	semanticOperationCompleted(semantic, "embedding-definition")

	index, err := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.GetIndexResponse, error) {
		return graphAdmin.Indexes.GetIndex(callCtx, &adminv1.GetIndexRequest{Scope: scope, IndexId: semantic.IndexID})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "retrieval-index", err)
	}
	if index.GetIndex() == nil {
		return semanticOperationFailed(semantic, "retrieval-index", errors.New("rolled-forward retrieval index response is incomplete"))
	}
	indexVersion, err := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateIndexVersionResponse, error) {
		return graphAdmin.Indexes.CreateIndexVersion(callCtx, &adminv1.CreateIndexVersionRequest{
			Scope: scope, IndexId: semantic.IndexID,
			Membership:          &adminv1.IndexMembershipDefinition{EmbeddingDefinitionVersionIds: []string{newDefinitionVersionID}},
			IndexPrecondition:   &commonv1.EtagPrecondition{Etag: index.GetIndex().GetEtag()},
			VectorConfiguration: &adminv1.VectorIndexConfiguration{EmbeddingTypeId: semantic.EmbeddingTypeID, EmbeddingTypeFingerprint: semantic.EmbeddingTypeFingerprint, Metric: commonv1.VectorMetric_VECTOR_METRIC_COSINE, PermittedAlgorithms: []adminv1.IndexAlgorithm{adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT, adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW}},
			IdempotencyKey:      runID + ":semantic:index-version-rollforward:" + newDefinitionVersionID,
		})
	})
	if err != nil {
		return semanticOperationFailed(semantic, "retrieval-index", err)
	}
	if indexVersion.GetIndexVersion() == nil {
		return semanticOperationFailed(semantic, "retrieval-index", errors.New("rolled-forward retrieval index version response is incomplete"))
	}
	semantic.IndexVersionID = indexVersion.GetIndexVersion().GetIndexVersionId()
	if semantic.SemanticGeneration == 0 {
		semantic.SemanticGeneration = 1
	}
	semantic.SemanticGeneration++
	semantic.RebuildRequired = true
	semanticOperationCompleted(semantic, "retrieval-index")
	return nil
}

// CreateSemanticRuleWithGraphAdmin uses the system-group admin for catalog and
// index mutations, while routing the initial embedding-definition creation to
// the owning graph-partition leader. Those leaders are not required to be the
// same daemon in a multi-node cluster.
func CreateSemanticRuleWithGraphAdmin(ctx context.Context, admin, graphAdmin *mycel.AdminClient, resources *ScenarioResources) error {
	request, err := semanticRuleForCreate(resources)
	if err != nil {
		return err
	}
	semantic := resources.Semantic
	if semantic.EmbeddingDefinitionID == "" {
		if graphAdmin == nil {
			graphAdmin = admin
		}
		definition, callErr := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateEmbeddingDefinitionResponse, error) {
			return graphAdmin.EmbeddingDefinitions.CreateEmbeddingDefinition(callCtx, &adminv1.CreateEmbeddingDefinitionRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, Key: semantic.SemanticRuleKey, DisplayName: semantic.SemanticRuleKey, IdempotencyKey: resources.RunID + ":semantic:definition"})
		})
		if callErr != nil {
			return semanticOperationFailed(semantic, "embedding-definition", callErr)
		}
		if definition.GetEmbeddingDefinition() == nil {
			return semanticOperationFailed(semantic, "embedding-definition", errors.New("embedding definition response is incomplete"))
		}
		semantic.EmbeddingDefinitionID = definition.GetEmbeddingDefinition().GetEmbeddingDefinitionId()
		semantic.SemanticRuleID = semantic.EmbeddingDefinitionID
		request.DefinitionID = semantic.EmbeddingDefinitionID
	}
	if request.DefinitionID == "" {
		request.DefinitionID = semantic.EmbeddingDefinitionID
	}
	if graphAdmin == nil {
		graphAdmin = admin
	}
	version, callErr := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateEmbeddingDefinitionVersionResponse, error) {
		return graphAdmin.EmbeddingDefinitions.CreateEmbeddingDefinitionVersion(callCtx, &adminv1.CreateEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, EmbeddingDefinitionId: request.DefinitionID, EmbeddingTypeId: request.EmbeddingTypeID, GenerationMode: adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_MYCEL_MANAGED, FieldBindings: request.Fields, ManagedGenerationProfileVersionId: request.ManagedProfileVersionID, QueryInferenceProfileVersionId: request.QueryProfileVersionID, IdempotencyKey: resources.RunID + ":semantic:definition-version"})
	})
	if callErr != nil {
		return semanticOperationFailed(semantic, "embedding-definition", callErr)
	}
	if version.GetEmbeddingDefinitionVersion() == nil {
		return semanticOperationFailed(semantic, "embedding-definition", errors.New("embedding definition version response is incomplete"))
	}
	semantic.EmbeddingDefinitionVersionID = version.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId()
	semantic.SemanticRuleID = semantic.EmbeddingDefinitionID
	semanticOperationCompleted(semantic, "embedding-definition")
	_, callErr = withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.ActivateEmbeddingDefinitionVersionResponse, error) {
		return graphAdmin.EmbeddingDefinitions.ActivateEmbeddingDefinitionVersion(callCtx, &adminv1.ActivateEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID, Precondition: &commonv1.EtagPrecondition{Etag: version.GetEmbeddingDefinitionVersion().GetEtag()}, IdempotencyKey: resources.RunID + ":semantic:definition-activate"})
	})
	if callErr != nil {
		return semanticOperationFailed(semantic, "embedding-definition", callErr)
	}
	index, indexErr := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateIndexResponse, error) {
		return graphAdmin.Indexes.CreateIndex(callCtx, &adminv1.CreateIndexRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, Key: semantic.SemanticRuleKey + ":vector-index", DisplayName: semantic.SemanticRuleKey + " vector index", Kind: adminv1.IndexKind_INDEX_KIND_VECTOR, IdempotencyKey: resources.RunID + ":semantic:index"})
	})
	if indexErr != nil {
		return semanticOperationFailed(semantic, "retrieval-index", indexErr)
	}
	if index.GetIndex() == nil {
		return semanticOperationFailed(semantic, "retrieval-index", errors.New("managed vector index response is incomplete"))
	}
	semantic.IndexID = index.GetIndex().GetIndexId()
	indexVersion, indexErr := withAdminAuth(ctx, graphAdmin, func(callCtx context.Context) (*adminv1.CreateIndexVersionResponse, error) {
		current, err := graphAdmin.Indexes.GetIndex(callCtx, &adminv1.GetIndexRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, IndexId: semantic.IndexID})
		if err != nil {
			return nil, err
		}
		return graphAdmin.Indexes.CreateIndexVersion(callCtx, &adminv1.CreateIndexVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: request.SpaceID, DomainId: request.DomainID}, IndexId: semantic.IndexID, Membership: &adminv1.IndexMembershipDefinition{EmbeddingDefinitionVersionIds: []string{semantic.EmbeddingDefinitionVersionID}}, IndexPrecondition: &commonv1.EtagPrecondition{Etag: current.GetIndex().GetEtag()}, VectorConfiguration: &adminv1.VectorIndexConfiguration{EmbeddingTypeId: semantic.EmbeddingTypeID, EmbeddingTypeFingerprint: semantic.EmbeddingTypeFingerprint, Metric: commonv1.VectorMetric_VECTOR_METRIC_COSINE, PermittedAlgorithms: []adminv1.IndexAlgorithm{adminv1.IndexAlgorithm_INDEX_ALGORITHM_FLAT, adminv1.IndexAlgorithm_INDEX_ALGORITHM_HNSW}}, IdempotencyKey: resources.RunID + ":semantic:index-version"})
	})
	if indexErr != nil {
		return semanticOperationFailed(semantic, "retrieval-index", indexErr)
	}
	if indexVersion.GetIndexVersion() == nil {
		return semanticOperationFailed(semantic, "retrieval-index", errors.New("managed vector index version response is incomplete"))
	}
	semantic.IndexVersionID = indexVersion.GetIndexVersion().GetIndexVersionId()
	semantic.SemanticGeneration = 1
	semantic.RebuildRequired = false
	semanticOperationCompleted(semantic, "retrieval-index")
	return waitForSemanticRuleReadiness(ctx, graphAdmin, resources, semantic.LiveProvider)
}

func waitForSemanticRuleReadiness(ctx context.Context, admin *mycel.AdminClient, scenario *ScenarioResources, requireBudget bool) error {
	if scenario == nil || scenario.Semantic == nil {
		return errors.New("semantic resources are unavailable")
	}
	semantic := scenario.Semantic
	if semantic.EmbeddingDefinitionVersionID == "" {
		return errors.New("embedding definition version is unavailable")
	}
	version, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.GetEmbeddingDefinitionVersionResponse, error) {
		return admin.EmbeddingDefinitions.GetEmbeddingDefinitionVersion(callCtx, &adminv1.GetEmbeddingDefinitionVersionRequest{Scope: &commonv1.ResourceScope{SpaceId: semantic.SpaceID, DomainId: semantic.DomainID}, EmbeddingDefinitionVersionId: semantic.EmbeddingDefinitionVersionID})
	})
	if err != nil {
		return err
	}
	if version.GetEmbeddingDefinitionVersion() == nil || version.GetEmbeddingDefinitionVersion().GetReadiness() != commonv1.ResourceReadiness_RESOURCE_READINESS_READY {
		return errors.New("embedding definition version is not ready")
	}
	if requireBudget && semantic.ExpectedManagedBudget == nil {
		return errors.New("managed semantic generation budget evidence is unavailable")
	}
	return nil
}

func ReadSemanticAdminAcrossDaemons[T any](ctx context.Context, primary *mycel.AdminClient, primaryAddr string, scenario *ScenarioResources, read func(context.Context, *mycel.AdminClient) (T, error), options ...Options) (T, error) {
	var zero T
	if primary == nil || scenario == nil {
		return zero, errors.New("semantic admin read requires a primary client and scenario resources")
	}
	readTimeout := 10 * time.Second
	if scenario.Semantic != nil && scenario.Semantic.MaintenanceTimeout > 0 && scenario.Semantic.MaintenanceTimeout < readTimeout {
		readTimeout = scenario.Semantic.MaintenanceTimeout
	}
	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	addresses := make([]string, 0, len(scenario.DaemonAddrs)+2)
	seen := map[string]struct{}{}
	for _, raw := range append([]string{primaryAddr, scenario.AdminAddr}, scenario.DaemonAddrs...) {
		addr := strings.TrimSpace(raw)
		if addr != "" {
			if _, ok := seen[addr]; !ok {
				seen[addr] = struct{}{}
				addresses = append(addresses, addr)
			}
		}
	}
	if len(addresses) == 0 {
		return zero, status.Error(codes.Unavailable, "semantic admin read has no daemon endpoints")
	}
	clients := map[string]*mycel.AdminClient{strings.TrimSpace(primaryAddr): primary}
	closers := map[string]func(){}
	defer func() {
		for addr, closeClient := range closers {
			if addr != strings.TrimSpace(primaryAddr) && closeClient != nil {
				closeClient()
			}
		}
	}()
	var lastErr error
	for {
		for _, addr := range addresses {
			client := clients[addr]
			if client == nil {
				var err error
				var closeClient func()
				if len(options) > 0 && options[0].VerifiedEndpoints != nil {
					client, closeClient, err = openScenarioAdmin(readCtx, addr, options[0])
				} else {
					client, err = mycel.DialAdmin(readCtx, mycel.Config{Addr: addr, Username: firstNonEmpty(scenario.AdminUsername, DefaultAdminUsername), Password: firstNonEmpty(scenario.AdminPassword, DefaultAdminPassword), ClientName: "mycel-lab-semantic-read"})
				}
				if err != nil {
					lastErr = err
					continue
				}
				clients[addr] = client
				closers[addr] = closeClient
			}
			result, err := withAdminAuth(readCtx, client, func(callCtx context.Context) (T, error) { return read(callCtx, client) })
			if err == nil {
				scenario.AdminAddr = addr
				return result, nil
			}
			if !semanticReadinessRetryable(err) {
				return zero, err
			}
			lastErr = err
		}
		select {
		case <-readCtx.Done():
			return zero, fmt.Errorf("semantic admin read did not converge: %w", errors.Join(lastErr, readCtx.Err()))
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func semanticReadinessRetryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.FailedPrecondition, codes.NotFound, codes.Aborted:
		return true
	default:
		return false
	}
}

func discoverAndAuthorizeLiveSemanticProvider(ctx context.Context, _ *mycel.AdminClient, resources *ScenarioResources, opts Options) error {
	if resources == nil || resources.semanticPlan == nil || resources.semanticPlan.ProviderProfile == nil {
		return errors.New("live semantic provider profile is unavailable")
	}
	manifest := provider.BuiltInHarnessManifest()
	for _, capability := range []provider.EnforcementCapability{provider.EnforceProviderRequests, provider.EnforceProviderConcurrency, provider.EnforceProviderRetries, provider.EnforceProviderRequestTimeout, provider.EnforceProviderTotalTimeout, provider.EnforceProviderInputTokens, provider.EnforceProviderEstimatedCost, provider.EnforceProviderBatchItems} {
		manifest = manifest.With(capability, "managed-inference-v027")
	}
	secrets, err := resources.semanticPlan.ProviderProfile.CompleteLiveProviderValidation(manifest, opts.ProviderLookupEnv)
	if err != nil {
		return err
	}
	if len(secrets) != 1 {
		return errors.New("live semantic provider requires exactly one resolved credential")
	}
	resources.semanticPlan.Secret = secrets[0]
	if opts.ProviderSecretObserver != nil {
		opts.ProviderSecretObserver(resources.semanticPlan.Secret)
	}
	resources.Semantic.EvidenceValues["providerBudgetDiscovery"] = "managed-inference"
	setSemanticOperationStatus(resources.Semantic, "provider-budget-capability", "completed", "")
	return nil
}

func semanticNetworkClass(value string) commonv1.InferenceNetworkClass {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "public_internet", "public", "third_party":
		return commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET
	case "private_network", "private":
		return commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PRIVATE_NETWORK
	default:
		return commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_LOCAL
	}
}
func semanticPrivacyClass(value string) commonv1.InferencePrivacyClass {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "third_party", "public":
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY
	case "private", "customer_managed":
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_PRIVATE
	default:
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY
	}
}
func semanticEndpointAuthMode(secret string) string {
	if secret != "" {
		return "api_key"
	}
	return "none"
}
func semanticPrivacyRequirement(value string) *commonv1.InferencePrivacyRequirement {
	class := semanticPrivacyClass(value)
	return &commonv1.InferencePrivacyRequirement{AllowedPrivacyClasses: []commonv1.InferencePrivacyClass{class}, RequireLocalEndpoint: class == commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY, DisallowThirdParty: class != commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY}
}

func managedInferenceBudgetLimits(plan *semanticProvisionPlan) *commonv1.InferenceBudgetLimits {
	if plan == nil || plan.ProviderProfile == nil {
		return &commonv1.InferenceBudgetLimits{BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE}
	}
	budget := plan.ProviderProfile.Profile.Budgets
	maxRequests := budget.MaxRequests
	if maxRequests == 0 {
		maxRequests = budget.MaxOperations
	}
	if maxRequests < 0 {
		maxRequests = 0
	}
	maxRetries := budget.MaxRetriesPerRequest
	if maxRetries < 0 {
		maxRetries = 0
	}
	maxAttempts := maxRequests
	if maxRetries > 0 && maxRequests > 0 {
		maxAttempts += maxRequests * maxRetries
	}
	maxConcurrent := budget.MaxConcurrentRequests
	if maxConcurrent == 0 {
		maxConcurrent = budget.MaxConcurrentOperations
	}
	if maxConcurrent < 0 {
		maxConcurrent = 0
	}
	capability := plan.ProviderProfile.Profile.Capabilities.Embedding
	maxBatchItems := int64(0)
	if capability != nil && capability.Batching.MaxItems > 0 {
		maxBatchItems = int64(capability.Batching.MaxItems)
	}
	var providerMillisPerRequest, providerMillis int64
	if budget.RequestTimeout.Duration > 0 {
		providerMillisPerRequest = budget.RequestTimeout.Duration.Milliseconds()
	}
	if budget.TotalTimeout.Duration > 0 {
		providerMillis = budget.TotalTimeout.Duration.Milliseconds()
	}
	return &commonv1.InferenceBudgetLimits{
		MaximumRequests: maxRequests, MaximumAttempts: maxAttempts, MaximumRetryAttempts: maxRequests * maxRetries,
		MaximumConcurrentProviderCalls: maxConcurrent, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE,
		MaximumBatchItems: maxBatchItems, MaximumInputTokensPerRequest: budget.MaxInputTokensPerRequest,
		MaximumOutputTokensPerRequest: 0, MaximumInputTokens: budget.MaxInputTokens,
		MaximumOutputTokens: budget.MaxOutputTokens, MaximumProviderMillisPerRequest: providerMillisPerRequest,
		MaximumProviderMillis: providerMillis,
	}
}

func managedProviderBudgetPolicy(plan *semanticProvisionPlan) *ManagedProviderBudgetPolicy {
	if plan == nil || plan.ProviderProfile == nil || plan.ProviderProfile.Profile.Mode != provider.ModeLive {
		return nil
	}
	budget := plan.ProviderProfile.Profile.Budgets
	capability := plan.ProviderProfile.Profile.Capabilities.Embedding
	return &ManagedProviderBudgetPolicy{CorrelationID: plan.ProviderProfile.Profile.Metadata.Name, MaxRequests: budget.MaxRequests, MaxRetryAttempts: budget.MaxRequests * budget.MaxRetriesPerRequest, MaxRetriesPerRequest: budget.MaxRetriesPerRequest, MaxConcurrentProviderCalls: budget.MaxConcurrentRequests, MaxBatchItems: int64(capability.Batching.MaxItems), MaxInputTokensPerRequest: budget.MaxInputTokensPerRequest, MaxInputTokens: budget.MaxInputTokens, RequestTimeout: budget.RequestTimeout.Duration, TotalTimeout: budget.TotalTimeout.Duration}
}

func withAdminAuth[T any](ctx context.Context, admin *mycel.AdminClient, call func(context.Context) (T, error)) (T, error) {
	callCtx, cancel := admin.AuthCallContext(ctx)
	defer cancel()
	return call(callCtx)
}
func semanticOperationCompleted(resources *SemanticResources, resource string) {
	setSemanticOperationStatus(resources, resource, "completed", "")
}
func semanticOperationStatus(resources *SemanticResources, resource string) string {
	for _, operation := range resources.Operations {
		if operation.Resource == resource {
			return operation.Status
		}
	}
	return ""
}
func setSemanticOperationStatus(resources *SemanticResources, resource, state, message string) {
	for index := range resources.Operations {
		if resources.Operations[index].Resource == resource {
			resources.Operations[index].Status = state
			resources.Operations[index].Error = message
			return
		}
	}
}
func semanticOperationFailed(resources *SemanticResources, resource string, err error) error {
	if err == nil {
		err = errors.New("semantic operation failed")
	}
	recorded := err.Error()
	returned := err
	if resources.LiveProvider {
		category := "operation_failed"
		if code := status.Code(err); code != codes.Unknown {
			category = strings.ToLower(code.String())
		}
		recorded = category
		returned = fmt.Errorf("live semantic provisioning failed (%s)", category)
	}
	setSemanticOperationStatus(resources, resource, "failed", recorded)
	return returned
}
func cleanupSemanticResources(ctx context.Context, admin *mycel.AdminClient, resources *SemanticResources, graphAdmins ...*mycel.AdminClient) []string {
	graphAdmin := admin
	if len(graphAdmins) > 0 && graphAdmins[0] != nil {
		graphAdmin = graphAdmins[0]
	}
	return cleanupSemanticResourceGraph(ctx, admin, graphAdmin, resources, map[*SemanticResources]bool{})
}

func cleanupSemanticResourceGraph(ctx context.Context, admin, graphAdmin *mycel.AdminClient, resources *SemanticResources, seen map[*SemanticResources]bool) []string {
	if resources == nil {
		return nil
	}
	if seen[resources] || len(seen) >= 32 {
		return []string{"semantic owned-resource graph is cyclic, aliased, or exceeds its finite bound"}
	}
	seen[resources] = true
	managedScope := &commonv1.ResourceScope{SpaceId: resources.SpaceID, DomainId: resources.DomainID}
	steps := []struct {
		resource, id string
		call         func(context.Context) error
	}{
		{"credential-grant", resources.CredentialGrantID, func(callCtx context.Context) error {
			item, err := admin.InferenceAuthorization.GetInferenceCredentialGrant(callCtx, &adminv1.GetInferenceCredentialGrantRequest{ResourceScope: managedScope, InferenceCredentialGrantId: resources.CredentialGrantID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceAuthorization.RevokeInferenceCredentialGrant(callCtx, &adminv1.RevokeInferenceCredentialGrantRequest{ResourceScope: managedScope, InferenceCredentialGrantId: resources.CredentialGrantID, Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: item.GetGrant().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:grant"})
			return err
		}},
		{"access-policy", resources.AccessPolicyID, func(callCtx context.Context) error {
			item, err := admin.InferenceAuthorization.GetInferenceAuthorizationPolicy(callCtx, &adminv1.GetInferenceAuthorizationPolicyRequest{ResourceScope: managedScope, InferenceAuthorizationPolicyId: resources.AccessPolicyID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceAuthorization.ExpireInferenceAuthorizationPolicy(callCtx, &adminv1.ExpireInferenceAuthorizationPolicyRequest{ResourceScope: managedScope, InferenceAuthorizationPolicyId: resources.AccessPolicyID, Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: item.GetPolicy().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:policy"})
			return err
		}},
		{"retrieval-index", resources.IndexID, func(callCtx context.Context) error {
			item, err := graphAdmin.Indexes.GetIndex(callCtx, &adminv1.GetIndexRequest{Scope: managedScope, IndexId: resources.IndexID})
			if err != nil {
				return err
			}
			_, err = graphAdmin.Indexes.DeleteIndex(callCtx, &adminv1.DeleteIndexRequest{Scope: managedScope, IndexId: resources.IndexID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetIndex().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:index"})
			return err
		}},
		{"semantic-rule", resources.EmbeddingDefinitionID, func(callCtx context.Context) error {
			item, err := graphAdmin.EmbeddingDefinitions.GetEmbeddingDefinition(callCtx, &adminv1.GetEmbeddingDefinitionRequest{Scope: managedScope, EmbeddingDefinitionId: resources.EmbeddingDefinitionID})
			if err != nil {
				return err
			}
			_, err = graphAdmin.EmbeddingDefinitions.DeleteEmbeddingDefinition(callCtx, &adminv1.DeleteEmbeddingDefinitionRequest{Scope: managedScope, EmbeddingDefinitionId: resources.EmbeddingDefinitionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetEmbeddingDefinition().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:definition"})
			return err
		}},
		{"inference-profile-version", resources.InferenceProfileVersionID, func(callCtx context.Context) error {
			item, err := admin.ManagedProfiles.GetInferenceProfileVersion(callCtx, &adminv1.GetInferenceProfileVersionRequest{Scope: managedScope, InferenceProfileVersionId: resources.InferenceProfileVersionID})
			if err != nil {
				return err
			}
			_, err = admin.ManagedProfiles.RetireInferenceProfileVersion(callCtx, &adminv1.RetireInferenceProfileVersionRequest{Scope: managedScope, InferenceProfileVersionId: resources.InferenceProfileVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:profile-version"})
			return err
		}},
		{"intelligence-profile", resources.IntelligenceProfileID, func(callCtx context.Context) error {
			item, err := admin.ManagedProfiles.GetInferenceProfile(callCtx, &adminv1.GetInferenceProfileRequest{Scope: managedScope, InferenceProfileId: resources.IntelligenceProfileID})
			if err != nil {
				return err
			}
			_, err = admin.ManagedProfiles.DeleteInferenceProfile(callCtx, &adminv1.DeleteInferenceProfileRequest{Scope: managedScope, InferenceProfileId: resources.IntelligenceProfileID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceProfile().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:profile"})
			return err
		}},
		{"credential", resources.CredentialID, func(callCtx context.Context) error {
			metadata, err := admin.ManagedCredentials.GetInferenceCredentialMetadata(callCtx, &adminv1.GetInferenceCredentialMetadataRequest{Scope: managedScope, InferenceCredentialId: resources.CredentialID})
			if err != nil {
				return err
			}
			if metadata.GetCredential().GetStatus() != commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED {
				updated, err := admin.ManagedCredentials.SetInferenceCredentialStatus(callCtx, &adminv1.SetInferenceCredentialStatusRequest{Scope: managedScope, InferenceCredentialId: resources.CredentialID, Status: commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED, Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: metadata.GetCredential().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:credential:revoke"})
				if err != nil {
					return err
				}
				metadata.GetCredential().Etag = updated.GetCredential().GetEtag()
			}
			_, err = admin.ManagedCredentials.DeleteInferenceCredential(callCtx, &adminv1.DeleteInferenceCredentialRequest{Scope: managedScope, InferenceCredentialId: resources.CredentialID, Precondition: &commonv1.EtagPrecondition{Etag: metadata.GetCredential().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:credential"})
			return err
		}},
		{"embedding-type", resources.EmbeddingTypeID, func(callCtx context.Context) error {
			item, err := admin.EmbeddingTypes.GetEmbeddingType(callCtx, &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: resources.EmbeddingTypeID})
			if err != nil {
				return err
			}
			if item.GetEmbeddingType().GetLifecycle() != commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_RETIRED {
				if _, err := admin.EmbeddingTypes.RetireEmbeddingType(callCtx, &adminv1.RetireEmbeddingTypeRequest{EmbeddingTypeId: resources.EmbeddingTypeID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetEmbeddingType().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:embedding-type:retire"}); err != nil {
					return err
				}
			}
			item, err = admin.EmbeddingTypes.GetEmbeddingType(callCtx, &adminv1.GetEmbeddingTypeRequest{EmbeddingTypeId: resources.EmbeddingTypeID})
			if err != nil {
				return err
			}
			_, err = admin.EmbeddingTypes.DeleteEmbeddingType(callCtx, &adminv1.DeleteEmbeddingTypeRequest{EmbeddingTypeId: resources.EmbeddingTypeID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetEmbeddingType().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:embedding-type"})
			return err
		}},
		{"capability", resources.CapabilityVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.CapabilityVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.CapabilityVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:capability"})
			return err
		}},
		{"model", resources.ModelVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.ModelVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.ModelVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:model"})
			return err
		}},
		{"endpoint", resources.EndpointVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.EndpointVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.EndpointVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: resources.SemanticRuleID + ":cleanup:endpoint"})
			return err
		}},
	}
	proofResources := semanticCleanupProofResources(resources)
	if resources.cleanupProof == nil {
		resources.cleanupProof = &procedureInferenceCleanupProof{nodes: make(map[string]procedureInferenceCleanupProofNode)}
	}
	proof := resources.cleanupProof
	var failures []string
	for _, step := range steps {
		if strings.TrimSpace(step.id) == "" {
			setSemanticCleanupStatus(resources, step.resource, "not-created", "", nil)
			continue
		}
		callAdmin := admin
		if step.resource == "retrieval-index" || step.resource == "semantic-rule" {
			callAdmin = graphAdmin
		}
		callCtx, cancel := callAdmin.AuthCallContext(ctx)
		err := step.call(callCtx)
		cancel()
		if err != nil && status.Code(err) != codes.NotFound {
			details, retained := semanticCleanupRetention(proofResources, step.resource, proof, err)
			if retained {
				setSemanticCleanupStatus(resources, step.resource, "retained-by-audit", "immutable audit closure", details)
				continue
			}
			if shouldInvalidateProcedureInferenceCleanupProof(status.Code(err)) {
				proof.clear()
			}
			message := sanitizedSemanticCleanupFailure(step.resource, err)
			failures = append(failures, message)
			setSemanticCleanupStatus(resources, step.resource, "failed", message, details)
			continue
		}
		if node, retained := proof.node(step.resource, step.id); retained {
			setSemanticCleanupStatus(resources, step.resource, "retained-by-audit", "immutable audit closure", node.Details)
			continue
		}
		setSemanticCleanupStatus(resources, step.resource, "completed", "", nil)
	}
	for _, children := range []map[string]*SemanticResources{resources.DomainPeers, resources.Routes} {
		keys := make([]string, 0, len(children))
		for key := range children {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			failures = append(failures, cleanupSemanticResourceGraph(ctx, admin, graphAdmin, children[key], seen)...)
		}
	}
	return failures
}

func semanticCleanupProofResources(resources *SemanticResources) *ProcedureInferenceResources {
	if resources == nil {
		return nil
	}
	return &ProcedureInferenceResources{
		AccessPolicyID:        resources.AccessPolicyID,
		CredentialGrantID:     resources.CredentialGrantID,
		CredentialID:          resources.CredentialID,
		IntelligenceProfileID: resources.IntelligenceProfileID,
		CapabilityID:          resources.CapabilityID,
		ModelID:               resources.ModelID,
		EndpointID:            resources.EndpointID,
	}
}

const (
	maxCleanupReferenceEvidence           = 32
	maxCleanupStructuredReferenceEvidence = 256
	maxCleanupReferenceTokens             = maxCleanupReferenceEvidence + 1
	maxCleanupReferenceMessageBytes       = 4096
	cleanupReferenceDetailReason          = "INFERENCE_RESOURCE_REFERENCED"
	cleanupReferenceDetailDomain          = "mycel.io"
	cleanupReferenceDetailType            = "mycel.io/inference-reference"
)

type semanticCleanupReference struct {
	Type string
	ID   string
}

func semanticCleanupReferences(targetResource string, err error) ([]semanticCleanupReference, string, int) {
	if status.Code(err) != codes.FailedPrecondition {
		return nil, "not-failed-precondition", 0
	}
	if references, rejectionCategory, observedReferenceCount, handled := semanticCleanupStructuredReferences(targetResource, err); handled {
		return references, rejectionCategory, observedReferenceCount
	}
	message := status.Convert(err).Message()
	if len(message) > maxCleanupReferenceMessageBytes {
		return nil, "reference-evidence-too-large", 0
	}
	const marker = " is referenced by "
	index := strings.Index(message, marker)
	if index < 0 {
		return nil, "unrecognized-precondition", 0
	}
	referenceText := strings.TrimSpace(message[index+len(marker):])
	if referenceText == "" {
		return nil, "empty-reference-list", 0
	}
	observedReferenceCount := strings.Count(referenceText, ",") + 1
	tokens := strings.SplitN(referenceText, ",", maxCleanupReferenceTokens+1)
	parseTokens := tokens
	forcedRejection := ""
	if observedReferenceCount > maxCleanupReferenceTokens || (observedReferenceCount > maxCleanupReferenceEvidence && !semanticCleanupTruncationPattern.MatchString(strings.TrimSpace(tokens[observedReferenceCount-1]))) {
		forcedRejection = "reference-list-too-large"
		parseTokens = tokens[:maxCleanupReferenceEvidence]
	}
	references := make([]semanticCleanupReference, 0, min(len(parseTokens), maxCleanupReferenceEvidence))
	seen := make(map[string]struct{}, min(len(parseTokens), maxCleanupReferenceEvidence))
	for _, token := range parseTokens {
		token = strings.TrimSpace(token)
		matches := semanticCleanupReferencePattern.FindStringSubmatch(token)
		if len(matches) != 3 {
			// The daemon truncates untyped reference lists with "...N more".
			// Reject those lists because the hidden references are not proven to
			// belong to immutable audit history.
			if forcedRejection != "" {
				return references, forcedRejection, observedReferenceCount
			}
			if semanticCleanupTruncationPattern.MatchString(token) {
				return references, "truncated-reference-list", observedReferenceCount
			}
			return references, "malformed-reference-list", observedReferenceCount
		}
		key := matches[1] + ":" + strings.ToLower(matches[2])
		if _, exists := seen[key]; exists {
			return references, "duplicate-reference", observedReferenceCount
		}
		seen[key] = struct{}{}
		references = append(references, semanticCleanupReference{Type: matches[1], ID: strings.ToLower(matches[2])})
	}
	if len(references) == 0 {
		return nil, "empty-reference-list", 0
	}
	if forcedRejection != "" {
		return references, forcedRejection, observedReferenceCount
	}
	return references, "", len(references)
}

func semanticCleanupStructuredReferences(targetResource string, err error) ([]semanticCleanupReference, string, int, bool) {
	st := status.Convert(err)
	var info *errdetails.ErrorInfo
	var precondition *errdetails.PreconditionFailure
	matchingInfoCount := 0
	preconditionCount := 0
	for _, detail := range st.Details() {
		switch typed := detail.(type) {
		case *errdetails.ErrorInfo:
			if typed.GetReason() == cleanupReferenceDetailReason && typed.GetDomain() == cleanupReferenceDetailDomain {
				matchingInfoCount++
				info = typed
			}
		case *errdetails.PreconditionFailure:
			preconditionCount++
			precondition = typed
		}
	}
	if matchingInfoCount == 0 {
		return nil, "", 0, false
	}
	if matchingInfoCount != 1 {
		return nil, "duplicate-structured-error-info", 0, true
	}
	if preconditionCount != 1 {
		return nil, "invalid-structured-precondition-count", 0, true
	}
	metadata := info.GetMetadata()
	if metadata["schema_version"] != "1" {
		return nil, "unsupported-structured-reference-schema", 0, true
	}
	expectedResource := semanticCleanupDaemonResource(targetResource)
	if expectedResource == "" || metadata["resource"] != expectedResource {
		return nil, "structured-resource-mismatch", 0, true
	}
	totalCount, err := parseCanonicalCleanupReferenceCount(metadata["total_reference_count"], false)
	if err != nil {
		return nil, "invalid-structured-reference-count", 0, true
	}
	detailCount, err := parseCanonicalCleanupReferenceCount(metadata["detail_reference_count"], true)
	if err != nil {
		return nil, "invalid-structured-detail-count", totalCount, true
	}
	var complete bool
	switch metadata["details_complete"] {
	case "true":
		complete = true
	case "false":
		complete = false
	default:
		return nil, "invalid-structured-completeness", totalCount, true
	}
	if detailCount != len(precondition.GetViolations()) {
		return nil, "structured-detail-count-mismatch", totalCount, true
	}
	if detailCount > maxCleanupStructuredReferenceEvidence {
		return nil, "structured-reference-list-too-large", totalCount, true
	}
	references := make([]semanticCleanupReference, 0, detailCount)
	seen := make(map[string]struct{}, detailCount)
	for _, violation := range precondition.GetViolations() {
		if violation.GetType() != cleanupReferenceDetailType {
			return references, "unsupported-structured-reference-type", totalCount, true
		}
		matches := semanticCleanupReferencePattern.FindStringSubmatch(strings.TrimSpace(violation.GetSubject()))
		if len(matches) != 3 {
			return references, "malformed-structured-reference", totalCount, true
		}
		key := matches[1] + ":" + strings.ToLower(matches[2])
		if _, exists := seen[key]; exists {
			return references, "duplicate-structured-reference", totalCount, true
		}
		seen[key] = struct{}{}
		references = append(references, semanticCleanupReference{Type: matches[1], ID: strings.ToLower(matches[2])})
	}
	if !complete {
		return references, "truncated-structured-reference-list", totalCount, true
	}
	if totalCount != len(references) {
		return references, "structured-total-count-mismatch", totalCount, true
	}
	return references, "", totalCount, true
}

func parseCanonicalCleanupReferenceCount(value string, allowZero bool) (int, error) {
	parsed, err := strconv.Atoi(value)
	if err != nil || strconv.Itoa(parsed) != value || parsed < 0 || (!allowZero && parsed == 0) {
		return 0, errors.New("noncanonical cleanup reference count")
	}
	return parsed, nil
}

func semanticCleanupDaemonResource(targetResource string) string {
	switch targetResource {
	case "access-policy":
		return "access policy"
	case "credential-grant":
		return "credential grant"
	case "credential":
		return "credential"
	case "inference-profile-version":
		return "inference profile version"
	case "intelligence-profile":
		return "inference profile"
	case "capability":
		return "model endpoint capability"
	case "semantic-rule":
		return "semantic rule"
	case "vector-store":
		return "vector store"
	case "model":
		return "model"
	case "endpoint":
		return "model endpoint"
	default:
		return ""
	}
}

func semanticCleanupRetainedByAudit(err error) bool {
	_, retained := semanticCleanupDirectAuditRetention("", err)
	return retained
}

func semanticCleanupRetention(resources *ProcedureInferenceResources, targetResource string, proof *procedureInferenceCleanupProof, err error) (map[string]any, bool) {
	// Semantic rules and vector stores are not members of the shared inference
	// catalog dependency graph. Preserve their direct immutable-audit retention
	// classification without allowing them to establish transitive roots.
	if targetResource == "semantic-rule" || targetResource == "vector-store" {
		return semanticCleanupDirectAuditRetention(targetResource, err)
	}
	return procedureInferenceCleanupRetainedByAudit(resources, targetResource, proof, err)
}

func semanticCleanupDirectAuditRetention(targetResource string, err error) (map[string]any, bool) {
	references, rejectionCategory, observedReferenceCount := semanticCleanupReferences(targetResource, err)
	if rejectionCategory != "" {
		return procedureInferenceCleanupRejectionEvidence(rejectionCategory, observedReferenceCount, procedureInferenceSafeEvidenceReferences(references)), false
	}
	for _, reference := range references {
		if reference.Type != "usage_event" && reference.Type != "policy_decision" {
			return procedureInferenceCleanupRejectionEvidence("unsupported-reference-type", len(references), procedureInferenceSafeEvidenceReferences(references)), false
		}
	}
	return procedureInferenceCleanupReferenceEvidence("retentionCategory", "immutable-audit-direct", references), true
}

var (
	semanticCleanupReferencePattern  = regexp.MustCompile(`^([a-z][a-z_]*):([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$`)
	semanticCleanupTruncationPattern = regexp.MustCompile(`^\.\.\.[1-9][0-9]* more$`)
)

func sanitizedSemanticCleanupFailure(resource string, err error) string {
	return fmt.Sprintf("delete %s: %s", resource, sanitizedProcedureInferenceProvisionError(err))
}

func setSemanticCleanupStatus(resources *SemanticResources, resource, state, message string, details map[string]any) {
	for index := range resources.Cleanup {
		if resources.Cleanup[index].Resource == resource {
			resources.Cleanup[index].Status = state
			resources.Cleanup[index].Error = message
			resources.Cleanup[index].Details = details
			return
		}
	}
}
