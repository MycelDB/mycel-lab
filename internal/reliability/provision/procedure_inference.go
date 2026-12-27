package provision

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	mycel "github.com/myceldb/mycel-go-sdk"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const procedureInferenceAutomationPrincipalID = "automation"

func provisionProcedureInferenceResources(ctx context.Context, admin *mycel.AdminClient, resources *ScenarioResources) error {
	if resources == nil || resources.ProcedureInference == nil || resources.procedureInferencePlan == nil {
		return nil
	}
	out := resources.ProcedureInference
	plan := resources.procedureInferencePlan
	if out.SpaceID == "" || out.DomainID == "" {
		return errors.New("procedure inference target assignment is missing space or domain identity")
	}
	writerPrincipalID := procedureInferenceTargetPrincipalID(resources)
	if writerPrincipalID == "" {
		return errors.New("procedure inference target assignment is missing principal identity")
	}
	modelName := strings.TrimSpace(plan.Capability.ProviderModel)
	if modelName == "" {
		modelName = out.ModelKey
	}
	catalogScope := &commonv1.ResourceScope{SpaceId: out.SpaceID, DomainId: out.DomainID}
	endpoint, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceEndpointResponse, error) {
		return admin.InferenceCatalog.CreateInferenceEndpoint(callCtx, &adminv1.CreateInferenceEndpointRequest{
			Scope: catalogScope, Key: out.EndpointKey, DisplayName: out.EndpointKey,
			IdempotencyKey: out.PackageName + ":endpoint",
			InitialVersion: &adminv1.InferenceEndpointVersion{
				ConnectorType: strings.TrimSpace(plan.Capability.ConnectorType), EndpointUrl: strings.TrimSpace(plan.Capability.BaseURL),
				NetworkClass:        commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_LOCAL,
				PrivacyClass:        commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY,
				CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE, commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY},
			},
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "inference-endpoint", err)
	}
	if endpoint.GetInferenceEndpoint() == nil || endpoint.GetInitialVersion() == nil || endpoint.GetInitialVersion().GetInferenceCatalogVersionId() == "" {
		return procedureInferenceOperationFailed(out, "inference-endpoint", errors.New("managed endpoint response is incomplete"))
	}
	out.EndpointID = endpoint.GetInferenceEndpoint().GetInferenceEndpointId()
	out.EndpointVersionID = endpoint.GetInitialVersion().GetInferenceCatalogVersionId()
	procedureInferenceOperationCompleted(out, "inference-endpoint")

	model, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceModelResponse, error) {
		return admin.InferenceCatalog.CreateInferenceModel(callCtx, &adminv1.CreateInferenceModelRequest{
			Scope: catalogScope, Key: out.ModelKey, DisplayName: out.ModelKey, IdempotencyKey: out.PackageName + ":model",
			InitialVersion: &adminv1.InferenceModelVersion{
				Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE, ProviderModelName: modelName,
				InputModalities: []string{"text"}, OutputModalities: []string{"text"},
				PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "mycel-lab-procedure", ContractVersion: 1, StructuralFingerprint: []byte("mycel-lab-procedure")},
				OutputContract:        &commonv1.InferenceOutputContract{OutputSchemaId: "text", StructuralFingerprint: []byte("text")},
			},
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "inference-model", err)
	}
	if model.GetInferenceModel() == nil || model.GetInitialVersion() == nil || model.GetInitialVersion().GetInferenceCatalogVersionId() == "" || model.GetInitialVersion().GetModel() == nil {
		return procedureInferenceOperationFailed(out, "inference-model", errors.New("managed model response is incomplete"))
	}
	out.ModelID = model.GetInferenceModel().GetInferenceModelId()
	out.ModelVersionID = model.GetInitialVersion().GetInferenceCatalogVersionId()
	procedureInferenceOperationCompleted(out, "inference-model")

	capability, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCapabilityResponse, error) {
		return admin.InferenceCatalog.CreateInferenceCapability(callCtx, &adminv1.CreateInferenceCapabilityRequest{
			Scope: catalogScope, Key: out.EndpointKey + ":chat", DisplayName: out.EndpointKey + ":chat", IdempotencyKey: out.PackageName + ":capability",
			InitialVersion: &adminv1.InferenceCapabilityVersion{
				EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(),
				Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE,
				MaximumOutputTokens: 256,
			},
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "inference-capability", err)
	}
	if capability.GetInferenceCapability() == nil || capability.GetInitialVersion() == nil || capability.GetInitialVersion().GetInferenceCatalogVersionId() == "" {
		return procedureInferenceOperationFailed(out, "inference-capability", errors.New("managed capability response is incomplete"))
	}
	out.CapabilityID = capability.GetInferenceCapability().GetInferenceCapabilityId()
	out.CapabilityVersionID = capability.GetInitialVersion().GetInferenceCatalogVersionId()
	procedureInferenceOperationCompleted(out, "inference-capability")
	credentialAuth := commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE
	if plan.Secret != "" {
		credentialAuth = commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_API_KEY
	}
	credential, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCredentialResponse, error) {
		return admin.ManagedCredentials.CreateInferenceCredential(callCtx, &adminv1.CreateInferenceCredentialRequest{
			Scope: catalogScope, Key: out.CredentialKey, DisplayName: out.CredentialKey, EndpointId: out.EndpointID,
			AuthType: credentialAuth, SecretValue: []byte(plan.Secret), IdempotencyKey: resources.RunID + ":credential",
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "credential", err)
	}
	if credential.GetCredential() == nil || credential.GetCredential().GetInferenceCredentialId() == "" {
		return procedureInferenceOperationFailed(out, "credential", errors.New("managed credential response is incomplete"))
	}
	out.CredentialID = credential.GetCredential().GetInferenceCredentialId()
	procedureInferenceOperationCompleted(out, "credential")

	profile, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceProfileResponse, error) {
		return admin.ManagedProfiles.CreateInferenceProfile(callCtx, &adminv1.CreateInferenceProfileRequest{
			Scope: &commonv1.ResourceScope{SpaceId: out.SpaceID, DomainId: out.DomainID}, Key: out.IntelligenceProfileKey, DisplayName: out.IntelligenceProfileKey,
			IdempotencyKey: resources.RunID + ":profile",
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "intelligence-profile", err)
	}
	if profile.GetInferenceProfile() == nil || profile.GetInferenceProfile().GetInferenceProfileId() == "" {
		return procedureInferenceOperationFailed(out, "intelligence-profile", errors.New("managed profile response is incomplete"))
	}
	out.IntelligenceProfileID = profile.GetInferenceProfile().GetInferenceProfileId()
	profileETag := append([]byte(nil), profile.GetInferenceProfile().GetEtag()...)

	budgetPolicy, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceBudgetPolicyResponse, error) {
		return admin.InferenceBudgets.CreateInferenceBudgetPolicy(callCtx, &adminv1.CreateInferenceBudgetPolicyRequest{
			Scope: catalogScope, Key: out.EndpointKey + ":automation-budget", DisplayName: out.EndpointKey + ":automation-budget",
				IdempotencyKey: resources.RunID + ":budget-policy",
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "inference-budget-policy", err)
	}
	if budgetPolicy.GetInferenceBudgetPolicy() == nil || budgetPolicy.GetInferenceBudgetPolicy().GetInferenceBudgetPolicyId() == "" {
		return procedureInferenceOperationFailed(out, "inference-budget-policy", errors.New("managed budget policy response is incomplete"))
	}
	out.InferenceBudgetPolicyID = budgetPolicy.GetInferenceBudgetPolicy().GetInferenceBudgetPolicyId()
	procedureInferenceOperationCompleted(out, "inference-budget-policy")

	budgetVersion, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceBudgetPolicyVersionResponse, error) {
		return admin.InferenceBudgets.CreateInferenceBudgetPolicyVersion(callCtx, &adminv1.CreateInferenceBudgetPolicyVersionRequest{
			Scope: catalogScope, InferenceBudgetPolicyId: out.InferenceBudgetPolicyID,
			Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT},
			UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_AUTOMATION},
			Limits: &commonv1.InferenceBudgetLimits{
				MaximumRequests: 10, MaximumAttempts: 20, MaximumRetryAttempts: 10, MaximumConcurrentProviderCalls: 2,
				BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE, MaximumBatchItems: 1,
				MaximumInputTokensPerRequest: 4096, MaximumOutputTokensPerRequest: 256,
				MaximumInputTokens: 40000, MaximumOutputTokens: 2560,
				MaximumProviderMillisPerRequest: 15000, MaximumProviderMillis: 150000,
			},
			PolicyPrecondition: &commonv1.EtagPrecondition{Etag: budgetPolicy.GetInferenceBudgetPolicy().GetEtag()},
			IdempotencyKey: resources.RunID + ":budget-policy-version",
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "inference-budget-policy-version", err)
	}
	if budgetVersion.GetInferenceBudgetPolicyVersion() == nil || budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId() == "" {
		return procedureInferenceOperationFailed(out, "inference-budget-policy-version", errors.New("managed budget policy version response is incomplete"))
	}
	out.InferenceBudgetPolicyVersionID = budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId()
	activatedBudget, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.ActivateInferenceBudgetPolicyVersionResponse, error) {
		return admin.InferenceBudgets.ActivateInferenceBudgetPolicyVersion(callCtx, &adminv1.ActivateInferenceBudgetPolicyVersionRequest{
			Scope: catalogScope, InferenceBudgetPolicyVersionId: out.InferenceBudgetPolicyVersionID,
			Precondition: &commonv1.EtagPrecondition{Etag: budgetVersion.GetInferenceBudgetPolicyVersion().GetEtag()},
			IdempotencyKey: resources.RunID + ":budget-policy-activate",
		})
	})
	if err != nil || activatedBudget.GetInferenceBudgetPolicyVersion() == nil {
		if err == nil {
			err = errors.New("managed budget policy activation response is incomplete")
		}
		return procedureInferenceOperationFailed(out, "inference-budget-policy-version", err)
	}
	procedureInferenceOperationCompleted(out, "inference-budget-policy-version")

	profileVersion, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceProfileVersionResponse, error) {
		return admin.ManagedProfiles.CreateInferenceProfileVersion(callCtx, &adminv1.CreateInferenceProfileVersionRequest{
			Scope: &commonv1.ResourceScope{SpaceId: out.SpaceID, DomainId: out.DomainID}, InferenceProfileId: out.IntelligenceProfileID,
			Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_AUTOMATION},
			ModelVersionId:        out.ModelVersionID,
			PreprocessingContract: model.GetInitialVersion().GetModel().GetPreprocessingContract(),
			OutputContract:        model.GetInitialVersion().GetModel().GetOutputContract(),
			PrivacyRequirement:    &commonv1.InferencePrivacyRequirement{AllowedPrivacyClasses: []commonv1.InferencePrivacyClass{commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY}, RequireLocalEndpoint: true, DisallowThirdParty: true},
			RoutePolicy:           &commonv1.InferenceRoutePolicy{OrderedTargets: []*commonv1.InferenceRouteTarget{{EndpointVersionId: out.EndpointVersionID, ModelVersionId: out.ModelVersionID, CapabilityVersionId: out.CapabilityVersionID, CredentialId: out.CredentialID, Priority: 1, FailoverEligible: false}}, MaximumAttempts: 1},
			BudgetPolicyVersionId: out.InferenceBudgetPolicyVersionID,
			IdempotencyKey:        resources.RunID + ":profile-version",
			ProfilePrecondition:   &commonv1.EtagPrecondition{Etag: profileETag},
		})
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "intelligence-profile-version", err)
	}
	if profileVersion.GetInferenceProfileVersion() == nil || profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId() == "" {
		return procedureInferenceOperationFailed(out, "intelligence-profile-version", errors.New("managed profile version response is incomplete"))
	}
	out.InferenceProfileVersionID = profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId()
	activate, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.ActivateInferenceProfileVersionResponse, error) {
		return admin.ManagedProfiles.ActivateInferenceProfileVersion(callCtx, &adminv1.ActivateInferenceProfileVersionRequest{
			Scope: &commonv1.ResourceScope{SpaceId: out.SpaceID, DomainId: out.DomainID}, InferenceProfileVersionId: out.InferenceProfileVersionID,
			Precondition: &commonv1.EtagPrecondition{Etag: profileVersion.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: resources.RunID + ":profile-activate",
		})
	})
	if err != nil || activate.GetInferenceProfileVersion() == nil {
		if err == nil {
			err = errors.New("managed profile activation response is incomplete")
		}
		return procedureInferenceOperationFailed(out, "intelligence-profile", err)
	}
	procedureInferenceOperationCompleted(out, "intelligence-profile")
	procedureInferenceOperationCompleted(out, "intelligence-profile-version")

	grant, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceCredentialGrantResponse, error) {
		return admin.InferenceAuthorization.CreateInferenceCredentialGrant(callCtx, procedureInferenceCredentialGrantRequest(out, writerPrincipalID, resources.RunID))
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "credential-grant", err)
	}
	if grant.GetGrant() == nil || grant.GetGrant().GetInferenceCredentialGrantId() == "" {
		return procedureInferenceOperationFailed(out, "credential-grant", errors.New("managed credential grant response is incomplete"))
	}
	out.CredentialGrantID = grant.GetGrant().GetInferenceCredentialGrantId()
	procedureInferenceOperationCompleted(out, "credential-grant")

	policy, err := withAdminAuth(ctx, admin, func(callCtx context.Context) (*adminv1.CreateInferenceAuthorizationPolicyResponse, error) {
		return admin.InferenceAuthorization.CreateInferenceAuthorizationPolicy(callCtx, procedureInferenceAuthorizationPolicyRequest(out, resources.RunID+":policy"))
	})
	if err != nil {
		return procedureInferenceOperationFailed(out, "access-policy", err)
	}
	if policy.GetPolicy() == nil || policy.GetPolicy().GetInferenceAuthorizationPolicyId() == "" {
		return procedureInferenceOperationFailed(out, "access-policy", errors.New("managed authorization policy response is incomplete"))
	}
	out.AccessPolicyID = policy.GetPolicy().GetInferenceAuthorizationPolicyId()
	out.InferenceAuthorizationPolicyID = out.AccessPolicyID
	procedureInferenceOperationCompleted(out, "access-policy")
	return nil
}

func procedureInferenceCredentialGrantRequest(resources *ProcedureInferenceResources, writerPrincipalID, idempotencyKey string) *adminv1.CreateInferenceCredentialGrantRequest {
	if resources == nil {
		return nil
	}
	writerPrincipalID = strings.TrimSpace(writerPrincipalID)
	return &adminv1.CreateInferenceCredentialGrantRequest{
		ResourceScope: &commonv1.ResourceScope{SpaceId: resources.SpaceID, DomainId: resources.DomainID}, InferenceCredentialId: resources.CredentialID,
		WorkloadScope: &commonv1.InferenceWorkloadScope{ResourceScope: &commonv1.ResourceScope{SpaceId: resources.SpaceID, DomainId: resources.DomainID}, PrincipalId: procedureInferenceAutomationPrincipalID, ProcedureId: resources.ProcedureID},
		Operations:    []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_AUTOMATION},
		InferenceProfileVersionIds: []string{resources.InferenceProfileVersionID}, CapabilityVersionIds: []string{resources.CapabilityVersionID}, ActorPrincipalIds: []string{procedureInferenceAutomationPrincipalID}, OnBehalfOfPrincipalIds: []string{writerPrincipalID}, IdempotencyKey: idempotencyKey + ":grant",
	}
}

func procedureInferenceAuthorizationPolicyRequest(resources *ProcedureInferenceResources, idempotencyKey string) *adminv1.CreateInferenceAuthorizationPolicyRequest {
	if resources == nil {
		return nil
	}
	resourceScope := &commonv1.ResourceScope{SpaceId: resources.SpaceID, DomainId: resources.DomainID}
	return &adminv1.CreateInferenceAuthorizationPolicyRequest{
		ResourceScope:              resourceScope,
		WorkloadScope:              &commonv1.InferenceWorkloadScope{ResourceScope: resourceScope, PrincipalId: procedureInferenceAutomationPrincipalID, ProcedureId: resources.ProcedureID},
		Operations:                 []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT},
		UsageModes:                 []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_AUTOMATION},
		InferenceProfileVersionIds: []string{resources.InferenceProfileVersionID},
		CapabilityVersionIds:       []string{resources.CapabilityVersionID},
		Action:                     commonv1.InferencePolicyAction_INFERENCE_POLICY_ACTION_ALLOW,
		PrivacyRequirement: &commonv1.InferencePrivacyRequirement{
			AllowedPrivacyClasses: []commonv1.InferencePrivacyClass{commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY},
			RequireLocalEndpoint:  true,
			DisallowThirdParty:    true,
		},
		IdempotencyKey: idempotencyKey,
	}
}

func procedureInferenceTargetPrincipalID(resources *ScenarioResources) string {
	if resources == nil || resources.ProcedureInference == nil {
		return ""
	}
	for _, assignment := range resources.Assignments {
		if assignment.ActorID == resources.ProcedureInference.TargetActorID {
			return strings.TrimSpace(assignment.PrincipalID)
		}
	}
	return ""
}

type procedureInferenceCleanupPass struct {
	Round int
	Name  string
}

type procedureInferenceCleanupProof struct {
	nodes map[string]procedureInferenceCleanupProofNode
}

type procedureInferenceCleanupProofNode struct {
	ID            string
	Details       map[string]any
	ImmutableRoot bool
	Dependencies  []procedureInferenceCleanupProofDependency
}

type procedureInferenceCleanupProofDependency struct {
	Resource string
	ID       string
}

func nextProcedureInferenceCleanupRound(resources *ProcedureInferenceResources) int {
	if resources == nil {
		return 0
	}
	resources.cleanupRound++
	return resources.cleanupRound
}

func procedureInferenceProof(resources *ProcedureInferenceResources) *procedureInferenceCleanupProof {
	if resources.cleanupProof == nil {
		resources.cleanupProof = &procedureInferenceCleanupProof{nodes: make(map[string]procedureInferenceCleanupProofNode)}
	}
	return resources.cleanupProof
}

func (proof *procedureInferenceCleanupProof) recordValidated(resources *ProcedureInferenceResources, resource string, references []semanticCleanupReference, details map[string]any) {
	if proof == nil || resources == nil {
		return
	}
	id := procedureInferenceCleanupResourceID(resources, resource)
	if id == "" {
		return
	}
	node := procedureInferenceCleanupProofNode{ID: strings.ToLower(id), Details: details}
	seen := make(map[string]struct{})
	for _, reference := range references {
		if reference.Type == "usage_event" || reference.Type == "policy_decision" {
			node.ImmutableRoot = true
			continue
		}
		dependencyResource, dependencyID := procedureInferenceRunOwnedReference(resources, reference)
		key := dependencyResource + ":" + strings.ToLower(dependencyID)
		if dependencyResource == "" || dependencyID == "" {
			return
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		node.Dependencies = append(node.Dependencies, procedureInferenceCleanupProofDependency{Resource: dependencyResource, ID: strings.ToLower(dependencyID)})
	}
	if proof.nodes == nil {
		proof.nodes = make(map[string]procedureInferenceCleanupProofNode)
	}
	proof.nodes[resource] = node
}

func (proof *procedureInferenceCleanupProof) node(resource, id string) (procedureInferenceCleanupProofNode, bool) {
	if proof == nil {
		return procedureInferenceCleanupProofNode{}, false
	}
	node, ok := proof.nodes[resource]
	if !ok || node.ID != strings.ToLower(strings.TrimSpace(id)) || !proof.rooted(resource, node.ID, make(map[string]bool)) {
		return procedureInferenceCleanupProofNode{}, false
	}
	return node, true
}

func (proof *procedureInferenceCleanupProof) rooted(resource, id string, visiting map[string]bool) bool {
	node, ok := proof.nodes[resource]
	if !ok || node.ID != strings.ToLower(strings.TrimSpace(id)) || visiting[resource] {
		return false
	}
	visiting[resource] = true
	defer delete(visiting, resource)
	rooted := node.ImmutableRoot
	for _, dependency := range node.Dependencies {
		if !proof.rooted(dependency.Resource, dependency.ID, visiting) {
			return false
		}
		rooted = true
	}
	return rooted
}

func (proof *procedureInferenceCleanupProof) contains(resource, id string) bool {
	_, ok := proof.node(resource, id)
	return ok
}

func (proof *procedureInferenceCleanupProof) clear() {
	if proof != nil {
		clear(proof.nodes)
	}
}

func cleanupProcedureInferenceResources(ctx context.Context, admin *mycel.AdminClient, resources *ProcedureInferenceResources, pass procedureInferenceCleanupPass) []string {
	if resources == nil {
		return nil
	}
	var failures []string
	proof := procedureInferenceProof(resources)
	managedScope := &commonv1.ResourceScope{SpaceId: resources.SpaceID, DomainId: resources.DomainID}
	steps := []struct {
		resource string
		id       string
		call     func(context.Context) error
	}{
		{"credential-grant", resources.CredentialGrantID, func(callCtx context.Context) error {
			item, err := admin.InferenceAuthorization.GetInferenceCredentialGrant(callCtx, &adminv1.GetInferenceCredentialGrantRequest{ResourceScope: managedScope, InferenceCredentialGrantId: resources.CredentialGrantID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceAuthorization.RevokeInferenceCredentialGrant(callCtx, &adminv1.RevokeInferenceCredentialGrantRequest{
				ResourceScope: managedScope, InferenceCredentialGrantId: resources.CredentialGrantID,
				Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: item.GetGrant().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:grant:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"access-policy", resources.AccessPolicyID, func(callCtx context.Context) error {
			item, err := admin.InferenceAuthorization.GetInferenceAuthorizationPolicy(callCtx, &adminv1.GetInferenceAuthorizationPolicyRequest{ResourceScope: managedScope, InferenceAuthorizationPolicyId: resources.AccessPolicyID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceAuthorization.ExpireInferenceAuthorizationPolicy(callCtx, &adminv1.ExpireInferenceAuthorizationPolicyRequest{
				ResourceScope: managedScope, InferenceAuthorizationPolicyId: resources.AccessPolicyID,
				Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: item.GetPolicy().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:policy:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"inference-profile-version", resources.InferenceProfileVersionID, func(callCtx context.Context) error {
			item, err := admin.ManagedProfiles.GetInferenceProfileVersion(callCtx, &adminv1.GetInferenceProfileVersionRequest{Scope: managedScope, InferenceProfileVersionId: resources.InferenceProfileVersionID})
			if err != nil {
				return err
			}
			_, err = admin.ManagedProfiles.RetireInferenceProfileVersion(callCtx, &adminv1.RetireInferenceProfileVersionRequest{
				Scope: managedScope, InferenceProfileVersionId: resources.InferenceProfileVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:profile-version:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"intelligence-profile", resources.IntelligenceProfileID, func(callCtx context.Context) error {
			item, err := admin.ManagedProfiles.GetInferenceProfile(callCtx, &adminv1.GetInferenceProfileRequest{Scope: managedScope, InferenceProfileId: resources.IntelligenceProfileID})
			if err != nil {
				return err
			}
			_, err = admin.ManagedProfiles.DeleteInferenceProfile(callCtx, &adminv1.DeleteInferenceProfileRequest{
				Scope: managedScope, InferenceProfileId: resources.IntelligenceProfileID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceProfile().GetEtag()},
				IdempotencyKey: fmt.Sprintf("%s:cleanup:profile:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"credential", resources.CredentialID, func(callCtx context.Context) error {
			metadata, err := admin.ManagedCredentials.GetInferenceCredentialMetadata(callCtx, &adminv1.GetInferenceCredentialMetadataRequest{Scope: managedScope, InferenceCredentialId: resources.CredentialID})
			if err != nil {
				return err
			}
			if metadata.GetCredential().GetStatus() != commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED {
				updated, err := admin.ManagedCredentials.SetInferenceCredentialStatus(callCtx, &adminv1.SetInferenceCredentialStatusRequest{Scope: managedScope, InferenceCredentialId: resources.CredentialID, Status: commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED, Reason: "mycel-lab cleanup", Precondition: &commonv1.EtagPrecondition{Etag: metadata.GetCredential().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:credential:revoke:%d", resources.ProcedureID, pass.Round)})
				if err != nil {
					return err
				}
				metadata.GetCredential().Etag = updated.GetCredential().GetEtag()
			}
			_, err = admin.ManagedCredentials.DeleteInferenceCredential(callCtx, &adminv1.DeleteInferenceCredentialRequest{
				Scope: managedScope, InferenceCredentialId: resources.CredentialID, Precondition: &commonv1.EtagPrecondition{Etag: metadata.GetCredential().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:credential:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"capability", resources.CapabilityVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.CapabilityVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{
				Scope: managedScope, InferenceCatalogVersionId: resources.CapabilityVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:capability:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"model", resources.ModelVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.ModelVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{
				Scope: managedScope, InferenceCatalogVersionId: resources.ModelVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:model:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
		{"endpoint", resources.EndpointVersionID, func(callCtx context.Context) error {
			item, err := admin.InferenceCatalog.GetInferenceCatalogVersion(callCtx, &adminv1.GetInferenceCatalogVersionRequest{Scope: managedScope, InferenceCatalogVersionId: resources.EndpointVersionID})
			if err != nil {
				return err
			}
			_, err = admin.InferenceCatalog.RetireInferenceCatalogVersion(callCtx, &adminv1.RetireInferenceCatalogVersionRequest{
				Scope: managedScope, InferenceCatalogVersionId: resources.EndpointVersionID, Precondition: &commonv1.EtagPrecondition{Etag: item.GetInferenceCatalogVersion().GetEtag()}, IdempotencyKey: fmt.Sprintf("%s:cleanup:endpoint:%d", resources.ProcedureID, pass.Round),
			})
			return err
		}},
	}
	for _, step := range steps {
		if strings.TrimSpace(step.id) == "" {
			setProcedureInferenceCleanupStatus(resources, step.resource, "not-created", "", nil)
			recordProcedureInferenceCleanupAttempt(resources, step.resource, pass, "not-created", "not-created", "", nil)
			continue
		}
		callCtx, cancel := admin.AuthCallContext(ctx)
		err := step.call(callCtx)
		cancel()
		code := status.Code(err)
		if err != nil && code != codes.NotFound {
			message, retained := applyProcedureInferenceCleanupFailure(resources, step.resource, pass, proof, err)
			if !retained {
				failures = append(failures, message)
			}
			continue
		}
		rpcOutcome := "success"
		if code == codes.NotFound {
			rpcOutcome = "not-found"
		}
		if node, retained := proof.node(step.resource, step.id); retained {
			setProcedureInferenceCleanupStatus(resources, step.resource, "retained-by-audit", "immutable audit closure", node.Details)
			recordProcedureInferenceCleanupAttempt(resources, step.resource, pass, rpcOutcome, "retained-by-audit", "", nil)
			continue
		}
		setProcedureInferenceCleanupStatus(resources, step.resource, "completed", "", nil)
		recordProcedureInferenceCleanupAttempt(resources, step.resource, pass, rpcOutcome, "completed", "", nil)
	}
	return failures
}

func applyProcedureInferenceCleanupFailure(resources *ProcedureInferenceResources, resource string, pass procedureInferenceCleanupPass, proof *procedureInferenceCleanupProof, err error) (string, bool) {
	code := status.Code(err)
	details, retained := procedureInferenceCleanupRetainedByAudit(resources, resource, proof, err)
	if retained {
		setProcedureInferenceCleanupStatus(resources, resource, "retained-by-audit", "immutable audit closure", details)
		recordProcedureInferenceCleanupAttempt(resources, resource, pass, "failed-precondition", "retained-by-audit", "immutable audit closure", details)
		return "", true
	}
	if shouldInvalidateProcedureInferenceCleanupProof(code) {
		proof.clear()
	}
	message := fmt.Sprintf("delete %s: %s", resource, sanitizedProcedureInferenceProvisionError(err))
	setProcedureInferenceCleanupStatus(resources, resource, "failed", message, details)
	rpcOutcome := "rpc-error"
	if code == codes.FailedPrecondition {
		rpcOutcome = "failed-precondition"
	}
	recordProcedureInferenceCleanupAttempt(resources, resource, pass, rpcOutcome, "failed", message, details)
	return message, false
}

func shouldInvalidateProcedureInferenceCleanupProof(code codes.Code) bool {
	return code == codes.FailedPrecondition
}

func procedureInferenceCleanupRetainedByAudit(resources *ProcedureInferenceResources, targetResource string, proof *procedureInferenceCleanupProof, err error) (map[string]any, bool) {
	references, rejectionCategory, observedReferenceCount := semanticCleanupReferences(targetResource, err)
	if rejectionCategory != "" {
		return procedureInferenceCleanupRejectionEvidence(rejectionCategory, observedReferenceCount, procedureInferenceSafeEvidenceReferences(references)), false
	}
	for _, reference := range references {
		if !procedureInferenceKnownCleanupReferenceType(reference.Type) {
			return procedureInferenceCleanupRejectionEvidence("unsupported-reference-type", len(references), procedureInferenceSafeEvidenceReferences(references)), false
		}
		if !procedureInferenceAllowedCleanupReference(targetResource, reference.Type) {
			return procedureInferenceCleanupRejectionEvidence("invalid-reference-edge", len(references), references), false
		}
	}
	for _, reference := range references {
		if reference.Type == "usage_event" || reference.Type == "policy_decision" {
			continue
		}
		owned, retained := procedureInferenceRunOwnedRetainedReference(resources, proof, reference)
		if !owned {
			return procedureInferenceCleanupRejectionEvidence("foreign-run-owned-reference", len(references), references), false
		}
		if !retained {
			return procedureInferenceCleanupRejectionEvidence("unrooted-run-owned-reference", len(references), references), false
		}
	}
	details := procedureInferenceCleanupReferenceEvidence("retentionCategory", "immutable-audit-closure", references)
	proof.recordValidated(resources, targetResource, references, details)
	if !proof.contains(targetResource, procedureInferenceCleanupResourceID(resources, targetResource)) {
		if proof != nil {
			delete(proof.nodes, targetResource)
		}
		return procedureInferenceCleanupRejectionEvidence("unrooted-run-owned-reference", len(references), references), false
	}
	return details, true
}

func procedureInferenceKnownCleanupReferenceType(referenceType string) bool {
	switch referenceType {
	case "usage_event", "policy_decision", "credential_grant", "credential", "intelligence_profile", "inference_policy", "capability":
		return true
	default:
		return false
	}
}

func procedureInferenceAllowedCleanupReference(targetResource, referenceType string) bool {
	if referenceType == "usage_event" || referenceType == "policy_decision" {
		return true
	}
	allowed := map[string]map[string]struct{}{
		"credential":           {"credential_grant": {}},
		"intelligence-profile": {"credential_grant": {}, "inference_policy": {}},
		"capability":           {"credential_grant": {}, "intelligence_profile": {}},
		"model":                {"credential_grant": {}, "intelligence_profile": {}, "capability": {}},
		"endpoint":             {"credential_grant": {}, "credential": {}, "intelligence_profile": {}, "capability": {}},
	}
	_, ok := allowed[targetResource][referenceType]
	return ok
}

func procedureInferenceSafeEvidenceReferences(references []semanticCleanupReference) []semanticCleanupReference {
	safe := make([]semanticCleanupReference, 0, len(references))
	for _, reference := range references {
		switch reference.Type {
		case "usage_event", "policy_decision", "credential_grant", "credential", "intelligence_profile", "inference_policy", "capability", "semantic_index":
			safe = append(safe, reference)
		}
	}
	return safe
}

func procedureInferenceCleanupRejectionEvidence(category string, observedReferenceCount int, references []semanticCleanupReference) map[string]any {
	details := map[string]any{"rejectionCategory": category, "observedReferenceCount": observedReferenceCount}
	if len(references) == 0 {
		return details
	}
	evidence := procedureInferenceCleanupReferenceEvidence("rejectionCategory", category, references)
	evidence["observedReferenceCount"] = observedReferenceCount
	return evidence
}

func procedureInferenceCleanupReferenceEvidence(categoryKey, category string, references []semanticCleanupReference) map[string]any {
	sorted := append([]semanticCleanupReference(nil), references...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Type == sorted[j].Type {
			return sorted[i].ID < sorted[j].ID
		}
		return sorted[i].Type < sorted[j].Type
	})
	evidenceReferences := sorted
	if len(evidenceReferences) > maxCleanupReferenceEvidence {
		evidenceReferences = evidenceReferences[:maxCleanupReferenceEvidence]
	}
	evidence := make([]map[string]string, 0, len(evidenceReferences))
	for _, reference := range evidenceReferences {
		digest := sha256.Sum256([]byte(reference.Type + ":" + reference.ID))
		evidence = append(evidence, map[string]string{"type": reference.Type, "idHash": hex.EncodeToString(digest[:])})
	}
	out := map[string]any{
		categoryKey:      category,
		"referenceCount": len(sorted),
		"references":     evidence,
	}
	if len(evidenceReferences) != len(sorted) {
		out["evidenceReferenceCount"] = len(evidenceReferences)
		out["referencesTruncated"] = true
	}
	return out
}

func procedureInferenceRunOwnedRetainedReference(resources *ProcedureInferenceResources, proof *procedureInferenceCleanupProof, reference semanticCleanupReference) (bool, bool) {
	resource, id := procedureInferenceRunOwnedReference(resources, reference)
	if resource == "" || !strings.EqualFold(strings.TrimSpace(id), reference.ID) {
		return false, false
	}
	return true, proof.contains(resource, id)
}

func procedureInferenceRunOwnedReference(resources *ProcedureInferenceResources, reference semanticCleanupReference) (string, string) {
	if resources == nil {
		return "", ""
	}
	switch reference.Type {
	case "credential_grant":
		return "credential-grant", resources.CredentialGrantID
	case "credential":
		return "credential", resources.CredentialID
	case "intelligence_profile":
		return "intelligence-profile", resources.IntelligenceProfileID
	case "inference_policy":
		return "access-policy", resources.AccessPolicyID
	case "capability":
		return "capability", firstNonEmpty(resources.CapabilityVersionID, resources.CapabilityID)
	default:
		return "", ""
	}
}

func procedureInferenceCleanupResourceID(resources *ProcedureInferenceResources, resource string) string {
	if resources == nil {
		return ""
	}
	switch resource {
	case "access-policy":
		return strings.ToLower(strings.TrimSpace(resources.AccessPolicyID))
	case "credential-grant":
		return strings.ToLower(strings.TrimSpace(resources.CredentialGrantID))
	case "credential":
		return strings.ToLower(strings.TrimSpace(resources.CredentialID))
	case "intelligence-profile":
		return strings.ToLower(strings.TrimSpace(resources.IntelligenceProfileID))
	case "capability":
		return strings.ToLower(strings.TrimSpace(firstNonEmpty(resources.CapabilityVersionID, resources.CapabilityID)))
	case "model":
		return strings.ToLower(strings.TrimSpace(firstNonEmpty(resources.ModelVersionID, resources.ModelID)))
	case "endpoint":
		return strings.ToLower(strings.TrimSpace(firstNonEmpty(resources.EndpointVersionID, resources.EndpointID)))
	default:
		return ""
	}
}

func procedureInferenceOperationCompleted(resources *ProcedureInferenceResources, resource string) {
	setProcedureInferenceOperationStatus(resources, resource, "completed", "")
}

func procedureInferenceOperationFailed(resources *ProcedureInferenceResources, resource string, err error) error {
	setProcedureInferenceOperationStatus(resources, resource, "failed", sanitizedProcedureInferenceProvisionError(err))
	return err
}

func sanitizedProcedureInferenceProvisionError(err error) string {
	if err == nil {
		return ""
	}
	if code := status.Code(err); code != codes.Unknown {
		return "rpc_" + strings.ToLower(code.String())
	}
	return "operation_failed"
}

func setProcedureInferenceOperationStatus(resources *ProcedureInferenceResources, resource, state, message string) {
	for index := range resources.Operations {
		if resources.Operations[index].Resource == resource {
			resources.Operations[index].Status = state
			resources.Operations[index].Error = message
			return
		}
	}
}

func recordProcedureInferenceCleanupAttempt(resources *ProcedureInferenceResources, resource string, pass procedureInferenceCleanupPass, rpcOutcome, state, message string, details map[string]any) {
	if resources == nil {
		return
	}
	for index := range resources.Cleanup {
		if resources.Cleanup[index].Resource == resource {
			resources.Cleanup[index].Attempts = append(resources.Cleanup[index].Attempts, CleanupOperationAttempt{
				Round: pass.Round, Pass: pass.Name, RPCOutcome: rpcOutcome, Status: state, Error: message, Details: details,
			})
			return
		}
	}
}

func setProcedureInferenceCleanupStatus(resources *ProcedureInferenceResources, resource, state, message string, details map[string]any) {
	for index := range resources.Cleanup {
		if resources.Cleanup[index].Resource == resource {
			resources.Cleanup[index].Status = state
			resources.Cleanup[index].Error = message
			resources.Cleanup[index].Details = details
			return
		}
	}
}
