package events

import (
	"context"
	"errors"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
)

func executeSemanticDomainPeerCreate(ctx context.Context, admin *mycel.AdminClient, resources *provision.ScenarioResources, target map[string]any) (SemanticVariantEvidence, error) {
	name := targetString(target, "name")
	if name == "" {
		return SemanticVariantEvidence{}, errors.New("managed semantic peer requires name")
	}
	peer, err := provision.CreateSemanticVariant(ctx, admin, resources, name, targetString(target, "domainId"), false, 0, "")
	if err != nil {
		return SemanticVariantEvidence{}, err
	}
	return SemanticVariantEvidence{SchemaVersion: 1, Name: name, SpaceID: peer.SpaceID, DomainID: peer.DomainID, PrincipalID: peer.TargetPrincipalID}, nil
}
func executeSemanticDomainIsolation(_ context.Context, resources *provision.ScenarioResources, target map[string]any) (SemanticDomainIsolationEvidence, error) {
	if resources == nil || resources.Semantic == nil {
		return SemanticDomainIsolationEvidence{}, errors.New("managed semantic resources are missing")
	}
	peer, err := provision.SemanticScopeView(resources, targetString(target, "peer"))
	if err != nil {
		return SemanticDomainIsolationEvidence{}, err
	}
	if peer.Semantic.DomainID == resources.Semantic.DomainID || peer.Semantic.SpaceID != resources.Semantic.SpaceID || peer.Semantic.TargetPrincipalID != resources.Semantic.TargetPrincipalID {
		return SemanticDomainIsolationEvidence{}, errors.New("managed semantic domain isolation invariant failed")
	}
	return SemanticDomainIsolationEvidence{SchemaVersion: 1, PrimaryRuleID: resources.Semantic.SemanticRuleID, PeerRuleID: peer.Semantic.SemanticRuleID}, nil
}
func executeSemanticRouteCreate(ctx context.Context, admin *mycel.AdminClient, resources *provision.ScenarioResources, target map[string]any) (SemanticVariantEvidence, error) {
	name := targetString(target, "name")
	route, err := provision.CreateSemanticVariant(ctx, admin, resources, name, resources.Semantic.DomainID, true, intTarget(target, "dimensions", 0), targetString(target, "vectorSpaceKey"))
	if err != nil {
		return SemanticVariantEvidence{}, err
	}
	return SemanticVariantEvidence{SchemaVersion: 1, Name: name, SpaceID: route.SpaceID, DomainID: route.DomainID, PrincipalID: route.TargetPrincipalID, ModelID: route.ModelID, Dimensions: int32(intTarget(target, "dimensions", 0)), VectorSpaceKey: targetString(target, "vectorSpaceKey")}, nil
}
func executeSemanticRouteBind(context.Context, *mycel.AdminClient, *provision.SemanticResources, map[string]any) (map[string]any, error) {
	return nil, errors.New("managed inference profile versions are immutable; route binding requires a new profile version")
}
func executeSemanticModelConfigUpdate(context.Context, *mycel.AdminClient, *provision.SemanticResources, map[string]any) (SemanticVariantEvidence, error) {
	return SemanticVariantEvidence{}, errors.New("managed inference model versions are immutable")
}
func configuredSemanticRoute(root *provision.SemanticResources, name string) (*provision.SemanticResources, error) {
	if root == nil || root.Routes == nil || root.Routes[name] == nil {
		return nil, errors.New("managed semantic route is unavailable")
	}
	return root.Routes[name], nil
}
func validateSemanticSearchShape(item SemanticSearchResultItem, resources *provision.SemanticResources, _ map[string]any) error {
	if resources == nil || item.SemanticRuleID != resources.SemanticRuleID || item.EmbeddingBindingKey != resources.EmbeddingBindingKey {
		return errors.New("managed retrieval result scope mismatch")
	}
	return nil
}
