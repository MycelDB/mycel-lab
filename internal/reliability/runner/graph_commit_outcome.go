package runner

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

const (
	graphCommitOutcomeScenario = "k3d-graph-commit-outcome-diagnostic"
	graphCommitOutcomeArtifact = "collectGraphCommitOutcome"
	graphCommitOutcomeTimeout  = 8 * time.Second
)

func selectsGraphCommitOutcome(scenario spec.ResolvedScenario) bool {
	return scenario.Metadata.Name == graphCommitOutcomeScenario || scenario.Artifacts[graphCommitOutcomeArtifact]
}

func validateGraphCommitOutcomeScenario(scenario spec.ResolvedScenario, opts Options) error {
	if !selectsGraphCommitOutcome(scenario) {
		return nil
	}
	if scenario.Metadata.Name != graphCommitOutcomeScenario || !scenario.Artifacts[graphCommitOutcomeArtifact] || opts.releaseCandidateGate || opts.SuiteSourcePath != "" {
		return errors.New("graph commit outcome observation is only supported in the dedicated single-scenario diagnostic")
	}
	if scenario.Environment.Driver != "k3d" || opts.EnvironmentOverride != nil || scenario.ProviderProfile != nil || scenario.ProviderProfileRef != "" {
		return errors.New("graph commit outcome diagnostic requires the provider-free k3d environment")
	}
	if scenario.Cluster.Nodes != 3 || scenario.Cluster.Raft.NodeCount != 3 || scenario.Cluster.Raft.ReplicaFactor != 3 {
		return errors.New("graph commit outcome diagnostic requires three replicas for every partition")
	}
	strict := finalOracleAssertionOptionsFrom(scenario.Assertions)
	final, _ := scenario.Assertions["final"].(map[string]any)
	if !strict.RequireNoUnresolvedGraphCommits || !strict.RequireNoAcknowledgedGraphTransactionLoss || !strict.RequireConvergedCounts ||
		!boolFromMap(final, "requireHealthyCluster") || !boolFromMap(final, "requireSharedClusterIdentity") {
		return errors.New("graph commit outcome diagnostic requires the unchanged strict graph and cluster assertions")
	}
	if b := opts.ReleaseBundle; b != nil {
		if len(b.Scenarios) != 1 || b.Scenarios[0].Name != graphCommitOutcomeScenario || b.Scenarios[0].SuitePath != "" ||
			(b.Lifecycle != nil && (b.Lifecycle.Phase != releasebundle.LifecyclePhaseQualification || b.Lifecycle.CandidateNumbering != releasebundle.CandidateNumberingUnnumbered)) {
			return errors.New("graph commit outcome diagnostic requires a standalone, unnumbered execution bundle")
		}
	}
	return nil
}

// Only emitted after both final oracle reports have been written. The caller
// still returns the original assertion error; evidence cannot change it.
type finalOracleAssertionError struct{ assertions []string }

func (e finalOracleAssertionError) Error() string {
	return "final oracle assertions failed: " + strings.Join(e.assertions, "; ")
}

func finalOracleRecorded(err error) bool {
	var assertions finalOracleAssertionError
	return err == nil || errors.As(err, &assertions)
}

func observeGraphCommitOutcome(ctx context.Context, sink *artifacts.Sink, evidence *actors.GraphCommitOutcomeEvidence, resources provision.ScenarioResources, endpoints []string) {
	ctx, cancel := context.WithTimeout(ctx, graphCommitOutcomeTimeout)
	defer cancel()
	scopes := provision.AssignmentMap(resources)
	probeSink := sink.Scoped()
	defer probeSink.DisableWrites()
	_, _ = runOperationBounded(ctx, func(stageCtx context.Context) error {
		probeCtx, cancel := context.WithTimeout(stageCtx, graphCommitOutcomeTimeout-time.Second)
		defer cancel()
		report, present := evidence.Probe(probeCtx, scopes, endpoints)
		if !present {
			return nil
		}
		_, err := probeSink.WriteJSON("diagnostics/graph-commit-outcome.json", report)
		return err
	})
}
