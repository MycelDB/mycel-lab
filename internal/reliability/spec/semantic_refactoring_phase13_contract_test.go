package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase13HardeningEvidenceContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-13-hardening-evidence-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Boundary      struct {
			Phase12, FlatExact, ANN, Destructive, Performance, Publish, Metadata bool
		} `json:"-"`
		BoundaryRaw struct {
			Phase12     bool `json:"phase12RemovalRemainsAuthoritative"`
			FlatExact   bool `json:"flatExactRemainsOnlyProductionVettedVectorFamily"`
			ANN         bool `json:"annProductionClaimsAuthorized"`
			Destructive bool `json:"destructiveExecutionAuthorized"`
			Performance bool `json:"dedicatedHostPerformanceAuthorized"`
			Publish     bool `json:"releasePublicationAuthorized"`
			Metadata    bool `json:"compatibilityMetadataAdvanced"`
		} `json:"phaseBoundary"`
		Evidence struct {
			Sources, Pins, Packages, Images, Fresh, Files, Profiles, Approvals bool
		} `json:"-"`
		EvidenceRaw struct {
			Sources   bool `json:"allSixSourcesRequired"`
			Pins      bool `json:"apiPinsRequired"`
			Packages  bool `json:"coordinatedPackageLineRequired"`
			Images    bool `json:"immutableImageIdentityRequiredByEnvironmentProfiles"`
			Fresh     bool `json:"freshPhase13ScenarioIdentityRequired"`
			Files     bool `json:"artifactFileHashesVerified"`
			Profiles  bool `json:"profileClaimsAreIsolated"`
			Approvals bool `json:"approvalEvidenceRequiredForRestrictedProfiles"`
		} `json:"evidenceContracts"`
		MetricsRaw struct {
			Loopback, Bounded, Deterministic, Readiness, GRPC, Identifiers, Sensitive bool
			MaximumSeries                                                             int `json:"maximumSeriesPerMetric"`
		} `json:"-"`
		MetricValues struct {
			Loopback             bool `json:"loopbackOnlyEndpoint"`
			Bounded              bool `json:"boundedLabels"`
			MaximumSeries        int  `json:"maximumSeriesPerMetric"`
			Deterministic        bool `json:"deterministicPrometheusText"`
			Readiness            bool `json:"readinessInstrumented"`
			GRPC                 bool `json:"grpcOutcomesInstrumented"`
			RetrievalCoverage    bool `json:"retrievalCoverageFailuresInstrumented"`
			RetrievalSuccess     bool `json:"retrievalCoverageSuccessInstrumented"`
			RetrievalBudgets     bool `json:"retrievalBudgetOutcomesInstrumented"`
			RevisionLag          bool `json:"revisionAndSecurityLagInstrumented"`
			GenerationBacklog    bool `json:"managedGenerationBacklogInstrumented"`
			GenerationRetries    bool `json:"managedGenerationRetriesInstrumented"`
			MaintenanceTerminals bool `json:"maintenanceTerminalsInstrumented"`
			InferenceTerminals   bool `json:"inferenceAttemptTerminalsInstrumented"`
			ProviderOutcomes     bool `json:"providerOutcomesInstrumented"`
			Identifiers          bool `json:"identifierLabelsAllowed"`
			Sensitive            bool `json:"sensitiveValuesAllowed"`
		} `json:"metricContracts"`
		ReferenceValues struct {
			Seeds         bool   `json:"deterministicSeedsRequired"`
			Exact         bool   `json:"exactVectorRequired"`
			Lexical       bool   `json:"lexicalRequired"`
			RRF           bool   `json:"weightedRRFRequired"`
			Graph         bool   `json:"graphAssistedRequired"`
			Mixed         bool   `json:"mixedRequired"`
			Mutations     bool   `json:"mutationPhasesRequired"`
			Continuations bool   `json:"continuationChainsRequired"`
			InvalidTokens bool   `json:"invalidTokenCasesRequired"`
			SecurityChurn bool   `json:"securityRevisionChurnRequired"`
			ColdWarm      bool   `json:"coldWarmDimensionsRequired"`
			Disposable    bool   `json:"disposableDaemonExecuted"`
			CrossProtocol bool   `json:"retrievalAndGQLCompared"`
			ExecutedWarm  bool   `json:"coldWarmExecuted"`
			Continuation  bool   `json:"opaqueContinuationExecuted"`
			Tampered      bool   `json:"tamperedContinuationRejected"`
			InvalidMatrix bool   `json:"invalidTokenMatrixExecuted"`
			SecurityRun   bool   `json:"securityRevisionChurnExecuted"`
			MutationRun   bool   `json:"mutationPhasesExecuted"`
			Performance   bool   `json:"performanceClaimsAuthorized"`
			ANN           string `json:"annAdvancement"`
		} `json:"referenceWorkloadContracts"`
		MaintenanceState struct {
			UnknownFields   bool   `json:"strictUnknownFields"`
			Digest          bool   `json:"digestRebinding"`
			Target          bool   `json:"targetRebinding"`
			Duplicates      bool   `json:"duplicateOperationRejection"`
			Lifecycle       bool   `json:"lifecycleValidation"`
			RestartFailure  bool   `json:"activeOperationsFailOnRestart"`
			AllKinds        bool   `json:"allExecutableKindsCovered"`
			VectorIntegrity bool   `json:"authoritativeVectorMappingsValidated"`
			LeaderFencing   bool   `json:"leaderChangeOwnershipFenced"`
			Quarantine      bool   `json:"corruptDerivedGenerationQuarantined"`
			Rebuild         bool   `json:"quarantinedGenerationRebuilt"`
			RepairsData     bool   `json:"integrityValidationRepairsData"`
			RestartReason   string `json:"restartReason"`
		} `json:"maintenanceStateContracts"`
		BackupIntegrity struct {
			UnknownManifest  bool `json:"unknownManifestFieldsRejected"`
			TrailingManifest bool `json:"trailingManifestContentRejected"`
			UnknownMarker    bool `json:"unknownCompleteMarkerFieldsRejected"`
			TrailingMarker   bool `json:"trailingCompleteMarkerContentRejected"`
			VectorPool       bool `json:"authoritativeVectorPoolIdentityBound"`
			SetPublication   bool `json:"embeddingSetPublicationEvidenceBound"`
			Generation       bool `json:"rebuildableGenerationProvenanceBound"`
			RestoreFencing   bool `json:"restoreFencingEvidenceBound"`
			Destructive      bool `json:"destructiveRestoreExecuted"`
		} `json:"backupIntegrityContracts"`
		SDKRaw struct {
			Canonical     bool `json:"canonicalAPIFixtureRequired"`
			GoIdentical   bool `json:"goFixtureByteIdentical"`
			RustIdentical bool `json:"rustFixtureByteIdentical"`
			Continuation  bool `json:"opaqueContinuationPreserved"`
			Omission      bool `json:"sensitiveFirstPageInputsOmitted"`
			Structured    bool `json:"typedStructuredErrorsDecoded"`
			Uint64        bool `json:"largeUint64EvidenceStringSafe"`
			Maintenance   bool `json:"opaqueMaintenanceCursorPreserved"`
			Storage       bool `json:"storageInventoryAndPlanEvidencePreserved"`
			Synthesized   bool `json:"daemonEvidenceSynthesizedBySDKs"`
		} `json:"sdkInteroperabilityContracts"`
		Console struct {
			Playwright, Marker, Replacement, Removed, Live bool
		} `json:"-"`
		ConsoleRaw struct {
			Playwright  bool `json:"playwrightDeterministicProject"`
			Marker      bool `json:"explicitLoopbackFixtureMarker"`
			Replacement bool `json:"replacementNavigationRequired"`
			Removed     bool `json:"removedSemanticNavigationAllowed"`
			Live        bool `json:"liveTauriDaemonQualificationClaimed"`
		} `json:"consoleContracts"`
		Execution struct {
			Driver       string `json:"driver"`
			Allowlist    bool   `json:"allowlistedCommandsOnly"`
			Clean        bool   `json:"requireCleanSupported"`
			Creates      bool   `json:"createsClusterEnvironment"`
			Hosted       bool   `json:"usesHostedProviderCredentials"`
			Sources      bool   `json:"recordsSourceRevisions"`
			Trees        bool   `json:"recordsSourceTrees"`
			AllSources   bool   `json:"eachScenarioBindsAllSixSources"`
			Digests      bool   `json:"recordsOutputDigests"`
			Bounded      int    `json:"boundedOutputBytes"`
			Redaction    bool   `json:"redactionFailsClosed"`
			Paths        bool   `json:"redactsWorkspacePaths"`
			Separate     bool   `json:"destructiveSeparateApproval"`
			Confirmation string `json:"destructiveConfirmationFlag"`
		} `json:"executionContract"`
		Scenarios []struct {
			ID             string   `json:"id"`
			Name           string   `json:"name"`
			NonDestructive bool     `json:"nonDestructive"`
			Checks         []string `json:"checks"`
		} `json:"contractScenarios"`
		Redaction struct {
			Forbidden []string `json:"forbiddenArtifactKeys"`
		} `json:"redaction"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatal(err)
	}
	expected := []string{"SR-PHASE13-EVIDENCE-CONTRACT-001", "SR-PHASE13-METRICS-001", "SR-PHASE13-REFERENCE-WORKLOAD-001", "SR-PHASE13-SDK-INTEROPERABILITY-001", "SR-PHASE13-CONSOLE-DETERMINISTIC-001"}
	if fixture.Phase != 13 || fixture.Tranche != "distributed-hardening-release-evidence-infrastructure" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expected) || len(fixture.Scenarios) != len(expected) {
		t.Fatal("invalid phase 13 identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expected[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 8 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	b := fixture.BoundaryRaw
	if !b.Phase12 || !b.FlatExact || b.ANN || b.Destructive || b.Performance || b.Publish || b.Metadata {
		t.Fatal("phase 13 boundary drifted")
	}
	e := fixture.EvidenceRaw
	if !e.Sources || !e.Pins || !e.Packages || !e.Images || !e.Fresh || !e.Files || !e.Profiles || !e.Approvals {
		t.Fatal("release-evidence contract drifted")
	}
	m := fixture.MetricValues
	if !m.Loopback || !m.Bounded || m.MaximumSeries != 4096 || !m.Deterministic || !m.Readiness || !m.GRPC || !m.RetrievalCoverage || !m.RetrievalSuccess || !m.RetrievalBudgets || !m.RevisionLag || !m.GenerationBacklog || !m.GenerationRetries || !m.MaintenanceTerminals || !m.InferenceTerminals || !m.ProviderOutcomes || m.Identifiers || m.Sensitive {
		t.Fatal("metric contract drifted")
	}
	r := fixture.ReferenceValues
	if !r.Seeds || !r.Exact || !r.Lexical || !r.RRF || !r.Graph || !r.Mixed || !r.Mutations || !r.Continuations || !r.InvalidTokens || !r.SecurityChurn || !r.ColdWarm || !r.Disposable || !r.CrossProtocol || !r.ExecutedWarm || !r.Continuation || !r.Tampered || !r.InvalidMatrix || !r.SecurityRun || !r.MutationRun || r.Performance || r.ANN != "not_applicable" {
		t.Fatal("reference workload contract drifted")
	}
	ms := fixture.MaintenanceState
	if !ms.UnknownFields || !ms.Digest || !ms.Target || !ms.Duplicates || !ms.Lifecycle || !ms.RestartFailure || !ms.AllKinds || !ms.VectorIntegrity || !ms.LeaderFencing || !ms.Quarantine || !ms.Rebuild || ms.RepairsData || ms.RestartReason != "DAEMON_RESTARTED" {
		t.Fatal("maintenance state contract drifted")
	}
	bi := fixture.BackupIntegrity
	if !bi.UnknownManifest || !bi.TrailingManifest || !bi.UnknownMarker || !bi.TrailingMarker || !bi.VectorPool || !bi.SetPublication || !bi.Generation || !bi.RestoreFencing || bi.Destructive {
		t.Fatal("backup integrity contract drifted")
	}
	s := fixture.SDKRaw
	if !s.Canonical || !s.GoIdentical || !s.RustIdentical || !s.Continuation || !s.Omission || !s.Structured || !s.Uint64 || !s.Maintenance || !s.Storage || s.Synthesized {
		t.Fatal("SDK interoperability contract drifted")
	}
	c := fixture.ConsoleRaw
	if !c.Playwright || !c.Marker || !c.Replacement || c.Removed || c.Live {
		t.Fatal("console contract drifted")
	}
	x := fixture.Execution
	if x.Driver != "mycel-lab phase13" || !x.Allowlist || !x.Clean || x.Creates || x.Hosted || !x.Sources || !x.Trees || !x.AllSources || !x.Digests || x.Bounded != 256*1024 || !x.Redaction || !x.Paths || !x.Separate || x.Confirmation != "--confirm-destructive" {
		t.Fatal("execution contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 16 {
		t.Fatal("redaction contract drifted")
	}
}
