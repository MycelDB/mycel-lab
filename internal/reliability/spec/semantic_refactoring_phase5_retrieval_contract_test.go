package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase5RetrievalContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-5-exact-retrieval-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 5 retrieval fixture: %v", err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Execution     struct {
			Driver                           string `json:"driver"`
			AllowlistedCommandsOnly          bool   `json:"allowlistedCommandsOnly"`
			RequireCleanSupported            bool   `json:"requireCleanSupported"`
			CreatesClusterEnvironment        bool   `json:"createsClusterEnvironment"`
			UsesHostedProviderCredentials    bool   `json:"usesHostedProviderCredentials"`
			RecordsSourceRevisions           bool   `json:"recordsSourceRevisions"`
			RecordsImageProvenance           bool   `json:"recordsImageProvenance"`
			ImageProvenanceWhenNoEnvironment string `json:"imageProvenanceWhenNoEnvironment"`
			RecordsOutputDigests             bool   `json:"recordsOutputDigests"`
			RecordsCompletedChecks           bool   `json:"recordsCompletedChecks"`
			BoundedOutputBytes               int    `json:"boundedOutputBytes"`
			RedactionFailsClosed             bool   `json:"redactionFailsClosed"`
			RedactsWorkspacePaths            bool   `json:"redactsWorkspacePaths"`
			DestructiveSeparateApproval      bool   `json:"destructiveRunsRequireSeparateApproval"`
			DestructiveConfirmationFlag      string `json:"destructiveConfirmationFlag"`
		} `json:"executionContract"`
		Retrieval struct {
			ExactVectorOnly                            bool `json:"exactVectorOnly"`
			AuthoritativeFloat32Scoring                bool `json:"authoritativeFloat32Scoring"`
			TypedVectorsInvokeInference                bool `json:"typedVectorsInvokeInference"`
			NaturalLanguageProviderAttempts            int  `json:"naturalLanguageProviderAttemptsPerPaginationIdentity"`
			PoliciesIndependent                        bool `json:"freshnessCoverageAccuracyPartialIndependent"`
			IndexOnlyWaits                             bool `json:"indexOnlyWaits"`
			IndexOnlyFallsBack                         bool `json:"indexOnlyFallsBack"`
			WaitForIndexBounded                        bool `json:"waitForIndexBounded"`
			SnapshotCompleteRequiresAuthorizedCoverage bool `json:"snapshotCompleteExactRequiresCompleteAuthorizedCoverage"`
			FineGrainedFallbackAuthorizedIDsFirst      bool `json:"fineGrainedFallbackAuthorizedIdsFirst"`
			ReadWriteRejectedBeforeEffects             bool `json:"readWriteRejectedBeforeRetrievalEffects"`
			ExplainSideEffectFree                      bool `json:"explainSideEffectFree"`
			CurrentSecurityRechecked                   bool `json:"currentSecurityRechecked"`
			QueryVectorReuseExecutionLocalAndBound     bool `json:"queryVectorReuseExecutionLocalAndBound"`
			HNSWIncluded                               bool `json:"hnswIncluded"`
			LexicalIncluded                            bool `json:"lexicalRetrievalIncluded"`
			HybridIncluded                             bool `json:"hybridFusionIncluded"`
			SearchProfilesIncluded                     bool `json:"searchProfilesIncluded"`
			ReplacementGQLSearchIncluded               bool `json:"replacementGqlSearchIncluded"`
		} `json:"retrievalContracts"`
		Index struct {
			LogicalAuthoritative            bool `json:"logicalIndexesAuthoritative"`
			VersionsAuthoritative           bool `json:"immutableVersionsAuthoritative"`
			GenerationsRebuildable          bool `json:"physicalGenerationsRebuildable"`
			PhysicalArtifactsScoreAuthority bool `json:"physicalArtifactsScoreAuthority"`
			ActivationAllPartitionsReady    bool `json:"activationRequiresAllNonEmptyPartitionsReady"`
			CorruptionQuarantined           bool `json:"corruptRebuildableArtifactsQuarantined"`
			MaintenanceOutsideApply         bool `json:"maintenanceOutsideRaftApply"`
			SharedMaintenanceAdmission      bool `json:"sharedMaintenanceAdmission"`
			PinnedGenerationsProtected      bool `json:"pinnedGenerationsProtected"`
		} `json:"indexContracts"`
		Continuation struct {
			DefaultLeaseSeconds    int  `json:"defaultLeaseSeconds"`
			MaximumLeaseSeconds    int  `json:"maximumLeaseSeconds"`
			MaximumStates          int  `json:"maximumStates"`
			MaximumStateBytes      int  `json:"maximumStateBytes"`
			MaximumTotalBytes      int  `json:"maximumTotalBytes"`
			MaximumPublicPageSize  int  `json:"maximumPublicPageSize"`
			FixedSnapshot          bool `json:"fixedSnapshot"`
			ServerSideState        bool `json:"serverSideEphemeralState"`
			SurvivesRestart        bool `json:"survivesRestart"`
			CorruptionQuarantined  bool `json:"corruptionQuarantined"`
			TokenContainsQueryText bool `json:"tokenContainsQueryText"`
			TokenContainsRawVector bool `json:"tokenContainsRawVector"`
			RepeatedTokenRejected  bool `json:"repeatedTokenRejected"`
		} `json:"continuationContracts"`
		SDK struct {
			Languages                             []string `json:"languages"`
			TypedVectorBuilder                    bool     `json:"typedVectorBuilder"`
			NaturalLanguageBuilder                bool     `json:"naturalLanguageBuilder"`
			ExactFloat32                          bool     `json:"exactLittleEndianFloat32"`
			IndependentPolicyBuilder              bool     `json:"independentPolicyBuilder"`
			BoundedBudgetBuilder                  bool     `json:"boundedCoverageBudgetBuilder"`
			StructuredRetrieval                   bool     `json:"structuredRetrievalDetails"`
			StructuredLimit                       bool     `json:"structuredLimitDetails"`
			StructuredInference                   bool     `json:"structuredInferenceDetails"`
			UnknownReasonsPreserved               bool     `json:"unknownReasonsPreserved"`
			PaginationOmitsRepeatedSensitiveInput bool     `json:"paginationOmitsRepeatedSensitiveInput"`
			RepeatedPageTokenRejected             bool     `json:"repeatedPageTokenRejected"`
			IndexLifecycleUsesServerETag          bool     `json:"indexLifecycleUsesServerEtag"`
			OperationWatchReconnect               bool     `json:"operationWatchReconnect"`
			OperationCancellation                 bool     `json:"operationCancellation"`
			OpaqueEvidenceConstructedByClient     bool     `json:"opaqueEvidenceConstructedByClient"`
			OpaqueEvidenceParsedComparedOrOrdered bool     `json:"opaqueEvidenceParsedComparedOrOrdered"`
		} `json:"sdkContracts"`
		Console struct {
			FeatureOriented                 bool `json:"featureOriented"`
			ExactCapabilityGating           bool `json:"exactCapabilityGating"`
			IndexReview                     bool `json:"indexLifecycleRequiresExplicitReview"`
			MaintenanceReview               bool `json:"maintenanceRequiresExplicitReview"`
			CoverageEvidence                bool `json:"coverageEvidenceRendered"`
			TypedErrors                     bool `json:"typedStructuredErrorsRendered"`
			ExplainDistinguished            bool `json:"readOnlyExplainDistinguished"`
			RawVectorBytesExposed           bool `json:"rawVectorBytesExposedToTypeScript"`
			RawVectorBytesPersisted         bool `json:"rawVectorBytesPersistedInBrowser"`
			QueryTextPersisted              bool `json:"queryTextPersistedInBrowser"`
			ContinuationTokenExposed        bool `json:"continuationTokenExposed"`
			AuthorizationRevisionExposed    bool `json:"authorizationRevisionExposed"`
			ETagExposed                     bool `json:"etagExposed"`
			FingerprintExposed              bool `json:"fingerprintExposed"`
			ManifestDigestExposed           bool `json:"manifestDigestExposed"`
			LocalPathExposed                bool `json:"localPathExposed"`
			JavaScriptIntegersDecimalString bool `json:"javascriptVisibleIntegersAreDecimalStrings"`
		} `json:"consoleContracts"`
		Scenarios []struct {
			ID             string   `json:"id"`
			Name           string   `json:"name"`
			NonDestructive bool     `json:"nonDestructive"`
			Checks         []string `json:"checks"`
		} `json:"contractScenarios"`
		ExpectedErrors map[string]struct {
			Code             string `json:"code"`
			Reason           string `json:"reason"`
			RetryDisposition string `json:"retryDisposition"`
		} `json:"expectedErrors"`
		Recovery struct {
			ProviderCallsDuringApply          bool `json:"providerCallsDuringApply"`
			GraphScansDuringApply             bool `json:"graphScansDuringApply"`
			RemoteCatalogCallsDuringApply     bool `json:"remoteCatalogCallsDuringApply"`
			PhysicalIndexWorkDuringApply      bool `json:"physicalIndexWorkDuringApply"`
			CompactionDuringApply             bool `json:"compactionDuringApply"`
			PartialGenerationVisible          bool `json:"partialGenerationVisible"`
			PartialContinuationVisible        bool `json:"partialContinuationVisible"`
			DomainRevisionUsesRaftIndex       bool `json:"domainRevisionUsesRaftIndex"`
			ReplayConsumesRevision            bool `json:"replayConsumesRevision"`
			CurrentSecurityHistoricalReads    bool `json:"currentSecurityAppliedToHistoricalReads"`
			SnapshotRestorePreservesWatermark bool `json:"snapshotRestorePreservesCommittedWatermark"`
		} `json:"recovery"`
		Redaction struct {
			ForbiddenArtifactKeys            []string `json:"forbiddenArtifactKeys"`
			OpaqueValuesMayBeStoredNotParsed []string `json:"opaqueValuesMayBeStoredButNotParsed"`
		} `json:"redaction"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 5 retrieval fixture: %v", err)
	}
	if fixture.Phase != 5 || fixture.Tranche != "unified-index-exact-retrieval-clients" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 5 retrieval fixture identity")
	}
	expectedScenarios := []string{"SR-RETRIEVAL-INDEX-001", "SR-RETRIEVAL-EXECUTION-001", "SR-RETRIEVAL-RECOVERY-001", "SR-RETRIEVAL-CLIENTS-001"}
	if !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("phase 5 non-destructive scenario inventory drifted")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 7 {
			t.Fatalf("invalid phase 5 contract scenario: %+v", scenario)
		}
	}
	execution := fixture.Execution
	if execution.Driver != "mycel-lab phase5" || !execution.AllowlistedCommandsOnly || !execution.RequireCleanSupported || execution.CreatesClusterEnvironment || execution.UsesHostedProviderCredentials || !execution.RecordsSourceRevisions || !execution.RecordsImageProvenance || execution.ImageProvenanceWhenNoEnvironment != "not_applicable_no_environment_created" || !execution.RecordsOutputDigests || !execution.RecordsCompletedChecks || execution.BoundedOutputBytes != 262144 || !execution.RedactionFailsClosed || !execution.RedactsWorkspacePaths || !execution.DestructiveSeparateApproval || execution.DestructiveConfirmationFlag != "--confirm-destructive" {
		t.Fatal("phase 5 executable scenario contract drifted")
	}
	retrieval := fixture.Retrieval
	if !retrieval.ExactVectorOnly || !retrieval.AuthoritativeFloat32Scoring || retrieval.TypedVectorsInvokeInference || retrieval.NaturalLanguageProviderAttempts != 1 || !retrieval.PoliciesIndependent || retrieval.IndexOnlyWaits || retrieval.IndexOnlyFallsBack || !retrieval.WaitForIndexBounded || !retrieval.SnapshotCompleteRequiresAuthorizedCoverage || !retrieval.FineGrainedFallbackAuthorizedIDsFirst || !retrieval.ReadWriteRejectedBeforeEffects || !retrieval.ExplainSideEffectFree || !retrieval.CurrentSecurityRechecked || !retrieval.QueryVectorReuseExecutionLocalAndBound || retrieval.HNSWIncluded || retrieval.LexicalIncluded || retrieval.HybridIncluded || retrieval.SearchProfilesIncluded || retrieval.ReplacementGQLSearchIncluded {
		t.Fatal("phase 5 exact retrieval contract drifted")
	}
	index := fixture.Index
	if !index.LogicalAuthoritative || !index.VersionsAuthoritative || !index.GenerationsRebuildable || index.PhysicalArtifactsScoreAuthority || !index.ActivationAllPartitionsReady || !index.CorruptionQuarantined || !index.MaintenanceOutsideApply || !index.SharedMaintenanceAdmission || !index.PinnedGenerationsProtected {
		t.Fatal("phase 5 index contract drifted")
	}
	continuation := fixture.Continuation
	if continuation.DefaultLeaseSeconds != 120 || continuation.MaximumLeaseSeconds != 600 || continuation.MaximumStates != 4096 || continuation.MaximumStateBytes != 16*1024*1024 || continuation.MaximumTotalBytes != 128*1024*1024 || continuation.MaximumPublicPageSize != 10000 || !continuation.FixedSnapshot || !continuation.ServerSideState || !continuation.SurvivesRestart || !continuation.CorruptionQuarantined || continuation.TokenContainsQueryText || continuation.TokenContainsRawVector || !continuation.RepeatedTokenRejected {
		t.Fatal("phase 5 continuation contract drifted")
	}
	sdk := fixture.SDK
	if !reflect.DeepEqual(sdk.Languages, []string{"go", "rust"}) || !sdk.TypedVectorBuilder || !sdk.NaturalLanguageBuilder || !sdk.ExactFloat32 || !sdk.IndependentPolicyBuilder || !sdk.BoundedBudgetBuilder || !sdk.StructuredRetrieval || !sdk.StructuredLimit || !sdk.StructuredInference || !sdk.UnknownReasonsPreserved || !sdk.PaginationOmitsRepeatedSensitiveInput || !sdk.RepeatedPageTokenRejected || !sdk.IndexLifecycleUsesServerETag || !sdk.OperationWatchReconnect || !sdk.OperationCancellation || sdk.OpaqueEvidenceConstructedByClient || sdk.OpaqueEvidenceParsedComparedOrOrdered {
		t.Fatal("phase 5 SDK contract drifted")
	}
	console := fixture.Console
	if !console.FeatureOriented || !console.ExactCapabilityGating || !console.IndexReview || !console.MaintenanceReview || !console.CoverageEvidence || !console.TypedErrors || !console.ExplainDistinguished || console.RawVectorBytesExposed || console.RawVectorBytesPersisted || console.QueryTextPersisted || console.ContinuationTokenExposed || console.AuthorizationRevisionExposed || console.ETagExposed || console.FingerprintExposed || console.ManifestDigestExposed || console.LocalPathExposed || !console.JavaScriptIntegersDecimalString {
		t.Fatal("phase 5 Console contract drifted")
	}
	assertExpectedError(t, fixture.ExpectedErrors, "snapshotExpired", "FAILED_PRECONDITION", "SNAPSHOT_EXPIRED", "NEW_IDENTITY")
	assertExpectedError(t, fixture.ExpectedErrors, "cursorExpired", "FAILED_PRECONDITION", "CURSOR_EXPIRED", "NEW_IDENTITY")
	assertExpectedError(t, fixture.ExpectedErrors, "transactionLocalRetrieval", "FAILED_PRECONDITION", "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED", "AFTER_STATE_CHANGE")
	assertExpectedError(t, fixture.ExpectedErrors, "securityPopulationUnsupported", "FAILED_PRECONDITION", "SECURITY_POPULATION_UNSUPPORTED", "OPERATOR_ACTION")
	assertExpectedError(t, fixture.ExpectedErrors, "snapshotCoverageUnavailable", "FAILED_PRECONDITION", "INDEX_COVERAGE_UNAVAILABLE", "AFTER_STATE_CHANGE")
	recovery := fixture.Recovery
	if recovery.ProviderCallsDuringApply || recovery.GraphScansDuringApply || recovery.RemoteCatalogCallsDuringApply || recovery.PhysicalIndexWorkDuringApply || recovery.CompactionDuringApply || recovery.PartialGenerationVisible || recovery.PartialContinuationVisible || recovery.DomainRevisionUsesRaftIndex || recovery.ReplayConsumesRevision || !recovery.CurrentSecurityHistoricalReads || !recovery.SnapshotRestorePreservesWatermark {
		t.Fatal("phase 5 recovery contract drifted")
	}
	if len(fixture.Redaction.ForbiddenArtifactKeys) < 15 || !reflect.DeepEqual(fixture.Redaction.OpaqueValuesMayBeStoredNotParsed, []string{"authorizationRevision", "cursorToken", "pageToken", "revision", "operationId", "retrievalRequestId"}) {
		t.Fatalf("phase 5 redaction contract drifted: forbidden=%v opaque=%v", fixture.Redaction.ForbiddenArtifactKeys, fixture.Redaction.OpaqueValuesMayBeStoredNotParsed)
	}
}

func assertExpectedError(t *testing.T, errors map[string]struct {
	Code             string `json:"code"`
	Reason           string `json:"reason"`
	RetryDisposition string `json:"retryDisposition"`
}, key, code, reason, retry string) {
	t.Helper()
	value, ok := errors[key]
	if !ok || value.Code != code || value.Reason != reason || value.RetryDisposition != retry {
		t.Fatalf("expected error %s drifted: %+v", key, value)
	}
}
