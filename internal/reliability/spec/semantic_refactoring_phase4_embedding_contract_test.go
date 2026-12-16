package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase4EmbeddingContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-4-embedding-sets-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 4 embedding fixture: %v", err)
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
			DestructiveSeparateApproval      bool   `json:"destructiveRunsRequireSeparateApproval"`
			DestructiveConfirmationFlag      string `json:"destructiveConfirmationFlag"`
		} `json:"executionContract"`
		SDK struct {
			Languages                         []string `json:"languages"`
			ExactLittleEndianFloat32          bool     `json:"exactLittleEndianFloat32"`
			CheckedFloat64Convenience         bool     `json:"checkedFloat64Convenience"`
			StableBatchIdentityAndDigest      bool     `json:"stableBatchIdentityAndDigest"`
			ResumableBoundedUpload            bool     `json:"resumableBoundedUpload"`
			ValidatedExportStream             bool     `json:"validatedExportStream"`
			PaginationPreservesOriginal       bool     `json:"paginationPreservesOriginalRequest"`
			RepeatedPageTokenRejected         bool     `json:"repeatedPageTokenRejected"`
			RepeatedCursorRejected            bool     `json:"repeatedCursorRejected"`
			OpaqueEvidenceConstructedByClient bool     `json:"opaqueEvidenceConstructedByClient"`
			OpaqueEvidenceParsedCompared      bool     `json:"opaqueEvidenceParsedComparedOrOrdered"`
			ObsoletePublicationTyped          bool     `json:"obsoletePublicationTyped"`
			SourcePreconditionFailureTyped    bool     `json:"sourcePreconditionFailureTyped"`
		} `json:"sdkContracts"`
		Console struct {
			FeatureOriented                 bool `json:"featureOriented"`
			PublishReview                   bool `json:"publishRequiresExplicitReview"`
			AbortReview                     bool `json:"abortRequiresExplicitReview"`
			DeleteReview                    bool `json:"deleteRequiresExplicitReview"`
			RawVectorBytesExposed           bool `json:"rawVectorBytesExposedToTypeScript"`
			RawVectorBytesPersisted         bool `json:"rawVectorBytesPersistedInBrowser"`
			RevisionTokenExposed            bool `json:"opaqueRevisionTokenExposed"`
			PublicationTokenExposed         bool `json:"publicationTokenExposed"`
			SourceSnapshotTokenExposed      bool `json:"sourceSnapshotTokenExposed"`
			StructuralFingerprintExposed    bool `json:"structuralFingerprintExposed"`
			PhysicalVectorLocationExposed   bool `json:"physicalVectorLocationExposed"`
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
			ProviderCallsDuringApply         bool `json:"providerCallsDuringApply"`
			GraphScansDuringApply            bool `json:"graphScansDuringApply"`
			PhysicalIndexWorkDuringApply     bool `json:"physicalIndexWorkDuringApply"`
			PartialPreparedVectorsVisible    bool `json:"partialPreparedVectorsVisible"`
			DomainRevisionUsesRaftIndex      bool `json:"domainRevisionUsesRaftIndex"`
			ReplayConsumesRevision           bool `json:"replayConsumesRevision"`
			SnapshotInstallBoundedMemory     bool `json:"snapshotInstallBoundedMemory"`
			SnapshotResumeVerifiedBoundaries bool `json:"snapshotResumeVerifiedBoundariesOnly"`
			CurrentSecurityHistoricalReads   bool `json:"currentSecurityAppliedToHistoricalReads"`
			LegacyKembseg2Replacement        bool `json:"legacyKembseg2InterpretedAsReplacement"`
		} `json:"recovery"`
		Redaction struct {
			ForbiddenArtifactKeys            []string `json:"forbiddenArtifactKeys"`
			OpaqueValuesMayBeStoredNotParsed []string `json:"opaqueValuesMayBeStoredButNotParsed"`
		} `json:"redaction"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 4 embedding fixture: %v", err)
	}
	if fixture.Phase != 4 || fixture.Tranche != "embedding-sets-authoritative-vector-storage" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 4 embedding fixture identity")
	}
	expectedScenarios := []string{"SR-EMBEDDING-LIFECYCLE-001", "SR-EMBEDDING-RECOVERY-001", "SR-EMBEDDING-SNAPSHOT-001", "SR-EMBEDDING-CLIENTS-001"}
	if !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("phase 4 non-destructive scenario inventory drifted")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 5 {
			t.Fatalf("invalid phase 4 contract scenario: %+v", scenario)
		}
	}
	execution := fixture.Execution
	if execution.Driver != "mycel-lab phase4" || !execution.AllowlistedCommandsOnly || !execution.RequireCleanSupported || execution.CreatesClusterEnvironment || execution.UsesHostedProviderCredentials || !execution.RecordsSourceRevisions || !execution.RecordsImageProvenance || execution.ImageProvenanceWhenNoEnvironment != "not_applicable_no_environment_created" || !execution.RecordsOutputDigests || !execution.RecordsCompletedChecks || execution.BoundedOutputBytes != 262144 || !execution.RedactionFailsClosed || !execution.DestructiveSeparateApproval || execution.DestructiveConfirmationFlag != "--confirm-destructive" {
		t.Fatal("phase 4 executable scenario contract drifted")
	}
	sdk := fixture.SDK
	if !reflect.DeepEqual(sdk.Languages, []string{"go", "rust"}) || !sdk.ExactLittleEndianFloat32 || !sdk.CheckedFloat64Convenience || !sdk.StableBatchIdentityAndDigest || !sdk.ResumableBoundedUpload || !sdk.ValidatedExportStream || !sdk.PaginationPreservesOriginal || !sdk.RepeatedPageTokenRejected || !sdk.RepeatedCursorRejected || sdk.OpaqueEvidenceConstructedByClient || sdk.OpaqueEvidenceParsedCompared || !sdk.ObsoletePublicationTyped || !sdk.SourcePreconditionFailureTyped {
		t.Fatal("phase 4 SDK contract drifted")
	}
	console := fixture.Console
	if !console.FeatureOriented || !console.PublishReview || !console.AbortReview || !console.DeleteReview || console.RawVectorBytesExposed || console.RawVectorBytesPersisted || console.RevisionTokenExposed || console.PublicationTokenExposed || console.SourceSnapshotTokenExposed || console.StructuralFingerprintExposed || console.PhysicalVectorLocationExposed || !console.JavaScriptIntegersDecimalString {
		t.Fatal("phase 4 Console safety contract drifted")
	}
	if source := fixture.ExpectedErrors["sourceStale"]; source.Code != "ABORTED" || source.Reason != "SOURCE_PRECONDITION_FAILED" || source.RetryDisposition != "NEW_IDENTITY" {
		t.Fatal("source-stale error contract drifted")
	}
	if obsolete := fixture.ExpectedErrors["obsoletePublication"]; obsolete.Code != "FAILED_PRECONDITION" || obsolete.Reason != "OBSOLETE_PUBLICATION" || obsolete.RetryDisposition != "NEW_IDENTITY" {
		t.Fatal("obsolete-publication error contract drifted")
	}
	recovery := fixture.Recovery
	if recovery.ProviderCallsDuringApply || recovery.GraphScansDuringApply || recovery.PhysicalIndexWorkDuringApply || recovery.PartialPreparedVectorsVisible || recovery.DomainRevisionUsesRaftIndex || recovery.ReplayConsumesRevision || !recovery.SnapshotInstallBoundedMemory || !recovery.SnapshotResumeVerifiedBoundaries || !recovery.CurrentSecurityHistoricalReads || recovery.LegacyKembseg2Replacement {
		t.Fatal("phase 4 recovery contract drifted")
	}
	if !reflect.DeepEqual(fixture.Redaction.ForbiddenArtifactKeys, []string{"credentialSecret", "encryptedSecret", "providerBody", "prompt", "rawVector", "secretValue", "sourceText", "sourceValue", "vectorFloat32Le", "publicationToken", "sourceSnapshotToken"}) || !reflect.DeepEqual(fixture.Redaction.OpaqueValuesMayBeStoredNotParsed, []string{"authorizationRevision", "cursorToken", "pageToken", "revisionToken", "workEpoch"}) {
		t.Fatal("phase 4 redaction contract drifted")
	}
}
