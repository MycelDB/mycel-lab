package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase3ClientOperabilityContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-3-client-operability-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 3 client operability fixture: %v", err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Execution     struct {
			Driver                        string `json:"driver"`
			AllowlistedCommandsOnly       bool   `json:"allowlistedCommandsOnly"`
			RequireCleanSupported         bool   `json:"requireCleanSupported"`
			CreatesClusterEnvironment     bool   `json:"createsClusterEnvironment"`
			UsesHostedProviderCredentials bool   `json:"usesHostedProviderCredentials"`
			RecordsSourceRevisions        bool   `json:"recordsSourceRevisions"`
			RecordsOutputDigests          bool   `json:"recordsOutputDigests"`
			RecordsCompletedChecks        bool   `json:"recordsCompletedChecks"`
			RedactionFailsClosed          bool   `json:"redactionFailsClosed"`
		} `json:"executionContract"`
		Client struct {
			Languages                                     []string `json:"languages"`
			LifecycleTyped                                bool     `json:"lifecycleTyped"`
			PaginationPreservesOriginalRequest            bool     `json:"paginationPreservesOriginalRequest"`
			EtagOpaque                                    bool     `json:"etagOpaque"`
			DomainRevisionStringSafe                      bool     `json:"domainRevisionStringSafe"`
			AttemptAuthorizationRevisionOpaque            bool     `json:"attemptAuthorizationRevisionOpaque"`
			WatchCursorOpaqueExpiringReconnect            bool     `json:"watchCursorOpaqueExpiringAndReconnectable"`
			EffectiveCapabilitiesTyped                    bool     `json:"effectiveCapabilitiesTyped"`
			CredentialSecretWriteOnly                     bool     `json:"credentialSecretWriteOnly"`
			CredentialStatusAndDeletionTyped              bool     `json:"credentialStatusAndDeletionTyped"`
			CredentialMutationsFetchCurrentMetadata       bool     `json:"credentialMutationsFetchCurrentMetadata"`
			CatalogVersionLifecycleTyped                  bool     `json:"catalogVersionLifecycleTyped"`
			CatalogMutationsFetchCurrentMetadata          bool     `json:"catalogMutationsFetchCurrentMetadata"`
			ModelContractsInstalledFromExactServerVersion bool     `json:"modelContractsInstalledFromExactServerVersion"`
		} `json:"clientContracts"`
		Console struct {
			CapabilityGatedWrites                     bool `json:"capabilityGatedWrites"`
			ReplacementControlPlaneVisible            bool `json:"replacementControlPlaneVisible"`
			AttemptEvidenceSanitized                  bool `json:"attemptEvidenceSanitized"`
			UnresolvedClaimsVisible                   bool `json:"unresolvedClaimsVisible"`
			CredentialSecretClearedAfterSubmit        bool `json:"credentialSecretClearedAfterSubmit"`
			CredentialSecretClearedAfterCancel        bool `json:"credentialSecretClearedAfterCancel"`
			CredentialLifecycleRequiresExplicitReview bool `json:"credentialLifecycleRequiresExplicitReview"`
			SecretPersisted                           bool `json:"credentialSecretSerializedToPersistentState"`
			CredentialEvidenceExposed                 bool `json:"credentialEtagOrAuthorizationEvidenceExposed"`
			CatalogEvidenceExposed                    bool `json:"catalogEtagOrFingerprintExposed"`
			CatalogLifecycleRequiresExplicitReview    bool `json:"catalogLifecycleRequiresExplicitReview"`
			EtagClientConstructed                     bool `json:"etagClientConstructed"`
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
			ProviderCallsDuringApply        bool `json:"providerCallsDuringApply"`
			RemoteCatalogCallsDuringApply   bool `json:"remoteCatalogCallsDuringApply"`
			PartialStateVisible             bool `json:"partialStateVisible"`
			DomainRevisionUsesRaftIndex     bool `json:"domainRevisionUsesRaftIndex"`
			ReplayConsumesRevision          bool `json:"replayConsumesRevision"`
			WatchResumeAcrossLeaderFailover bool `json:"watchResumeAcrossLeaderFailover"`
			WatchResumeAcrossRestart        bool `json:"watchResumeAcrossRestart"`
			MigrationRestartIdempotent      bool `json:"migrationRestartIdempotent"`
		} `json:"recovery"`
		Redaction struct {
			ForbiddenArtifactKeys            []string `json:"forbiddenArtifactKeys"`
			OpaqueValuesMayBeStoredNotParsed []string `json:"opaqueValuesMayBeStoredButNotParsed"`
		} `json:"redaction"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 3 client operability fixture: %v", err)
	}
	if fixture.Phase != 3 || fixture.Tranche != "client-operability-recovery-migration" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 3 client operability fixture identity")
	}
	expectedScenarios := []string{"SR-CATALOG-001", "SR-CATALOG-RECOVERY-001", "SR-INFERENCE-MIGRATION-001", "SR-CLIENT-OPERABILITY-001"}
	if !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("phase 3 non-destructive scenario inventory drifted")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 5 {
			t.Fatalf("invalid phase 3 contract scenario: %+v", scenario)
		}
	}
	execution := fixture.Execution
	if execution.Driver != "mycel-lab phase3" || !execution.AllowlistedCommandsOnly || !execution.RequireCleanSupported || execution.CreatesClusterEnvironment || execution.UsesHostedProviderCredentials || !execution.RecordsSourceRevisions || !execution.RecordsOutputDigests || !execution.RecordsCompletedChecks || !execution.RedactionFailsClosed {
		t.Fatal("phase 3 executable scenario contract drifted")
	}
	client := fixture.Client
	if !reflect.DeepEqual(client.Languages, []string{"go", "rust"}) || !client.LifecycleTyped || !client.PaginationPreservesOriginalRequest || !client.EtagOpaque || !client.DomainRevisionStringSafe || !client.AttemptAuthorizationRevisionOpaque || !client.WatchCursorOpaqueExpiringReconnect || !client.EffectiveCapabilitiesTyped || !client.CredentialSecretWriteOnly || !client.CredentialStatusAndDeletionTyped || !client.CredentialMutationsFetchCurrentMetadata || !client.CatalogVersionLifecycleTyped || !client.CatalogMutationsFetchCurrentMetadata || !client.ModelContractsInstalledFromExactServerVersion {
		t.Fatal("SDK client operability contract drifted")
	}
	console := fixture.Console
	if !console.CapabilityGatedWrites || !console.ReplacementControlPlaneVisible || !console.AttemptEvidenceSanitized || !console.UnresolvedClaimsVisible || !console.CredentialSecretClearedAfterSubmit || !console.CredentialSecretClearedAfterCancel || !console.CredentialLifecycleRequiresExplicitReview || console.SecretPersisted || console.CredentialEvidenceExposed || console.CatalogEvidenceExposed || !console.CatalogLifecycleRequiresExplicitReview || console.EtagClientConstructed {
		t.Fatal("console safety contract drifted")
	}
	if expired := fixture.ExpectedErrors["expiredCursor"]; expired.Code != "FAILED_PRECONDITION" || expired.Reason != "SNAPSHOT_EXPIRED" || expired.RetryDisposition != "NEW_IDENTITY" {
		t.Fatal("expired cursor contract drifted")
	}
	if wrongScope := fixture.ExpectedErrors["wrongScopeCursor"]; wrongScope.Code != "INVALID_ARGUMENT" || wrongScope.RetryDisposition != "NEW_IDENTITY" {
		t.Fatal("wrong-scope cursor contract drifted")
	}
	recovery := fixture.Recovery
	if recovery.ProviderCallsDuringApply || recovery.RemoteCatalogCallsDuringApply || recovery.PartialStateVisible || recovery.DomainRevisionUsesRaftIndex || recovery.ReplayConsumesRevision || !recovery.WatchResumeAcrossLeaderFailover || !recovery.WatchResumeAcrossRestart || !recovery.MigrationRestartIdempotent {
		t.Fatal("phase 3 recovery contract drifted")
	}
	if !reflect.DeepEqual(fixture.Redaction.ForbiddenArtifactKeys, []string{"credentialSecret", "encryptedSecret", "providerBody", "prompt", "rawVector", "secretValue", "sourceText"}) || !reflect.DeepEqual(fixture.Redaction.OpaqueValuesMayBeStoredNotParsed, []string{"authorizationRevision", "cursorToken", "etag"}) {
		t.Fatal("phase 3 redaction contract drifted")
	}
}
