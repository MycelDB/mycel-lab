package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase3InferenceAttemptContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-3-inference-attempt-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 3 inference attempt contract fixture: %v", err)
	}
	var fixture struct {
		Phase         int    `json:"phase"`
		Tranche       string `json:"tranche"`
		Destructive   bool   `json:"destructive"`
		APIContractID string `json:"apiContractId"`
		Authority     struct {
			Scope                     string `json:"scope"`
			ConsensusGroup            string `json:"consensusGroup"`
			StateMachine              string `json:"stateMachine"`
			LinearizableReads         bool   `json:"linearizableReads"`
			ProviderCallsDuringApply  bool   `json:"providerCallsDuringApply"`
			PartitionCallsDuringApply bool   `json:"partitionCallsDuringApply"`
			RemoteCallsDuringApply    bool   `json:"remoteCatalogCallsDuringApply"`
		} `json:"authority"`
		AdmissionOrder []string `json:"admissionOrder"`
		Admission      struct {
			AtomicBudgetReservation                bool `json:"atomicBudgetReservation"`
			DeniedAttemptsConsumeNoProviderEffects bool `json:"deniedAttemptsConsumeNoProviderEffects"`
			IdempotentByAttemptID                  bool `json:"idempotentByAttemptId"`
			DuplicateProviderExecutionSuppressed   bool `json:"duplicateProviderExecutionSuppressed"`
			ExactVersionDependencies               bool `json:"exactVersionDependencies"`
			AuthorizationRevisionOpaque            bool `json:"authorizationRevisionOpaque"`
			CostWithoutPriceFailsClosed            bool `json:"costLimitWithoutPriceAuthorityFailsClosed"`
		} `json:"admission"`
		Pricing struct {
			ImmutableVersionedDefinitions     bool `json:"immutableVersionedDefinitions"`
			ExactCapabilityVersionBindings    bool `json:"exactCapabilityVersionBindings"`
			IntegerCurrencyMicros             bool `json:"integerCurrencyMicros"`
			TokenRatesRoundUp                 bool `json:"tokenRatesRoundUp"`
			AdmissionReservesEstimatedCost    bool `json:"admissionReservesEstimatedCost"`
			KnownUsageReplacesReservedCost    bool `json:"knownUsageReplacesReservedCost"`
			UnknownUsageRetainsReservedCost   bool `json:"unknownUsageRetainsReservedCost"`
			ReferencedVersionsFenceRetirement bool `json:"referencedVersionsFenceRetirement"`
		} `json:"pricing"`
		TransitionalAdapters struct {
			ExactManagedProfileVersionSelectsAuthority      bool `json:"exactManagedProfileVersionSelectsAuthority"`
			SemanticManagedProfilesBypassLegacyBudgetScopes bool `json:"semanticManagedProfilesBypassLegacyBudgetScopes"`
			LegacyProjectionsAreNonAuthoritative            bool `json:"legacyPolicyAndUsageProjectionsAreNonAuthoritative"`
		} `json:"transitionalAdapters"`
		ProviderStart struct {
			DurableFenceRequired            bool `json:"durableFenceRequired"`
			AuthorizationRechecked          bool `json:"authorizationRechecked"`
			CredentialRechecked             bool `json:"credentialRechecked"`
			SecretDecryptedAfterFence       bool `json:"secretDecryptedAfterFence"`
			SecretErasedFromAttemptEvidence bool `json:"secretErasedFromAttemptEvidence"`
		} `json:"providerStart"`
		TerminalAccounting struct {
			KnownUsageReplacesReservation          bool `json:"knownUsageReplacesReservation"`
			UnknownUsageChargesReservedTokens      bool `json:"unknownUsageChargesReservedTokens"`
			UnknownDurationChargesReservedDuration bool `json:"unknownDurationChargesReservedDuration"`
			UnknownCostChargesReservedCost         bool `json:"unknownCostChargesReservedCost"`
			AmbiguousAttemptsRemainCharged         bool `json:"ambiguousAttemptsRemainCharged"`
			ReservationOverrunFailsClosed          bool `json:"reservationOverrunFailsClosed"`
		} `json:"terminalAccounting"`
		States   []string `json:"states"`
		Evidence struct {
			AppendOnlyEvents          bool     `json:"appendOnlyEvents"`
			OpaqueExpiringWatchCursor bool     `json:"opaqueExpiringWatchCursor"`
			SnapshotAndReplay         bool     `json:"snapshotAndReplay"`
			CorruptionFailsClosed     bool     `json:"corruptionFailsClosed"`
			ForbiddenFields           []string `json:"forbiddenFields"`
		} `json:"evidence"`
		FaultBoundaries []string `json:"faultBoundaries"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 3 inference attempt contract fixture: %v", err)
	}
	if fixture.Phase != 3 || fixture.Tranche != "authoritative-inference-attempt-admission" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 3 inference attempt fixture identity")
	}
	authority := fixture.Authority
	if authority.Scope != "dbms" || authority.ConsensusGroup != "system" || authority.StateMachine != "inference.control-plane" || !authority.LinearizableReads || authority.ProviderCallsDuringApply || authority.PartitionCallsDuringApply || authority.RemoteCallsDuringApply {
		t.Fatal("inference attempt authority boundary drifted")
	}
	if !reflect.DeepEqual(fixture.AdmissionOrder, []string{"profile_version", "route_contracts", "credential_grant", "authorization_policies", "authoritative_price_definition", "budget_reservation", "provider_start_fence", "credential_secret_resolution", "provider_access"}) {
		t.Fatal("inference attempt admission order drifted")
	}
	admission := fixture.Admission
	if !admission.AtomicBudgetReservation || !admission.DeniedAttemptsConsumeNoProviderEffects || !admission.IdempotentByAttemptID || !admission.DuplicateProviderExecutionSuppressed || !admission.ExactVersionDependencies || !admission.AuthorizationRevisionOpaque || !admission.CostWithoutPriceFailsClosed {
		t.Fatal("inference attempt admission guarantees drifted")
	}
	pricing := fixture.Pricing
	if !pricing.ImmutableVersionedDefinitions || !pricing.ExactCapabilityVersionBindings || !pricing.IntegerCurrencyMicros || !pricing.TokenRatesRoundUp || !pricing.AdmissionReservesEstimatedCost || !pricing.KnownUsageReplacesReservedCost || !pricing.UnknownUsageRetainsReservedCost || !pricing.ReferencedVersionsFenceRetirement {
		t.Fatal("authoritative inference pricing contract drifted")
	}
	adapters := fixture.TransitionalAdapters
	if !adapters.ExactManagedProfileVersionSelectsAuthority || !adapters.SemanticManagedProfilesBypassLegacyBudgetScopes || !adapters.LegacyProjectionsAreNonAuthoritative {
		t.Fatal("managed inference transitional adapter contract drifted")
	}
	providerStart := fixture.ProviderStart
	if !providerStart.DurableFenceRequired || !providerStart.AuthorizationRechecked || !providerStart.CredentialRechecked || !providerStart.SecretDecryptedAfterFence || !providerStart.SecretErasedFromAttemptEvidence {
		t.Fatal("provider-start fencing contract drifted")
	}
	accounting := fixture.TerminalAccounting
	if !accounting.KnownUsageReplacesReservation || !accounting.UnknownUsageChargesReservedTokens || !accounting.UnknownDurationChargesReservedDuration || !accounting.UnknownCostChargesReservedCost || !accounting.AmbiguousAttemptsRemainCharged || !accounting.ReservationOverrunFailsClosed {
		t.Fatal("conservative terminal accounting contract drifted")
	}
	if !reflect.DeepEqual(fixture.States, []string{"ADMITTED", "BUDGET_RESERVED", "PROVIDER_STARTED", "SUCCEEDED", "FAILED", "CANCELLED", "AMBIGUOUS", "DENIED"}) {
		t.Fatal("inference attempt lifecycle drifted")
	}
	evidence := fixture.Evidence
	if !evidence.AppendOnlyEvents || !evidence.OpaqueExpiringWatchCursor || !evidence.SnapshotAndReplay || !evidence.CorruptionFailsClosed || !reflect.DeepEqual(evidence.ForbiddenFields, []string{"credentialSecret", "encryptedSecret", "providerBody", "prompt", "sourceText", "rawVector"}) {
		t.Fatal("sanitized inference attempt evidence contract drifted")
	}
	if !reflect.DeepEqual(fixture.FaultBoundaries, []string{"attempt_reserve", "provider_start_fence", "attempt_terminal"}) {
		t.Fatal("inference attempt fault boundary contract drifted")
	}
}
