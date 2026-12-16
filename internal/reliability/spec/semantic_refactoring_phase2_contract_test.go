package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestSemanticRefactoringPhase2ContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-2-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 2 contract fixture: %v", err)
	}
	var fixture struct {
		Phase          int    `json:"phase"`
		Destructive    bool   `json:"destructive"`
		APIContractID  string `json:"apiContractId"`
		DomainRevision struct {
			Revision  string `json:"revision"`
			RaftIndex any    `json:"raftIndex"`
		} `json:"domainRevision"`
		ReadContexts []struct {
			Selector string `json:"selector"`
		} `json:"readContexts"`
		StableFieldIdentity struct {
			FieldID           string   `json:"fieldId"`
			CurrentName       string   `json:"currentName"`
			PreviousNames     []string `json:"previousNames"`
			IdentityPreserved bool     `json:"identityPreserved"`
		} `json:"stableFieldIdentity"`
		PinnedMVCC struct {
			Revision                      string `json:"revision"`
			EntityRevision                string `json:"entityRevision"`
			DataRevision                  string `json:"dataRevision"`
			OrdinaryDeleteVisibleAtDelete bool   `json:"ordinaryDeleteVisibleAtDelete"`
		} `json:"pinnedMvcc"`
		DependencyInvalidation struct {
			Targets                []string `json:"targets"`
			Transitive             bool     `json:"transitive"`
			AtomicWithSourceCommit bool     `json:"atomicWithSourceCommit"`
		} `json:"dependencyInvalidation"`
		SecurityEvidence struct {
			ClientMayParse bool `json:"clientMayParse"`
			ClientMayOrder bool `json:"clientMayOrder"`
		} `json:"securityEvidence"`
		SecurityOverlay struct {
			InvalidationOverridesPinnedSnapshots bool `json:"invalidationOverridesPinnedSnapshots"`
			ErasureOverridesPinnedSnapshots      bool `json:"erasureOverridesPinnedSnapshots"`
			ErasureMayBeCleared                  bool `json:"erasureMayBeCleared"`
			DerivedRepresentationsBecomeInvalid  bool `json:"derivedRepresentationsBecomeInvalid"`
			RevisionApplyIsReplayStable          bool `json:"revisionApplyIsReplayStable"`
		} `json:"securityOverlay"`
		Retention struct {
			ReadOnlySnapshotLeaseSeconds int    `json:"readOnlySnapshotLeaseSeconds"`
			ExpiredReason                string `json:"expiredReason"`
			RetryDisposition             string `json:"retryDisposition"`
		} `json:"retention"`
		TransactionLocalRetrieval struct {
			Code             string   `json:"code"`
			Domain           string   `json:"domain"`
			Reason           string   `json:"reason"`
			RetryDisposition string   `json:"retryDisposition"`
			MustPrecede      []string `json:"mustPrecede"`
		} `json:"transactionLocalRetrieval"`
		ForbiddenServices []string `json:"forbiddenServices"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 2 contract fixture: %v", err)
	}
	if fixture.Phase != 2 || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 2 compatibility fixture")
	}
	if fixture.DomainRevision.Revision != "18446744073709551615" || fixture.DomainRevision.RaftIndex != nil {
		t.Fatal("domain revisions must be string-safe and must not expose Raft indexes")
	}
	wantSelectors := []string{"latest", "exactRevision", "minimumRevision", "readOnlyTransactionId"}
	if len(fixture.ReadContexts) != len(wantSelectors) {
		t.Fatalf("read context count=%d, want %d", len(fixture.ReadContexts), len(wantSelectors))
	}
	for index, want := range wantSelectors {
		if fixture.ReadContexts[index].Selector != want {
			t.Fatalf("read context %d=%q, want %q", index, fixture.ReadContexts[index].Selector, want)
		}
	}
	if fixture.StableFieldIdentity.FieldID == "" || fixture.StableFieldIdentity.CurrentName != "headline" || len(fixture.StableFieldIdentity.PreviousNames) != 1 || !fixture.StableFieldIdentity.IdentityPreserved {
		t.Fatal("stable field rename identity contract drifted")
	}
	if fixture.PinnedMVCC.Revision != "41" || fixture.PinnedMVCC.EntityRevision != "39" || fixture.PinnedMVCC.DataRevision != "40" || fixture.PinnedMVCC.OrdinaryDeleteVisibleAtDelete {
		t.Fatal("pinned MVCC contract drifted")
	}
	if len(fixture.DependencyInvalidation.Targets) != 2 || !fixture.DependencyInvalidation.Transitive || !fixture.DependencyInvalidation.AtomicWithSourceCommit {
		t.Fatal("dependency invalidation contract drifted")
	}
	if fixture.SecurityEvidence.ClientMayParse || fixture.SecurityEvidence.ClientMayOrder {
		t.Fatal("authorization evidence must remain opaque")
	}
	security := fixture.SecurityOverlay
	if !security.InvalidationOverridesPinnedSnapshots || !security.ErasureOverridesPinnedSnapshots || security.ErasureMayBeCleared || !security.DerivedRepresentationsBecomeInvalid || !security.RevisionApplyIsReplayStable {
		t.Fatal("current security overlay contract drifted")
	}
	if fixture.Retention.ReadOnlySnapshotLeaseSeconds != 120 || fixture.Retention.ExpiredReason != "SNAPSHOT_EXPIRED" || fixture.Retention.RetryDisposition != "RETRY_DISPOSITION_NEW_IDENTITY" {
		t.Fatal("snapshot retention contract drifted")
	}
	rejection := fixture.TransactionLocalRetrieval
	if rejection.Code != "FAILED_PRECONDITION" || rejection.Domain != "myceldb.io" || rejection.Reason != "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED" || rejection.RetryDisposition != "RETRY_DISPOSITION_AFTER_STATE_CHANGE" {
		t.Fatal("transaction-local retrieval rejection contract drifted")
	}
	if len(rejection.MustPrecede) != 4 {
		t.Fatal("retrieval rejection must precede index, provider, budget, and mutation effects")
	}
	if len(fixture.ForbiddenServices) != 2 || fixture.ForbiddenServices[0] != "DerivedDataService" || fixture.ForbiddenServices[1] != "RetrievalService" {
		t.Fatal("phase 2 service boundary drifted")
	}
}
