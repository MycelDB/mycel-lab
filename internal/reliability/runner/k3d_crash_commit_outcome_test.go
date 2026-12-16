package runner

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestK3DCrashFinalOracleReconcilesOnlyReceiptBackedWrites(t *testing.T) {
	for _, tc := range []struct {
		name, want          string
		confirmed, verified bool
	}{
		{"receipt-and-exact-graph", "", true, true},
		{"receipt-wrong-payload", "differ from expected writes", true, false},
		{"receipt-missing-record", "count", true, false},
		{"unknown-matching-observed-count", "unresolved graph commits=1", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			scenario := resolveProcessSmoke(t, "k3d-daemon-crash-smoke")
			profile, err := actors.GraphProfileFromBehavior(scenario.ActorGroups[0].Profile.Behavior)
			if err != nil {
				t.Fatal(err)
			}
			redactor := provider.NewRedactor(nil)
			sink, err := artifacts.NewSanitizedSink(t.TempDir(), redactor)
			if err != nil {
				t.Fatal(err)
			}
			r := &runRecorder{sink: sink.Scoped(), crashRouteByActor: map[string]int{}, processCommitOutcomes: &actors.ProcessCommitOutcomeEvidence{}}
			var resources provision.ScenarioResources
			var routes []string
			var fixtures []*processFinalAuthFixture
			for ordinal := range 3 {
				f, tx := newProcessFinalAuthFixture(t, ordinal, profile.Transaction.DataModel.NodePayloadBytes, "", false)
				a := f.assignment
				fixtures = append(fixtures, f)
				resources.Assignments = append(resources.Assignments, a)
				routes = append(routes, a.DaemonAddr)
				r.crashRouteByActor[a.ActorID] = ordinal
				if err := r.RecordActorEvent(ctx, actors.ActorEvent{Type: "graph-transaction-acknowledged", ActorID: a.ActorID, Sequence: tx.Sequence, Transaction: tx}); err != nil {
					t.Fatal(err)
				}
			}
			f := fixtures[1]
			original := crashReadbackTx(f.assignment.ActorID, "fixture-ambiguous-node", 2, false)
			event := actors.ActorEvent{Type: "graph-transaction-commit-unresolved", ActorID: original.ActorID, Sequence: original.Sequence,
				Transaction: original, Payload: map[string]any{"transactionId": "fixture-original-transaction", "idempotencyKey": "fixture-original-key"}}
			ref, ok := actors.ProcessCommitRefFromEvent(event)
			if !ok {
				t.Fatal("invalid original write fixture")
			}
			if err := r.RecordActorEvent(ctx, event); err != nil {
				t.Fatal(err)
			}
			r.Disable()
			if tc.name != "receipt-missing-record" {
				props, err := structpb.NewStruct(original.Operations[0].Properties)
				if err != nil {
					t.Fatal(err)
				}
				content := actors.GraphNodePayloadText(original.ActorID, original.Sequence, profile.Transaction.DataModel.NodePayloadBytes)
				if tc.name == "receipt-wrong-payload" {
					content = "fixture different contents"
				}
				f.additional.Store(&clientv1.Node{NodeId: original.Operations[0].NodeID, DomainId: f.assignment.DomainID, Labels: []string{"Note"},
					Properties: props, Payload: graphText(content)})
			}
			var confirmed []actors.ProcessCommitRef
			if tc.confirmed {
				confirmed = append(confirmed, ref)
			}
			resolution, err := r.reconcileProcessCommitOutcomes(confirmed)
			if err != nil {
				t.Fatal(err)
			}
			err = writeK3DCrashFinalOracle(ctx, sink, scenario, resources, r, resolution, routes, redactor.AddSecrets)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("oracle error %v, want %q", err, tc.want)
			}
			if len(r.acknowledged) != 3 || r.unresolvedGraphCommits != 1 || r.expectedByActor[original.ActorID].Nodes != 1 {
				t.Fatal("reconciliation altered recorded workload evidence")
			}
			for i, file := range []string{"oracle/final-report.json", "oracle/k3d-crash-graph.json"} {
				encoded, err := os.ReadFile(filepath.Join(sink.Root(), file))
				if err != nil {
					t.Fatal(err)
				}
				var report struct {
					AcknowledgedTransactions int  `json:"acknowledgedTransactions"`
					AcknowledgedWrites       int  `json:"acknowledgedWrites"`
					ReceiptConfirmedCommits  int  `json:"receiptConfirmedCommits"`
					Unresolved               int  `json:"unresolvedGraphCommits"`
					Verified                 bool `json:"verified"`
				}
				if err := json.Unmarshal(encoded, &report); err != nil {
					t.Fatal(err)
				}
				if report.AcknowledgedTransactions+report.AcknowledgedWrites != 3 || report.ReceiptConfirmedCommits != len(confirmed) ||
					report.Unresolved != 1-len(confirmed) || (i == 1 && report.Verified != tc.verified) {
					t.Fatalf("%s did not preserve distinct ack/receipt/unknown counts: %+v", file, report)
				}
				if strings.Contains(string(encoded), original.Operations[0].NodeID) || strings.Contains(string(encoded), "fixture-original-key") {
					t.Fatal("oracle report exposed an exact write identifier")
				}
			}
			if !tc.confirmed {
				for _, f := range fixtures {
					if f.inventory.Load() != 0 {
						t.Fatal("read exact inventory despite unresolved write")
					}
				}
			}
		})
	}
}

func TestK3DCommitOutcomeAccountingFailsClosed(t *testing.T) {
	var resources provision.ScenarioResources
	var routes []string
	r := &runRecorder{crashRouteByActor: map[string]int{}, processCommitOutcomes: &actors.ProcessCommitOutcomeEvidence{}, unresolvedGraphCommits: 1}
	for ordinal := range 3 {
		f, _ := newProcessFinalAuthFixture(t, ordinal, 0, "", false)
		resources.Assignments = append(resources.Assignments, f.assignment)
		routes = append(routes, f.assignment.DaemonAddr)
		r.crashRouteByActor[f.assignment.ActorID] = ordinal
	}
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if report, err := readK3DCrashCommitOutcomes(context.Background(), sink, r, resources, routes, nil); err == nil ||
		!strings.Contains(err.Error(), "account for every recorded ambiguous write") || report.CommittedMatches != 0 {
		t.Fatalf("lost attempt was not rejected: %+v, %v", report, err)
	}
	if _, err := os.Stat(filepath.Join(sink.Root(), "diagnostics/k3d-commit-outcome.json")); err != nil {
		t.Fatal("outcome evidence must survive accounting failure", err)
	}
}
