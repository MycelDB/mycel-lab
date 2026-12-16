package env

import (
	"context"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

func TestProcessCrashReceiptRequiresVerifiedSIGKILLAndReplacement(t *testing.T) {
	signal := time.Now()
	good := ProcessCrashReceipt{
		Ordinal: 1, OriginalGeneration: 2, ReplacementGeneration: 3, ExitSignal: processowner.HardKill,
		SignalDispatchedAt: signal, OriginalReapedAt: signal.Add(time.Millisecond),
		ReplacementReadyAt: signal.Add(time.Second), RetainedDataAndListeners: true,
	}
	if !good.Verified() {
		t.Fatal("refused verified second crash of a voter")
	}
	for _, alter := range []func(*ProcessCrashReceipt){
		func(r *ProcessCrashReceipt) { r.ExitSignal = processowner.Term },
		func(r *ProcessCrashReceipt) { r.OriginalReapedAt = time.Time{} },
		func(r *ProcessCrashReceipt) { r.SignalDispatchedAt = time.Time{} },
		func(r *ProcessCrashReceipt) { r.ReplacementReadyAt = time.Time{} },
		func(r *ProcessCrashReceipt) { r.ReplacementGeneration++ },
		func(r *ProcessCrashReceipt) { r.RetainedDataAndListeners = false },
	} {
		receipt := good
		alter(&receipt)
		if receipt.Verified() {
			t.Fatalf("accepted incomplete receipt: %+v", receipt)
		}
	}
}

func TestProcessCrashRequiresStrictApplicationReadiness(t *testing.T) {
	if !processCrashApplicationReady(&adminv1.ClusterReadiness{ClientReady: true, ReadReady: true, WriteReady: true}) {
		t.Fatal("refused a fully application-ready voter")
	}
	for _, readiness := range []*adminv1.ClusterReadiness{
		nil,
		{ClientReady: true},
		{ReadReady: true, WriteReady: true},
		{ClientReady: true, WriteReady: true},
		{ClientReady: true, ReadReady: true},
		{ClientReady: true, ReadReady: true, WriteReady: true, ReadinessBlockers: []string{"test-blocker"}},
	} {
		if processCrashApplicationReady(readiness) {
			t.Fatalf("accepted an unready voter: %v", readiness)
		}
	}
}

func TestProcessCrashRefusesUnownedOrUnreadyAllocation(t *testing.T) {
	d := &ProcessDriver{confirmed: true, crashEnabled: true, raft: spec.RaftSpec{NodeCount: 3, ReplicaFactor: 3, PartitionCount: 1}}
	for _, h := range []Environment{{Driver: d.Name()}, {Driver: d.Name(), processOwner: d}} {
		r, err := d.CrashDaemon(context.Background(), h, 0, 1, 1, func() { t.Fatal("unowned or unready crash callback") })
		if err == nil || !r.SignalDispatchedAt.IsZero() || r.Verified() {
			t.Fatalf("refusal did not fail closed: %+v %v", r, err)
		}
	}
}
