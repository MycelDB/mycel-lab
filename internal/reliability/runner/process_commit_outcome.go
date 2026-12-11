package runner

import (
	"context"
	"errors"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

// Up to 32 single-attempt, four-second lookups plus time for accounting and
// the report. This is a post-workload budget, not a write or recovery timeout.
const processCommitOutcomeStageTimeout = actors.ProcessCommitOutcomeLookupBudget + 4*time.Second

func readProcessCommitOutcomes(ctx context.Context, sink *artifacts.Sink, evidence *actors.ProcessCommitOutcomeEvidence, resources provision.ScenarioResources, endpoints []string) (actors.ProcessCommitOutcomeReport, error) {
	return writeCrashCommitOutcomeReport(ctx, sink, "diagnostics/process-commit-outcome.json", func(probeCtx context.Context) (actors.ProcessCommitOutcomeReport, bool) {
		return evidence.Probe(probeCtx, provision.AssignmentMap(resources), endpoints)
	})
}

func writeCrashCommitOutcomeReport(ctx context.Context, sink *artifacts.Sink, path string,
	probe func(context.Context) (actors.ProcessCommitOutcomeReport, bool),
) (actors.ProcessCommitOutcomeReport, error) {
	probeCtx, cancel := context.WithTimeout(ctx, processCommitOutcomeStageTimeout-time.Second)
	defer cancel()
	report, ok := probe(probeCtx)
	if !ok {
		return report, errors.New("crash commit outcome evidence could not be drained")
	}
	_, err := sink.WriteJSON(path, report)
	return report, err
}

// Frozen after actor shutdown, separate from the recorder's acknowledgements
// and live progress. Both final oracles consume the same receipt-backed view.
type processCrashResolution struct {
	confirmed         []oracle.Transaction
	expectedByActor   map[string]graphCounts
	unresolvedByActor map[string]graphCounts
	unresolved        int
}

func (r *runRecorder) reconcileProcessCommitOutcomes(refs []actors.ProcessCommitRef) (*processCrashResolution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := &processCrashResolution{
		expectedByActor:   cloneGraphCountsMap(r.expectedByActor),
		unresolvedByActor: cloneGraphCountsMap(r.unresolvedByActor),
		unresolved:        r.unresolvedGraphCommits,
	}
	if len(refs) == 0 {
		return out, nil
	}
	if out.expectedByActor == nil {
		out.expectedByActor = make(map[string]graphCounts)
	}
	if len(refs) > len(r.processAmbiguousWrites) || len(refs) > out.unresolved {
		return nil, errors.New("crash commit confirmations exceed recorded ambiguous writes")
	}
	type attempt struct {
		actor    string
		sequence int64
	}
	seen := make(map[attempt]struct{}, len(r.acknowledged)+len(refs))
	for _, tx := range r.acknowledged {
		seen[attempt{tx.ActorID, tx.Sequence}] = struct{}{}
	}
	for _, ref := range refs {
		tx, ok := r.processAmbiguousWrites[ref]
		// The crash fixtures admit only one createNode per transaction.
		// Its original node ID/properties/payload are independently checked by
		// the inventory. Never infer an operation from a receipt or count.
		if !ok || tx.Acknowledged || len(tx.Operations) != 1 || tx.Operations[0].Type != oracle.OperationCreateNode {
			return nil, errors.New("crash commit receipt lacks a unique recorded create-node attempt")
		}
		key := attempt{tx.ActorID, tx.Sequence}
		if _, duplicate := seen[key]; duplicate {
			return nil, errors.New("crash commit receipt overlaps recorded write evidence")
		}
		seen[key] = struct{}{}
		current := out.unresolvedByActor[tx.ActorID]
		if current.Nodes < 1 {
			return nil, errors.New("crash commit receipt lacks corresponding unresolved count")
		}
		updated, err := checkedAddGraphCounts(out.expectedByActor[tx.ActorID], graphCounts{Nodes: 1})
		if err != nil {
			return nil, err
		}
		out.expectedByActor[tx.ActorID] = updated
		current.Nodes--
		if current == (graphCounts{}) {
			delete(out.unresolvedByActor, tx.ActorID)
		} else {
			out.unresolvedByActor[tx.ActorID] = current
		}
		out.unresolved--
		out.confirmed = append(out.confirmed, tx)
	}
	return out, nil
}
