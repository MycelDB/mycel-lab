package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/events"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

type crashScenario struct {
	Phase  string
	Driver string
	Plan   events.CrashSoakPlan
}

func validateCrashScenario(s spec.ResolvedScenario, opts Options) (*crashScenario, error) {
	var plan *crashScenario
	for _, phase := range s.Phases {
		for _, event := range phase.Events {
			var driver string
			switch event.Type {
			case spec.K3DCrashSoakEvent:
				driver = "k3d"
			case spec.ProcessCrashSoakEvent:
				driver = spec.ProcessEnvironmentDriver
			default:
				continue
			}
			if plan != nil || len(phase.Events) != 1 || len(phase.ActorGroupOverrides) != 0 || event.Repeat != 0 || event.Interval.Duration != 0 || event.Duration.Duration != 0 {
				return nil, errors.New("crash soak needs one exclusive phase; use its phase duration and target timing options")
			}
			config, err := events.ParseCrashSoakPlan(phase.Duration.Duration, event.Target)
			if err != nil {
				return nil, err
			}
			plan = &crashScenario{Phase: phase.Name, Driver: driver, Plan: config}
		}
	}
	if plan == nil {
		return nil, nil
	}
	if s.Environment.Driver != plan.Driver {
		return nil, fmt.Errorf("crash soak event requires environment driver %s", plan.Driver)
	}
	if opts.ReleaseBundle != nil || s.ProviderProfile != nil || s.Semantic != nil || s.ProcedureInference != nil ||
		s.Cluster.Nodes != 3 || s.Cluster.Raft.NodeCount != 3 || s.Cluster.Raft.PartitionCount != 1 || s.Cluster.Raft.ReplicaFactor != 3 {
		return nil, errors.New("crash soak is opt-in and requires three full-placement voters and one graph partition")
	}
	if !opts.DryRun && (opts.EnvironmentDriver != nil || opts.EventRuntime != nil || opts.ActorFactory != nil) {
		return nil, errors.New("live crash soak requires the owned environment and real actor scheduler")
	}
	final, _ := s.Assertions["final"].(map[string]any)
	for _, key := range []string{"requireHealthyCluster", "requireSharedClusterIdentity", "requireConvergedCounts", "requireNoAcknowledgedGraphTransactionLoss", "requireNoUnresolvedGraphCommits"} {
		if !boolFromMap(final, key) {
			return nil, fmt.Errorf("crash soak requires final assertion %s", key)
		}
	}
	if len(s.Phases) != 3 || s.Phases[1].Name != plan.Phase || len(s.Phases[0].Events) != 0 || len(s.Phases[2].Events) != 0 ||
		!boolFromMap(s.Phases[0].Assertions, "requireWorkloadProgress") || !boolFromMap(s.Phases[2].Assertions, "requireWorkloadProgress") {
		return nil, errors.New("crash soak requires an event-free warmup and post-crash progress phase")
	}
	if len(s.ActorGroups) != 2 {
		return nil, errors.New("crash soak requires one graph writer and reader group")
	}
	for i, kind := range []string{"graph-transaction", "gql-read"} {
		group := s.ActorGroups[i]
		if group.Profile.Behavior["type"] != kind || group.Count != 3 {
			return nil, errors.New("crash soak requires three graph writers followed by three readers, one of each per voter route")
		}
	}
	return plan, nil
}

func (r *runRecorder) configureCrashRoutes(resources provision.ScenarioResources, addrs []string) error {
	if len(addrs) != 3 || len(resources.Assignments) != 6 {
		return errors.New("crash soak requires six direct-endpoint actor assignments")
	}
	r.crashRouteByActor = map[string]int{}
	var writers, readers [3]bool
	for _, a := range resources.Assignments {
		i := slices.Index(addrs, a.DaemonAddr)
		if i < 0 || a.ActorID == "" || a.SpaceID == "" || a.DomainID == "" || a.AccessToken == "" {
			return errors.New("crash soak actor does not have an authenticated direct route")
		}
		if _, exists := r.crashRouteByActor[a.ActorID]; exists {
			return errors.New("duplicate crash soak actor")
		}
		r.crashRouteByActor[a.ActorID] = i
		switch {
		case a.BehaviorType == "graph-transaction" && !writers[i]:
			writers[i] = true
		case a.BehaviorType == "gql-read" && !readers[i]:
			readers[i] = true
		default:
			return errors.New("crash soak requires a distinct writer and reader per direct route")
		}
	}
	return nil
}

func (r *runRecorder) crashSnapshot() [3]events.CrashWorkloadProgress {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.crashProgress
}

func (r *runRecorder) trackCrashProgress(event actors.ActorEvent) {
	i, ok := r.crashRouteByActor[event.ActorID]
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p := &r.crashProgress[i]
	switch event.Type {
	case "graph-transaction-acknowledged":
		p.Acknowledged++
	case "graph-transaction-failed":
		p.FailedWrites++
	case "graph-read-check":
		if ok, _ := event.Payload["ok"].(bool); ok {
			p.Reads++
		} else {
			p.FailedReads++
		}
	}
}

// Actors have stopped and joined before the strict inventory. Reuse the
// native restart oracle's record comparison. On native Process only, a
// receipt-confirmed attempt contributes the original operations, not an ack.
// Store only counts and a digest, not records or payloads.
func writeCrashInventory(ctx context.Context, sink *artifacts.Sink, s spec.ResolvedScenario, resources provision.ScenarioResources, r *runRecorder, driver string, resolution *processCrashResolution) (err error) {
	type receipt struct {
		Ordinal   int                  `json:"ordinal"`
		Writes    int                  `json:"acknowledgedWrites"`
		Confirmed int                  `json:"receiptConfirmedCommits,omitempty"`
		Graph     processGraphSnapshot `json:"inventory"`
	}
	report := struct {
		Verified               bool      `json:"verified"`
		UnresolvedGraphCommits int       `json:"unresolvedGraphCommits"`
		AcknowledgedWrites     int       `json:"acknowledgedWrites"`
		ReceiptConfirmed       int       `json:"receiptConfirmedCommits,omitempty"`
		Inventories            []receipt `json:"inventories"`
	}{UnresolvedGraphCommits: r.unresolvedGraphCommits, AcknowledgedWrites: len(r.acknowledged)}
	defer func() {
		_, writeErr := sink.WriteJSON("oracle/"+driver+"-crash-graph.json", report)
		err = errors.Join(err, writeErr)
	}()
	confirmedByActor := map[string][]oracle.Transaction{}
	if resolution != nil && driver == spec.ProcessEnvironmentDriver {
		report.UnresolvedGraphCommits = resolution.unresolved
		report.ReceiptConfirmed = len(resolution.confirmed)
		for _, tx := range resolution.confirmed {
			confirmedByActor[tx.ActorID] = append(confirmedByActor[tx.ActorID], tx)
		}
	}
	if report.UnresolvedGraphCommits != 0 || report.AcknowledgedWrites == 0 {
		return errors.New("crash inventory requires acknowledged graph writes and zero unresolved commits")
	}
	profile, err := actors.GraphProfileFromBehavior(s.ActorGroups[0].Profile.Behavior)
	if err != nil {
		return err
	}
	byActor := map[string][]oracle.Transaction{}
	for _, tx := range r.acknowledged {
		byActor[tx.ActorID] = append(byActor[tx.ActorID], tx)
	}
	verified, verifiedConfirmed := 0, 0
	for _, a := range resources.Assignments {
		if a.BehaviorType != "graph-transaction" {
			continue
		}
		txs, confirmed := byActor[a.ActorID], confirmedByActor[a.ActorID]
		payloadBytes := profile.Transaction.DataModel.NodePayloadBytes
		expected, err := expectedProcessGraphWithConfirmed(txs, confirmed, a.ActorID, payloadBytes)
		if err != nil {
			return err
		}
		inventory, err := readProcessGraph(ctx, a, expected, payloadBytes, 3, 0)
		if err != nil {
			return fmt.Errorf("strict crash inventory via voter %d: %w", r.crashRouteByActor[a.ActorID], err)
		}
		report.Inventories = append(report.Inventories, receipt{r.crashRouteByActor[a.ActorID], len(txs), len(confirmed), inventory})
		verified += len(txs)
		verifiedConfirmed += len(confirmed)
	}
	if len(report.Inventories) != 3 || verified != report.AcknowledgedWrites || verifiedConfirmed != report.ReceiptConfirmed {
		return errors.New("strict crash inventory did not verify every writer and expected write")
	}
	report.Verified = true
	return nil
}
