package actors

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
)

const (
	maxGraphCommitTargets      = 8
	maxGraphCommitEndpoints    = 3
	maxGraphCommitMessages     = 1024
	graphCommitEndpointTimeout = 2 * time.Second
)

// AmbiguousGraphCommit holds only the in-memory identity needed for a later
// read. It is deliberately separate from actor events and never serialized.
type AmbiguousGraphCommit struct {
	actorID, spaceID, domainID, transactionID, operationID string
	principalID, idempotencyKey, ingressAddr               string // Outcome probe only.
	commitMS, budgetAtCommitMS                             int64
}

type ambiguousGraphCommitRecorder interface {
	RecordAmbiguousGraphCommit(AmbiguousGraphCommit)
}

// GraphCommitEvidence retains bounded identities while the workload is live.
// The runner drains it only after stopping actors, before deleting their scope.
type GraphCommitEvidence struct {
	mu      sync.Mutex
	targets []AmbiguousGraphCommit
	omitted int
	sealed  bool
}

func (e *GraphCommitEvidence) Record(target AmbiguousGraphCommit) {
	// The existing change-stream scan does not need the key or login identity.
	target.principalID, target.idempotencyKey, target.ingressAddr = "", "", ""
	e.record(target)
}

func (e *GraphCommitEvidence) record(target AmbiguousGraphCommit) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sealed {
		return
	}
	if len(e.targets) >= maxGraphCommitTargets {
		e.omitted++
		return
	}
	e.targets = append(e.targets, target)
}

type GraphCommitEvidenceReport struct {
	SchemaVersion int                        `json:"schemaVersion"`
	Omitted       int                        `json:"omitted"`
	Matches       int                        `json:"committedEventMatches"`
	Checks        []graphCommitEvidenceCheck `json:"checks"`
}

type graphCommitEvidenceCheck struct {
	Outcome          string   `json:"outcome"`
	CommitMS         int64    `json:"commitMs"`
	BudgetAtCommitMS int64    `json:"budgetAtCommitMs"`
	Attempts         []string `json:"readAttempts,omitempty"`
}

// Probe asks only for retained change events using the original actor's
// credentials and scope. A match proves a commit, not a client acknowledgement.
// Nothing is replayed or reclassified in the final oracle.
func (e *GraphCommitEvidence) Probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string) (GraphCommitEvidenceReport, bool) {
	return e.probe(ctx, scopes, endpoints, readGraphCommitEvidence)
}

func (e *GraphCommitEvidence) probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string,
	read func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) string,
) (GraphCommitEvidenceReport, bool) {
	targets, omitted, _ := e.drain()
	if len(targets) == 0 {
		return GraphCommitEvidenceReport{}, false
	}
	report := GraphCommitEvidenceReport{SchemaVersion: 1, Omitted: omitted}
	for _, target := range targets {
		check := graphCommitEvidenceCheck{Outcome: "unknown", CommitMS: target.commitMS, BudgetAtCommitMS: target.budgetAtCommitMS}
		assignment, ok := scopes[target.actorID]
		origin := slices.Index(endpoints, assignment.DaemonAddr)
		if !ok || origin < 0 || assignment.SpaceID != target.spaceID || assignment.DomainID != target.domainID ||
			target.spaceID == "" || target.domainID == "" || target.transactionID == "" || target.operationID == "" ||
			assignment.Username == "" || assignment.Password == "" {
			check.Attempts = []string{"identity-or-scope-unavailable"}
		} else {
			seen := make(map[string]bool, maxGraphCommitEndpoints)
			for offset := range endpoints {
				if ctx.Err() != nil || len(seen) == maxGraphCommitEndpoints {
					break
				}
				addr := endpoints[(origin+offset)%len(endpoints)]
				if addr == "" || seen[addr] {
					continue
				}
				seen[addr] = true
				assignment.DaemonAddr = addr
				attemptCtx, cancel := context.WithTimeout(ctx, graphCommitEndpointTimeout)
				outcome := read(attemptCtx, assignment, target)
				cancel()
				check.Attempts = append(check.Attempts, outcome)
				if outcome == "committed-event-match" {
					check.Outcome = outcome
					report.Matches++
					break
				}
			}
		}
		report.Checks = append(report.Checks, check)
	}
	return report, true
}

func (e *GraphCommitEvidence) drain() ([]AmbiguousGraphCommit, int, bool) {
	if e == nil {
		return nil, 0, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sealed {
		return nil, 0, false
	}
	e.sealed = true
	targets, omitted := e.targets, e.omitted
	e.targets = nil
	return targets, omitted, true
}

func readGraphCommitEvidence(ctx context.Context, assignment provision.ActorAssignment, target AmbiguousGraphCommit) string {
	client, err := mycel.Dial(ctx, clientConfigForAssignment(assignment, true))
	if err != nil {
		return "login-failed"
	}
	defer client.Close()
	var afterRevision int64 // disposable graph: start at the beginning of retained history
	stream, err := client.WatchGraphChanges(ctx, &clientv1.WatchGraphChangesRequest{
		SpaceId: target.spaceID, DomainId: target.domainID, AfterRevision: &afterRevision,
		IncludeCurrent: true, Projection: &clientv1.GraphChangeProjection{IncludeOrigin: true},
	})
	if err != nil {
		return "stream-start-failed"
	}
	return scanGraphCommitEvidence(target, stream.Recv)
}

func scanGraphCommitEvidence(target AmbiguousGraphCommit, recv func() (*clientv1.WatchGraphChangesResponse, error)) string {
	for range maxGraphCommitMessages {
		message, err := recv()
		if err != nil {
			return "stream-ended"
		}
		if message.GetGap() != nil {
			return "retained-history-gap"
		}
		event := message.GetEvent()
		if event != nil && event.GetRevision() > 0 && event.GetSpaceId() == target.spaceID && event.GetDomainId() == target.domainID &&
			event.GetTransactionId() == target.transactionID && event.GetOrigin().GetOperationId() == target.operationID {
			return "committed-event-match"
		}
	}
	return "scan-limit"
}
