package actors

import (
	"context"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
)

func TestGraphCommitEvidenceRequiresExactScopeIdentityAndRevision(t *testing.T) {
	target := AmbiguousGraphCommit{spaceID: "space", domainID: "domain", transactionID: "tx", operationID: "op"}
	for _, tc := range []struct {
		name   string
		mutate func(*clientv1.GraphChangeEvent)
		want   string
	}{
		{"exact", func(*clientv1.GraphChangeEvent) {}, "committed-event-match"},
		{"space", func(e *clientv1.GraphChangeEvent) { e.SpaceId = "other" }, "stream-ended"},
		{"domain", func(e *clientv1.GraphChangeEvent) { e.DomainId = "other" }, "stream-ended"},
		{"transaction", func(e *clientv1.GraphChangeEvent) { e.TransactionId = "other" }, "stream-ended"},
		{"operation", func(e *clientv1.GraphChangeEvent) { e.Origin.OperationId = "other" }, "stream-ended"},
		{"no origin", func(e *clientv1.GraphChangeEvent) { e.Origin = nil }, "stream-ended"},
		{"no revision", func(e *clientv1.GraphChangeEvent) { e.Revision = 0 }, "stream-ended"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := &clientv1.GraphChangeEvent{SpaceId: "space", DomainId: "domain", TransactionId: "tx", Origin: &clientv1.GraphChangeOrigin{OperationId: "op"}, Revision: 7}
			tc.mutate(event)
			first := true
			got := scanGraphCommitEvidence(target, func() (*clientv1.WatchGraphChangesResponse, error) {
				if !first {
					return nil, io.EOF
				}
				first = false
				return &clientv1.WatchGraphChangesResponse{Message: &clientv1.WatchGraphChangesResponse_Event{Event: event}}, nil
			})
			if got != tc.want {
				t.Fatalf("scan=%s, want %s", got, tc.want)
			}
		})
	}
}

func TestGraphCommitEvidenceHistoryGapAndReadCap(t *testing.T) {
	got := scanGraphCommitEvidence(AmbiguousGraphCommit{}, func() (*clientv1.WatchGraphChangesResponse, error) {
		return &clientv1.WatchGraphChangesResponse{Message: &clientv1.WatchGraphChangesResponse_Gap{Gap: &clientv1.GraphChangeGap{}}}, nil
	})
	if got != "retained-history-gap" {
		t.Fatalf("gap outcome=%s", got)
	}
	reads := 0
	got = scanGraphCommitEvidence(AmbiguousGraphCommit{}, func() (*clientv1.WatchGraphChangesResponse, error) {
		reads++
		return &clientv1.WatchGraphChangesResponse{}, nil
	})
	if got != "scan-limit" || reads != maxGraphCommitMessages {
		t.Fatalf("scan=%s with %d reads", got, reads)
	}
}

func TestGraphCommitEvidenceBoundsScopeAndKeepsIdentityPrivate(t *testing.T) {
	const actorID, space, domain, tx, op = "private-actor", "private-space", "private-domain", "private-tx", "private-op"
	const user, pass, origin = "private-user", "private-password", "private-endpoint-origin"
	evidence := &GraphCommitEvidence{}
	target := AmbiguousGraphCommit{actorID: actorID, spaceID: space, domainID: domain, transactionID: tx, operationID: op, commitMS: 108, budgetAtCommitMS: 157}
	evidence.Record(target)
	target.domainID = "wrong-domain"
	for range maxGraphCommitTargets + 1 {
		evidence.Record(target)
	}
	var addrs []string
	scopes := map[string]provision.ActorAssignment{actorID: {ActorID: actorID, DaemonAddr: origin, Username: user, Password: pass, SpaceID: space, DomainID: domain}}
	report, ok := evidence.probe(t.Context(), scopes, []string{"other", origin, origin, "another", "not-used"},
		func(ctx context.Context, assignment provision.ActorAssignment, target AmbiguousGraphCommit) string {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > graphCommitEndpointTimeout || target.domainID != domain || assignment.Username != user || assignment.Password != pass {
				t.Fatal("probe lost the deadline, scope or principal")
			}
			addrs = append(addrs, assignment.DaemonAddr)
			if len(addrs) == 3 {
				return "committed-event-match"
			}
			return "stream-ended"
		})
	if !ok || report.Matches != 1 || report.Omitted != 2 || len(report.Checks) != maxGraphCommitTargets ||
		report.Checks[1].Outcome != "unknown" || !slices.Equal(addrs, []string{origin, "another", "not-used"}) {
		t.Fatalf("unexpected probe summary: %+v", report)
	}
	raw, err := json.Marshal(report)
	if err != nil || strings.Contains(string(raw), "private-") || strings.Contains(string(raw), "wrong-domain") {
		t.Fatalf("probe report unsafe: %v", err)
	}
	if _, ok := evidence.Probe(t.Context(), scopes, []string{origin}); ok {
		t.Fatal("evidence was already consumed")
	}
}

func TestGraphCommitEvidenceCancellationDoesNotStartRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assignment := provision.ActorAssignment{ActorID: "actor", SpaceID: "space", DomainID: "domain", DaemonAddr: "origin", Username: "user", Password: "pass"}
	evidence := &GraphCommitEvidence{}
	evidence.Record(AmbiguousGraphCommit{actorID: "actor", spaceID: "space", domainID: "domain", transactionID: "tx", operationID: "op"})
	r, ok := evidence.probe(ctx, map[string]provision.ActorAssignment{"actor": assignment}, []string{"origin"},
		func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) string {
			t.Fatal("canceled probe opened a connection")
			return "unreachable"
		})
	if !ok || len(r.Checks) != 1 || r.Checks[0].Outcome != "unknown" || r.Matches != 0 {
		t.Fatalf("unexpected canceled report: %+v", r)
	}
}
