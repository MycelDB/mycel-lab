package actors

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testProcessCommitOutcomeTarget() AmbiguousGraphCommit {
	return AmbiguousGraphCommit{actorID: "test-actor", principalID: "test-principal", ingressAddr: "127.0.0.1:41123",
		spaceID: "test-space", domainID: "test-domain", transactionID: "test-transaction", operationID: "test-operation", idempotencyKey: "test-original-key", operationCount: 1, sequence: 1}
}

func TestProcessCommitOutcomeWireBinding(t *testing.T) {
	target := testProcessCommitOutcomeTarget()
	if nativeCommitBoundaryFingerprint(target) != "4721c64a6e6b82d35a09433bb5fccf8c6a2717f23e4c634c6b7310434aba8abf" {
		t.Fatal("native trace correlation encoding drifted")
	}
	wire := processCommitOutcomeRequest(target).ProtoReflect().GetUnknown()
	for i, want := range []string{target.transactionID, target.idempotencyKey, target.spaceID, target.domainID} {
		field, kind, n := protowire.ConsumeTag(wire)
		if field != protowire.Number(i+1) || kind != protowire.BytesType || n < 0 {
			t.Fatalf("original request field %d invalid", i+1)
		}
		value, m := protowire.ConsumeString(wire[n:])
		if m < 0 || value != want {
			t.Fatalf("request field %d did not preserve original identity", i+1)
		}
		wire = wire[n+m:]
	}
	if len(wire) != 0 {
		t.Fatal("unexpected field on lookup")
	}
	statusWire := func(value uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), value)
	}
	receipt := &clientv1.TransactionCommit{CommitId: "commit", CommittedRevision: 4, OperationCount: 1,
		TransactionId: target.transactionID, OperationId: target.operationID, SpaceId: target.spaceID, DomainId: target.domainID,
		IdempotencyKey: target.idempotencyKey, IdempotencyExpireTime: timestamppb.New(time.Now().Add(time.Minute))}
	withReceipt := func(status uint64) []byte {
		payload, err := proto.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		return protowire.AppendBytes(protowire.AppendTag(statusWire(status), 2, protowire.BytesType), payload)
	}
	for _, tc := range []struct {
		name string
		wire []byte
		want string
	}{
		{"matches", withReceipt(2), "committed"},
		{"unknown", statusWire(1), "unknown"},
		{"unspecified", statusWire(0), "invalid-response"},
		{"unrecognized status", statusWire(3), "invalid-response"},
		{"unknown with receipt", withReceipt(1), "invalid-response"},
		{"committed without receipt", statusWire(2), "invalid-response"},
		{"ambiguous statuses", append(statusWire(2), withReceipt(2)...), "invalid-response"},
		{"truncated", []byte{0x12, 0xf0}, "invalid-response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := decodeProcessCommitOutcome(target, tc.wire); got != tc.want {
				t.Fatalf("lookup=%s, want %s", got, tc.want)
			}
		})
	}
	receipt.IdempotencyKey = "wrong-key"
	if got := decodeProcessCommitOutcome(target, withReceipt(2)); got != "invalid-response" {
		t.Fatalf("mismatched key was classified as %s", got)
	}
	receipt.IdempotencyKey = target.idempotencyKey
	receipt.OperationCount++
	if got := decodeProcessCommitOutcome(target, withReceipt(2)); got != "invalid-response" {
		t.Fatalf("mismatched operation count was classified as %s", got)
	}
}

func TestProcessCommitOutcomeOnlyLiveCommittedLookupsConfirm(t *testing.T) {
	target := testProcessCommitOutcomeTarget()
	assignment := provision.ActorAssignment{ActorID: target.actorID, PrincipalID: target.principalID, DaemonAddr: target.ingressAddr,
		SpaceID: target.spaceID, DomainID: target.domainID, Username: "user", Password: "password", TLSCAFile: "ca"}
	for _, tc := range []struct {
		outcome, code string
		cancel        bool
		want          int
	}{
		{"committed", "OK", false, 1},
		{"unknown", "OK", false, 0},
		{"invalid-response", "OK", false, 0},
		{"rpc-error", "Unavailable", false, 0},
		{"committed", "OK", true, 0},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		var evidence ProcessCommitOutcomeEvidence
		evidence.Record(target)
		report, ok := evidence.probe(ctx, map[string]provision.ActorAssignment{target.actorID: assignment}, []string{target.ingressAddr},
			func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) processCommitOutcomeCheck {
				if tc.cancel {
					cancel()
				}
				return processCommitOutcomeCheck{Stage: "lookup", Outcome: tc.outcome, Code: tc.code}
			})
		cancel()
		if !ok || report.CommittedMatches != tc.want || len(report.ConfirmedRefs()) != tc.want {
			t.Fatalf("unexpected outcome classification for %s: %+v", tc.outcome, report.Checks)
		}
		if tc.want == 1 {
			ref, ok := ProcessCommitRefFromEvent(ActorEvent{Type: "graph-transaction-commit-unresolved", ActorID: target.actorID, Sequence: target.sequence,
				Payload:     map[string]any{"transactionId": target.transactionID, "idempotencyKey": target.idempotencyKey},
				Transaction: oracle.Transaction{ActorID: target.actorID, Sequence: target.sequence, Operations: []oracle.Operation{{Type: oracle.OperationCreateNode}}}})
			if !ok || ref != report.ConfirmedRefs()[0] {
				t.Fatal("verified receipt did not bind to the original recorded operation")
			}
		}
	}
}

func TestProcessCommitOutcomeCapacityIsBoundedAndIndependent(t *testing.T) {
	target := testProcessCommitOutcomeTarget()
	assignment := provision.ActorAssignment{ActorID: target.actorID, PrincipalID: target.principalID, DaemonAddr: target.ingressAddr,
		SpaceID: target.spaceID, DomainID: target.domainID, Username: "user", Password: "password", TLSCAFile: "ca"}
	var native ProcessCommitOutcomeEvidence
	var changeStream GraphCommitEvidence
	for i := 1; i <= ProcessCommitOutcomeLimit+1; i++ {
		target.sequence = int64(i)
		native.Record(target)
		changeStream.Record(target)
	}
	calls := 0
	report, ok := native.probe(context.Background(), map[string]provision.ActorAssignment{target.actorID: assignment}, []string{target.ingressAddr},
		func(_ context.Context, _ provision.ActorAssignment, target AmbiguousGraphCommit) processCommitOutcomeCheck {
			calls++
			if target.sequence != int64(calls) {
				t.Fatal("lookup repeated or skipped an in-budget target")
			}
			return processCommitOutcomeCheck{Stage: "lookup", Outcome: "unknown", Code: "OK"}
		})
	if !ok || report.LookupLimit != 32 || calls != 32 || len(report.Checks) != 32 || report.Omitted != 1 || len(report.ConfirmedRefs()) != 0 {
		t.Fatalf("unexpected native lookup accounting: tried=%d omitted=%d", calls, report.Omitted)
	}
	if retained, omitted, drained := changeStream.drain(); !drained || len(retained) != 8 || omitted != ProcessCommitOutcomeLimit+1-8 {
		t.Fatal("native lookup capacity changed the separate change-stream probe")
	}
}

func TestProcessCommitOutcomeRefusesRouteAndIdentitySubstitution(t *testing.T) {
	target := testProcessCommitOutcomeTarget()
	original := provision.ActorAssignment{ActorID: target.actorID, PrincipalID: target.principalID, DaemonAddr: target.ingressAddr,
		SpaceID: target.spaceID, DomainID: target.domainID, Username: "test-username", Password: "test-password", TLSCAFile: "test-ca"}
	endpoints := []string{"127.0.0.1:45200", target.ingressAddr, "127.0.0.1:45201"}
	for _, tc := range []struct {
		name   string
		change func(*provision.ActorAssignment)
	}{
		{"original", nil},
		{"wrong route", func(a *provision.ActorAssignment) { a.DaemonAddr = endpoints[0] }},
		{"wrong principal", func(a *provision.ActorAssignment) { a.PrincipalID = "other" }},
		{"wrong space", func(a *provision.ActorAssignment) { a.SpaceID = "other" }},
		{"wrong domain", func(a *provision.ActorAssignment) { a.DomainID = "other" }},
		{"unbound TLS", func(a *provision.ActorAssignment) { a.TLSCAFile = "" }},
		{"no fresh credentials", func(a *provision.ActorAssignment) { a.Password = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := original
			if tc.change != nil {
				tc.change(&a)
			}
			evidence := ProcessCommitOutcomeEvidence{JoinNativeBoundaryTrace: true}
			evidence.Record(target)
			calls := 0
			read := func(_ context.Context, assignment provision.ActorAssignment, bound AmbiguousGraphCommit) processCommitOutcomeCheck {
				calls++
				if assignment != original || bound != target {
					t.Fatal("lookup did not retain the original assignment and transaction identity")
				}
				return processCommitOutcomeCheck{Stage: "lookup", Outcome: "committed", Code: "OK"}
			}
			report, ok := evidence.probe(context.Background(), map[string]provision.ActorAssignment{target.actorID: a}, endpoints, read)
			if !ok || len(report.Checks) != 1 {
				t.Fatal("missing diagnostic report")
			}
			if tc.change == nil {
				if calls != 1 || len(report.ConfirmedRefs()) != 1 || report.CommittedMatches != 1 || report.Checks[0].Route == nil || *report.Checks[0].Route != 1 || report.Checks[0].BoundaryFingerprint != nativeCommitBoundaryFingerprint(target) {
					t.Fatalf("original route not recorded: %+v", report)
				}
			} else if calls != 0 || len(report.ConfirmedRefs()) != 0 || report.CommittedMatches != 0 || report.Checks[0].Outcome != "identity-or-scope-unavailable" {
				t.Fatalf("bad binding was queried: %+v", report)
			}
			encoded, err := json.Marshal(report)
			if err != nil || strings.Contains(string(encoded), "test-") || strings.Contains(string(encoded), "127.0.0.1") {
				t.Fatal("diagnostic report leaked an identity, credential, or endpoint")
			}
			if _, ok := evidence.probe(context.Background(), nil, endpoints, read); ok {
				t.Fatal("outcome queue was drained twice")
			}
		})
	}
}
