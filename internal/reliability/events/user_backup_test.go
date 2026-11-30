package events

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

const backupFixtureTestUUID = "00000000-0000-4000-8000-000000000149"

func TestBackupFixtureRoutesBlobToVerifiedTransactionHome(t *testing.T) {
	for _, tc := range []struct {
		name, txID, mode string
		home, wantProbes int
	}{
		{"remote home", "tx.42." + backupFixtureTestUUID, "clustered", 2, 3},
		{"entry is home", "tx.11." + backupFixtureTestUUID, "clustered", 0, 3},
		{"standalone", backupFixtureTestUUID, "standalone", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			driver := newBackupFixtureDriver(t, tc.txID, tc.mode, tc.home)
			fixture, err := runBackupFixtureTest(driver)
			if err != nil {
				t.Fatal(err)
			}
			if fixture.TransactionID != tc.txID || fixture.NodesCreated != 3 || fixture.EdgesCreated != 1 || fixture.BlobsCreated != 1 ||
				!slices.Equal(fixture.nodeIDs, []string{"node-1", "node-2", "blob-node"}) || fixture.edgeID != "edge" {
				t.Fatal("fixture checkpoint changed")
			}
			if !slices.Equal(driver.staged, []int{tc.home}) || !slices.Equal(driver.uploads, []int{tc.home}) || driver.commits != 1 {
				t.Fatalf("staged on %v, uploaded on %v, commits %d", driver.staged, driver.uploads, driver.commits)
			}
			if driver.groupProbes != tc.wantProbes {
				t.Fatalf("raft probes = %d, want %d", driver.groupProbes, tc.wantProbes)
			}
		})
	}
}

func TestBackupFixtureRejectsUnverifiedHomeBeforeMutatingFixture(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		configure  func(*backupFixtureDriver)
	}{
		{"unknown member", "not found", func(d *backupFixtureDriver) { d.txID = "tx.999." + backupFixtureTestUUID }},
		{"duplicate node identity", "duplicate", func(d *backupFixtureDriver) { d.raftIDs[1] = 42 }},
		{"different cluster", "same admitted cluster", func(d *backupFixtureDriver) { d.clusterIDs[2] = "different" }},
		{"not admitted", "same admitted cluster", func(d *backupFixtureDriver) { d.unadmitted = 2 }},
		{"missing system group", "system Raft group", func(d *backupFixtureDriver) { d.raftIDs[2] = 0 }},
		{"unreachable member", "inspect fixture member", func(d *backupFixtureDriver) { d.unreachable = 2 }},
		{"opaque in cluster", "does not encode", func(d *backupFixtureDriver) { d.txID = backupFixtureTestUUID }},
		{"bad home ID", "invalid transaction home", func(d *backupFixtureDriver) { d.txID = "tx.0." + backupFixtureTestUUID }},
		{"malformed routed ID", "invalid routed transaction", func(d *backupFixtureDriver) { d.txID = "tx.42.not-a-uuid" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			driver := newBackupFixtureDriver(t, "tx.42."+backupFixtureTestUUID, "clustered", 2)
			tc.configure(driver)
			_, err := runBackupFixtureTest(driver)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("wanted %q, got %v", tc.want, err)
			}
			if driver.nodesCreated != 0 || len(driver.staged) != 0 || len(driver.uploads) != 0 || driver.commits != 0 {
				t.Fatal("fixture mutated before the home was verified")
			}
			if strings.Contains(err.Error(), "private diagnostic") {
				t.Fatal("raw driver error escaped the routing check")
			}
		})
	}
}

func TestBackupFixtureDoesNotReplayFailedBlobUpload(t *testing.T) {
	driver := newBackupFixtureDriver(t, "tx.42."+backupFixtureTestUUID, "clustered", 2)
	driver.uploadErr = errors.New("stream ended without a reply")
	_, err := runBackupFixtureTest(driver)
	if !errors.Is(err, driver.uploadErr) || !slices.Equal(driver.uploads, []int{2}) || driver.commits != 0 {
		t.Fatalf("expected one upload and no commit, got uploads %v commits %d error %v", driver.uploads, driver.commits, err)
	}
}

func runBackupFixtureTest(driver *backupFixtureDriver) (userBackupFixtureResult, error) {
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{
		ActorID: "writer", Username: "fixture-user", Password: "fixture-password", SpaceID: "space", DomainID: "domain",
	}}}
	result, _, _, err := executeUserBackupFixture(context.Background(), driver, env.Environment{}, env.NodeRef{Ordinal: 0}, resources, map[string]any{"actorId": "writer"})
	return result, err
}

type backupFixtureDriver struct {
	env.EnvironmentDriver
	t                     *testing.T
	txID, mode            string
	home, unreachable     int
	unadmitted            int
	raftIDs               [3]uint64
	clusterIDs            [3]string
	staged, uploads       []int
	nodesCreated, commits int
	groupProbes           int
	uploadErr             error
}

func newBackupFixtureDriver(t *testing.T, txID, mode string, home int) *backupFixtureDriver {
	return &backupFixtureDriver{t: t, txID: txID, mode: mode, home: home, unreachable: -1, unadmitted: -1,
		raftIDs: [3]uint64{11, 33, 42}, clusterIDs: [3]string{"cluster", "cluster", "cluster"}}
}

func (d *backupFixtureDriver) Nodes(context.Context, env.Environment) ([]env.Node, error) {
	// Deliberately not sorted by ordinal, or numbered by this cluster's Raft IDs.
	return []env.Node{{Name: "peer-c", Ordinal: 2}, {Name: "peer-a", Ordinal: 0}, {Name: "peer-b", Ordinal: 1}}, nil
}

func (d *backupFixtureDriver) Exec(_ context.Context, _ env.Environment, node env.NodeRef, req env.ExecRequest) (env.ExecResult, error) {
	ordinal := node.Ordinal
	if ordinal < 0 || ordinal >= len(d.raftIDs) || (node.Name != "" && node.Name != []string{"peer-a", "peer-b", "peer-c"}[ordinal]) {
		d.t.Fatal("fixture selected an unlisted member")
	}
	ok := func(s string) (env.ExecResult, error) { return env.ExecResult{Stdout: s}, nil }
	if req.Command[0] == "sh" {
		d.staged = append(d.staged, ordinal)
		return ok("")
	}
	if len(req.Command) < 11 || req.Command[2] != "127.0.0.1:9091" {
		d.t.Fatal("expected a direct local CLI call")
	}
	cmd := req.Command[9:]
	if cmd[0] == "cluster" && req.Command[4] != provision.DefaultAdminUsername {
		d.t.Fatal("cluster inspection did not use fixture admin credentials")
	} else if cmd[0] != "cluster" && req.Command[4] != "fixture-user" {
		d.t.Fatal("fixture request did not keep actor authorization")
	}
	switch strings.Join(cmd[:2], " ") {
	case "session open":
		return ok(`{"session_id":"session"}`)
	case "transaction begin":
		return ok(fmt.Sprintf(`{"transaction_id":%q}`, d.txID))
	case "cluster status":
		return ok(fmt.Sprintf(`{"cluster":{"cluster_id":%q,"mode":%q},"node":{"state":%q,"admitted":%t}}`,
			d.clusterIDs[ordinal], d.mode, d.mode, ordinal != d.unadmitted))
	case "cluster raft-groups":
		d.groupProbes++
		if ordinal == d.unreachable {
			return env.ExecResult{}, errors.New("private diagnostic")
		}
		if d.raftIDs[ordinal] == 0 {
			return ok(`{"groups":[]}`)
		}
		return ok(fmt.Sprintf(`{"groups":[{"group_id":"system","local_node_id":%d,"leader_node_id":33}]}`, d.raftIDs[ordinal]))
	case "graph node":
		d.nodesCreated++
		return ok(fmt.Sprintf(`{"node_id":"node-%d"}`, d.nodesCreated))
	case "graph edge":
		return ok(`{"edge_id":"edge"}`)
	case "graph blob-node":
		d.uploads = append(d.uploads, ordinal)
		if ordinal != d.home {
			return env.ExecResult{}, errors.New("remote-home blob stream unsupported")
		}
		if !slices.Contains(d.staged, ordinal) || !slices.Contains(cmd, d.txID) {
			d.t.Fatal("upload did not carry the fixture payload location and transaction")
		}
		if d.uploadErr != nil {
			return env.ExecResult{}, d.uploadErr
		}
		return ok(`{"node":{"node_id":"blob-node"}}`)
	case "transaction commit":
		d.commits++
		return ok(`{}`)
	case "session close":
		return ok(`{}`)
	default:
		d.t.Fatal("unexpected backup fixture command")
		return env.ExecResult{}, nil
	}
}
