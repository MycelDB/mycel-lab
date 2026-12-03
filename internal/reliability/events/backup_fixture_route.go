package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
)

const (
	backupFixtureInspectionTimeout = 15 * time.Second
	backupFixtureMembershipPoll    = 500 * time.Millisecond
)

var (
	backupFixtureUUID                 = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	errBackupFixtureMembershipPending = errors.New("backup fixture membership pending")
)

// Kubernetes pod readiness does not prove Mycel admission. Poll only the
// read-only membership check, and only before any fixture session is opened.
func waitForBackupFixtureMembership(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, entry env.NodeRef, expectedNodes int) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, backupFixtureInspectionTimeout)
	defer cancel()
	var pending error
	for {
		clusterID, _, err := inspectBackupFixtureMembership(ctx, driver, environment, entry, expectedNodes)
		if errors.Is(err, errBackupFixtureMembershipPending) {
			pending = err
			err = sleepContext(ctx, backupFixtureMembershipPoll)
			if err == nil {
				continue
			}
		}
		if pending != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return "", fmt.Errorf("wait for backup fixture membership: %w (%v)", err, pending)
		}
		return clusterID, err
	}
}

// An empty cluster ID on success denotes a verified single standalone daemon.
// The entry is also checked directly: drivers may resolve a fixture target by
// name or ordinal independently of the inventory used to reach its peers.
func inspectBackupFixtureMembership(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, entry env.NodeRef, expectedNodes int) (string, []env.NodeRef, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if expectedNodes < 1 {
		return "", nil, errors.New("backup fixture requires an expected daemon count")
	}
	nodes, err := driver.Nodes(ctx, environment)
	if ctx.Err() != nil {
		return "", nil, ctx.Err()
	}
	if err != nil {
		return "", nil, errors.New("could not list backup fixture members")
	}
	members := make([]env.NodeRef, 0, len(nodes))
	ordinals, names := make(map[int]bool), make(map[string]bool)
	for _, node := range nodes {
		if node.Name == "" || node.Ordinal < 0 || node.Ordinal >= expectedNodes || ordinals[node.Ordinal] || names[node.Name] {
			return "", nil, errors.New("invalid backup fixture member in environment inventory")
		}
		ordinals[node.Ordinal], names[node.Name] = true, true
		members = append(members, env.NodeRef{Name: node.Name, Ordinal: node.Ordinal})
	}
	if len(members) < expectedNodes {
		return "", nil, fmt.Errorf("%w: inventory has %d of %d expected members", errBackupFixtureMembershipPending, len(members), expectedNodes)
	}

	var clusterID string
	var standalone bool
	var pending error
	refs := []env.NodeRef{entry}
	for _, member := range members {
		if member != entry {
			refs = append(refs, member)
		}
	}
	for _, ref := range refs {
		status, err := inspectBackupFixtureCluster(ctx, driver, environment, ref)
		if err != nil {
			return "", nil, err
		}
		switch {
		case status.admitted():
			if standalone || (clusterID != "" && clusterID != status.Cluster.ID) {
				return "", nil, fmt.Errorf("backup fixture member ordinal %d reports a different cluster identity", ref.Ordinal)
			}
			clusterID = status.Cluster.ID
		case status.Cluster.Mode == "standalone" && status.Node.State == "standalone":
			if expectedNodes != 1 || clusterID != "" {
				return "", nil, fmt.Errorf("backup fixture member ordinal %d unexpectedly reports standalone mode", ref.Ordinal)
			}
			standalone = true
		case status.Cluster.Mode == "clustered" && (status.Node.State == "initializing" || status.Node.State == "clustered"):
			if pending == nil {
				pending = fmt.Errorf("%w: member ordinal %d does not report admitted cluster status", errBackupFixtureMembershipPending, ref.Ordinal)
			}
		default:
			return "", nil, fmt.Errorf("backup fixture member ordinal %d reported an invalid cluster state", ref.Ordinal)
		}
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if pending != nil {
		return "", nil, pending
	}
	return clusterID, members, nil
}

// backupFixtureTransactionHome is for the controlled CLI fixtures, not a general
// client routing policy. The daemon encodes a clustered transaction as
// tx.<raft-node-id>.<uuid> and does not forward the CreateBlobNode stream.
// An ordinal or the currently elected leader is not proof of the transaction home.
func backupFixtureTransactionHome(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, entry env.NodeRef, expectedNodes int, expectedClusterID, txID string) (env.NodeRef, error) {
	var homeID uint64
	if !backupFixtureUUID.MatchString(txID) {
		parts := strings.Split(txID, ".")
		if len(parts) != 3 || parts[0] != "tx" || !backupFixtureUUID.MatchString(parts[2]) {
			return env.NodeRef{}, errors.New("invalid routed transaction ID for backup fixture")
		}
		var err error
		homeID, err = strconv.ParseUint(parts[1], 10, 64)
		if err != nil || homeID == 0 {
			return env.NodeRef{}, errors.New("invalid transaction home ID for backup fixture")
		}
	}

	ctx, cancel := context.WithTimeout(ctx, backupFixtureInspectionTimeout)
	defer cancel()
	// Recheck once after BeginTransaction; never wait for or replay the fixture
	// if the expected cluster can no longer be verified.
	clusterID, members, err := inspectBackupFixtureMembership(ctx, driver, environment, entry, expectedNodes)
	if err != nil {
		return env.NodeRef{}, err
	}
	if clusterID != expectedClusterID {
		return env.NodeRef{}, errors.New("backup fixture cluster identity changed after membership check")
	}
	if homeID == 0 {
		if clusterID == "" {
			return entry, nil
		}
		return env.NodeRef{}, errors.New("backup fixture transaction does not encode a home in clustered mode")
	}
	if clusterID == "" {
		return env.NodeRef{}, errors.New("backup fixture transaction encodes a cluster home in standalone mode")
	}
	seen := make(map[uint64]bool, len(members))
	var home env.NodeRef
	for _, ref := range members {
		var raft struct {
			Groups []struct {
				ID          string `json:"group_id"`
				LocalNodeID uint64 `json:"local_node_id"`
			} `json:"groups"`
		}
		if err := readBackupFixtureClusterJSON(ctx, driver, environment, ref, "raft-groups", &raft); err != nil {
			return env.NodeRef{}, err
		}
		var localID uint64
		for _, group := range raft.Groups {
			if group.ID != "system" {
				continue
			}
			if localID != 0 || group.LocalNodeID == 0 {
				return env.NodeRef{}, errors.New("invalid system Raft group identity for backup fixture member")
			}
			localID = group.LocalNodeID
		}
		if localID == 0 {
			return env.NodeRef{}, errors.New("backup fixture member did not report a system Raft group identity")
		}
		if seen[localID] {
			return env.NodeRef{}, errors.New("duplicate Raft node identity in backup fixture members")
		}
		seen[localID] = true
		if localID == homeID {
			home = ref
		}
	}
	if err := ctx.Err(); err != nil {
		return env.NodeRef{}, err
	}
	if home.Name == "" {
		return env.NodeRef{}, errors.New("backup fixture transaction home not found in admitted cluster members")
	}
	return home, nil
}

type backupFixtureClusterStatus struct {
	Cluster struct {
		ID   string `json:"cluster_id"`
		Mode string `json:"mode"`
	} `json:"cluster"`
	Node struct {
		State    string `json:"state"`
		Admitted bool   `json:"admitted"`
	} `json:"node"`
}

func (s backupFixtureClusterStatus) admitted() bool {
	return s.Cluster.Mode == "clustered" && strings.TrimSpace(s.Cluster.ID) != "" && s.Node.State == "clustered" && s.Node.Admitted
}

func inspectBackupFixtureCluster(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, ref env.NodeRef) (backupFixtureClusterStatus, error) {
	var status backupFixtureClusterStatus
	err := readBackupFixtureClusterJSON(ctx, driver, environment, ref, "status", &status)
	return status, err
}

func readBackupFixtureClusterJSON(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, ref env.NodeRef, command string, result any) error {
	out, err := driver.Exec(ctx, environment, ref, env.ExecRequest{Command: append(adminCLIBase(), "cluster", command)})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		// The CLI/driver can include credentials or endpoints in command errors.
		return fmt.Errorf("inspect fixture member ordinal %d: cluster %s failed", ref.Ordinal, command)
	}
	if err := json.Unmarshal([]byte(out.Stdout), result); err != nil {
		return fmt.Errorf("inspect fixture member ordinal %d: invalid cluster %s response", ref.Ordinal, command)
	}
	return nil
}
