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

var backupFixtureUUID = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// backupFixtureTransactionHome is for the controlled CLI fixtures, not a general
// client routing policy. The daemon encodes a clustered transaction as
// tx.<raft-node-id>.<uuid> and does not forward the CreateBlobNode stream.
// An ordinal or the currently elected leader is not proof of the transaction home.
func backupFixtureTransactionHome(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, entry env.NodeRef, txID string) (env.NodeRef, error) {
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

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	status, err := inspectBackupFixtureCluster(ctx, driver, environment, entry)
	if err != nil {
		return env.NodeRef{}, err
	}
	if homeID == 0 {
		if status.Cluster.Mode == "standalone" && status.Node.State == "standalone" {
			return entry, nil
		}
		return env.NodeRef{}, errors.New("backup fixture transaction does not encode a home in clustered mode")
	}
	if !status.admitted() {
		return env.NodeRef{}, errors.New("backup fixture entry member is not in an admitted cluster")
	}

	members, err := driver.Nodes(ctx, environment)
	if err != nil {
		if ctx.Err() != nil {
			return env.NodeRef{}, ctx.Err()
		}
		return env.NodeRef{}, errors.New("could not list backup fixture members")
	}
	seen := make(map[uint64]bool, len(members))
	var home env.NodeRef
	for _, member := range members {
		if member.Name == "" || member.Ordinal < 0 {
			return env.NodeRef{}, errors.New("invalid backup fixture member in environment inventory")
		}
		ref := env.NodeRef{Name: member.Name, Ordinal: member.Ordinal}
		peer, err := inspectBackupFixtureCluster(ctx, driver, environment, ref)
		if err != nil {
			return env.NodeRef{}, err
		}
		if !peer.admitted() || peer.Cluster.ID != status.Cluster.ID {
			return env.NodeRef{}, errors.New("backup fixture members do not report the same admitted cluster")
		}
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
	return s.Cluster.Mode == "clustered" && s.Cluster.ID != "" && s.Node.State == "clustered" && s.Node.Admitted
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
