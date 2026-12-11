package events

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

// ValidateProcessEvent checks only scenario intent. It does not resolve a Raft
// role or acquire a process handle; those checks belong at execution time.
func ValidateProcessEvent(event spec.EventSpec, cluster spec.ClusterSpec, capabilities env.CapabilitySet) error {
	known := spec.IsProcessLifecycleEvent(event.Type) || event.Type == "node-restart" || event.Type == "rolling-restart" || event.Type == "cluster-recovery-wait"
	if !known || !capabilities.Has(env.Capability(event.Type)) {
		return fmt.Errorf("%w: event %q", env.ErrUnsupportedCapability, event.Type)
	}
	if event.Duration.Duration < 0 || event.Interval.Duration < 0 || event.Repeat < 0 {
		return errors.New("duration, interval and repeat must be nonnegative")
	}
	switch event.Type {
	case "rolling-restart":
		if len(event.Target) != 1 || event.Target["scope"] != "cluster" {
			return errors.New("rolling-restart requires target.scope: cluster")
		}
		return nil
	case "cluster-recovery-wait":
		return validateProcessRecoveryTarget(event.Target, cluster)
	default:
		return validateProcessNodeTarget(event, cluster)
	}
}

func validateProcessNodeTarget(event spec.EventSpec, cluster spec.ClusterSpec) error {
	target := event.Target
	for key := range target {
		switch key {
		case "node", "ordinal", "role", "groupId":
		default:
			return fmt.Errorf("unsupported process target field %q", key)
		}
	}
	if role, ok := target["role"]; ok {
		if event.Type == "process-start" || event.Type == "process-resume" {
			return fmt.Errorf("%s requires a stable node name or ordinal", event.Type)
		}
		if len(target) != 2 {
			return errors.New("a role selector takes only role and groupId")
		}
		if role != "leader" && role != "follower" {
			return errors.New("target.role must be leader or follower")
		}
		if event.Type == "node-restart" && (role != "follower" || cluster.Nodes != 3) {
			return errors.New("a role-selected process node-restart requires an observed follower in a three-voter cluster")
		}
		group, _ := target["groupId"].(string)
		if group != "system" {
			const prefix = "space-partition-"
			id, err := strconv.Atoi(strings.TrimPrefix(group, prefix))
			if err != nil || id < 0 || id >= cluster.Raft.PartitionCount || group != prefix+strconv.Itoa(id) {
				return errors.New("target.groupId must name the system group or a configured Raft partition")
			}
		}
		if role == "follower" && cluster.Nodes < 2 {
			return errors.New("a follower target requires a multi-node cluster")
		}
		return nil
	}
	if len(target) == 1 {
		if ordinal, ok := target["ordinal"]; ok && processIntInRange(ordinal, 0, cluster.Nodes-1) {
			return nil
		}
		if name, ok := target["node"].(string); ok {
			for ordinal := range cluster.Nodes {
				if name == fmt.Sprintf("myceld-%d", ordinal) {
					return nil
				}
			}
		}
	}
	return errors.New("target must select exactly one configured node by name or ordinal, or one Raft role and groupId")
}

// ProcessFollowerGroup recognizes the native-only node-restart selector. The
// process planner validates the group against the actual topology.
func ProcessFollowerGroup(target map[string]any) string {
	if target["role"] != "follower" || len(target) != 2 {
		return ""
	}
	group, _ := target["groupId"].(string)
	return group
}

// ExecuteProcessFollowerRestart uses the normal event recorder with a check
// scoped to this call; the shared runtime never holds workload oracle state.
func (r *DriverRuntime) ExecuteProcessFollowerRestart(ctx context.Context, phase spec.PhaseSpec, recorder Recorder, read env.ProcessFollowerRead) error {
	driver, ok := r.Driver.(*env.ProcessDriver)
	if !ok || read == nil || len(phase.Events) != 1 {
		return fmt.Errorf("%w: follower restart requires the native driver and a single event with a readback check", env.ErrUnsupportedCapability)
	}
	event := phase.Events[0]
	group := ProcessFollowerGroup(event.Target)
	if event.Type != "node-restart" || group == "" || event.Repeat > 1 {
		return fmt.Errorf("%w: invalid follower restart event", env.ErrUnsupportedCapability)
	}
	return r.executeOne(ctx, phase, event, false, recorder, func(ctx context.Context, _ spec.EventSpec) (map[string]any, error) {
		return nil, driver.RestartFollower(ctx, r.Environment, group, read)
	})
}

func validateProcessRecoveryTarget(target map[string]any, cluster spec.ClusterSpec) error {
	if target["reuseEndpointSessions"] != true {
		return errors.New("cluster-recovery-wait requires target.reuseEndpointSessions: true for process")
	}
	for key, value := range target {
		switch key {
		case "reuseEndpointSessions", "requireZeroApplyLag", "requireConsistentProgress":
			if _, ok := value.(bool); !ok {
				return fmt.Errorf("target.%s must be a boolean", key)
			}
		case "minimumStablePolls":
			if !processIntInRange(value, 1, 1000) {
				return errors.New("target.minimumStablePolls must be an integer between 1 and 1000")
			}
		case "timeout", "interval", "commandTimeout":
			if parsed, err := targetDuration(target, key); err != nil || parsed <= 0 {
				return fmt.Errorf("target.%s must be a positive duration", key)
			}
		case "expectedGroups":
			if !processIntInRange(value, cluster.Raft.PartitionCount+1, cluster.Raft.PartitionCount+1) {
				return errors.New("target.expectedGroups must match the system group plus the configured partitions")
			}
		default:
			return fmt.Errorf("unsupported process recovery target field %q", key)
		}
	}
	return nil
}

func processIntInRange(value any, low, high int) bool {
	switch n := value.(type) {
	case int:
		return n >= low && n <= high
	case int64:
		return n >= int64(low) && n <= int64(high)
	case float64:
		return n >= float64(low) && n <= float64(high) && n == math.Trunc(n)
	default:
		return false
	}
}
