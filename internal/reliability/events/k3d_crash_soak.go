package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

const crashGraphGroup = "space-partition-0"

// CrashSoakPlan bounds the fault window, not cluster provisioning or final
// reconciliation. A new fault must have its full recovery budget available.
type CrashSoakPlan struct {
	Duration, MinSpacing, RecoveryTimeout time.Duration
}

func ParseCrashSoakPlan(duration time.Duration, target map[string]any) (CrashSoakPlan, error) {
	if len(target) != 2 || duration <= 0 || duration > time.Hour {
		return CrashSoakPlan{}, errors.New("crash soak requires a positive phase duration up to 1h, minSpacing, and recoveryTimeout")
	}
	out := CrashSoakPlan{Duration: duration}
	for k, dst := range map[string]*time.Duration{"minSpacing": &out.MinSpacing, "recoveryTimeout": &out.RecoveryTimeout} {
		text, _ := target[k].(string)
		v, err := time.ParseDuration(text)
		if err != nil || v <= 0 || v > time.Hour {
			return out, fmt.Errorf("crash soak %s must be a positive duration no greater than 1h", k)
		}
		*dst = v
	}
	if out.MinSpacing < time.Second || out.RecoveryTimeout < 5*time.Second || out.Duration < 3*out.RecoveryTimeout+2*out.MinSpacing {
		return out, errors.New("crash soak needs at least 1s spacing, a recovery timeout of at least 5s, and room for three bounded faults and their spacing")
	}
	return out, nil
}

type CrashWorkloadProgress struct {
	Acknowledged int `json:"acknowledged"`
	Reads        int `json:"successfulReads"`
	FailedWrites int `json:"failedWrites"`
	FailedReads  int `json:"failedReads"`
}

// CrashProgress is indexed by the pod the client is pinned to, not the pod
// that executes a forwarded RPC. It must return a concurrency-safe snapshot.
type CrashProgress func() [3]CrashWorkloadProgress

type crashRaftView struct {
	Leader, Term uint64
	Commits      map[string]uint64
	Applied      map[string]uint64
}

type crashReceipts struct {
	Receipt        *env.K3DCrashReceipt     `json:"receipt,omitempty"`
	ProcessReceipt *env.ProcessCrashReceipt `json:"processReceipt,omitempty"`
}

func (r crashReceipts) verified(ordinal int) bool {
	if r.ProcessReceipt != nil {
		return r.Receipt == nil && r.ProcessReceipt.Ordinal == ordinal && r.ProcessReceipt.Verified()
	}
	return r.Receipt != nil && r.Receipt.Ordinal == ordinal && r.Receipt.SignalDispatched && r.Receipt.RetainedPodPVC && r.Receipt.ExitCode == 137
}

type crashObservation struct {
	crashReceipts
	ordinal                   int
	ObservedGraphLeader       int                      `json:"observedGraphLeaderOrdinal"`
	ObservedGraphTerm         uint64                   `json:"observedGraphTerm"`
	FixedPostCrashCommitFence map[string]uint64        `json:"fixedPostCrashCommitFence,omitempty"`
	EndpointRecovery          *endpointRecoveryResult  `json:"endpointRecovery,omitempty"`
	DirectChannel             *crashChannelObservation `json:"directChannel,omitempty"`
	SurvivorProgressMS        *int64                   `json:"survivorProgressMillis,omitempty"`
	RecoveryMS                *int64                   `json:"recoveryMillis,omitempty"`
	ClientProgress            [3]CrashWorkloadProgress `json:"clientProgressByOrdinal"`
}

type crashReconnect func(context.Context) (endpointRecoveryResult, error)

type preparedCrashProbe struct {
	reconnect crashReconnect
	channel   *k3dCrashChannel
}

type crashSoakControl struct {
	observe          func(context.Context, int) (crashRaftView, error)
	crash            func(context.Context, int, crashRaftView, func() error, func()) (crashReceipts, error)
	prepareReconnect func(context.Context, int) (preparedCrashProbe, error)
	progress         CrashProgress
	record           func(context.Context, crashObservation) error
}

func (r *DriverRuntime) RunK3DCrashSoak(ctx context.Context, phase string, plan CrashSoakPlan, progress CrashProgress, recorder Recorder, routes []string, addSecrets func(...string)) error {
	killer, ok := r.Driver.(env.K3DDaemonCrasher)
	if !ok || r.Environment.Driver != "k3d" || r.EndpointRecovery == nil || len(routes) != 3 || progress == nil || recorder == nil {
		return errors.New("crash soak requires the owned k3d driver, managed pod endpoints, and live workload evidence")
	}
	return runCrashSoak(ctx, plan, crashSoakControl{
		observe: r.observeCrashRaft,
		crash: func(ctx context.Context, ordinal int, expected crashRaftView, confirmChannel func() error, signalObserved func()) (crashReceipts, error) {
			receipt, err := killer.CrashDaemon(ctx, r.Environment, ordinal, func(ctx context.Context) error {
				if err := confirmCrashRole(ctx, r.observeCrashRaft, ordinal, expected); err != nil {
					return err
				}
				return confirmChannel()
			}, signalObserved)
			return crashReceipts{Receipt: &receipt}, err
		},
		prepareReconnect: func(ctx context.Context, ordinal int) (preparedCrashProbe, error) {
			return r.prepareK3DCrashProbe(ctx, ordinal, routes[ordinal], addSecrets)
		},
		progress: progress,
		record:   crashRecorder(recorder, phase, spec.K3DCrashSoakEvent),
	})
}

func crashRecorder(recorder Recorder, phase, eventType string) func(context.Context, crashObservation) error {
	return func(ctx context.Context, o crashObservation) error {
		return recorder.RecordRuntimeEvent(ctx, Record{Time: time.Now().UTC(), Type: "daemon-crash-observation", PhaseName: phase, EventType: eventType, Payload: map[string]any{"observation": o}})
	}
}

func confirmCrashRole(ctx context.Context, observe func(context.Context, int) (crashRaftView, error), ordinal int, expected crashRaftView) error {
	v, err := observe(ctx, ordinal)
	if err != nil || v.Leader != expected.Leader || v.Term != expected.Term {
		return errors.New("target graph leader or term changed immediately before signal")
	}
	return nil
}

func (r *DriverRuntime) observeCrashRaft(ctx context.Context, ordinal int) (crashRaftView, error) {
	groups := requiredRaftGroupIDs(1)
	result := inspectClusterRecoveryNode(ctx, r.Driver, r.Environment, ordinal, groups, 2*time.Second, map[string]any{"requireConsistentProgress": true})
	return crashViewFromInspection(result, groups, ordinal)
}

func crashViewFromInspection(result ClusterRecoveryNodeResult, groups []string, ordinal int) (crashRaftView, error) {
	if !result.ReadinessReady || !result.RaftGroupsReady || result.GroupCount != len(groups) {
		return crashRaftView{}, errors.New("daemon did not report application readiness and both healthy Raft groups")
	}
	var response struct {
		Groups []struct {
			GroupID  string   `json:"group_id"`
			Local    uint64   `json:"local_node_id"`
			Leader   uint64   `json:"leader_node_id"`
			Replicas []uint64 `json:"replica_node_ids"`
			Term     uint64   `json:"term"`
			Commit   uint64   `json:"commit_index"`
			Applied  uint64   `json:"applied_index"`
		} `json:"groups"`
	}
	if json.Unmarshal([]byte(result.RaftGroupsStdout), &response) != nil || len(response.Groups) != len(groups) {
		return crashRaftView{}, errors.New("invalid Raft observation")
	}
	out := crashRaftView{Commits: map[string]uint64{}, Applied: map[string]uint64{}}
	for _, g := range response.Groups {
		slices.Sort(g.Replicas)
		if !slices.Contains(groups, g.GroupID) || out.Commits[g.GroupID] != 0 || !slices.Equal(g.Replicas, []uint64{1, 2, 3}) ||
			g.Local != uint64(ordinal+1) || g.Leader < 1 || g.Leader > 3 || g.Term == 0 || g.Commit == 0 || g.Applied > g.Commit {
			return crashRaftView{}, errors.New("Raft observation does not match the expected three voters and positions")
		}
		out.Commits[g.GroupID], out.Applied[g.GroupID] = g.Commit, g.Applied
		if g.GroupID == crashGraphGroup {
			out.Leader, out.Term = g.Leader, g.Term
		}
	}
	return out, nil
}

func runCrashSoak(ctx context.Context, plan CrashSoakPlan, ctl crashSoakControl) error {
	end := time.Now().Add(plan.Duration)
	soakCtx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	seen := [3]bool{}
	leaderCovered := false
	// Warmup must show reads and writes through each direct route. The actors
	// remain running at their baseline rate for the whole fault phase.
	if err := awaitCrashCondition(soakCtx, func() bool { return allCrashClientsProgress(ctl.progress(), [3]CrashWorkloadProgress{}) }); err != nil {
		return fmt.Errorf("warmup did not exercise every direct route: %w", err)
	}
	for next := 0; time.Until(end) >= plan.RecoveryTimeout; {
		o, err := runOneCrash(soakCtx, plan.RecoveryTimeout, ctl, seen, leaderCovered, next)
		if recordErr := ctl.record(ctx, o); err != nil || recordErr != nil {
			return errors.Join(err, recordErr)
		}
		seen[o.ordinal] = true
		leaderCovered = leaderCovered || o.ordinal == o.ObservedGraphLeader
		next = (o.ordinal + 1) % len(seen)
		if time.Until(end) < plan.MinSpacing+plan.RecoveryTimeout {
			break
		}
		if err := sleepContext(soakCtx, plan.MinSpacing); err != nil {
			return err
		}
	}
	if !seen[0] || !seen[1] || !seen[2] || !leaderCovered {
		return errors.New("crash soak incomplete: a confirmed crash of every voter and a graph leader is required")
	}
	return sleepContext(ctx, max(0, time.Until(end)))
}

func runOneCrash(ctx context.Context, timeout time.Duration, ctl crashSoakControl, seen [3]bool, leaderCovered bool, start int) (o crashObservation, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var views [3]crashRaftView
	if err := awaitCrashCondition(ctx, func() bool {
		for ordinal := range views {
			view, err := ctl.observe(ctx, ordinal)
			if err != nil || view.Leader == 0 || view.Term == 0 || (ordinal > 0 && (view.Leader != views[0].Leader || view.Term != views[0].Term)) {
				return false
			}
			views[ordinal] = view
		}
		return true
	}); err != nil {
		return o, fmt.Errorf("could not establish a common graph leader before SIGKILL: %w", err)
	}
	o.ObservedGraphLeader, o.ObservedGraphTerm = int(views[0].Leader)-1, views[0].Term
	ordinal := crashTarget(start, seen, leaderCovered, o.ObservedGraphLeader)
	o.ordinal = ordinal
	var probe preparedCrashProbe
	confirmChannel := func() error { return nil }
	if ctl.prepareReconnect != nil {
		probe, err = ctl.prepareReconnect(ctx, ordinal)
		if probe.channel != nil {
			confirmChannel = probe.channel.confirmBeforeSignal
			defer func() {
				o.DirectChannel = &probe.channel.observation
				_ = probe.channel.client.Close()
			}()
		}
		if err != nil {
			return o, fmt.Errorf("prepare client probe before SIGKILL: %w", err)
		}
		if probe.reconnect == nil {
			return o, errors.New("missing prepared client probe before SIGKILL")
		}
	}
	var baseline [3]CrashWorkloadProgress
	var signalObservedAt time.Time
	progressCtx, stop := context.WithCancel(ctx)
	defer stop()
	var survivor <-chan *int64
	o.crashReceipts, err = ctl.crash(ctx, ordinal, views[0], confirmChannel, func() {
		baseline, signalObservedAt = ctl.progress(), time.Now()
		done := make(chan *int64, 1)
		survivor = done
		go func() {
			if awaitCrashCondition(progressCtx, func() bool {
				p := ctl.progress()
				for i := range p {
					if i != ordinal && p[i].Acknowledged > baseline[i].Acknowledged && p[i].Reads > baseline[i].Reads {
						return true
					}
				}
				return false
			}) == nil {
				ms := time.Since(signalObservedAt).Milliseconds()
				done <- &ms
			} else {
				done <- nil
			}
		}()
	})
	defer func() {
		stop()
		if survivor != nil {
			o.SurvivorProgressMS = <-survivor
			o.ClientProgress = crashProgressDelta(ctl.progress(), baseline)
		}
	}()
	if err != nil {
		return o, err
	}
	if survivor == nil || !o.crashReceipts.verified(ordinal) {
		return o, errors.New("missing verified crash and replacement receipt")
	}
	if probe.channel != nil {
		if err := probe.channel.awaitFaultLoss(ctx, o.Receipt, ordinal); err != nil {
			return o, err
		}
	}
	if probe.reconnect != nil {
		observation, err := probe.reconnect(ctx)
		o.EndpointRecovery = &observation
		if err != nil {
			return o, fmt.Errorf("restore client transport and authenticated probe to the restarted daemon: %w", err)
		}
	}
	// Observe one fixed set of committed indexes on a survivor after the crash.
	// The active writers can keep advancing; subsequent polls never move it.
	peer := (ordinal + 1) % 3
	if err := awaitCrashCondition(ctx, func() bool {
		v, err := ctl.observe(ctx, peer)
		if err != nil {
			return false
		}
		o.FixedPostCrashCommitFence = v.Commits
		return true
	}); err != nil {
		return o, fmt.Errorf("capture fixed post-crash Raft fence: %w", err)
	}
	if err := awaitCrashCondition(ctx, func() bool {
		for i := 0; i < 3; i++ {
			v, err := ctl.observe(ctx, i)
			if err != nil || !crashFenceApplied(v, o.FixedPostCrashCommitFence) {
				return false
			}
		}
		return true
	}); err != nil {
		return o, fmt.Errorf("three voters did not recover and apply the fixed post-crash fence: %w", err)
	}
	// Require new successful completions after Raft recovery, including through
	// the repaired endpoint. This is not a claim of uninterrupted service.
	recovered := ctl.progress()
	if err := awaitCrashCondition(ctx, func() bool { return allCrashClientsProgress(ctl.progress(), recovered) }); err != nil {
		return o, fmt.Errorf("workload did not resume through every voter: %w", err)
	}
	if probe.channel != nil {
		if err := probe.channel.verifyRecovery(ctx, *o.EndpointRecovery); err != nil {
			return o, err
		}
	}
	ms := time.Since(signalObservedAt).Milliseconds()
	o.RecoveryMS = &ms
	return o, nil
}

func crashFenceApplied(view crashRaftView, fence map[string]uint64) bool {
	if len(fence) != 2 {
		return false
	}
	for group, index := range fence {
		if index == 0 || view.Applied[group] < index || view.Commits[group] < index {
			return false
		}
	}
	return true
}

func crashTarget(start int, seen [3]bool, leaderCovered bool, leader int) int {
	if !leaderCovered {
		return leader
	}
	for i := range seen {
		if ordinal := (start + i) % 3; !seen[ordinal] {
			return ordinal
		}
	}
	return start
}

func crashProgressDelta(after, before [3]CrashWorkloadProgress) [3]CrashWorkloadProgress {
	for i, row := range after {
		prior := before[i]
		after[i] = CrashWorkloadProgress{row.Acknowledged - prior.Acknowledged, row.Reads - prior.Reads, row.FailedWrites - prior.FailedWrites, row.FailedReads - prior.FailedReads}
	}
	return after
}

func allCrashClientsProgress(after, before [3]CrashWorkloadProgress) bool {
	for _, p := range crashProgressDelta(after, before) {
		if p.Acknowledged <= 0 || p.Reads <= 0 {
			return false
		}
	}
	return true
}

func awaitCrashCondition(ctx context.Context, predicate func() bool) error {
	for ctx.Err() == nil {
		if predicate() && ctx.Err() == nil {
			return nil
		}
		if err := sleepContext(ctx, 250*time.Millisecond); err != nil {
			return err
		}
	}
	return ctx.Err()
}
