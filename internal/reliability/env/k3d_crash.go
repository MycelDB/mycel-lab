package env

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func k3dCrashClusterName(s spec.ResolvedScenario) (string, error) {
	for _, phase := range s.Phases {
		for _, event := range phase.Events {
			if event.Type == spec.K3DCrashSoakEvent {
				var nonce [10]byte
				if _, err := rand.Read(nonce[:]); err != nil {
					return "", errors.New("allocate a unique crash-soak cluster name")
				}
				return fmt.Sprintf("mlab-crash-%x", nonce), nil
			}
		}
	}
	return "", nil
}

type k3dCrashOwner struct {
	mu                       sync.Mutex
	name, context, namespace string
	nodes                    int
}

type K3DDaemonCrasher interface {
	CrashDaemon(context.Context, Environment, int, func(context.Context) error, func()) (K3DCrashReceipt, error)
}

type K3DCrashReceipt struct {
	Ordinal          int       `json:"ordinal"`
	SignalAttemptAt  time.Time `json:"signalAttemptAt"`
	ReplacementAt    time.Time `json:"replacementAt"`
	Original         string    `json:"originalContainerSHA256,omitempty"`
	Replacement      string    `json:"replacementContainerSHA256,omitempty"`
	ExitCode         int       `json:"exitCode,omitempty"`
	RetainedPodPVC   bool      `json:"retainedPodAndPVC"`
	SignalDispatched bool      `json:"signalDispatched"`
}

type crashContainerState struct {
	Running    *struct{} `json:"running"`
	Terminated *struct {
		ContainerID string `json:"containerID"`
		ExitCode    int    `json:"exitCode"`
		Signal      int    `json:"signal"`
		Reason      string `json:"reason"`
	} `json:"terminated"`
}

type crashPod struct {
	Metadata struct {
		UID               string     `json:"uid"`
		Name              string     `json:"name"`
		Namespace         string     `json:"namespace"`
		DeletionTimestamp *time.Time `json:"deletionTimestamp"`
		OwnerReferences   []struct {
			Kind, Name, UID string
			Controller      bool `json:"controller"`
		} `json:"ownerReferences"`
	} `json:"metadata"`
	Spec struct {
		HostPID               bool   `json:"hostPID"`
		ShareProcessNamespace bool   `json:"shareProcessNamespace"`
		NodeName              string `json:"nodeName"`
		Volumes               []struct {
			Name                  string `json:"name"`
			PersistentVolumeClaim *struct {
				ClaimName string `json:"claimName"`
			} `json:"persistentVolumeClaim"`
		} `json:"volumes"`
	} `json:"spec"`
	Status struct {
		ContainerStatuses []struct {
			Name, ContainerID string
			RestartCount      int                 `json:"restartCount"`
			State             crashContainerState `json:"state"`
			LastState         crashContainerState `json:"lastState"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

type crashGeneration struct {
	podUID, ownerUID, containerID, nodeName string
	restarts                                int
	state, last                             crashContainerState
}

func (d K3DDriver) readCrashGeneration(ctx context.Context, environment Environment, pod, claim string) (crashGeneration, error) {
	out, err := d.runner().Run(ctx, "kubectl", "--context", environment.Context, "-n", environment.Namespace, "get", "pod", pod, "-o", "json")
	if err != nil {
		return crashGeneration{}, errors.New("read crash pod generation")
	}
	var p crashPod
	if json.Unmarshal([]byte(out.Stdout), &p) != nil || p.Metadata.UID == "" || p.Metadata.Name != pod || p.Metadata.Namespace != environment.Namespace || p.Metadata.DeletionTimestamp != nil || p.Spec.HostPID || p.Spec.ShareProcessNamespace {
		return crashGeneration{}, errors.New("crash target is not an isolated, retained pod")
	}
	owner := ""
	for _, ref := range p.Metadata.OwnerReferences {
		if ref.Controller && ref.Kind == "StatefulSet" && ref.Name == "myceld" {
			owner = ref.UID
		}
	}
	for _, vol := range p.Spec.Volumes {
		if vol.Name == "data" && vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == claim && owner != "" && len(p.Status.ContainerStatuses) == 1 {
			container := p.Status.ContainerStatuses[0]
			if container.Name == "myceld" && container.RestartCount >= 0 {
				return crashGeneration{p.Metadata.UID, owner, container.ContainerID, p.Spec.NodeName, container.RestartCount, container.State, container.LastState}, nil
			}
		}
	}
	return crashGeneration{}, errors.New("crash target does not match the single-container Mycel StatefulSet and data claim")
}

func (d K3DDriver) crashPVCUID(ctx context.Context, environment Environment, claim string) (string, error) {
	out, err := d.runner().Run(ctx, "kubectl", "--context", environment.Context, "-n", environment.Namespace, "get", "pvc", claim, "-o", "jsonpath={.metadata.uid}")
	if err != nil || strings.TrimSpace(out.Stdout) == "" {
		return "", errors.New("read retained crash PVC identity")
	}
	return strings.TrimSpace(out.Stdout), nil
}

var (
	crashNodeSuffix = regexp.MustCompile(`^(agent|server)-[0-9]+$`)
	crashRuntimeID  = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

func (d K3DDriver) crashDockerNode(ctx context.Context, environment Environment, name string) (string, error) {
	suffix, ok := strings.CutPrefix(name, "k3d-"+environment.Name+"-")
	if !ok || !crashNodeSuffix.MatchString(suffix) {
		return "", errors.New("crash target is not scheduled on an owned k3d node")
	}
	out, err := d.runner().Run(ctx, "docker", "inspect", "--type", "container", "--format", `{{.Id}} {{index .Config.Labels "app"}} {{index .Config.Labels "k3d.cluster"}} {{.State.Running}}`, name)
	fields := strings.Fields(out.Stdout)
	if err != nil || len(fields) != 4 || !crashRuntimeID.MatchString(fields[0]) || fields[1] != "k3d" || fields[2] != environment.Name || fields[3] != "true" {
		return "", errors.New("cannot prove ownership of the running k3d containerd host")
	}
	return fields[0], nil
}

// CrashDaemon sends at most one signal to the immutable containerd task ID.
// Container PID 1 cannot reliably be SIGKILLed from its own PID namespace,
// so use the CRI task on the *owned* k3d node rather than kubectl exec kill.
// confirm is a bounded read-only check immediately before signalling (Raft role).
func (d K3DDriver) CrashDaemon(ctx context.Context, environment Environment, ordinal int, confirm func(context.Context) error, signalObserved func()) (K3DCrashReceipt, error) {
	r := K3DCrashReceipt{Ordinal: ordinal}
	o := environment.k3dCrashOwner
	if !d.Confirmed || o == nil || environment.Driver != "k3d" || o.name != environment.Name || o.context != environment.Context || o.namespace != environment.Namespace ||
		o.nodes != 3 || ordinal < 0 || ordinal >= o.nodes || confirm == nil || signalObserved == nil {
		return r, errors.New("SIGKILL requires a confirmed owned three-pod k3d allocation")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	pod := fmt.Sprintf("myceld-%d", ordinal)
	claim := "data-" + pod
	old, err := d.readCrashGeneration(ctx, environment, pod, claim)
	if err != nil || old.state.Running == nil || old.containerID == "" {
		return r, errors.New("read running original crash target")
	}
	pvc, err := d.crashPVCUID(ctx, environment, claim)
	if err != nil {
		return r, err
	}
	id, ok := strings.CutPrefix(old.containerID, "containerd://")
	if !ok || !crashRuntimeID.MatchString(id) {
		return r, errors.New("pin immutable containerd task identity before SIGKILL")
	}
	nodeID, err := d.crashDockerNode(ctx, environment, old.nodeName)
	if err != nil {
		return r, err
	}
	checked, err := d.readCrashGeneration(ctx, environment, pod, claim)
	if err != nil || checked.podUID != old.podUID || checked.ownerUID != old.ownerUID || checked.nodeName != old.nodeName || checked.containerID != old.containerID || checked.restarts != old.restarts || checked.state.Running == nil {
		return r, errors.New("crash pod generation changed before SIGKILL")
	}
	if err := confirm(ctx); err != nil {
		return r, err
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	r.Original = fmt.Sprintf("%x", sha256.Sum256([]byte(old.containerID)))
	r.SignalAttemptAt = time.Now().UTC()
	// Bound the transport independently. An ambiguous write is never retried.
	signalCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, signalErr := d.runner().Run(signalCtx, "docker", "exec", nodeID, "/bin/ctr", "--address", "/run/k3s/containerd/containerd.sock", "--namespace", "k8s.io", "tasks", "kill", "--signal", "SIGKILL", id)
	cancel()
	r.SignalDispatched = signalErr == nil
	if !r.SignalDispatched {
		return r, errors.New("SIGKILL dispatch not confirmed; refusing another fault")
	}
	signalObserved()
	for {
		next, err := d.readCrashGeneration(ctx, environment, pod, claim)
		if err != nil || old.podUID != next.podUID || old.ownerUID != next.ownerUID || old.nodeName != next.nodeName || next.restarts < old.restarts || next.restarts > old.restarts+1 {
			return r, errors.New("crash pod was replaced or generation drifted")
		}
		if next.restarts == old.restarts+1 && next.state.Running != nil {
			term := next.last.Terminated
			replacementID, ok := strings.CutPrefix(next.containerID, "containerd://")
			if !ok || !crashRuntimeID.MatchString(replacementID) || next.containerID == old.containerID || term == nil || term.ContainerID != old.containerID || term.ExitCode != 137 || (term.Signal != 0 && term.Signal != 9) || term.Reason != "Error" {
				return r, errors.New("replacement does not prove the original container died from the injected SIGKILL")
			}
			currentPVC, err := d.crashPVCUID(ctx, environment, claim)
			if err != nil || currentPVC != pvc {
				return r, errors.New("crash data PVC identity changed")
			}
			r.ReplacementAt = time.Now().UTC()
			r.Replacement = fmt.Sprintf("%x", sha256.Sum256([]byte(next.containerID)))
			r.ExitCode, r.RetainedPodPVC = term.ExitCode, true
			return r, nil
		}
		if err := waitCrashPoll(ctx); err != nil {
			return r, err
		}
	}
}

func waitCrashPoll(ctx context.Context) error {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
