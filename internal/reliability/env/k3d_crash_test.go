package env

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/executil"
)

type crashFixture struct {
	t                         *testing.T
	oldID, newID, nodeID      string
	kills, podReads, pvcReads int
	mode                      string
}

func (f *crashFixture) Run(_ context.Context, cmd string, argv ...string) (executil.Result, error) {
	result := func(s string) (executil.Result, error) { return executil.Result{Stdout: s}, nil }
	switch {
	case cmd == "docker" && argv[0] == "inspect":
		if !slices.Contains(argv, "k3d-owned-agent-1") {
			f.t.Fatalf("unexpected inspect: %v", argv)
		}
		label := "owned"
		if f.mode == "foreign-docker-node" {
			label = "foreign"
		}
		return result(f.nodeID + " k3d " + label + " true")
	case cmd == "docker" && argv[0] == "exec":
		want := []string{"exec", f.nodeID, "/bin/ctr", "--address", "/run/k3s/containerd/containerd.sock", "--namespace", "k8s.io", "tasks", "kill", "--signal", "SIGKILL", f.oldID}
		if !slices.Equal(argv, want) {
			f.t.Fatalf("signal command = %v", argv)
		}
		f.kills++
		if f.mode == "ambiguous-dispatch" {
			return executil.Result{}, context.DeadlineExceeded
		}
		return result("")
	case cmd == "kubectl" && slices.Contains(argv, "pvc"):
		f.pvcReads++
		if f.mode == "changed-pvc" && f.pvcReads > 1 {
			return result("other-claim")
		}
		return result("pvc-uid")
	case cmd == "kubectl" && slices.Contains(argv, "pod"):
		f.podReads++
		var pod crashPod
		pod.Metadata.UID, pod.Metadata.Name, pod.Metadata.Namespace = "pod-uid", "myceld-1", "mycel-lab"
		pod.Metadata.OwnerReferences = append(pod.Metadata.OwnerReferences, struct {
			Kind, Name, UID string
			Controller      bool `json:"controller"`
		}{Kind: "StatefulSet", Name: "myceld", UID: "sts-uid", Controller: true})
		pod.Spec.NodeName = "k3d-owned-agent-1"
		pod.Spec.HostPID = f.mode == "host-pid"
		_ = json.Unmarshal([]byte(`{"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"data-myceld-1"}}]}`), &pod.Spec)
		container := map[string]any{"name": "myceld", "containerID": "containerd://" + f.oldID, "restartCount": 2, "state": map[string]any{"running": map[string]string{}}}
		if f.mode == "stale-generation" && f.podReads > 1 {
			container["containerID"] = "containerd://" + f.newID
		}
		if f.kills > 0 {
			container["containerID"], container["restartCount"] = "containerd://"+f.newID, 3
			reason := "Error"
			if f.mode == "oom" {
				reason = "OOMKilled"
			}
			if f.mode == "pod-replaced" {
				pod.Metadata.UID = "new-pod"
			}
			container["lastState"] = map[string]any{"terminated": map[string]any{"containerID": "containerd://" + f.oldID, "exitCode": 137, "reason": reason}}
		}
		status, _ := json.Marshal(map[string]any{"containerStatuses": []any{container}})
		if err := json.Unmarshal(status, &pod.Status); err != nil {
			f.t.Fatal(err)
		}
		b, _ := json.Marshal(pod)
		return result(string(b))
	default:
		f.t.Fatalf("unexpected command %s %v", cmd, argv)
		return executil.Result{}, errors.New("unexpected command")
	}
}

func TestK3DCrashDaemonUsesOwnedTaskAndRequiresMatchingReplacement(t *testing.T) {
	for _, tc := range []struct {
		mode      string
		wantKills int
		wantOK    bool
	}{
		{"ok", 1, true}, {"unowned", 0, false}, {"unconfirmed", 0, false}, {"host-pid", 0, false},
		{"foreign-docker-node", 0, false}, {"stale-generation", 0, false}, {"changed-role", 0, false},
		{"ambiguous-dispatch", 1, false}, {"oom", 1, false}, {"pod-replaced", 1, false}, {"changed-pvc", 1, false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			f := &crashFixture{t: t, mode: tc.mode, oldID: strings.Repeat("a", 64), newID: strings.Repeat("b", 64), nodeID: strings.Repeat("c", 64)}
			e := Environment{Name: "owned", Context: "k3d-owned", Namespace: "mycel-lab", Driver: "k3d"}
			if tc.mode != "unowned" {
				e.k3dCrashOwner = &k3dCrashOwner{name: e.Name, context: e.Context, namespace: e.Namespace, nodes: 3}
			}
			d := K3DDriver{Confirmed: tc.mode != "unconfirmed", Runner: f}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			r, err := d.CrashDaemon(ctx, e, 1, func(context.Context) error {
				if f.kills != 0 {
					t.Fatal("role must be checked before the signal")
				}
				if tc.mode == "changed-role" {
					return errors.New("role changed")
				}
				return nil
			}, func() {
				if f.kills != 1 {
					t.Fatal("signal observer called before SIGKILL")
				}
			})
			if f.kills != tc.wantKills || (err == nil) != tc.wantOK || r.RetainedPodPVC != tc.wantOK {
				t.Fatalf("kills=%d receipt=%+v err=%v", f.kills, r, err)
			}
			if tc.wantOK && (r.Original == "" || r.Original == r.Replacement || r.ExitCode != 137 || r.ReplacementAt.Before(r.SignalAttemptAt)) {
				t.Fatalf("incomplete receipt: %+v", r)
			}
		})
	}
}
