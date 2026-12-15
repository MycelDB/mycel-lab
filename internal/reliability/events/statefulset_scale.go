package events

import (
	"context"
	"errors"
	"strings"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
)

type statefulSetScaleEvidence struct {
	StatefulSet        string `json:"statefulSet"`
	Replicas           int    `json:"replicas"`
	WaitReady          bool   `json:"waitReady"`
	RecoverEndpoints   bool   `json:"recoverEndpoints"`
	EndpointRecoveries any    `json:"endpointRecoveries,omitempty"`
}

func (r *DriverRuntime) scaleStatefulSetForDisruption(ctx context.Context, target map[string]any) (map[string]any, error) {
	scaler, ok := r.Driver.(env.StatefulSetDisruptionScaler)
	if !ok || r.Environment.Driver != "k3d" {
		return nil, errors.New("statefulset-scale requires the owned k3d driver")
	}
	statefulSet := strings.TrimSpace(firstStringTarget(target, "statefulSet", "statefulset", "resource"))
	if statefulSet == "" {
		statefulSet = "myceld"
	}
	replicas := intTarget(target, "replicas", -1)
	waitReady := boolTarget(target, "waitReady", true)
	recoverEndpoints := boolTarget(target, "recoverEndpoints", waitReady)
	evidence := statefulSetScaleEvidence{StatefulSet: statefulSet, Replicas: replicas, WaitReady: waitReady, RecoverEndpoints: recoverEndpoints}
	var snapshots []env.EndpointForwardSnapshot
	if recoverEndpoints {
		snapshots = r.managedEndpointSnapshots()
	}
	if err := scaler.ScaleStatefulSetForDisruption(ctx, r.Environment, statefulSet, replicas, waitReady); err != nil {
		return map[string]any{"statefulSetScale": evidence}, err
	}
	if !recoverEndpoints || len(snapshots) == 0 {
		return map[string]any{"statefulSetScale": evidence}, nil
	}
	recoveries, err := r.recoverEndpoints(ctx, snapshots)
	evidence.EndpointRecoveries = recoveries
	return map[string]any{"statefulSetScale": evidence}, err
}
